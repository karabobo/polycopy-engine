use super::*;
use crate::copytrading::attempt_eligibility;

/// Builds a post-only GTD envelope for a maker-only `decision`. Reads the
/// market end time, fetches the real-time best ask, and chooses
/// `maker_price = min(decision.limit_price, best_ask)` (the leader-derived
/// ceiling is the upper bound; the live ask replaces it only when more
/// favorable). All three steps are fail-closed at the caller: this helper
/// returns an error and lets orchestrate turn that into a durable
/// `reject_pre_submit_intent` rather than falling back to a stale price
/// (see docs/leader2-strategy-redesign-handoff.md Part 3 Change 4 for the
/// design choice).
///
/// Same shape in both call sites (fresh intent path and `prepare_new_attempt`'s
/// resume path): they pass the intent's `condition_id` and the relevant
/// `decision`, then get back the prepared envelope (and the persisted attempt
/// row). Reusing one helper rather than
/// duplicating keeps the fail-closed guarantees in one place -- a future
/// edit can't accidentally drop the best-ask fetch from one path and not
/// the other. The caller owns the post-failure `reject_pre_submit_intent`
/// call so the same intent-state guarantee applies on both code paths.
pub(super) type PrefetchedMakerBook = (
    crate::copytrading::plan::PolicySnapshot,
    Result<BookObservation, String>,
);

pub(super) async fn prefetch_maker_book<F: EnvelopeFactory>(
    pool: &SqlitePool,
    envelopes: &F,
    claimed: &ClaimedIntent,
) -> Option<PrefetchedMakerBook> {
    // Advisory read only: sizing remains authoritative for policy errors and gates.
    let policy = crate::copytrading::execute::load_policy_snapshot(pool, claimed.intent_id)
        .await
        .ok()?;
    if !crate::copytrading::strategy::post_only(
        policy.execution_strategy.as_deref(),
        policy.maker_only,
        claimed.side,
    )
    .ok()?
    {
        return None;
    }
    let _span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::Book);
    let book = envelopes
        .fetch_best_ask_for_maker_only(&claimed.token_id, claimed.leader_price)
        .await;
    Some((policy, book))
}

pub(super) async fn market_spec_for_intent<F: EnvelopeFactory>(
    pool: &SqlitePool,
    envelopes: &F,
    claimed: &ClaimedIntent,
    condition: &str,
) -> Result<GtdMarketSpec, String> {
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id=?")
            .bind(claimed.intent_id)
            .fetch_one(pool)
            .await
            .map_err(|e| e.to_string())?;
    let policy: crate::copytrading::plan::PolicySnapshot =
        serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    let spec = match policy.gtd_expiry_mode.as_deref() {
        Some("market_close") if policy.gtd_duration_seconds.is_none() => {
            envelopes.market_spec_until_close(condition).await?
        }
        None | Some("fixed_200s") => {
            let mut spec = envelopes.market_spec_for_gtd(condition).await?;
            if let Some(seconds) = policy.gtd_duration_seconds {
                spec.expires_at =
                    crate::copytrading::strategy::fixed_gtd_expiration(seconds, Utc::now())?;
            }
            spec
        }
        Some(_) => return Err("invalid or conflicting GTD expiry policy snapshot".into()),
    };
    cap_before_game_start(spec, Utc::now())
}

pub(super) async fn prepare_maker_only_envelope<F>(
    envelopes: &F,
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
    decision: &SizedDecision,
    now: DateTime<Utc>,
    prefetched_book: Option<PrefetchedMakerBook>,
) -> Result<MakerOnlyEnvelope, MakerOnlyError>
where
    F: EnvelopeFactory,
{
    let condition_id = &claimed.condition_id;
    let leader_price = claimed.leader_price;
    if decision.qty <= Decimal::ZERO || decision.qty.normalize().scale() > 2 {
        return Err(MakerOnlyError::Prepare(
            "maker-only GTD requires a positive share quantity with at most two decimals"
                .to_owned(),
        ));
    }
    let market_span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::Market);
    let mut market = market_spec_for_intent(pool, envelopes, claimed, condition_id)
        .await
        .map_err(MakerOnlyError::MarketSpec)?;
    drop(market_span);
    if market.expires_at <= now {
        return Err(MakerOnlyError::Expired);
    }
    if decision.qty < market.minimum_order_size {
        return Err(MakerOnlyError::Prepare(format!(
            "maker-only GTD size {} is below market minimum {} shares",
            decision.qty, market.minimum_order_size,
        )));
    }
    let (policy, book) = match prefetched_book {
        Some(result) => result,
        None => {
            let policy = crate::copytrading::execute::load_policy_snapshot(pool, claimed.intent_id)
                .await
                .map_err(|error| MakerOnlyError::Prepare(error.to_string()))?;
            let _span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::Book);
            (
                policy,
                envelopes
                    .fetch_best_ask_for_maker_only(&decision.token_id, leader_price)
                    .await,
            )
        }
    };
    if policy.uses_direct_post_only() {
        if let Some(expiry) = sqlx::query_scalar::<_, String>(
            "SELECT original_expiry FROM post_only_repricing WHERE intent_id=?",
        )
        .bind(claimed.intent_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| MakerOnlyError::Prepare(e.to_string()))?
        {
            market.expires_at = expiry
                .parse()
                .map_err(|_| MakerOnlyError::Prepare("invalid original GTD expiry".into()))?;
        }
    }
    let book = book.map_err(MakerOnlyError::BestAsk)?;
    let is_buy = decision.side == crate::copytrading::execute::Side::Buy;
    let opposite = if is_buy { book.best_ask } else { book.best_bid }.ok_or_else(|| {
        MakerOnlyError::BestAsk("order book lacks the required opposite side".into())
    })?;
    // Per docs/maker-only-post-only-crosses-book-bug.md Fix section:
    // venue evidence (5/5 attempts for intent 721) confirms a post-only BUY
    // priced exactly at best_ask is rejected as "crosses book" unconditionally.
    // Use std::cmp::min to guarantee the price is strictly below best_ask
    // by at least one tick, in both the leader-price-better and market-better
    // cases. Deviation from the 2026-09-23 literal instruction ("用 best ask
    // 价格") is justified by direct venue evidence.
    let ceiling = std::cmp::min(decision.limit_price, opposite - market.tick_size);
    // The GTD limit builder accepts a two-decimal share size and a maker
    // amount with tick decimals + two places. Do not force the cost down to
    // whole cents by walking the price away from the leader's limit.
    let maker_price = if !is_buy || policy.uses_direct_post_only() {
        let age = Utc::now() - book.fetched_at;
        if age < chrono::Duration::zero() || age > chrono::Duration::seconds(2) {
            return Err(MakerOnlyError::BestAsk("post-only book is stale".into()));
        }
        crate::copytrading::strategy::MakerPrice {
            side: decision.side,
            limit: decision.limit_price,
            opposite,
            tick: market.tick_size,
            min: policy
                .min_price
                .parse()
                .map_err(|_| MakerOnlyError::Prepare("invalid policy floor".into()))?,
            max: policy
                .max_price
                .parse()
                .map_err(|_| MakerOnlyError::Prepare("invalid policy ceiling".into()))?,
        }
        .resolve()
        .map_err(MakerOnlyError::Prepare)?
    } else {
        (ceiling / market.tick_size).floor() * market.tick_size
    };
    if maker_price <= Decimal::ZERO || maker_price >= Decimal::ONE {
        return Err(MakerOnlyError::Prepare(
            "no positive tick-aligned maker price below the best ask".to_owned(),
        ));
    }
    let exact_cost = (decision.qty * maker_price).normalize();
    if is_buy
        && decision
            .buy_budget
            .is_none_or(|reserved| exact_cost > reserved)
    {
        return Err(MakerOnlyError::Prepare(
            "maker-only GTD cost exceeds persisted buy budget".to_owned(),
        ));
    }
    let floor_max = policy
        .maker_floor_below_leader
        .as_deref()
        .filter(|_| is_buy)
        .map(str::parse::<Decimal>)
        .transpose()
        .map_err(|error| {
            MakerOnlyError::Prepare(format!("invalid maker floor snapshot: {error}"))
        })?;
    let gap = leader_price - maker_price;
    let floor_verdict = floor_max.map(|max| {
        if gap <= max {
            "pass"
        } else if policy.maker_floor_mode.as_deref() == Some("enforce") {
            "skipped"
        } else {
            "would_skip"
        }
    });
    let observation = MakerBookSnapshot {
        book,
        leader_price,
        limit_price: decision.limit_price,
        maker_price,
        floor_max,
        floor_verdict,
    };
    if floor_verdict == Some("skipped") {
        return Err(MakerOnlyError::BelowLeaderFloor(Box::new(observation)));
    }
    let mut priced_decision = decision.clone();
    priced_decision.limit_price = maker_price;
    priced_decision.buy_budget = is_buy.then_some(exact_cost);
    // Persist the exact GTD decision before signing. The reserve and decision
    // update share one transaction; no network call runs under this lock.
    // The executed price is audit data: `planned_price` stays the sizing
    // decision because `claim_or_resume_intent` reads it back as the retry
    // ceiling. Overwriting it with the last maker price made every crossing
    // retry price at or below the previous attempt, so a book that moved up
    // could never be re-priced toward up to the signed ceiling.
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| MakerOnlyError::Prepare(e.to_string()))?;
    if !attempt_eligibility::deadline_open(&mut tx, claimed.intent_id, Utc::now())
        .await
        .map_err(MakerOnlyError::Prepare)?
    {
        return Err(MakerOnlyError::Expired);
    }
    let changed=sqlx::query("UPDATE copy_intents SET execution_price_usdc=?,execution_notional_usdc=?,planned_fee_usdc='0',tick_size=?,execution_tif='GTD',gtd_expires_at=?
        WHERE id=? AND status='in_progress'")
        .bind(maker_price.to_string()).bind(exact_cost.to_string()).bind(market.tick_size.to_string())
        .bind(market.expires_at.to_rfc3339()).bind(claimed.intent_id).execute(&mut *tx).await.map_err(|e|MakerOnlyError::Prepare(e.to_string()))?;
    if changed.rows_affected() != 1 {
        return Err(MakerOnlyError::Expired);
    }
    crate::copytrading::shared_funding::reserve_decision_with_conn(
        &mut tx,
        claimed.intent_id,
        if is_buy { exact_cost } else { Decimal::ZERO },
        Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|message| {
        if message == crate::copytrading::shared_funding::ADMISSION_CLOSED {
            MakerOnlyError::AdmissionClosed
        } else {
            MakerOnlyError::Prepare(message)
        }
    })?;
    if policy.uses_direct_post_only() {
        sqlx::query("INSERT OR IGNORE INTO post_only_repricing(intent_id,original_qty,original_limit,original_budget,original_expiry,last_action_ms) VALUES(?,?,?,?,?,?)")
            .bind(claimed.intent_id).bind(decision.qty.to_string()).bind(decision.limit_price.to_string())
            .bind(decision.buy_budget.unwrap_or(Decimal::ZERO).to_string()).bind(market.expires_at.to_rfc3339())
            .bind(now.timestamp_millis()).execute(&mut *tx).await.map_err(|e|MakerOnlyError::Prepare(e.to_string()))?;
    }
    tx.commit()
        .await
        .map_err(|e| MakerOnlyError::Prepare(e.to_string()))?;
    let envelope = envelopes
        .prepare_post_only_gtd(&priced_decision, market.expires_at)
        .await
        .map_err(MakerOnlyError::Prepare)?;
    Ok(MakerOnlyEnvelope {
        envelope,
        observation,
        market_expires_at: market.expires_at,
    })
}

pub(super) async fn record_maker_book_best_effort(
    pool: &SqlitePool,
    intent_id: i64,
    maker: &MakerBookSnapshot,
) {
    let book = &maker.book;
    let Some(best_ask) = book.best_ask else {
        return;
    };
    let result = sqlx::query(
        "INSERT INTO intent_book_snapshots (intent_id, fetched_at, best_bid, best_ask, ask_size_at_best, \
         ask_size_leader_0, ask_size_leader_2, ask_size_leader_4, ask_size_leader_6, ask_size_leader_10, \
         leader_price, limit_price, maker_price, floor_max, floor_verdict) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(intent_id)
    .bind(book.fetched_at.to_rfc3339())
    .bind(book.best_bid.map(|price| price.to_string()))
    .bind(best_ask.to_string())
    .bind(book.ask_size_at_best.to_string())
    .bind(book.ask_size_within_leader[0].to_string())
    .bind(book.ask_size_within_leader[1].to_string())
    .bind(book.ask_size_within_leader[2].to_string())
    .bind(book.ask_size_within_leader[3].to_string())
    .bind(book.ask_size_within_leader[4].to_string())
    .bind(maker.leader_price.to_string())
    .bind(maker.limit_price.to_string())
    .bind(maker.maker_price.to_string())
    .bind(maker.floor_max.map(|max| max.to_string()))
    .bind(maker.floor_verdict);
    // Observation must not hold a time-sensitive order decision behind a
    // busy database. Cancelling this optional insert never cancels execution.
    match tokio::time::timeout(std::time::Duration::from_millis(50), result.execute(pool)).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => eprintln!("maker book snapshot intent {intent_id} not recorded: {error}"),
        Err(_) => {
            eprintln!("maker book snapshot intent {intent_id} timed out; proceeding without it")
        }
    }
}

/// The successful output of `prepare_maker_only_envelope`. Carries the
/// envelope plus the market-end expiry that drove it (so the caller's
/// `persist_expected_venue_order_id` step doesn't have to re-derive the
/// same value from a second market lookup).
pub(super) struct MakerOnlyEnvelope {
    pub(super) envelope: PreparedOrderEnvelope,
    pub(super) observation: MakerBookSnapshot,
    #[allow(dead_code)]
    pub(super) market_expires_at: DateTime<Utc>,
}

#[derive(Debug)]
pub(super) struct MakerBookSnapshot {
    pub(super) book: BookObservation,
    pub(super) leader_price: Decimal,
    pub(super) limit_price: Decimal,
    pub(super) maker_price: Decimal,
    pub(super) floor_max: Option<Decimal>,
    pub(super) floor_verdict: Option<&'static str>,
}

impl MakerBookSnapshot {
    pub(super) fn log_shadow(&self, intent_id: i64, attempt: i64) {
        if self.floor_verdict == Some("would_skip") {
            eprintln!("maker floor shadow: intent {} attempt {} leader={} maker={} best_ask={} gap={} max={} would_skip=true",
                intent_id, attempt, self.leader_price, self.maker_price,
                self.book.best_ask.expect("priced book has ask"), self.leader_price - self.maker_price,
                self.floor_max.expect("floor verdict requires max"));
        }
    }

    pub(super) fn rejection_reason(&self) -> String {
        format!("maker-only price floor: best ask fell below the leader price (leader={} maker={} gap={} max={})",
            self.leader_price, self.maker_price, self.leader_price - self.maker_price,
            self.floor_max.expect("floor rejection requires max"))
    }
}

/// Why a maker-only preparation failed. Every variant maps to a distinct
/// caller action: market-spec and best-ask errors become a durable
/// `reject_pre_submit_intent`; `Expired` becomes `cancel_expired_intent`;
/// `Prepare` errors also become `reject_pre_submit_intent`. Keeping the
/// classification in one place keeps the caller's control flow simple.
#[derive(Debug)]
pub(super) enum MakerOnlyError {
    BelowLeaderFloor(Box<MakerBookSnapshot>),
    MarketSpec(String),
    BestAsk(String),
    Prepare(String),
    Expired,
    /// Shared-funding admission closed before the pre-sign decision was
    /// persisted. A refusal to act now, never a durable rejection.
    AdmissionClosed,
}
