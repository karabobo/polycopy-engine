//! Durable direct-maker cancellation protocol. A cancel acknowledgement is not
//! a fill receipt, nor permission to release cash. New orders are prepared only
//! after a later exact-order terminal observation; old cash stays held.
use super::*;

fn db(e: sqlx::Error) -> OrchestrateError {
    ExecuteError::Database(e.to_string()).into()
}
fn dec(s: &str) -> Result<Decimal, OrchestrateError> {
    s.parse()
        .map_err(|_| OrchestrateError::Receipt("invalid repricing decimal".into()))
}
#[derive(sqlx::FromRow)]
struct State {
    original_qty: String,
    original_limit: String,
    original_budget: String,
    original_expiry: String,
    replacements: i64,
    max_replacements: i64,
    min_interval_ms: i64,
    last_action_ms: i64,
    cancel_attempt_id: Option<i64>,
    cancel_ack_ms: Option<i64>,
    phase: String,
}
async fn state(pool: &SqlitePool, id: i64) -> Result<Option<State>, OrchestrateError> {
    sqlx::query_as("SELECT * FROM post_only_repricing WHERE intent_id=?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(db)
}
async fn admission(
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
    marker: &impl SubmitAttemptMarker,
) -> Result<bool, OrchestrateError> {
    Ok(admission_block(pool, claimed, marker).await?.is_none())
}

/// The first failing repricing-admission check, in the original
/// short-circuit order, or `None` when repricing may start.
async fn admission_block(
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
    marker: &impl SubmitAttemptMarker,
) -> Result<Option<&'static str>, OrchestrateError> {
    if !marker.allows_repricing() {
        return Ok(Some("supervisor admission closed"));
    }
    let fused: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM persistent_execution_fuse WHERE account_id=?)",
    )
    .bind(claimed.account_id)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    if fused {
        return Ok(Some("fuse open"));
    }
    if !super::super::shared_funding::is_enrolled(pool, claimed.account_id)
        .await
        .map_err(ExecuteError::Database)?
    {
        return Ok(Some("not enrolled in shared funding"));
    }
    if !super::super::shared_funding::admission_open(pool, claimed.account_id)
        .await
        .map_err(ExecuteError::Database)?
    {
        return Ok(Some("funding gate not ready"));
    }
    Ok(None)
}
fn lifetime(s: &State, claimed: &ClaimedIntent, now: DateTime<Utc>) -> bool {
    // Preserve the original expiry while respecting the venue's minimum GTD
    // lifetime. Never cancel a viable resting order if a replacement is too late.
    let expiry = DateTime::parse_from_rfc3339(&s.original_expiry).ok();
    let deadline = claimed
        .decision_deadline_at
        .as_deref()
        .and_then(|v| DateTime::parse_from_rfc3339(v).ok());
    expiry.is_some_and(|v| v.with_timezone(&Utc) - now >= chrono::Duration::seconds(180))
        && deadline.is_some_and(|v| v > now)
}
async fn totals(pool: &SqlitePool, id: i64) -> Result<(Decimal, Decimal), OrchestrateError> {
    let rows: Vec<(String,String)> = sqlx::query_as("SELECT accounted_filled_qty,json_extract(envelope_json,'$.price') FROM order_attempts WHERE intent_id=?")
        .bind(id).fetch_all(pool).await.map_err(db)?;
    let mut qty = Decimal::ZERO;
    let mut spend = Decimal::ZERO;
    for (q, p) in rows {
        let q = dec(&q)?;
        qty += q;
        spend += q * dec(&p)?;
    }
    Ok((qty, spend))
}
async fn stop_ready(pool: &SqlitePool, id: i64) -> Result<OrchestrateOutcome, OrchestrateError> {
    let (filled, _) = totals(pool, id).await?;
    let target: String =
        sqlx::query_scalar("SELECT original_qty FROM post_only_repricing WHERE intent_id=?")
            .bind(id)
            .fetch_one(pool)
            .await
            .map_err(db)?;
    let status = if filled == dec(&target)? {
        "completed"
    } else if filled > Decimal::ZERO {
        "partially_filled"
    } else {
        "cancelled"
    };
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    sqlx::query(
        "UPDATE post_only_repricing SET phase='stopped' WHERE intent_id=? AND phase='ready'",
    )
    .bind(id)
    .execute(&mut *tx)
    .await
    .map_err(db)?;
    sqlx::query("UPDATE copy_intents SET status=?,reserved_qty='0' WHERE id=? AND status='in_progress' AND NOT EXISTS(SELECT 1 FROM order_attempts WHERE intent_id=? AND status NOT IN ('finalized','rejected'))")
        .bind(status).bind(id).bind(id).execute(&mut *tx).await.map_err(db)?;
    tx.commit().await.map_err(db)?;
    Ok(if filled > Decimal::ZERO {
        OrchestrateOutcome::Filled { filled_qty: filled }
    } else {
        OrchestrateOutcome::Expired
    })
}

/// Called under the runner's intent ownership and account/token/market locks.
/// The ordinary read-only poll API remains usable by diagnostics.
#[allow(clippy::too_many_arguments)]
pub async fn apply_with_repricing<
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    M: SubmitAttemptMarker,
>(
    pool: &SqlitePool,
    balance: &B,
    execution: &E,
    envelopes: &F,
    marker: &M,
    fetched: GtdStatusFetch,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let id = fetched.intent_id;
    let Some(s) = state(pool, id).await? else {
        return apply_gtd_status(pool, fetched, now).await;
    };
    if s.phase == "stopped" {
        return apply_gtd_status(pool, fetched, now).await;
    }
    // EVIDENCE-02: a poll on an isolated token waits instead of fusing.
    if token_has_open_reconciliation_lock(pool, id).await? {
        return Ok(OrchestrateOutcome::Resting);
    }
    let Some(attempt) = load_latest_attempt(pool, id).await? else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };
    if attempt.id != fetched.attempt_id || attempt.status != "accepted" {
        return Ok(OrchestrateOutcome::NotClaimed);
    }
    let Some(claimed) = claim_or_resume_intent(pool, id).await? else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };
    let observation = match &fetched.observation {
        Ok(v) => v.clone(),
        Err(_) => return apply_gtd_status(pool, fetched, now).await,
    };
    let previous: String =
        sqlx::query_scalar("SELECT COALESCE(filled_qty,'0') FROM order_attempts WHERE id=?")
            .bind(attempt.id)
            .fetch_one(pool)
            .await
            .map_err(db)?;
    let requested = dec(&attempt.envelope.size)?;
    if observation.order_id.0 != attempt.envelope.expected_taker_order_id
        || fetched.order_id != attempt.envelope.expected_taker_order_id
        || observation.size_matched < dec(&previous)?
        || observation.size_matched < Decimal::ZERO
        || observation.size_matched > requested
    {
        mark_attempt_gtd_lookup_failed(
            pool,
            id,
            attempt.id,
            "invalid or regressing replacement order observation",
        )
        .await?;
        return Ok(OrchestrateOutcome::NeedsReconcile(
            "invalid replacement order observation",
        ));
    }
    if s.phase == "cancel_pending" {
        if s.cancel_attempt_id != Some(attempt.id) {
            return Ok(OrchestrateOutcome::NeedsReconcile(
                "cancel attempt mismatch",
            ));
        }
        if is_terminal_gtd_status(&observation.status) {
            // A lost acknowledgement never authorizes replacement, even when
            // a later query says canceled. Ordinary terminal accounting is safe.
            let canceled = matches!(
                observation.status.to_ascii_lowercase().as_str(),
                "canceled" | "cancelled"
            );
            if canceled
                && s.cancel_ack_ms
                    .is_some_and(|ack| fetched.observed_at.timestamp_millis() > ack)
            {
                super::record_gtd_poll(pool, attempt.id, now).await?;
                if let Some(outcome) = defer_unsettled_gtd(pool, id, &attempt, &observation, now).await? {
                    return Ok(outcome);
                }
                match confirm_cancel(pool, &claimed, &attempt, &s, &observation).await {
                    Err(OrchestrateError::Execute(ExecuteError::SettlementPending)) => {
                        return gtd_settlement_wait(pool, id, &attempt, now, false).await;
                    }
                    result => result?,
                }
                return Ok(resume_ready(
                    pool, balance, execution, envelopes, marker, &claimed, now,
                )
                .await?
                .unwrap_or(OrchestrateOutcome::NotClaimed));
            }
            if canceled && s.cancel_ack_ms.is_some() {
                super::record_gtd_poll(pool, attempt.id, now).await?;
                return Ok(OrchestrateOutcome::Resting);
            }
            sqlx::query("UPDATE post_only_repricing SET phase='stopped' WHERE intent_id=?")
                .bind(id)
                .execute(pool)
                .await
                .map_err(db)?;
        }
        return apply_gtd_status(pool, fetched, now).await;
    }
    let result = apply_gtd_status(pool, fetched, now).await?;
    if result != OrchestrateOutcome::Resting || s.phase != "resting" {
        return Ok(result);
    }
    // Diagnostics: log each evaluation only while the decision deadline is
    // open (the only time a replacement can start), so a 30-minute resting
    // order does not log once per poll. Logging never changes a decision.
    let window_open = claimed
        .decision_deadline_at
        .as_deref()
        .and_then(|v| DateTime::parse_from_rfc3339(v).ok())
        .is_some_and(|v| v > now);
    let mut trace = QuoteTrace::default();
    let log = |trace: &QuoteTrace, outcome: &str| {
        if window_open {
            let line = evaluation_line(
                id,
                attempt.id,
                &attempt.envelope.price,
                s.replacements,
                trace,
                outcome,
            );
            #[cfg(test)]
            EVAL_LINES.with(|lines| lines.borrow_mut().push(line.clone()));
            eprintln!("{line}");
        }
    };
    let gate = if s.replacements >= s.max_replacements {
        Some("max replacements")
    } else if attempts_in_window(pool, id).await?
        >= crate::copytrading::reconcile::MAX_ATTEMPTS_PER_WINDOW
    {
        Some("attempt window")
    } else if now.timestamp_millis() - s.last_action_ms < s.min_interval_ms {
        Some("min interval")
    } else if !lifetime(&s, &claimed, now) {
        Some("lifetime")
    } else {
        admission_block(pool, &claimed, marker).await?
    };
    if let Some(reason) = gate {
        log(&trace, &format!("skip:{reason}"));
        return Ok(result);
    }
    let Some((candidate, quantity, _)) = quote(pool, envelopes, &claimed, &s, &mut trace).await?
    else {
        log(&trace, &format!("skip:{}", trace.skip.unwrap_or("no quote")));
        return Ok(result);
    };
    let old = dec(&attempt.envelope.price)?;
    let improves = if claimed.side == super::super::execute::Side::Buy {
        candidate > old
    } else {
        candidate < old
    };
    if !improves {
        log(&trace, "skip:no improvement");
        return Ok(result);
    }
    // Check again after the book request. Persist intent before the DELETE;
    // a crash on either side can only resume polling, never submit a new order.
    if let Some(reason) = admission_block(pool, &claimed, marker).await? {
        log(&trace, &format!("skip:recheck {reason}"));
        return Ok(result);
    }
    if !lifetime(&s, &claimed, Utc::now()) {
        log(&trace, "skip:recheck lifetime");
        return Ok(result);
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let healthy = super::super::shared_funding::available_with_conn(
        &mut tx,
        claimed.account_id,
        None,
        Utc::now().timestamp_millis(),
    )
    .await;
    if !matches!(healthy, Ok(Some(ref view)) if claimed.side != super::super::execute::Side::Buy || view.available >= candidate * quantity)
    {
        log(&trace, "skip:replacement funds");
        return Ok(OrchestrateOutcome::Resting);
    }
    let changed=sqlx::query("UPDATE post_only_repricing SET phase='cancel_pending',cancel_attempt_id=?,cancel_ack_ms=NULL,replacements=replacements+1,last_action_ms=? WHERE intent_id=? AND phase='resting' AND replacements<max_replacements AND EXISTS(SELECT 1 FROM order_attempts WHERE id=? AND status='accepted') AND NOT EXISTS(SELECT 1 FROM order_attempts WHERE intent_id=? AND id>?)")
        .bind(attempt.id).bind(now.timestamp_millis()).bind(id).bind(attempt.id).bind(id).bind(attempt.id).execute(&mut *tx).await.map_err(db)?;
    tx.commit().await.map_err(db)?;
    if changed.rows_affected() != 1 {
        return Ok(OrchestrateOutcome::NotClaimed);
    }
    log(&trace, "cancel_requested");
    if !marker.allows_repricing() {
        return Ok(OrchestrateOutcome::Resting);
    }
    let order = crate::venue::types::OrderId(attempt.envelope.expected_taker_order_id.clone());
    if let Ok(Ok(ack)) = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        execution.cancel_order(&order),
    )
    .await
    {
        if ack == order {
            sqlx::query("UPDATE post_only_repricing SET cancel_ack_ms=? WHERE intent_id=? AND phase='cancel_pending' AND cancel_attempt_id=?")
                .bind(Utc::now().timestamp_millis()).bind(id).bind(attempt.id).execute(pool).await.map_err(db)?;
        }
    }
    Ok(OrchestrateOutcome::Resting)
}

async fn confirm_cancel(
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
    attempt: &AttemptRow,
    s: &State,
    observed: &VenueOrderState,
) -> Result<(), OrchestrateError> {
    let id = claimed.intent_id;
    let size = dec(&attempt.envelope.size)?;
    // The caller verified complete confirmed settlement for the matched
    // quantity. Keep the full cash hold; chain evidence supplies principal.
    let receipt = OrderReceipt::new(
        size,
        size,
        observed.size_matched,
        size - observed.size_matched,
    )
    .map_err(|e| OrchestrateError::Receipt(e.to_string()))?;
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let changed=sqlx::query("UPDATE post_only_repricing SET phase='ready' WHERE intent_id=? AND phase='cancel_pending' AND cancel_attempt_id=? AND cancel_ack_ms IS NOT NULL AND EXISTS(SELECT 1 FROM copy_intents WHERE id=? AND status='in_progress')")
        .bind(id).bind(attempt.id).bind(id).execute(&mut *tx).await.map_err(db)?;
    if changed.rows_affected() != 1 {
        return Err(OrchestrateError::Receipt(
            "cancellation state changed".into(),
        ));
    }
    // The current order is terminal even though the intent will continue.
    super::super::execute::finalize_gtd_receipt_with_conn(
        &mut tx, id, attempt.id, &receipt, &observed.gtd_settlement,
    )
    .await?;
    sqlx::query("UPDATE order_attempts SET status='finalized',filled_qty=?,venue_status=? WHERE id=? AND status='accepted'")
        .bind(observed.size_matched.to_string()).bind(&observed.status).bind(attempt.id).execute(&mut *tx).await.map_err(db)?;
    let filled: Vec<String> =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE intent_id=?")
            .bind(id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db)?;
    let mut total = Decimal::ZERO;
    for q in filled {
        total += dec(&q)?;
    }
    let remaining = dec(&s.original_qty)? - total;
    if remaining < Decimal::ZERO {
        return Err(OrchestrateError::Receipt(
            "cumulative maker fills exceed original target".into(),
        ));
    }
    // Transfer, never release, the old order's unused funding obligation.
    sqlx::query("INSERT INTO post_only_cancel_holds(attempt_id,intent_id,account_id,amount,feedback_inbox_id)
        SELECT ?,intent_id,account_id,amount,
          COALESCE((SELECT MAX(id) FROM user_feedback_inbox WHERE attempt_id=?),0)
        FROM shared_funding_holds WHERE intent_id=?")
        .bind(attempt.id).bind(attempt.id).bind(id).execute(&mut *tx).await.map_err(db)?;
    sqlx::query("UPDATE shared_funding_holds SET amount='0',phase='reserved' WHERE intent_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    sqlx::query("UPDATE shared_funding_accounts SET revision=revision+1 WHERE account_id=?")
        .bind(claimed.account_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    sqlx::query("UPDATE copy_intents SET status='in_progress',reserved_qty=? WHERE id=?")
        .bind(remaining.to_string())
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    tx.commit().await.map_err(db)
}

/// What a repricing quote saw and, when it produced no candidate, why.
/// Diagnostic only: it never feeds a pricing or funding decision.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct QuoteTrace {
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub candidate: Option<Decimal>,
    pub skip: Option<&'static str>,
}

impl QuoteTrace {
    fn skip(&mut self, reason: &'static str) {
        self.skip = Some(reason);
    }
}

#[cfg(test)]
thread_local! {
    /// Test-only copy of emitted evaluation lines (current-thread runtime).
    pub(super) static EVAL_LINES: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn opt(v: Option<Decimal>) -> String {
    v.map_or_else(|| "none".to_owned(), |d| d.to_string())
}

/// One evaluation line for a resting post-only order inside its repricing
/// window. `outcome` is either `cancel_requested` or `skip:<reason>`.
pub(super) fn evaluation_line(
    intent: i64,
    attempt: i64,
    old: &str,
    replacements: i64,
    trace: &QuoteTrace,
    outcome: &str,
) -> String {
    format!(
        "intent {intent}: reprice_eval attempt={attempt} old_price={old} replacements={replacements} \
         best_bid={} best_ask={} candidate={} outcome={outcome}",
        opt(trace.best_bid),
        opt(trace.best_ask),
        opt(trace.candidate),
    )
}

async fn quote<F: EnvelopeFactory>(
    pool: &SqlitePool,
    envelopes: &F,
    claimed: &ClaimedIntent,
    s: &State,
    trace: &mut QuoteTrace,
) -> Result<Option<(Decimal, Decimal, PrefetchedMakerBook)>, OrchestrateError> {
    let policy = super::super::execute::load_policy_snapshot(pool, claimed.intent_id).await?;
    if policy.execution_strategy.as_deref() != Some("post_only_gtd_v1") {
        trace.skip("not post_only_gtd_v1");
        return Ok(None);
    }
    let market = match envelopes.market_spec_for_gtd(&claimed.condition_id).await {
        Ok(v) => v,
        Err(_) => {
            trace.skip("market metadata unavailable");
            return Ok(None);
        }
    };
    let book = match envelopes
        .fetch_best_ask_for_maker_only(&claimed.token_id, claimed.leader_price)
        .await
    {
        Ok(v) => v,
        Err(_) => {
            trace.skip("book unavailable");
            return Ok(None);
        }
    };
    trace.best_bid = book.best_bid;
    trace.best_ask = book.best_ask;
    let age = Utc::now() - book.fetched_at;
    if age < chrono::Duration::zero() || age > chrono::Duration::seconds(2) {
        trace.skip("book stale");
        return Ok(None);
    }
    let opposite = if claimed.side == super::super::execute::Side::Buy {
        book.best_ask
    } else {
        book.best_bid
    };
    let Some(opposite) = opposite else {
        trace.skip("book lacks opposite side");
        return Ok(None);
    };
    let price = match (super::super::strategy::MakerPrice {
        side: claimed.side,
        limit: dec(&s.original_limit)?,
        opposite,
        tick: market.tick_size,
        min: dec(&policy.min_price)?,
        max: dec(&policy.max_price)?,
    })
    .resolve()
    {
        Ok(v) => v,
        Err(_) => {
            trace.skip("no maker price within limits");
            return Ok(None);
        }
    };
    trace.candidate = Some(price);
    if claimed.side == super::super::execute::Side::Buy
        && policy.maker_floor_mode.as_deref() == Some("enforce")
    {
        if let Some(floor) = policy.maker_floor_below_leader.as_deref() {
            if claimed.leader_price - price > dec(floor)? {
                trace.skip("maker floor");
                return Ok(None);
            }
        }
    }
    let (filled, spent) = totals(pool, claimed.intent_id).await?;
    let remaining = dec(&s.original_qty)? - filled;
    if remaining < market.minimum_order_size
        || remaining <= Decimal::ZERO
        || remaining.normalize().scale() > 2
        || (claimed.side == super::super::execute::Side::Buy
            && spent + remaining * price > dec(&s.original_budget)?)
    {
        trace.skip("remaining size or budget");
        return Ok(None);
    }
    Ok(Some((price, remaining, (policy, Ok(book)))))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn resume_ready<
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    M: SubmitAttemptMarker,
>(
    pool: &SqlitePool,
    balance: &B,
    execution: &E,
    envelopes: &F,
    marker: &M,
    claimed: &ClaimedIntent,
    now: DateTime<Utc>,
) -> Result<Option<OrchestrateOutcome>, OrchestrateError> {
    let id = claimed.intent_id;
    let Some(s) = state(pool, id).await? else {
        return Ok(None);
    };
    let Some(latest) = load_latest_attempt(pool, id).await? else {
        return Ok(None);
    };
    if s.replacements > 0 && latest.status == "rejected" {
        sqlx::query("UPDATE post_only_repricing SET phase='ready' WHERE intent_id=?")
            .bind(id)
            .execute(pool)
            .await
            .map_err(db)?;
        return Ok(Some(stop_ready(pool, id).await?));
    }
    if s.phase != "ready" {
        return Ok(None);
    }
    if latest.status != "finalized" {
        // Crash after persisting the replacement envelope: resume that exact
        // envelope through the ordinary submit/query-first matrix.
        sqlx::query("UPDATE post_only_repricing SET phase='resting',cancel_attempt_id=NULL,cancel_ack_ms=NULL WHERE intent_id=?")
            .bind(id).execute(pool).await.map_err(db)?;
        return Ok(None);
    }
    if !admission(pool, claimed, marker).await?
        || !lifetime(&s, claimed, now)
        || attempts_in_window(pool, id).await?
            >= crate::copytrading::reconcile::MAX_ATTEMPTS_PER_WINDOW
    {
        return Ok(Some(stop_ready(pool, id).await?));
    }
    let Some((price, qty, book)) =
        quote(pool, envelopes, claimed, &s, &mut QuoteTrace::default()).await?
    else {
        return Ok(Some(stop_ready(pool, id).await?));
    };
    let buy = claimed.side == super::super::execute::Side::Buy;
    if !buy {
        let token = claimed
            .token_id
            .parse()
            .map_err(|_| ExecuteError::InvalidTokenId)?;
        let other = super::super::execute::sum_other_active_reservations(
            pool,
            claimed.account_id,
            &claimed.token_id,
            id,
        )
        .await?;
        match balance.position_for_token_strict(&token).await {
            Ok(available) if available - other >= qty => {}
            Ok(_) => return Ok(Some(stop_ready(pool, id).await?)),
            Err(_) => {
                open_execute_case(pool, claimed, "strict replacement token query failed").await?;
                return Ok(Some(OrchestrateOutcome::NeedsReconcile(
                    "strict replacement token query failed",
                )));
            }
        }
    }
    let decision = SizedDecision {
        intent_id: id,
        token_id: claimed.token_id.clone(),
        side: claimed.side,
        qty,
        limit_price: dec(&s.original_limit)?,
        buy_budget: buy.then_some(dec(&s.original_budget)? - totals(pool, id).await?.1),
        buy_shares_exact: buy,
        maker_only: true,
    };
    // Check available funds before signing; the same requirement is rechecked
    // atomically by prepare_maker_only_envelope's reservation transaction.
    let view = super::super::shared_funding::available_with_conn(
        &mut *pool.acquire().await.map_err(db)?,
        claimed.account_id,
        Some(id),
        Utc::now().timestamp_millis(),
    )
    .await;
    if !matches!(view,Ok(Some(ref v)) if !buy || v.available>=qty*price) {
        return Ok(Some(stop_ready(pool, id).await?));
    }
    let prepared =
        match prepare_maker_only_envelope(envelopes, pool, claimed, &decision, now, Some(book))
            .await
        {
            Ok(p) => p,
            Err(_) => return Ok(Some(stop_ready(pool, id).await?)),
        };
    let number = next_attempt_number(pool, id).await?;
    load_or_prepare_attempt(pool, id, number, &prepared.envelope).await?;
    sqlx::query("UPDATE post_only_repricing SET phase='resting',cancel_attempt_id=NULL,cancel_ack_ms=NULL WHERE intent_id=? AND phase='ready'")
        .bind(id).execute(pool).await.map_err(db)?;
    let attempt = load_latest_attempt(pool, id)
        .await?
        .ok_or_else(|| OrchestrateError::Receipt("missing replacement attempt".into()))?;
    persist_expected_venue_order_id(pool, id, attempt.id, &attempt.envelope).await?;
    Ok(Some(
        submit_prepared(pool, execution, marker, id, attempt, now).await?,
    ))
}


pub(crate) const REPLACEMENT_CONFLICT: &str = "canceled GTD evidence changed before replacement";

/// Check every finalized maker attempt under the same write lock as the new
/// submission marker, including when recovering a prepared replacement.
pub(crate) async fn conflicting_canceled_attempt(
    conn: &mut sqlx::SqliteConnection,
    intent: i64,
) -> Result<Option<i64>, String> {
    // A new member can be disjoint from the REST receipt even when its
    // quantity is smaller than the quantity already accounted.
    sqlx::query_scalar(
        "SELECT h.attempt_id FROM order_attempts a JOIN post_only_cancel_holds h ON h.attempt_id=a.id \
         WHERE a.intent_id=? AND EXISTS(SELECT 1 FROM user_feedback_inbox u \
         WHERE u.attempt_id=h.attempt_id AND u.id>h.feedback_inbox_id) \
         ORDER BY h.attempt_id LIMIT 1",
    )
    .bind(intent)
    .fetch_optional(conn)
    .await
    .map_err(|e| e.to_string())
}
