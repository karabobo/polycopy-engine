use super::*;
use crate::copytrading::attempt_eligibility;

pub(super) enum RetryPreparation {
    Prepared,
    Expired,
    Rejected,
    /// Admission closed before anything was persisted. Nothing is rejected;
    /// the prepared attempt stays for a later round.
    NotAdmitted,
    /// Preparation stopped on a non-error outcome (token/account
    /// reconciliation) that the runner must classify by fault domain.
    Outcome(OrchestrateOutcome),
}

/// Only an explicitly rejected post-only crossing can request an early round.
/// The next round still reclaims the intent and runs every normal execution gate.
pub async fn immediate_crossing_retry(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<bool, OrchestrateError> {
    let Some(attempt) = load_latest_attempt(pool, intent_id).await? else {
        return Ok(false);
    };
    if attempt.envelope.order_type != "GTD" || attempt.status != "rejected" {
        return Ok(false);
    }
    if permitted_recovery_action(
        &attempt.status,
        true,
        attempts_in_window(pool, intent_id).await?,
    ) != RecoveryAction::MayPrepareNewAttempt
    {
        return Ok(false);
    }
    let eligible: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM order_attempts a JOIN copy_intents i ON i.id = a.intent_id WHERE a.id = ? AND i.status = 'in_progress' AND a.failure_detail LIKE '%post-only%' AND a.failure_detail LIKE '%order crosses book%' AND (i.decision_deadline_at IS NULL OR i.decision_deadline_at > ?))"
    ).bind(attempt.id).bind(Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .fetch_one(pool).await.map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    Ok(eligible != 0)
}

pub(super) async fn is_explicit_no_fak_rejection(
    pool: &SqlitePool,
    attempt_id: i64,
) -> Result<bool, OrchestrateError> {
    let matched: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM order_attempts \
         WHERE id = ? AND status = 'rejected' \
           AND failure_detail LIKE '%no orders found to match with FAK order%')",
    )
    .bind(attempt_id)
    .fetch_one(pool)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    Ok(matched != 0)
}

pub(super) async fn no_fak_rejection_count(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<i64, OrchestrateError> {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM order_attempts WHERE intent_id = ? AND status = 'rejected' \
         AND failure_detail LIKE '%no orders found to match with FAK order%'",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn maybe_retry_no_fak_once<B, E, F, M>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    marker: &M,
    claimed: &ClaimedIntent,
    failed_attempt: &AttemptRow,
    outcome: OrchestrateOutcome,
    now: DateTime<Utc>,
    book: Option<Result<BookObservation, String>>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    M: SubmitAttemptMarker,
{
    if outcome != OrchestrateOutcome::Rejected
        || !is_explicit_no_fak_rejection(pool, failed_attempt.id).await?
    {
        return Ok(outcome);
    }

    let no_match_count = no_fak_rejection_count(pool, claimed.intent_id).await?;
    // A definitive zero-fill on the initial FAK is the only trigger for the
    // maker fallback. A live book can lower the GTD price, never authorize
    // another taker order or raise the price above the original FAK limit.
    if no_match_count == 1 {
        return submit_post_only_gtd_after_initial_no_fak(
            pool,
            balance_reader,
            execution,
            envelopes,
            marker,
            claimed,
            now,
            book,
        )
        .await;
    }
    if no_match_count != 1 {
        reject_pre_submit_intent(
            pool,
            claimed.intent_id,
            "unexpected repeated no-FAK rejection after maker fallback selection",
        )
        .await?;
        return Ok(OrchestrateOutcome::Rejected);
    }
    Ok(OrchestrateOutcome::Rejected)
}

/// Fallback and crossing retries share one GTD preparation path. The book
/// can only lower the original FAK ceiling; the fixed-share target is retained.
#[allow(clippy::too_many_arguments)]
pub(super) async fn submit_post_only_gtd_after_initial_no_fak<B, E, F, M>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    marker: &M,
    claimed: &ClaimedIntent,
    now: DateTime<Utc>,
    book: Option<Result<BookObservation, String>>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    M: SubmitAttemptMarker,
{
    if let Some(outcome) =
        prepare_fallback_gtd(pool, balance_reader, envelopes, claimed, now, book).await?
    {
        return Ok(outcome);
    }
    let attempt = load_latest_attempt(pool, claimed.intent_id)
        .await?
        .ok_or_else(|| OrchestrateError::Prepare("missing prepared fallback GTD".into()))?;
    persist_expected_venue_order_id(pool, claimed.intent_id, attempt.id, &attempt.envelope).await?;
    submit_prepared(
        pool,
        execution,
        marker,
        claimed.intent_id,
        claimed.account_id,
        attempt,
        now,
    )
    .await
}

/// Rejection reason when a `fak_only_v1` BUY FAK finds no match.
pub(crate) const FAK_ONLY_NO_MATCH: &str = "FAK found no match; fak_only_v1 does not rest a GTD";

/// Rejection reason when a FAK-to-GTD fallback has no fresh best ask.
pub(crate) const FALLBACK_NEEDS_FRESH_ASK: &str = "post-only GTD fallback needs a fresh best ask";

pub(super) async fn prepare_fallback_gtd<B: StrictAccountBalanceReader, F: EnvelopeFactory>(
    pool: &SqlitePool,
    balance_reader: &B,
    envelopes: &F,
    claimed: &ClaimedIntent,
    now: DateTime<Utc>,
    book: Option<Result<BookObservation, String>>,
) -> Result<Option<OrchestrateOutcome>, OrchestrateError> {
    let _prepare_span =
        crate::copytrading::timing::span(crate::copytrading::timing::Stage::FallbackPrepare);
    let Some(retry_claimed) = claim_or_resume_intent(pool, claimed.intent_id).await? else {
        return Ok(Some(OrchestrateOutcome::NotClaimed));
    };
    if !attempt_eligibility::deadline_open(
        &mut *pool
            .acquire()
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?,
        claimed.intent_id,
        Utc::now(),
    )
    .await
    .map_err(ExecuteError::Database)?
    {
        cancel_expired_intent(pool, claimed.intent_id).await?;
        return Ok(Some(OrchestrateOutcome::Expired));
    }
    if retry_claimed.side == crate::copytrading::execute::Side::Sell {
        return prepare_sell_fallback(pool, balance_reader, envelopes, &retry_claimed, now).await;
    }
    // fak_only_v1: the BUY no-match is final. Its zero-fill FAK is already a
    // definitive rejection, so nothing crossed the venue boundary and the
    // reservation is released with the intent.
    if crate::copytrading::execute::load_policy_snapshot(pool, claimed.intent_id)
        .await?
        .execution_strategy
        .as_deref()
        == Some(crate::copytrading::strategy::ExecutionStrategy::FakOnlyV1.as_str())
    {
        reject_pre_submit_intent(pool, claimed.intent_id, FAK_ONLY_NO_MATCH).await?;
        return Ok(Some(OrchestrateOutcome::Rejected));
    }
    let outcome = async {
    let Some((target_qty, _, _)) = retry_claimed.existing_decision else {
        open_execute_case(pool, claimed, "post-only GTD retry is missing its persisted fixed-share decision").await?;
        return Ok(OrchestrateOutcome::NeedsReconcile(
            "post-only GTD retry is missing its persisted fixed-share decision",
        ));
    };
    // Recovery may have a repriced mutable quantity. Only the immutable first
    // FAK is an upper bound for all subsequent maker attempts.
    let original_qty: Option<String> = if retry_claimed.side == crate::copytrading::execute::Side::Buy {
        sqlx::query_scalar(
            "SELECT json_extract(envelope_json, '$.size') FROM order_attempts WHERE intent_id=? AND json_extract(envelope_json, '$.order_type')='FAK' ORDER BY attempt_number LIMIT 1",
        ).bind(claimed.intent_id).fetch_optional(pool).await
            .map_err(|error| ExecuteError::Database(error.to_string()))?
    } else { None };
    let original_qty = original_qty.map(|qty| qty.parse::<Decimal>()
        .map_err(|_| ExecuteError::InvalidDecimal("original FAK size"))).transpose()?;
    let eligibility = if retry_claimed.side == crate::copytrading::execute::Side::Buy {
        gtd_eligibility::cached_eligibility(envelopes, &retry_claimed.condition_id, original_qty)
    } else {
        gtd_eligibility::GtdEligibility::Unknown
    };
    if let Some(reason) = eligibility.reason() {
        reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
        return Ok(OrchestrateOutcome::Rejected);
    }
    let target_qty = original_qty.unwrap_or(target_qty);
    let market_span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::FallbackMarket);
    let market_result = market_spec_for_intent(pool, envelopes, &retry_claimed, &retry_claimed.condition_id).await;
    drop(market_span);
    let market = match market_result {
        Ok(market) => market,
        Err(detail) => {
            reject_pre_submit_intent(
                pool,
                claimed.intent_id,
                &format!("post-only GTD market-end lookup failed: {detail}"),
            )
            .await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
    };
    if market.expires_at <= now {
        cancel_expired_intent(pool, claimed.intent_id).await?;
        return Ok(OrchestrateOutcome::Expired);
    }
    if target_qty < market.minimum_order_size {
        reject_pre_submit_intent(
            pool,
            claimed.intent_id,
            &format!("post-only GTD size {target_qty} is below market minimum {} shares", market.minimum_order_size),
        ).await?;
        return Ok(OrchestrateOutcome::Rejected);
    }
    // The first prepared FAK preserves the original limit even after a
    // crossing rejection reprices the mutable intent. Do not floor the leader
    // price again: that would discard the already-authorized tolerance.
    let original_limit: Option<String> = sqlx::query_scalar(
        "SELECT json_extract(envelope_json, '$.price') FROM order_attempts WHERE intent_id=? AND json_extract(envelope_json, '$.order_type')='FAK' ORDER BY attempt_number LIMIT 1",
    ).bind(claimed.intent_id).fetch_optional(pool).await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let Some(original_limit) = original_limit else {
        open_execute_case(pool, claimed, "maker fallback lacks the original FAK limit").await?;
        return Ok(OrchestrateOutcome::NeedsReconcile("maker fallback lacks the original FAK limit"));
    };
    let original_limit = original_limit.parse::<Decimal>()
        .map_err(|_| ExecuteError::InvalidDecimal("original FAK price"))?;
    let price_cap = floor_to_valid_maker_price(original_limit, market.tick_size, target_qty)?;
    // EXEC-26 (owner, 2026-11-25): the fallback is priced from a fresh best
    // ask, never from the original FAK limit alone. A prefetched book older
    // than the post-only freshness bound is read again; no fresh ask means
    // no GTD rather than resting at a stale price.
    let fresh = |book: &BookObservation| {
        let age = Utc::now() - book.fetched_at;
        age >= chrono::Duration::zero() && age <= chrono::Duration::seconds(2)
    };
    let book = match book {
        Some(Ok(book)) if fresh(&book) => Ok(book),
        _ => {
            let _span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::FallbackBookWait);
            envelopes.fetch_best_ask_for_maker_only(&claimed.token_id, claimed.leader_price).await
        },
    };
    let Some(ask) = book.ok().filter(|book| fresh(book)).and_then(|book| book.best_ask) else {
        reject_pre_submit_intent(pool, claimed.intent_id, FALLBACK_NEEDS_FRESH_ASK).await?;
        return Ok(OrchestrateOutcome::Rejected);
    };
    let maker_price = price_cap.min(ask - market.tick_size);
    let maker_price = (maker_price / market.tick_size).floor() * market.tick_size;
    if maker_price <= Decimal::ZERO {
        reject_pre_submit_intent(pool, claimed.intent_id, "no positive tick-aligned maker price below the best ask").await?;
        return Ok(OrchestrateOutcome::Rejected);
    }
    let reprice_span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::FallbackReprice);
    let repriced = reprice_fixed_share_buy_after_no_fak(
        pool,
        balance_reader,
        &retry_claimed,
        maker_price,
    )
    .await;
    drop(reprice_span);
    let decision = match repriced? {
        SizingOutcome::Decision(decision) => decision,
        SizingOutcome::NeedsReconcile(reason) => {
            open_execute_case(pool, claimed, reason).await?;
            return Ok(sizing_failure_outcome(reason));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(OrchestrateOutcome::Expired);
        }
        // FUND-10: a cold or stale venue cash cache refuses this order
        // for now. It is recoverable, it is not a fault, and the intent
        // stays runnable. The background worker refreshes the cache; the
        // executor never falls back to a synchronous venue read.
        SizingOutcome::CashCacheNotReady(reason) => {
            crate::copytrading::venue_cash_cache::request_refresh(claimed.account_id);
            let intent_id = claimed.intent_id;
            eprintln!(
                "intent {intent_id}: venue cash cache is not ready ({reason}); no order was \
                 prepared and no venue request was made"
            );
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        SizingOutcome::Rejected(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, reason).await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
        SizingOutcome::RejectedDetail(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
    };
    // Affordability rounding can reduce ratio shares below the venue minimum.
    if decision.qty < market.minimum_order_size {
        reject_pre_submit_intent(pool, claimed.intent_id,
            &format!("post-only GTD size {} is below market minimum {} shares", decision.qty, market.minimum_order_size)).await?;
        return Ok(OrchestrateOutcome::Rejected);
    }
    // FAK fallback has the same pre-sign durable decision contract as the
    // explicit post-only strategy. Do not hold this transaction across signing.
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    if !attempt_eligibility::deadline_open(&mut tx, claimed.intent_id, Utc::now())
        .await
        .map_err(ExecuteError::Database)?
    {
        cancel_expired_intent_with_conn(&mut tx, claimed.intent_id).await?;
        tx.commit()
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?;
        return Ok(OrchestrateOutcome::Expired);
    }
    let changed=sqlx::query("UPDATE copy_intents SET execution_tif='GTD',gtd_expires_at=?,execution_notional_usdc=?,tick_size=? WHERE id=? AND status='in_progress'")
        .bind(market.expires_at.to_rfc3339()).bind((decision.qty*decision.limit_price).to_string()).bind(market.tick_size.to_string()).bind(claimed.intent_id).execute(&mut *tx).await.map_err(|e|ExecuteError::Database(e.to_string()))?;
    if changed.rows_affected()!=1 {return Ok(OrchestrateOutcome::Expired);}
    tx.commit().await.map_err(|e|ExecuteError::Database(e.to_string()))?;
    let build_span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::FallbackBuild);
    // Validate against the tick persisted above, not a stale client cache.
    let mut decision = decision.clone();
    decision.tick_size = Some(market.tick_size);
    let prepared = envelopes.prepare_post_only_gtd_buy(&decision, market.expires_at).await;
    drop(build_span);
    let envelope = match prepared {
        Ok(envelope) => envelope,
        Err(detail) => {
            reject_pre_submit_intent(
                pool,
                claimed.intent_id,
                &format!("post-only GTD envelope preparation failed: {detail}"),
            )
            .await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
    };
    let attempt_number = next_attempt_number(pool, claimed.intent_id).await?;
    load_or_prepare_attempt(pool, claimed.intent_id, attempt_number, &envelope).await?;
    Ok::<_, OrchestrateError>(OrchestrateOutcome::Resting)
    }.await?;
    Ok(if outcome == OrchestrateOutcome::Resting {
        None
    } else {
        Some(outcome)
    })
}

/// Continue the original SELL quantity, bounded by its leader lot and the
/// strict account balance. No other leader's inventory enters this order.
pub(super) async fn prepare_sell_fallback<B: StrictAccountBalanceReader, F: EnvelopeFactory>(
    pool: &SqlitePool,
    balances: &B,
    envelopes: &F,
    claimed: &ClaimedIntent,
    now: DateTime<Utc>,
) -> Result<Option<OrchestrateOutcome>, OrchestrateError> {
    let Some((qty, limit, _)) = claimed.existing_decision else {
        return Err(OrchestrateError::Prepare(
            "SELL fallback lacks persisted decision".into(),
        ));
    };
    let token = claimed
        .token_id
        .parse::<crate::venue::intl_clob::OutcomeTokenId>()
        .map_err(|e| OrchestrateError::Prepare(e.to_string()))?;
    let available = balances
        .position_for_token_strict(&token)
        .await
        .map_err(|e| {
            OrchestrateError::Prepare(format!("strict SELL fallback balance unavailable: {e}"))
        })?;
    let lot: Option<String> = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id=? AND leader_id=? AND token_id=?",
    )
    .bind(claimed.account_id)
    .bind(claimed.leader_id)
    .bind(&claimed.token_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| ExecuteError::Database(e.to_string()))?;
    let lot = lot
        .as_deref()
        .unwrap_or("0")
        .parse::<Decimal>()
        .map_err(|_| ExecuteError::InvalidDecimal("SELL fallback lot"))?;
    let qty = crate::copytrading::execute::round_order_qty_down(qty.min(available).min(lot));
    if qty <= Decimal::ZERO {
        reject_pre_submit_intent(
            pool,
            claimed.intent_id,
            "no available leader position for SELL fallback",
        )
        .await?;
        return Ok(Some(OrchestrateOutcome::Rejected));
    }
    let decision = SizedDecision {
        intent_id: claimed.intent_id,
        token_id: claimed.token_id.clone(),
        side: claimed.side,
        qty,
        limit_price: limit,
        buy_budget: None,
        buy_shares_exact: false,
        maker_only: true,
        tick_size: None,
    };
    let maker =
        match prepare_maker_only_envelope(envelopes, pool, claimed, &decision, now, None).await {
            Ok(maker) => maker,
            Err(MakerOnlyError::Expired) => {
                cancel_expired_intent(pool, claimed.intent_id).await?;
                return Ok(Some(OrchestrateOutcome::Expired));
            }
            Err(error) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("SELL GTD fallback unavailable: {error:?}"),
                )
                .await?;
                return Ok(Some(OrchestrateOutcome::Rejected));
            }
        };
    let number = next_attempt_number(pool, claimed.intent_id).await?;
    load_or_prepare_attempt(pool, claimed.intent_id, number, &maker.envelope).await?;
    Ok(None)
}

pub(super) fn floor_to_valid_maker_price(
    price_cap: Decimal,
    tick_size: Decimal,
    _qty: Decimal,
) -> Result<Decimal, OrchestrateError> {
    if price_cap <= Decimal::ZERO || price_cap >= Decimal::ONE || tick_size <= Decimal::ZERO {
        return Err(OrchestrateError::Prepare(
            "invalid FAK price limit or market tick for GTD maker order".to_owned(),
        ));
    }
    // Floor only on the market tick. The CLOB accepts a maker USDC amount
    // with `tick_decimal_places + 2` decimals (e.g. 4 decimals for a 0.01
    // tick), so a cent-aligned share count times the tick-aligned price is
    // always representable. The previous implementation walked the price
    // down tick-by-tick until `qty * price` had at most 2 decimal places,
    // which over-tightened the maker price on non-integer share counts
    // (e.g. 7.65 * 0.55 = 4.2075) and produced orders that rested far below
    // the leader's own fill price, taking up reservation budget without
    // realistic fill probability.
    let price = (price_cap / tick_size).floor() * tick_size;
    if price <= Decimal::ZERO || price >= Decimal::ONE {
        return Err(OrchestrateError::Prepare(
            "no positive tick-aligned maker price at or below the original FAK limit".to_owned(),
        ));
    }
    Ok(price.normalize())
}
