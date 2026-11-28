use super::*;

/// Poll only an existing accepted GTD: a stale selection cannot enter the
/// claim/prepare/submit walker and place a second order.
pub async fn poll_accepted_gtd_intent<E: CopyExecution>(
    pool: &SqlitePool,
    execution: &E,
    intent_id: i64,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    if token_has_open_reconciliation_lock(pool, intent_id).await? {
        return Ok(OrchestrateOutcome::Blocked(
            "account/token needs reconciliation",
        ));
    }
    match fetch_accepted_gtd_status(pool, execution, intent_id).await? {
        Some(fetched) => apply_gtd_status(pool, fetched, now).await,
        None => Ok(OrchestrateOutcome::NotClaimed),
    }
}

/// One read-only venue observation of a resting GTD order.
///
/// The fetch half deliberately performs **no** write: it does not release a
/// reservation, does not touch a lot, and does not change an attempt. Only
/// [`apply_gtd_status`] may do that, and only after re-checking that the
/// result still belongs to the intent's current attempt. Splitting them is
/// what lets a slow venue lookup run concurrently with hot execution instead
/// of occupying an execution slot, and what stops a late result being applied
/// to a newer attempt.
#[derive(Debug, Clone)]
pub struct GtdStatusFetch {
    pub intent_id: i64,
    pub attempt_id: i64,
    pub order_id: String,
    pub observed_at: DateTime<Utc>,
    /// A failed lookup is data, not an outcome: the retry/escalation rules
    /// belong to the apply step.
    pub observation: Result<VenueOrderState, String>,
}

/// Reads what the venue currently says about a resting GTD. Writes nothing.
pub async fn fetch_accepted_gtd_status<E: CopyExecution>(
    pool: &SqlitePool,
    execution: &E,
    intent_id: i64,
) -> Result<Option<GtdStatusFetch>, OrchestrateError> {
    let status: Option<String> = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_optional(pool)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    if status.as_deref() != Some("in_progress") {
        return Ok(None);
    }
    let Some(attempt) = load_latest_attempt(pool, intent_id).await? else {
        return Ok(None);
    };
    if attempt.status != "accepted" || attempt.envelope.order_type != "GTD" {
        return Ok(None);
    }
    let order_id = attempt.envelope.expected_taker_order_id.clone();
    let observation = execution
        .order_for_receipt(&crate::venue::types::OrderId(order_id.clone()))
        .await;
    Ok(Some(GtdStatusFetch {
        intent_id,
        attempt_id: attempt.id,
        order_id,
        observed_at: Utc::now(),
        observation,
    }))
}

/// Applies a previously fetched observation, re-checking that it still
/// describes the intent's current attempt.
///
/// A result that arrives after the intent moved on -- cancelled, superseded
/// by a newer attempt, or finalized by another apply -- is discarded rather
/// than applied. A *failed* observation for a superseded attempt is not
/// discarded silently: it is left to the existing attempt-scoped
/// reconciliation path, because evidence of a real submission cannot just be
/// dropped.
pub async fn apply_gtd_status(
    pool: &SqlitePool,
    fetched: GtdStatusFetch,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    // Re-checked at apply time as well as fetch time: an account/token can
    // open a reconciliation case while the venue lookup is in flight, and a
    // result that arrived across that window must not be written. The poll
    // waits (EVIDENCE-02): another intent's case isolates the token, it does
    // not latch the account fuse.
    if token_has_open_reconciliation_lock(pool, fetched.intent_id).await? {
        return Ok(OrchestrateOutcome::Resting);
    }
    let Some(attempt) = load_latest_attempt(pool, fetched.intent_id).await? else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };
    if attempt.id != fetched.attempt_id {
        return Ok(OrchestrateOutcome::NotClaimed);
    }
    let status: Option<String> = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(fetched.intent_id)
        .fetch_optional(pool)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    if status.as_deref() != Some("in_progress") {
        return Ok(OrchestrateOutcome::NotClaimed);
    }
    // Record this attempt's poll time so the next selection round does not
    // re-query it before its cooldown has elapsed. The apply half is the
    // authoritative point: a fetch that the orchestrator drops (e.g. on
    // attempt-identity mismatch) does not deserve a cooldown credit.
    record_gtd_poll(pool, attempt.id, now).await?;
    poll_resting_gtd(pool, fetched, attempt, now).await
}

pub(super) async fn record_gtd_poll(
    pool: &SqlitePool,
    attempt: i64,
    now: DateTime<Utc>,
) -> Result<(), OrchestrateError> {
    sqlx::query("UPDATE order_attempts SET last_polled_at = ? WHERE id = ?")
        .bind(now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .bind(attempt)
        .execute(pool)
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    Ok(())
}

#[derive(Clone)]
pub(super) struct AttemptRow {
    pub(super) id: i64,
    pub(super) status: String,
    pub(super) envelope: PreparedOrderEnvelope,
}

/// Matching is provisional. Keep the original obligation until all members
/// settle; a failed member requires independent reconciliation, never a smaller
/// replacement allowance or a replay of a guessed final receipt.
pub(super) async fn defer_unsettled_gtd(
    pool: &SqlitePool,
    intent_id: i64,
    attempt: &AttemptRow,
    state: &VenueOrderState,
    now: DateTime<Utc>,
) -> Result<Option<OrchestrateOutcome>, OrchestrateError> {
    use crate::venue::types::GtdSettlement;
    if state.gtd_settlement.is_confirmed() {
        return Ok(None);
    }
    gtd_settlement_wait(
        pool,
        intent_id,
        attempt,
        now,
        state.gtd_settlement == GtdSettlement::Failed,
    )
    .await
    .map(Some)
}

pub(super) async fn gtd_settlement_wait(
    pool: &SqlitePool,
    intent_id: i64,
    attempt: &AttemptRow,
    now: DateTime<Utc>,
    failed: bool,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let retry_until = attempt
        .envelope
        .expires_at
        .as_deref()
        .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
        .and_then(|expiry| expiry.checked_add_signed(chrono::Duration::minutes(5)));
    if !failed && retry_until.is_some_and(|deadline| now < deadline) {
        return Ok(OrchestrateOutcome::Resting);
    }
    mark_attempt_gtd_lookup_failed(
        pool,
        intent_id,
        attempt.id,
        "GTD matched quantity lacks complete confirmed settlement; preserve obligations",
    )
    .await?;
    Ok(OrchestrateOutcome::NeedsReconcile(
        "GTD settlement unresolved",
    ))
}

pub(super) async fn poll_resting_gtd(
    pool: &SqlitePool,
    fetched: GtdStatusFetch,
    attempt: AttemptRow,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let attempt_id = attempt.id;
    let outcome = poll_resting_gtd_inner(pool, fetched, attempt, now).await?;
    resolve_isolation(pool, attempt_id).await?;
    Ok(outcome)
}

pub(super) async fn poll_resting_gtd_inner(
    pool: &SqlitePool,
    fetched: GtdStatusFetch,
    attempt: AttemptRow,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let GtdStatusFetch {
        intent_id,
        observation,
        ..
    } = fetched;
    // A failed order lookup during the signed GTD lifetime proves neither
    // a fill nor a zero fill. Keep the accepted attempt and its reservation;
    // subsequent ticks may retry the read, but must never resubmit the order.
    // Only after expiry plus settlement margin may a persistent lookup error
    // escalate to operator reconciliation.
    let ws = if observation.is_err() {
        crate::copytrading::feedback::confirmed_members::gtd_ws_terminal(
            pool,
            attempt.id,
            &["accepted"],
        )
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?
    } else {
        None
    };
    let state = match (observation, ws) {
        (Ok(state), _) => state,
        // The order lookup is unavailable (e.g. 404 after a venue cancel), but
        // the authenticated user channel already holds the exact terminal.
        (Err(_), Some(state)) => state,
        (Err(detail), None) => {
            let expiry = attempt
                .envelope
                .expires_at
                .as_deref()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&Utc));
            if let Some(deadline) =
                expiry.and_then(|end| end.checked_add_signed(chrono::Duration::minutes(5)))
            {
                if now < deadline {
                    return Ok(OrchestrateOutcome::GtdLookupRetry {
                        detail,
                        remaining: deadline - now,
                    });
                }
            }
            // EVIDENCE-02: no venue terminal after expiry plus margin isolates
            // this token only; a missing/malformed expiry keeps the strict
            // escalation below because no safe bound exists.
            if expiry.is_some() {
                eprintln!("intent {intent_id}: GTD lookup failed after expiry margin: {detail}");
                isolate_token(pool, intent_id, attempt.id, GTD_ISOLATION_DETAIL).await?;
                return Ok(OrchestrateOutcome::Resting);
            }
            let failure_detail = format!(
                "GTD live-order lookup failed after expiry margin or without a valid expires_at: {detail}"
            );
            let transitioned =
                mark_attempt_gtd_lookup_failed(pool, intent_id, attempt.id, &failure_detail)
                    .await
                    .map_err(OrchestrateError::Reconcile)?;
            if !transitioned {
                return Ok(OrchestrateOutcome::NeedsReconcile(
                    "GTD lookup failed; attempt already transitioned",
                ));
            }
            // The helper atomically marks the attempt uncertain and opens
            // a strict_query_failure case. The runner may still latch its
            // fuse, but startup cannot silently retry or resubmit this order.
            // Do not resume until a GTD-maker-aware reconciliation is done.
            return Ok(OrchestrateOutcome::Uncertain);
        }
    };
    // A terminal response is evidence only for the exact signed order.
    // In particular, another order's cancellation must never release this
    // reservation or authorize a replacement.
    if state.order_id.0 != attempt.envelope.expected_taker_order_id {
        mark_attempt_gtd_lookup_failed(
            pool,
            intent_id,
            attempt.id,
            "GTD status order identity does not match the signed envelope",
        )
        .await?;
        return Ok(OrchestrateOutcome::NeedsReconcile(
            "GTD status order identity mismatch",
        ));
    }
    if state.size_matched >= Decimal::ZERO {
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
        crate::copytrading::feedback::record_with_conn(
            &mut tx,
            intent_id,
            attempt.id,
            "order_query",
            crate::copytrading::feedback::Feedback {
                execution: if state.size_matched > Decimal::ZERO {
                    crate::copytrading::feedback::ExecutionState::Matched
                } else {
                    crate::copytrading::feedback::ExecutionState::Accepted
                },
                matched_qty: Some(state.size_matched),
                confirmed_qty: None,
                principal: None,
            },
        )
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?;
        tx.commit()
            .await
            .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    }
    if !is_terminal_gtd_status(&state.status) {
        let changed = sqlx::query(
            "UPDATE order_attempts SET venue_status = ?, filled_qty = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ? AND intent_id = ? \
             AND (venue_status IS NOT ? OR filled_qty IS NOT ?)",
        )
        .bind(&state.status)
        .bind(state.size_matched.to_string())
        .bind(attempt.id)
        .bind(intent_id)
        .bind(&state.status)
        .bind(state.size_matched.to_string())
        .execute(pool)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?
        .rows_affected();
        if changed > 0 {
            // Venue statuses outside the terminal set keep the order resting;
            // record each change so an unrecognized status is diagnosable.
            eprintln!(
                "intent {intent_id}: GTD attempt {} non-terminal venue status={} size_matched={}",
                attempt.id, state.status, state.size_matched
            );
        }
        return Ok(OrchestrateOutcome::Resting);
    }
    if let Some(outcome) = defer_unsettled_gtd(pool, intent_id, &attempt, &state, now).await? {
        return Ok(outcome);
    }
    if state.size_matched > Decimal::ZERO {
        let requested: Decimal = attempt
            .envelope
            .size
            .parse()
            .map_err(|_| OrchestrateError::Receipt("invalid GTD envelope size".to_owned()))?;
        let receipt = OrderReceipt::new(requested, requested, state.size_matched, Decimal::ZERO)
            .map_err(|error| OrchestrateError::Receipt(error.to_string()))?;
        match finalize_gtd_receipt(pool, intent_id, attempt.id, &receipt, &state.gtd_settlement)
            .await
        {
            Err(ExecuteError::SettlementPending) => {
                return gtd_settlement_wait(pool, intent_id, &attempt, now, false).await
            }
            result => result?,
        }
        return Ok(OrchestrateOutcome::Filled {
            filled_qty: state.size_matched,
        });
    }
    if state.size_matched < Decimal::ZERO
        || !matches!(
            state.status.trim().to_ascii_lowercase().as_str(),
            "cancelled" | "canceled" | "expired"
        )
    {
        let mut tx = pool.begin().await.map_err(|error| {
            OrchestrateError::Execute(ExecuteError::Database(error.to_string()))
        })?;
        sqlx::query("UPDATE order_attempts SET status = 'uncertain', failure_detail = 'GTD terminal status contradicts zero matched', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ? AND status = 'accepted'")
            .bind(attempt.id).execute(&mut *tx).await
            .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id)
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                OrchestrateError::Execute(ExecuteError::Database(error.to_string()))
            })?;
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) SELECT account_id, token_id, id, ?, 'unknown_submission', 'GTD terminal status contradicts zero matched' FROM copy_intents WHERE id = ? AND NOT EXISTS (SELECT 1 FROM reconciliation_cases WHERE order_attempt_id = ? AND case_type = 'unknown_submission' AND resolved_at IS NULL)")
            .bind(attempt.id).bind(intent_id).bind(attempt.id).execute(&mut *tx).await
            .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
        tx.commit().await.map_err(|error| {
            OrchestrateError::Execute(ExecuteError::Database(error.to_string()))
        })?;
        return Ok(OrchestrateOutcome::Uncertain);
    }
    // A terminal zero-fill GTD has reached its venue expiry/cancellation.
    // No submission ambiguity remains, so release its reservation atomically
    // with the terminal local state rather than treating it as a failed FAK.
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    if !crate::copytrading::feedback::verify_gtd_members(
        &mut tx,
        attempt.id,
        Decimal::ZERO,
        &state.gtd_settlement,
    )
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?
    {
        tx.rollback()
            .await
            .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
        return gtd_settlement_wait(pool, intent_id, &attempt, now, false).await;
    }
    crate::copytrading::feedback::record_with_conn(
        &mut tx,
        intent_id,
        attempt.id,
        "order_query",
        crate::copytrading::feedback::Feedback {
            execution: crate::copytrading::feedback::ExecutionState::Closed,
            matched_qty: Some(Decimal::ZERO),
            confirmed_qty: Some(Decimal::ZERO),
            principal: Some(Decimal::ZERO),
        },
    )
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?;
    sqlx::query(
        "UPDATE order_attempts SET status = 'finalized', venue_status = ?, filled_qty = '0', \
         failure_detail = 'GTD expired or cancelled without a fill', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ? AND intent_id = ?",
    )
    .bind(&state.status)
    .bind(attempt.id)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    sqlx::query(
        "UPDATE copy_intents SET status = 'cancelled', reserved_qty = '0', \
         rejection_reason = 'post-only GTD expired or cancelled without a fill', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ? AND status = 'in_progress'",
    )
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    crate::copytrading::persistent::release_pre_boundary_failure_with_conn(
        &mut tx,
        attempt.id,
        "GTD ended with zero fill",
    )
    .await?;
    crate::copytrading::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?;
    tx.commit()
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    Ok(OrchestrateOutcome::Expired)
}

pub(super) fn is_terminal_gtd_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "matched" | "filled" | "confirmed" | "mined" | "cancelled" | "canceled" | "expired"
    )
}
