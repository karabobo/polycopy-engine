use super::*;

/// Runs one read-only strict venue query with the bounded retry budget.
/// The closure is re-evaluated for every attempt so a retry starts a fresh
/// request; nothing here writes or resubmits.
macro_rules! strict_read {
    ($query:expr) => {{
        let mut attempts = 0usize;
        loop {
            match $query.await {
                Ok(value) => break Ok(value),
                Err(error) => match crate::copytrading::query_retry::retry_delay(attempts) {
                    Some(delay) => {
                        attempts += 1;
                        tokio::time::sleep(delay).await;
                    }
                    None => break Err(error),
                },
            }
        }
    }};
}

pub(super) async fn query_first<E, H>(
    pool: &SqlitePool,
    execution: &E,
    trade_history: &H,
    intent_id: i64,
    attempt: AttemptRow,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    E: CopyExecution,
    H: StrictTradeHistoryReader,
{
    match recover_lost_submission_response(pool, trade_history, intent_id, attempt.id, now).await? {
        LostSubmissionRecoveryOutcome::NeedsReconcile => {
            Ok(OrchestrateOutcome::NeedsReconcile("lost submission"))
        }
        LostSubmissionRecoveryOutcome::Recovered {
            order_id,
            matched_qty,
        } => {
            if attempt.envelope.order_type == "FAK" && attempt.envelope.side == "SELL" {
                // The adapter's GTD settlement marker does not describe a FAK.
                // Use the exact signed envelope's confirmed trade receipt.
                match strict_read!(execution.query_delayed_fak(&attempt.envelope)) {
                    Ok(Some(receipt))
                        if receipt.filled_qty() >= matched_qty
                            && receipt.remaining_qty() == Decimal::ZERO =>
                    {
                        match finalize_receipt(pool, intent_id, attempt.id, &receipt).await {
                            Ok(()) => {
                                return Ok(OrchestrateOutcome::Filled {
                                    filled_qty: receipt.filled_qty(),
                                })
                            }
                            Err(ExecuteError::SettlementPending) => {}
                            Err(error) => return Err(error.into()),
                        }
                    }
                    Ok(_) => {}
                    Err(detail) => {
                        open_reconciliation_case(
                            pool,
                            intent_id,
                            Some(attempt.id),
                            "strict_query_failure",
                            &detail,
                        )
                        .await?;
                        return Ok(OrchestrateOutcome::NeedsReconcile(
                            "strict FAK receipt lookup failed",
                        ));
                    }
                }
                open_reconciliation_case(
                    pool,
                    intent_id,
                    Some(attempt.id),
                    "unknown_submission",
                    "recovered FAK SELL lacks a consistent confirmed receipt",
                )
                .await?;
                return Ok(OrchestrateOutcome::NeedsReconcile(
                    "FAK settlement unresolved",
                ));
            }
            let state = match strict_read!(execution.order_for_receipt(&order_id)) {
                Ok(state) => state,
                Err(detail) => {
                    let detail_string = detail.to_string();
                    open_reconciliation_case(
                        pool,
                        intent_id,
                        Some(attempt.id),
                        "strict_query_failure",
                        &detail_string,
                    )
                    .await?;
                    return Ok(OrchestrateOutcome::NeedsReconcile(
                        "strict order lookup failed",
                    ));
                }
            };
            let receipt = match receipt_from_terminal_order_state(&attempt.envelope, &state) {
                Ok(receipt) => receipt,
                Err(detail) => {
                    open_reconciliation_case(
                        pool,
                        intent_id,
                        Some(attempt.id),
                        "unknown_submission",
                        &detail,
                    )
                    .await?;
                    return Ok(OrchestrateOutcome::NeedsReconcile(
                        "strict order state not terminal",
                    ));
                }
            };
            let result = if attempt.envelope.order_type == "GTD" {
                finalize_gtd_receipt(pool, intent_id, attempt.id, &receipt, &state.gtd_settlement)
                    .await
            } else {
                finalize_receipt(pool, intent_id, attempt.id, &receipt).await
            };
            match result {
                Err(ExecuteError::SettlementPending) => {
                    open_reconciliation_case(
                        pool,
                        intent_id,
                        Some(attempt.id),
                        "unknown_submission",
                        "recovered order receipt conflicts with durable execution evidence",
                    )
                    .await?;
                    return Ok(OrchestrateOutcome::NeedsReconcile(
                        "recovered settlement unresolved",
                    ));
                }
                result => result?,
            }
            Ok(OrchestrateOutcome::Filled {
                filled_qty: receipt.filled_qty(),
            })
        }
    }
}

pub(super) async fn reconcile_or_finalize<E>(
    pool: &SqlitePool,
    execution: &E,
    intent_id: i64,
    attempt: AttemptRow,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    E: CopyExecution,
{
    let receipt = match strict_read!(execution.query_prepared_envelope(&attempt.envelope)) {
        Ok(receipt) => receipt,
        Err(detail) => {
            // P3-4: this query occurs after the submission boundary. A
            // failure means venue state is unknown, never a local
            // pre-submit error. Record a visible case and fail closed;
            // recovery may query again later but must never resubmit.
            open_reconciliation_case(
                pool,
                intent_id,
                Some(attempt.id),
                "strict_query_failure",
                &detail,
            )
            .await?;
            return Ok(OrchestrateOutcome::NeedsReconcile(
                "prepared envelope lookup failed",
            ));
        }
    };
    if let Some(receipt) = receipt {
        match finalize_receipt(pool, intent_id, attempt.id, &receipt).await {
            Err(ExecuteError::SettlementPending) => return Ok(OrchestrateOutcome::Resting),
            result => result?,
        }
        return Ok(OrchestrateOutcome::Filled {
            filled_qty: receipt.filled_qty(),
        });
    }
    open_reconciliation_case(
        pool,
        intent_id,
        Some(attempt.id),
        "unknown_submission",
        "accepted attempt has no recoverable receipt",
    )
    .await?;
    Ok(OrchestrateOutcome::NeedsReconcile(
        "accepted without receipt",
    ))
}

pub(super) fn receipt_from_terminal_order_state(
    envelope: &PreparedOrderEnvelope,
    state: &crate::venue::types::VenueOrderState,
) -> Result<OrderReceipt, String> {
    if !is_terminal_filled_order_status(&state.status) {
        return Err(format!(
            "strict order lookup returned non-terminal status {} for {}",
            state.status, state.order_id.0
        ));
    }
    if state.order_id.0 != envelope.expected_taker_order_id || !state.gtd_settlement.is_confirmed()
    {
        return Err("order recovery lacks exact-order confirmed settlement".into());
    }
    if state.size_matched <= Decimal::ZERO {
        return Err(format!(
            "strict order lookup returned terminal status {} but zero matched size for {}",
            state.status, state.order_id.0
        ));
    }
    if envelope.order_type == "GTD" {
        let requested = envelope
            .size
            .parse::<Decimal>()
            .map_err(|_| "invalid GTD size")?;
        // An order's matched shares are not its USDC principal. Leave the
        // entire funding obligation for independent cash reconciliation.
        return OrderReceipt::from_expired_gtd_shares(requested, state.size_matched)
            .map_err(|error| error.to_string());
    }
    // FAK order status proves shares, not actual USDC spent. Require
    // authenticated fills for FAK BUY; preserve the existing GTD recovery.
    if envelope.order_type == "FAK" && envelope.side == "BUY" {
        return Err("strict BUY order lookup lacks actual USDC principal".to_owned());
    }
    envelope.matched_receipt(state.size_matched, state.size_matched)
}

pub(super) fn is_terminal_filled_order_status(status: &str) -> bool {
    let normalized = status.trim().to_ascii_lowercase();
    matches!(
        normalized.as_str(),
        "matched" | "filled" | "confirmed" | "mined"
    )
}

/// EVIDENCE-02: an order without venue terminal evidence isolates only its
/// account/token. The case blocks new work on the token (see
/// `list_runnable_intents`) and stays visible; the intent keeps its accepted
/// attempt, reservation and own polling, and no account fuse is latched. The
/// case is marked `auto_recoverable`, so it does not block startup/resume
/// while that polling can still resolve it.
pub(in crate::copytrading) async fn isolate_token(
    pool: &SqlitePool,
    intent: i64,
    attempt: i64,
    detail: &str,
) -> Result<(), OrchestrateError> {
    debug_assert!(detail.ends_with(ISOLATION_SUFFIX));
    crate::copytrading::reconcile::open_auto_recoverable_attempt_case(
        pool,
        intent,
        attempt,
        delayed_fak::ISOLATION_CASE,
        detail,
    )
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))
}

pub(super) const ISOLATION_SUFFIX: &str = "; token isolated";

/// GTD isolation case detail. Startup/resume exemption comes from the
/// `auto_recoverable` flag set by `isolate_token`, not from this text.
pub(crate) const GTD_ISOLATION_DETAIL: &str =
    "accepted GTD has no venue terminal evidence after expiry margin; token isolated";

/// Closes this attempt's isolation case once venue terminal evidence has been
/// applied (the attempt is no longer accepted).
pub(in crate::copytrading) async fn resolve_isolation(
    pool: &SqlitePool,
    attempt: i64,
) -> Result<(), OrchestrateError> {
    sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at=strftime('%Y-%m-%dT%H:%M:%fZ','now'), \
         resolution='venue terminal evidence applied' \
         WHERE order_attempt_id=? AND case_type=? AND detail LIKE ? AND resolved_at IS NULL \
         AND NOT EXISTS(SELECT 1 FROM order_attempts WHERE id=? AND status='accepted')",
    )
    .bind(attempt)
    .bind(delayed_fak::ISOLATION_CASE)
    .bind(format!("%{ISOLATION_SUFFIX}"))
    .bind(attempt)
    .execute(pool)
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    Ok(())
}

pub(super) async fn token_has_open_reconciliation_lock(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<bool, OrchestrateError> {
    let locked: i64 = sqlx::query_scalar(
        "SELECT EXISTS( \
             SELECT 1 FROM copy_intents ci \
             WHERE ci.id = ? \
               AND ( \
                   EXISTS ( \
                       SELECT 1 FROM copy_intents blocked \
                       WHERE blocked.account_id = ci.account_id \
                         AND blocked.token_id = ci.token_id \
                         AND blocked.status = 'needs_reconcile' \
                         AND blocked.id <> ci.id \
                   ) \
                   OR EXISTS ( \
                       SELECT 1 FROM reconciliation_cases rc \
                       WHERE rc.account_id = ci.account_id \
                         AND rc.token_id = ci.token_id \
                         AND rc.resolved_at IS NULL \
                         AND (rc.intent_id IS NULL OR rc.intent_id <> ci.id) \
                   ) \
               ) \
         )",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    Ok(locked != 0)
}

pub(super) async fn load_latest_attempt(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Option<AttemptRow>, OrchestrateError> {
    let row: Option<(i64, String, String)> = sqlx::query_as(
        "SELECT id, status, envelope_json \
         FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number DESC LIMIT 1",
    )
    .bind(intent_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    let Some((id, status, envelope_json)) = row else {
        return Ok(None);
    };
    let envelope = serde_json::from_str(&envelope_json)
        .map_err(|_| OrchestrateError::Reconcile(ReconcileError::InvalidEnvelope))?;
    Ok(Some(AttemptRow {
        id,
        status,
        envelope,
    }))
}

pub(super) async fn persist_expected_venue_order_id(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    envelope: &PreparedOrderEnvelope,
) -> Result<(), OrchestrateError> {
    let result = sqlx::query(
        "UPDATE order_attempts SET venue_order_id = ? \
         WHERE id = ? AND intent_id = ? AND (venue_order_id IS NULL OR venue_order_id = ?)",
    )
    .bind(&envelope.expected_taker_order_id)
    .bind(attempt_id)
    .bind(intent_id)
    .bind(&envelope.expected_taker_order_id)
    .execute(pool)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    if result.rows_affected() != 1 {
        return Err(OrchestrateError::Reconcile(
            ReconcileError::ConflictingRecoveredOrderId,
        ));
    }
    Ok(())
}

pub(super) async fn mark_attempt_accepted(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
) -> Result<(), OrchestrateError> {
    accept_feedback(
        pool,
        intent_id,
        attempt_id,
        crate::copytrading::feedback::Feedback::state(
            crate::copytrading::feedback::ExecutionState::Accepted,
        ),
    )
    .await
}

pub(super) async fn accept_feedback(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    feedback: crate::copytrading::feedback::Feedback,
) -> Result<(), OrchestrateError> {
    let started = std::time::Instant::now();
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    let acquired = std::time::Instant::now();
    let result = sqlx::query("UPDATE order_attempts SET status='accepted', updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=? AND intent_id=? AND status IN ('submitting','accepted')")
        .bind(attempt_id).bind(intent_id).execute(&mut *tx).await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    if result.rows_affected() != 1 {
        return Err(OrchestrateError::Reconcile(
            ReconcileError::InvalidAttemptTransition,
        ));
    }
    crate::copytrading::feedback::record_with_conn(
        &mut tx, intent_id, attempt_id, "submit", feedback,
    )
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?;
    let committing = std::time::Instant::now();
    tx.commit()
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    crate::venue::telemetry::record(
        "execution_commit",
        started.elapsed(),
        &[
            ("attempt_id", attempt_id as u128),
            ("db_wait_us", acquired.duration_since(started).as_micros()),
            (
                "db_apply_us",
                committing.duration_since(acquired).as_micros(),
            ),
            ("db_commit_us", committing.elapsed().as_micros()),
        ],
    );
    Ok(())
}
