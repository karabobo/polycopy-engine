//! Phase 5: prepared submission, strict venue API, and reconciliation. See
//! `docs/COPY_ENGINE_BLUEPRINT.md` section 10.
//!
//! `CopyExecution` has one concrete implementation in
//! `venue::intl_clob_exec`, used only by the default-disabled, bounded
//! `copy_run` process. `submit_exact_envelope` is a real live order-writing
//! call, so all other callers must remain test fakes or explicit future
//! integrations. The envelope-persistence critical section, submission
//! recovery matrix, and retry-budget check are independently tested against
//! fakes without contacting the venue.
//!
//! Phase 0.5's canary (`docs/PHASE_0_5_CANARY_REPORT.md`) found that the
//! SDK's `SignedOrder` has no `Deserialize` impl, so it cannot itself survive
//! a process restart. [`PreparedOrderEnvelope`] is this project's own,
//! plainly serializable representation (the salt plus the order's other
//! plain fields) -- the same resolution the canary tool already applied,
//! reused here for the real submission path this table was designed for.

use std::fmt;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

// P0-1: StrictTradeHistoryReader is still used by the recovery matrix
// helpers that remain in this module (recover_lost_submission_response);
// the other intl_clob primitives moved to `venue::execution_contract`.
use crate::venue::intl_clob::StrictTradeHistoryReader;

// Test-only imports: the trade-history recovery unit tests construct
// `AccountTrade` fixtures; the production bodies that used these types
// moved to `venue::execution_contract` in P0-1.
#[cfg(test)]
use crate::venue::intl_clob::{
    AccountTrade, AccountTradeMakerFill, AccountTradeRole, AccountTradeSide, AccountTradeStatus,
    OutcomeTokenId, StrictTradeHistoryError,
};
#[cfg(test)]
use crate::venue::OrderReceipt;
#[cfg(test)]
use std::str::FromStr as _;

/// Maximum submission attempts for one intent within [`RETRY_WINDOW_SECONDS`]
/// before retries are exhausted and a reconciliation case opens.
pub const MAX_ATTEMPTS_PER_WINDOW: i64 = 5;
pub const RETRY_WINDOW_SECONDS: i64 = 600;
pub const TRADE_HISTORY_TIMESTAMP_SKEW_SECONDS: i64 = 1;

// P0-1 architecture inversion: the venue-side execution contract now has
// its canonical home in `venue::execution_contract` so
// `venue::intl_clob_exec` never imports from `crate::copytrading::*`
// (AGENTS.md: "venue 不向上依赖 copytrading"). The moved items —
// PreparedOrderEnvelope, SubmitError, CopyExecution, Side, SizedDecision —
// are re-exported unchanged, so `use crate::copytrading::reconcile::{...}`
// call sites (including `copytrading::mod`'s public re-exports) keep
// compiling with identical semantics, doc comments, and Display strings.
pub use crate::venue::execution_contract::{
    CopyExecution, PreparedOrderEnvelope, Side, SizedDecision, SubmitError,
};
// NEW-1: the trade-history recovery half moved to
// `venue::trade_history_recovery` (it depends on intl_clob primitives, so
// it is feature-gated there; this module only compiles when `execute` is
// on, and `execute` implies `intl_clob`, so the re-export is always
// available here).
pub use crate::venue::trade_history_recovery::{
    lookup_gtd_maker_fill_in_trade_history, lookup_prepared_fak_in_trade_history,
    recover_fak_taker_order_from_trades, recover_gtd_maker_order_from_trades, TradeHistoryLookup,
    TradeHistoryRecoveryError, TradeHistoryWindow,
};
// Local scope + backward-compat re-export for the two venue primitives
// moved in the first P0-1 step. `pub use` serves both purposes.
pub use crate::venue::types::{OrderId, VenueOrderState};

/// Result of the complete, read-only recovery path for a POST whose response
/// was lost before its venue order ID could be durably stored. A recovered ID
/// is only attached to the attempt; it still needs the normal strict by-ID
/// receipt lookup before any lot can change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LostSubmissionRecoveryOutcome {
    Recovered { order_id: OrderId, matched_qty: Decimal },
    NeedsReconcile,
}

/// Read-only result used by the operator-only uncertain-submission control.
/// Unlike [`recover_lost_submission_response`], this deliberately makes no
/// local state change: the command must first show the operator what the
/// fresh strict query found, then require an explicit no-fill confirmation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperatorUncertainLookup {
    Recovered {
        order_id: OrderId,
        filled_qty: Decimal,
        maker_notional_usdc: Decimal,
        /// GTD only: the exact REST trade members `(trade_id, shares)` the
        /// totals were built from. `reconcile-fill` checks them against the
        /// durable WS feedback before accounting. `None` for FAK.
        trade_members: Option<Vec<(String, Decimal)>>,
    },
    NotFound,
}

/// Reads the existing envelope persisted for `(intent_id, attempt_number)`,
/// or -- if none exists -- persists `candidate` as the one envelope for
/// this attempt and returns it. Uses `BEGIN IMMEDIATE` (not sqlx's default
/// deferred transaction) so two concurrent callers racing to prepare the
/// same attempt cannot both observe "no row yet" and each insert their own,
/// different, envelope: the second acquires the write lock only after the
/// first has committed, and then reads back the first's envelope instead of
/// inserting its own. Rolls back reliably on every error path. Does not
/// itself make any network call, so it never holds the write lock across
/// order HTTP calls.
pub async fn load_or_prepare_attempt(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_number: i64,
    candidate: &PreparedOrderEnvelope,
) -> Result<PreparedOrderEnvelope, ReconcileError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<PreparedOrderEnvelope, ReconcileError> = async {
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT envelope_json FROM order_attempts WHERE intent_id = ? AND attempt_number = ?",
        )
        .bind(intent_id)
        .bind(attempt_number)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;

        if let Some(existing) = existing {
            return serde_json::from_str(&existing).map_err(|_| ReconcileError::InvalidEnvelope);
        }

        let envelope_json = serde_json::to_string(candidate).map_err(|_| ReconcileError::InvalidEnvelope)?;
        let gtd_order_id = if candidate.order_type == "GTD" {
            let id = candidate.expected_taker_order_id.trim();
            if id.is_empty() || id != candidate.expected_taker_order_id {
                return Err(ReconcileError::MissingVenueOrderId);
            }
            Some(id)
        } else {
            None
        };
        sqlx::query(
            "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, requested_qty, venue_order_id) \
             VALUES (?, ?, ?, 'prepared', ?, ?)",
        )
        .bind(intent_id)
        .bind(attempt_number)
        .bind(envelope_json)
        .bind(candidate.buy_budget_usdc.as_deref().unwrap_or(&candidate.size))
        .bind(gtd_order_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        Ok(candidate.clone())
    }
    .await;

    match &result {
        Ok(_) => {
            let commit_result = sqlx::query("COMMIT").execute(&mut *conn).await;
            if let Err(commit_error) = commit_result {
                // P2-1: COMMIT itself failed (rare -- e.g. I/O error
                // mid-flush). Best-effort ROLLBACK so the pooled
                // connection is never handed back with an open BEGIN
                // IMMEDIATE transaction, which would make the next
                // acquirer silently write inside a foreign transaction.
                // The original commit error is what the caller wants.
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Err(db_err(commit_error));
            }
        }
        Err(_) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        }
    }

    result
}

/// Atomically records that an already-persisted envelope is about to cross the
/// order HTTP boundary. A future order writer must call this immediately
/// before its single submit request and must never write the request first.
/// This function is database-only; it cannot contact the venue.
pub async fn mark_attempt_submitting(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    submission_started_at: DateTime<Utc>,
) -> Result<(), ReconcileError> {
    let mut tx=pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    // Admission freshness must be sampled after acquiring the write lock.
    super::venue_cash_cache::ensure_submit_with_conn(&mut tx,intent_id).await.map_err(ReconcileError::Database)?;
    super::shared_funding::mark_submitting_with_conn(&mut tx,intent_id,attempt_id,Utc::now().timestamp_millis())
        .await.map_err(ReconcileError::Database)?;
    let result = sqlx::query(
        "UPDATE order_attempts \
         SET status = 'submitting', submission_started_at = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND intent_id = ? AND status = 'prepared'",
    )
    .bind(submission_started_at.to_rfc3339())
    .bind(attempt_id)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;

    if result.rows_affected() != 1 {
        return Err(ReconcileError::InvalidAttemptTransition);
    }
    super::feedback::record_with_conn(
        &mut tx,
        intent_id,
        attempt_id,
        "submit_marker",
        super::feedback::Feedback::state(super::feedback::ExecutionState::Submitting),
    )
    .await
    .map_err(ReconcileError::Database)?;
    tx.commit().await.map_err(db_err)?;
    Ok(())
}

/// Preserves an attempt that may have crossed the order boundary after a
/// transport error. It records no retry and leaves the attempt query-only.
pub async fn mark_attempt_uncertain_after_submission_error(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    failure_detail: &str,
) -> Result<(), ReconcileError> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let result = sqlx::query(
        "UPDATE order_attempts \
         SET status = 'uncertain', failure_detail = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND intent_id = ? AND status IN ('submitting', 'uncertain')",
    )
    .bind(failure_detail)
    .bind(attempt_id)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;

    if result.rows_affected() != 1 {
        return Err(ReconcileError::InvalidAttemptTransition);
    }

    super::feedback::record_with_conn(
        &mut tx,
        intent_id,
        attempt_id,
        "transport",
        super::feedback::Feedback::state(super::feedback::ExecutionState::Unknown),
    )
    .await
    .map_err(ReconcileError::Database)?;
    tx.commit().await.map_err(db_err)?;
    Ok(())
}

/// Records a definitive venue rejection. The attempt did create a durable
/// response (HTTP 4xx, no `order_id`); it is not `uncertain` and a later
/// cycle may prepare a new attempt if retry budget remains.
pub async fn mark_attempt_rejected(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    failure_detail: &str,
) -> Result<bool, ReconcileError> {
    let mut tx=pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let valid: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM order_attempts WHERE id=? AND intent_id=? \
         AND status IN ('submitting','prepared'))",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(db_err)?;
    if !valid {
        return Err(ReconcileError::InvalidAttemptTransition);
    }
    if super::user_feedback::has_execution_evidence(&mut tx, attempt_id)
        .await
        .map_err(ReconcileError::Database)?
    {
        open_reconciliation_case_with_conn(
            &mut tx,
            intent_id,
            Some(attempt_id),
            "unknown_submission",
            "HTTP rejection conflicts with durable execution evidence",
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        return Ok(false);
    }
    let result = sqlx::query(
        "UPDATE order_attempts \
         SET status = 'rejected', failure_detail = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND intent_id = ? AND status IN ('submitting', 'prepared')",
    )
    .bind(failure_detail)
    .bind(attempt_id)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;

    if result.rows_affected() != 1 {
        return Err(ReconcileError::InvalidAttemptTransition);
    }
    super::shared_funding::rejected_with_conn(&mut tx, intent_id, attempt_id)
        .await
        .map_err(ReconcileError::Database)?;
    super::feedback::record_with_conn(
        &mut tx,
        intent_id,
        attempt_id,
        "rejection",
        super::feedback::Feedback::state(super::feedback::ExecutionState::Rejected),
    )
    .await
    .map_err(ReconcileError::Database)?;
    tx.commit().await.map_err(db_err)?;
    Ok(true)
}

struct PendingTradeHistoryRecovery {
    envelope: PreparedOrderEnvelope,
    window: TradeHistoryWindow,
    /// The precomputed signed-order hash recorded on the attempt before
    /// submission by `orchestrate::persist_expected_venue_order_id`.
    /// `None` for a FAK attempt whose response was lost before this could be
    /// written -- that is exactly the case
    /// [`recover_fak_taker_order_from_trades`] exists to recover instead of
    /// requiring. A GTD maker lookup has no such fallback: it requires this
    /// value be present (see [`inspect_uncertain_attempt_for_operator`]).
    venue_order_id: Option<String>,
}

async fn load_pending_trade_history_recovery(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    queried_at: DateTime<Utc>,
) -> Result<PendingTradeHistoryRecovery, ReconcileError> {
    let row: Option<(String, String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT envelope_json, status, submission_started_at, venue_order_id \
         FROM order_attempts WHERE id = ? AND intent_id = ?",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;

    let Some((envelope_json, status, submission_started_at, venue_order_id)) = row else {
        return Err(ReconcileError::AttemptNotFound);
    };
    if !matches!(status.as_str(), "submitting" | "uncertain") {
        return Err(ReconcileError::InvalidAttemptTransition);
    }
    let submission_started_at =
        submission_started_at.ok_or(ReconcileError::MissingSubmissionStartedAt)?;
    let submission_started_at = DateTime::parse_from_rfc3339(&submission_started_at)
        .map_err(|_| ReconcileError::InvalidSubmissionStartedAt)?
        .with_timezone(&Utc);
    if submission_started_at > queried_at {
        return Err(ReconcileError::InvalidSubmissionWindow);
    }
    let envelope =
        serde_json::from_str(&envelope_json).map_err(|_| ReconcileError::InvalidEnvelope)?;
    let window = TradeHistoryWindow::new(
        submission_started_at - chrono::Duration::seconds(TRADE_HISTORY_TIMESTAMP_SKEW_SECONDS),
        queried_at,
    )
    .map_err(|_| ReconcileError::InvalidSubmissionWindow)?;

    Ok(PendingTradeHistoryRecovery {
        envelope,
        window,
        venue_order_id,
    })
}

/// Performs the fresh, authenticated, exact-envelope lookup required before
/// an operator can resolve an `uncertain` attempt as no-fill.  It never opens
/// or closes a local reconciliation case and never submits an order.
///
/// The account predicate prevents an operator command configured for one
/// account from inspecting or resolving another account's attempt.
///
/// Routes to one of two independent strict matchers by the attempt's own
/// `envelope.order_type` (`docs/poll-resting-gtd-404-permanently-blocks-startup.md`,
/// "the load-bearing gap"): a FAK envelope uses
/// [`lookup_prepared_fak_in_trade_history`], matching taker-role trades
/// against the offline-precomputed `expected_taker_order_id`. A GTD envelope
/// uses [`lookup_gtd_maker_fill_in_trade_history`], matching maker-role
/// trades against the attempt's persisted signed-order hash (`venue_order_id`) -- a GTD
/// post-only order is never a taker fill by construction, so it cannot share
/// the FAK path. A GTD attempt with no recorded `venue_order_id` (it was
/// has no durable match key; absence alone does not prove non-acceptance)
/// fails closed with [`ReconcileError::MissingVenueOrderId`] rather than
/// guessing.
pub async fn inspect_uncertain_attempt_for_operator<R>(
    pool: &SqlitePool,
    reader: &R,
    account_id: i64,
    attempt_id: i64,
    queried_at: DateTime<Utc>,
) -> Result<OperatorUncertainLookup, ReconcileError>
where
    R: StrictTradeHistoryReader + ?Sized,
{
    let row: Option<(i64, String)> = sqlx::query_as(
        "SELECT oa.intent_id, oa.status FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ? AND oa.status IN ('submitting', 'uncertain')",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;
    let (intent_id, status) = row.ok_or(ReconcileError::AttemptNotFound)?;
    if status == "submitting" {
        // Invoked under the operator's EngineLock: a crash-left boundary
        // state is uncertain, never authority to send another envelope.
        open_reconciliation_case(pool, intent_id, Some(attempt_id), "unknown_submission",
            "operator recovery of crash-left submitting attempt").await?;
    }
    let pending =
        load_pending_trade_history_recovery(pool, intent_id, attempt_id, queried_at).await?;

    let (lookup, trade_members) = if pending.envelope.order_type == "GTD" {
        let maker_order_id = pending
            .venue_order_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .ok_or(ReconcileError::MissingVenueOrderId)?;
        let (lookup, members) = crate::venue::trade_history_recovery::lookup_gtd_maker_fill_members_in_trade_history(
            reader,
            &pending.envelope,
            maker_order_id,
            pending.window,
        )
        .await
        .map_err(|error| ReconcileError::StrictTradeHistoryLookup(error.to_string()))?;
        (lookup, Some(members))
    } else {
        let lookup = lookup_prepared_fak_in_trade_history(reader, &pending.envelope, pending.window)
            .await
            .map_err(|error| ReconcileError::StrictTradeHistoryLookup(error.to_string()))?;
        (lookup, None)
    };

    match lookup {
        TradeHistoryLookup::Recovered {
            order_id,
            filled_qty,
            maker_notional_usdc,
        } => Ok(OperatorUncertainLookup::Recovered {
            order_id,
            filled_qty,
            maker_notional_usdc,
            trade_members,
        }),
        TradeHistoryLookup::NotFound => Ok(OperatorUncertainLookup::NotFound),
    }
}

async fn persist_recovered_order_id(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    order_id: &OrderId,
) -> Result<(), ReconcileError> {
    let result = sqlx::query(
        "UPDATE order_attempts \
         SET venue_order_id = ?, status = 'uncertain', \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND intent_id = ? AND status IN ('submitting', 'uncertain') \
           AND (venue_order_id IS NULL OR venue_order_id = ?)",
    )
    .bind(&order_id.0)
    .bind(attempt_id)
    .bind(intent_id)
    .bind(&order_id.0)
    .execute(pool)
    .await
    .map_err(db_err)?;

    if result.rows_affected() != 1 {
        return Err(ReconcileError::ConflictingRecoveredOrderId);
    }

    Ok(())
}

/// Transitions a single `accepted` GTD attempt to `uncertain` after its
/// live order lookup (`order_for_receipt`) returned an error. A 404 does not
/// establish whether the order filled, expired, or is still available via
/// another venue endpoint. Fail closed and require operator reconciliation.
///
/// This is the explicit structural companion to
/// [`persist_recovered_order_id`] (which only fires from the FAK-side
/// `submitting`/`uncertain` arms of [`recover_lost_submission_response`]):
/// it covers the distinct GTD path where the order was accepted by the
/// venue and is now being polled, where `persist_recovered_order_id`'s
/// `IN ('submitting', 'uncertain')` predicate does not match.
///
/// Caller guarantees this is invoked under the right preconditions:
/// * the attempt's `envelope.order_type == "GTD"`
/// * the attempt's `status == "accepted"`
/// * a venue live-order lookup for `expected_taker_order_id` just failed
///
/// `failure_detail` is recorded on the attempt so the operator dashboard
/// can surface why the lookup went cold. `submission_started_at` is
/// backfilled from `created_at` if it was somehow NULL -- `created_at` is
/// the row's persistence instant, which is the closest timestamp to the
/// original venue submit we keep for this attempt, and is what the strict
/// trade-history lookup window needs to bound itself.
///
/// The attempt update, intent block and tracking case commit atomically.
/// Returns `false` without changing anything if the attempt is no longer
/// accepted. This transition alone does not prove a fill or no-fill -- it
/// only unblocks the next step, which is an operator running
/// `persistent_control reconcile-uncertain <attempt-id>` (routed by
/// [`inspect_uncertain_attempt_for_operator`] to the GTD maker matcher for
/// a GTD envelope) to determine the attempt's true fill status.
pub async fn mark_attempt_gtd_lookup_failed(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    failure_detail: &str,
) -> Result<bool, ReconcileError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    let result = sqlx::query(
        "UPDATE order_attempts \
         SET status = 'uncertain', \
             failure_detail = ?, \
             submission_started_at = COALESCE(submission_started_at, created_at), \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND intent_id = ? AND status = 'accepted' \
           AND json_extract(envelope_json, '$.order_type') = 'GTD'",
    )
    .bind(failure_detail)
    .bind(attempt_id)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if result.rows_affected() != 1 {
        return Ok(false); // transaction rolls back on drop
    }
    let (account_id, token_id): (i64, String) =
        sqlx::query_as("SELECT account_id, token_id FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    sqlx::query(
        "UPDATE copy_intents SET status = 'needs_reconcile', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
    )
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    sqlx::query(
        "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
         VALUES (?, ?, ?, ?, 'strict_query_failure', ?)",
    )
    .bind(account_id)
    .bind(token_id)
    .bind(intent_id)
    .bind(attempt_id)
    .bind(failure_detail)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    tx.commit().await.map_err(db_err)?;
    Ok(true)
}

/// Uses authenticated trade history to recover an order ID after a lost POST
/// response. It performs only reads against the venue. Any unavailable,
/// incomplete, delayed, contradictory, or non-identifying result atomically
/// opens a reconciliation case and blocks the account/token key; it never
/// sends another order.
pub async fn recover_lost_submission_response<R>(
    pool: &SqlitePool,
    reader: &R,
    intent_id: i64,
    attempt_id: i64,
    queried_at: DateTime<Utc>,
) -> Result<LostSubmissionRecoveryOutcome, ReconcileError>
where
    R: StrictTradeHistoryReader + ?Sized,
{
    let pending =
        match load_pending_trade_history_recovery(pool, intent_id, attempt_id, queried_at).await {
            Ok(pending) => pending,
            Err(error @ ReconcileError::Database(_)) => return Err(error),
            Err(error) => {
                open_reconciliation_case(
                    pool,
                    intent_id,
                    Some(attempt_id),
                    "unknown_submission",
                    &format!("submission recovery could not start: {error}"),
                )
                .await?;
                return Ok(LostSubmissionRecoveryOutcome::NeedsReconcile);
            }
        };

    match lookup_prepared_fak_in_trade_history(reader, &pending.envelope, pending.window).await {
        Ok(TradeHistoryLookup::Recovered { order_id, filled_qty, .. }) => {
            match persist_recovered_order_id(pool, intent_id, attempt_id, &order_id).await {
                Ok(()) => Ok(LostSubmissionRecoveryOutcome::Recovered { order_id, matched_qty: filled_qty }),
                Err(error @ ReconcileError::Database(_)) => Err(error),
                Err(error) => {
                    open_reconciliation_case(
                        pool,
                        intent_id,
                        Some(attempt_id),
                        "unknown_submission",
                        &format!("recovered order ID could not be persisted: {error}"),
                    )
                    .await?;
                    Ok(LostSubmissionRecoveryOutcome::NeedsReconcile)
                }
            }
        }
        Ok(TradeHistoryLookup::NotFound) => {
            open_reconciliation_case(
                pool,
                intent_id,
                Some(attempt_id),
                "unknown_submission",
                "authenticated trade history contained no exact prepared-order identifier",
            )
            .await?;
            Ok(LostSubmissionRecoveryOutcome::NeedsReconcile)
        }
        Err(error) => {
            let case_type = match error {
                TradeHistoryRecoveryError::Query(_) => "strict_query_failure",
                _ => "unknown_submission",
            };
            open_reconciliation_case(
                pool,
                intent_id,
                Some(attempt_id),
                case_type,
                &format!("strict trade-history recovery failed: {error}"),
            )
            .await?;
            Ok(LostSubmissionRecoveryOutcome::NeedsReconcile)
        }
    }
}

/// The submission recovery matrix (blueprint section 10). Every input
/// combination maps to exactly one permitted action; there is no default
/// "just resubmit" case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryAction {
    /// `prepared`: mark `submitting`, then submit exactly once.
    MarkSubmittingThenSubmit,
    /// `submitting` found after a restart, or already `uncertain`: never
    /// treated as proof of non-submission. Query first; resubmission is
    /// only ever permitted once the Phase 0.5 canary has proven the venue's
    /// duplicate-submission behavior safe -- which it has not (see
    /// `docs/PHASE_0_5_CANARY_REPORT.md`, Result 2: still open).
    QueryFirst,
    /// `accepted`/`finalized`: reconcile the receipt or finalize its delta;
    /// never submit again for this attempt.
    ReconcileOrFinalize,
    /// `rejected`, definitively, with retry budget remaining: a new attempt
    /// may be prepared.
    MayPrepareNewAttempt,
    /// Blocked: an indefinite rejection, exhausted retry budget, or an
    /// unrecognized status. Carries why, for a visible reconciliation case.
    Blocked(&'static str),
}

/// Decides the permitted recovery action for one attempt's persisted
/// `status`. `rejection_is_definitive` and `attempts_in_window` only matter
/// for a `rejected` attempt (blueprint: "A new attempt may be prepared only
/// if the rejection is definitive and policy/deadline/retry budget
/// permit it").
pub fn permitted_recovery_action(
    status: &str,
    rejection_is_definitive: bool,
    attempts_in_window: i64,
) -> RecoveryAction {
    match status {
        "prepared" => RecoveryAction::MarkSubmittingThenSubmit,
        "submitting" | "uncertain" => RecoveryAction::QueryFirst,
        "accepted" | "finalized" => RecoveryAction::ReconcileOrFinalize,
        "rejected" => {
            if !rejection_is_definitive {
                RecoveryAction::Blocked("rejection is not definitive")
            } else if attempts_in_window >= MAX_ATTEMPTS_PER_WINDOW {
                RecoveryAction::Blocked("retry budget exhausted")
            } else {
                RecoveryAction::MayPrepareNewAttempt
            }
        }
        _ => RecoveryAction::Blocked("unrecognized attempt status"),
    }
}

/// Counts this intent's attempts started within the last
/// [`RETRY_WINDOW_SECONDS`], for the retry-budget check
/// `permitted_recovery_action` needs.
pub async fn attempts_in_window(pool: &SqlitePool, intent_id: i64) -> Result<i64, ReconcileError> {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM order_attempts \
         WHERE intent_id = ? AND created_at >= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', ?)",
    )
    .bind(intent_id)
    .bind(format!("-{RETRY_WINDOW_SECONDS} seconds"))
    .fetch_one(pool)
    .await
    .map_err(db_err)
}

/// Opens a visible reconciliation case for a strict venue query failure or
/// an unresolvable lookup, and blocks the account/token key by moving the
/// intent to `needs_reconcile` -- mirroring `execute.rs`'s
/// `open_reconciliation_case`, applied to Phase 5's own failure modes
/// (blueprint: "A strict venue query error also opens a case; it never
/// becomes an empty balance" / "When lookup is unavailable, returns no
/// result, or returns contradictory data, the intent becomes
/// needs_reconcile").
pub async fn open_reconciliation_case(
    pool: &SqlitePool,
    intent_id: i64,
    order_attempt_id: Option<i64>,
    case_type: &str,
    detail: &str,
) -> Result<(), ReconcileError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    open_reconciliation_case_with_conn(&mut tx, intent_id, order_attempt_id, case_type, detail).await?;
    tx.commit().await.map_err(db_err)
}

/// Records a reconciliation case against a superseded attempt without moving
/// its intent to `needs_reconcile`.
///
/// Use this when late evidence contradicts an attempt that is no longer the
/// intent's latest attempt while a newer attempt is still live. Blocking the
/// whole intent would strand the newer order: GTD polling and user-feedback
/// repair only serve `in_progress` intents, and the operator recovery
/// commands only accept `uncertain` attempts. The open case still blocks new
/// work on the account/token (see `list_runnable_intents`) and stays visible
/// to the operator, while the intent's own live attempt keeps its normal
/// poll/repair path (`token_has_open_reconciliation_lock` ignores cases on
/// the intent itself).
pub async fn open_superseded_attempt_case(
    pool: &SqlitePool,
    intent_id: i64,
    order_attempt_id: i64,
    case_type: &str,
    detail: &str,
) -> Result<(), ReconcileError> {
    sqlx::query(
        "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
         SELECT account_id, token_id, id, ?, ?, ? FROM copy_intents WHERE id = ? \
         AND NOT EXISTS ( \
             SELECT 1 FROM reconciliation_cases \
             WHERE intent_id = ? AND order_attempt_id IS ? AND case_type = ? AND resolved_at IS NULL \
         )",
    )
    .bind(order_attempt_id)
    .bind(case_type)
    .bind(detail)
    .bind(intent_id)
    .bind(intent_id)
    .bind(order_attempt_id)
    .bind(case_type)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(())
}

async fn open_reconciliation_case_with_conn(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
    order_attempt_id: Option<i64>,
    case_type: &str,
    detail: &str,
) -> Result<(), ReconcileError> {
    let (account_id, token_id): (i64, String) =
        sqlx::query_as("SELECT account_id, token_id FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;

    sqlx::query(
        "UPDATE copy_intents SET status = 'needs_reconcile', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
    )
    .bind(intent_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    if let Some(order_attempt_id) = order_attempt_id {
        sqlx::query(
            "UPDATE order_attempts \
             SET status = 'uncertain', failure_detail = ?, \
                 updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
             WHERE id = ? AND intent_id = ? AND (status IN ('submitting', 'uncertain') \
             OR (status = 'accepted' AND json_extract(envelope_json, '$.order_type') = 'FAK'))",
        )
        .bind(detail)
        .bind(order_attempt_id)
        .bind(intent_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }

    sqlx::query(
        "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
         SELECT ?, ?, ?, ?, ?, ? \
         WHERE NOT EXISTS ( \
             SELECT 1 FROM reconciliation_cases \
             WHERE intent_id = ? AND order_attempt_id IS ? AND case_type = ? AND resolved_at IS NULL \
         )",
    )
    .bind(account_id)
    .bind(token_id)
    .bind(intent_id)
    .bind(order_attempt_id)
    .bind(case_type)
    .bind(detail)
    .bind(intent_id)
    .bind(order_attempt_id)
    .bind(case_type)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(())
}

/// Atomically opens a `local_submission_failure` reconciliation case AND
/// releases the associated `persistent_budget_reservations` row, in a
/// single SQLite transaction.
///
/// The orchestrator's `Local` arm of `submit_prepared` previously issued
/// these two writes from separate transactions (orchestrate.rs::417-449),
/// which violated the AGENTS.md invariant "Receipt accounting, reservation
/// release, and intent finalization must be idempotent and atomic":
/// a crash between the release and the case-open would free the rolling-
/// budget USDC without leaving any audit trail in
/// `reconciliation_cases` for the operator dashboard to read.
///
/// This function exists to make that contract impossible to violate at
/// the call site: the only path for the Local arm to release the
/// reservation and open the case now goes through one `BEGIN IMMEDIATE`
/// + `COMMIT` pair. The release call is a no-op (zero rows affected)
///
/// when the attempt has no associated reservation -- this is fine, the
/// transaction still commits cleanly and the case row is still inserted.
///
/// `BEGIN IMMEDIATE` is used (not sqlx's default deferred `pool.begin()`)
/// to match the other write-critical paths in this crate
/// (`load_or_prepare_attempt`, `reserve_budget_and_mark_submitting`): a
/// default-deferred BEGIN only upgrades to a write lock at first write,
/// leaving a window where two concurrent Local arms read the same initial
/// state and SQLITE_BUSY on the upgrade. `BEGIN IMMEDIATE` acquires the
/// write lock up front so concurrent Local arms serialise cleanly.
pub async fn open_local_submission_failure_case(
    pool: &SqlitePool,
    intent_id: i64,
    order_attempt_id: i64,
    detail: &str,
) -> Result<(), ReconcileError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<(), ReconcileError> = async {
        let (account_id, token_id): (i64, String) =
            sqlx::query_as("SELECT account_id, token_id FROM copy_intents WHERE id = ?")
                .bind(intent_id)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;

        sqlx::query(
            "UPDATE copy_intents SET status = 'needs_reconcile', \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
        )
        .bind(intent_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "UPDATE order_attempts \
             SET status = 'uncertain', failure_detail = ?, \
                 updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
             WHERE id = ? AND intent_id = ? AND status IN ('submitting', 'uncertain')",
        )
        .bind(detail)
        .bind(order_attempt_id)
        .bind(intent_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        // Release any persistent rolling-budget reservation associated with
        // this attempt. This call is a no-op (zero rows affected) when the
        // standard, non-persistent marker is in use, so it is safe to make
        // unconditionally from this helper.
        crate::copytrading::persistent::release_pre_boundary_failure_with_conn(
            &mut conn,
            order_attempt_id,
            "local submission failed before network boundary",
        )
        .await
        .map_err(|error| ReconcileError::Database(error.to_string()))?;

        sqlx::query(
            "INSERT INTO reconciliation_cases \
             (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
             SELECT ?, ?, ?, ?, 'local_submission_failure', ? \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM reconciliation_cases \
                 WHERE intent_id = ? AND order_attempt_id IS ? \
                   AND case_type = 'local_submission_failure' AND resolved_at IS NULL \
             )",
        )
        .bind(account_id)
        .bind(token_id)
        .bind(intent_id)
        .bind(order_attempt_id)
        .bind(detail)
        .bind(intent_id)
        .bind(order_attempt_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        Ok(())
    }
    .await;

    match &result {
        Ok(()) => {
            let commit_result = sqlx::query("COMMIT").execute(&mut *conn).await;
            if let Err(commit_error) = commit_result {
                // COMMIT itself failed (rare -- e.g., I/O error mid-flush).
                // Best-effort ROLLBACK so subsequent acquirers do not
                // inherit an open transaction. The original commit
                // error is the one the caller wants.
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Err(db_err(commit_error));
            }
        }
        Err(_) => {
            // Best-effort rollback; ignore the rollback error (the
            // original error is what the caller wants). A failure here
            // would indicate a deeper SQLite-level fault that the
            // caller is already handling via the original Err.
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        }
    }

    result
}

fn db_err(error: sqlx::Error) -> ReconcileError {
    ReconcileError::Database(error.to_string())
}

#[derive(Debug)]
pub enum ReconcileError {
    Database(String),
    InvalidEnvelope,
    AttemptNotFound,
    InvalidAttemptTransition,
    MissingSubmissionStartedAt,
    InvalidSubmissionStartedAt,
    InvalidSubmissionWindow,
    ConflictingRecoveredOrderId,
    StrictTradeHistoryLookup(String),
    MissingVenueOrderId,
}

impl fmt::Display for ReconcileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "database error: {error}"),
            Self::InvalidEnvelope => write!(formatter, "invalid or unparseable order envelope"),
            Self::AttemptNotFound => {
                write!(formatter, "order attempt was not found for this intent")
            }
            Self::InvalidAttemptTransition => write!(
                formatter,
                "order attempt is not in the required recovery state"
            ),
            Self::MissingSubmissionStartedAt => write!(
                formatter,
                "order attempt has no durable submission-start timestamp"
            ),
            Self::InvalidSubmissionStartedAt => write!(
                formatter,
                "order attempt has an invalid submission-start timestamp"
            ),
            Self::InvalidSubmissionWindow => write!(
                formatter,
                "order attempt has an invalid submission recovery window"
            ),
            Self::ConflictingRecoveredOrderId => write!(
                formatter,
                "order attempt already records a different venue order ID"
            ),
            Self::StrictTradeHistoryLookup(error) => {
                write!(
                    formatter,
                    "strict trade-history lookup did not prove no-fill: {error}"
                )
            }
            Self::MissingVenueOrderId => write!(
                formatter,
                "attempt has no recorded venue order ID; a GTD maker lookup cannot proceed without one"
            ),
        }
    }
}

impl std::error::Error for ReconcileError {}

#[cfg(test)]
#[path = "reconcile_tests.rs"]
mod tests;
