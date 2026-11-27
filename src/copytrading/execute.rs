//! Phase 4: fixed-lane account/token executor and virtual lots. See
//! `docs/COPY_ENGINE_BLUEPRINT.md` section 9.
//!
//! Only this module's functions may read or write `position_lots` and
//! reservations (`copy_intents.reserved_qty`). Order submission itself is
//! Phase 5, which does not exist yet -- [`OrderSubmitter`] is a generic
//! seam so this phase's claim/size/reserve/finalize logic can be built and
//! tested now, against a fake submitter in tests, without any code that
//! could place a live order. There is no implementation of this trait
//! anywhere in this crate outside test code.

use std::{fmt, str::FromStr as _};

use rust_decimal::{Decimal, RoundingStrategy};
use sqlx::SqlitePool;

use crate::{
    copytrading::plan::PolicySnapshot,
    venue::{
        intl_clob::{OutcomeTokenId, StrictAccountBalanceReader},
        OrderReceipt,
    },
};

/// How long after this account's own fill a zero strict balance is read as
/// the venue trailing its matching engine rather than as balance drift.
/// See the sell branch of `size_decision` for the measurements behind it.
const LOT_VISIBILITY_GRACE_SECONDS: f64 = 60.0;

// P0-1 architecture inversion: `Side` and `SizedDecision` are venue-side
// order-specification primitives; their canonical home is now
// `venue::execution_contract` so `venue::intl_clob_exec` can implement
// `CopyExecution` without importing from `crate::copytrading::*`
// (AGENTS.md: "venue 不向上依赖 copytrading"). Re-exported here so every
// existing `crate::copytrading::execute::{Side, SizedDecision}` call site
// keeps compiling unchanged.
pub use crate::venue::execution_contract::{Side, SizedDecision};

mod sizing;
mod pricing;
mod admission;
mod lifecycle;
mod receipt;
pub use sizing::*;
pub(crate) use pricing::*;
pub(crate) use admission::*;
pub use lifecycle::*;
pub use receipt::*;

/// What Phase 4 needs from Phase 5: submit one already-decided order and
/// return its receipt, or fail. **No implementation of this trait exists
/// in this crate's non-test code.** A real implementation would construct,
/// sign, and submit a live order -- exactly the action this project's
/// assistant will never perform; that code is Phase 5's, written and run
/// only by the account owner when they choose to.
pub trait OrderSubmitter {
    fn submit(
        &self,
        decision: &SizedDecision,
    ) -> impl std::future::Future<Output = Result<OrderReceipt, String>> + Send;
}

/// Runs one intent all the way through: claim (or resume), size and
/// reserve, submit via `submitter`, then finalize from the receipt.
/// Returns `Ok(None)` if the intent could not be claimed (already claimed
/// by another lane, not pending, or does not exist) -- not an error, since
/// that is the expected outcome of the "single-in-flight" race this
/// function is itself part of protecting.
pub async fn execute_intent<B, S>(
    pool: &SqlitePool,
    balance_reader: &B,
    submitter: &S,
    intent_id: i64,
) -> Result<Option<ExecutionOutcome>, ExecuteError>
where
    B: StrictAccountBalanceReader,
    S: OrderSubmitter,
{
    let Some(claimed) = claim_or_resume_intent(pool, intent_id).await? else {
        return Ok(None);
    };

    let decision = match size_and_reserve(pool, balance_reader, &claimed).await? {
        SizingOutcome::Decision(decision) => decision,
        SizingOutcome::NeedsReconcile(reason) => {
            open_reconciliation_case(pool, &claimed, reason).await?;
            return Ok(Some(ExecutionOutcome::NeedsReconcile(reason)));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(Some(ExecutionOutcome::Expired));
        }
        SizingOutcome::AdmissionClosed => return Ok(None),
        SizingOutcome::CashCacheNotReady(_) => {
            // The venue cash cache is cold or stale. The intent stays
            // runnable; the background worker refreshes it. This is not a
            // rejection and it must not become a fuse.
            return Ok(None);
        }
        SizingOutcome::Rejected(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, reason).await?;
            return Ok(Some(ExecutionOutcome::Rejected(reason)));
        }
        SizingOutcome::RejectedDetail(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
            return Ok(Some(ExecutionOutcome::RejectedDetail(reason)));
        }
    };

    let receipt = submitter
        .submit(&decision)
        .await
        .map_err(ExecuteError::Submission)?;

    let next_attempt_number = next_attempt_number(pool, decision.intent_id).await?;
    let attempt_id = record_attempt(pool, &decision, next_attempt_number, &receipt).await?;
    finalize_receipt(pool, decision.intent_id, attempt_id, &receipt).await?;

    Ok(Some(ExecutionOutcome::Filled {
        filled_qty: receipt.filled_qty(),
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionOutcome {
    Filled { filled_qty: Decimal },
    NeedsReconcile(&'static str),
    Expired,
    Rejected(&'static str),
    RejectedDetail(String),
}

pub struct ClaimedIntent {
    pub intent_id: i64,
    pub account_id: i64,
    pub leader_id: i64,
    pub token_id: String,
    /// Immutable source-event identity used only for a post-FAK maker order.
    pub condition_id: String,
    pub leader_price: Decimal,
    pub side: Side,
    pub decision_deadline_at: Option<String>,
    /// Set only when this claim is resuming an intent that already has a
    /// persisted decision from an earlier attempt (a crash-recovery case,
    /// blueprint: "A recovery never recalculates a persisted decision").
    pub existing_decision: Option<(Decimal, Decimal, Decimal)>,
}

/// Claims a `pending` intent (compare-and-set to `in_progress`, the
/// single-in-flight guarantee), or -- if it is already `in_progress` --
/// resumes it as-is rather than claiming it again. Either way returns the
/// row needed to size or reuse a decision; `None` if the intent does not
/// exist or is in a terminal state.
/// (account_id, leader_id, token_id, side, decision_deadline_at,
/// planned_qty, planned_price, planned_notional_usdc)
type IntentRow = (
    i64,
    i64,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

pub async fn claim_or_resume_intent(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Option<ClaimedIntent>, ExecuteError> {
    let claimed: Option<IntentRow> = sqlx::query_as(
        "UPDATE copy_intents SET status = 'in_progress', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND status = 'pending' AND NOT EXISTS(SELECT 1 FROM market_entry_waits w WHERE w.intent_id=copy_intents.id) \
         RETURNING account_id, leader_id, token_id, side, decision_deadline_at, \
         planned_qty, planned_price, planned_notional_usdc",
    )
    .bind(intent_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    let row = match claimed {
        Some(row) => row,
        None => {
            // Not pending: either already in_progress (resume) or a
            // terminal/nonexistent id (nothing to do).
            let resumable: Option<IntentRow> = sqlx::query_as(
                "SELECT account_id, leader_id, token_id, side, decision_deadline_at, \
                     planned_qty, planned_price, planned_notional_usdc \
                     FROM copy_intents WHERE id = ? AND status = 'in_progress'",
            )
            .bind(intent_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
            match resumable {
                Some(row) => row,
                None => return Ok(None),
            }
        }
    };

    let (
        account_id,
        leader_id,
        token_id,
        side,
        decision_deadline_at,
        planned_qty,
        planned_price,
        planned_notional_usdc,
    ) = row;
    let side = Side::from_str(&side).ok_or(ExecuteError::InvalidSide)?;
    let (condition_id, leader_price): (String, String) = sqlx::query_as(
        "SELECT le.condition_id, le.price FROM leader_events le \
         JOIN copy_intents ci ON ci.event_id = le.id WHERE ci.id = ?",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let leader_price = leader_price
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_events.price"))?;
    let existing_decision = match (planned_qty, planned_price, planned_notional_usdc) {
        (Some(qty), Some(price), Some(notional)) => Some((
            qty.parse()
                .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.planned_qty"))?,
            price
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.planned_price"))?,
            notional
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.planned_notional_usdc"))?,
        )),
        (None, None, None) => None,
        _ => {
            return Err(ExecuteError::InvalidDecimal(
                "incomplete persisted decision",
            ))
        }
    };

    Ok(Some(ClaimedIntent {
        intent_id,
        account_id,
        leader_id,
        token_id,
        condition_id,
        leader_price,
        side,
        decision_deadline_at,
        existing_decision,
    }))
}

#[derive(Debug)]
pub enum SizingOutcome {
    Decision(SizedDecision),
    NeedsReconcile(&'static str),
    Expired,
    /// Shared-funding admission closed (health lease, maintenance or
    /// reconciliation) between the runner's pre-check and the admission
    /// transaction. This is a refusal to act now, not a fault: nothing was
    /// persisted and the intent stays runnable for a later round. Callers
    /// must return `NotAdmitted`, never a reason to latch the fuse.
    AdmissionClosed,
    /// The opt-in venue cash cache could not admit this order right now
    /// (cold, stale, or owned by a previous process generation).
    ///
    /// This is recoverable and it is *not* a fault: the background worker
    /// refreshes the cache, and the caller must wake it. The executor must
    /// never fall back to a synchronous venue read here, and the runner must
    /// not latch the fuse for an ordinary cache staleness.
    CashCacheNotReady(&'static str),
    Rejected(&'static str),
    RejectedDetail(String),
}

#[derive(Debug)]
pub enum ExecuteError {
    SettlementPending,
    Database(String),
    Submission(String),
    InvalidSide,
    InvalidTokenId,
    InvalidDecimal(&'static str),
}

impl fmt::Display for ExecuteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SettlementPending => {
                write!(formatter, "settlement query trails durable user feedback")
            }
            Self::Database(error) => write!(formatter, "database error: {error}"),
            Self::Submission(error) => write!(formatter, "submission error: {error}"),
            Self::InvalidSide => write!(formatter, "invalid side stored on copy_intents"),
            Self::InvalidTokenId => write!(formatter, "invalid token id"),
            Self::InvalidDecimal(field) => write!(formatter, "invalid decimal value in {field}"),
        }
    }
}

impl std::error::Error for ExecuteError {}

#[cfg(test)]
#[path = "execute_tests.rs"]
mod tests;
