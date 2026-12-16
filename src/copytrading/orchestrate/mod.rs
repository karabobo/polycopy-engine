//! Walks one intent through the Phase 5 recovery matrix using already-tested
//! claim/size/prepare/submit primitives. Tests use fakes; they never contact
//! the venue.

pub(crate) mod continuation;
pub(crate) mod delayed_fak;
pub use delayed_fak::{resolve_isolated_fak, IsolatedFakResolution};
mod gtd_eligibility;

mod execute_flow;
mod fallback;
mod gtd_poll;
mod maker_only;
mod market_spec;
mod scheduling;
mod settle;
mod submit;
mod venue_factory;
pub use crate::copytrading::book_observation::best_ask_price;
pub use execute_flow::*;
pub use fallback::*;
pub use gtd_poll::*;
use maker_only::*;
pub use market_spec::*;
pub use scheduling::*;
pub(crate) use settle::*;
use submit::*;

use crate::copytrading::book_observation::{observe_book, BookObservation};
use crate::copytrading::gate::submission_admitted;
use chrono::{DateTime, Utc};
use std::{collections::HashSet, future::Future, pin::Pin, sync::Arc};

use crate::copytrading::gate::SupervisorGate;

use rust_decimal::Decimal;
use sqlx::SqlitePool;

use crate::copytrading::VenueOrderState;

use crate::{
    copytrading::{
        execute::{
            cancel_expired_intent, cancel_expired_intent_with_conn, claim_or_resume_intent,
            finalize_gtd_receipt, finalize_receipt, next_attempt_number,
            open_reconciliation_case as open_execute_case, reject_pre_submit_intent,
            reprice_fixed_share_buy_after_no_fak, size_and_reserve, ClaimedIntent, ExecuteError,
            SizedDecision, SizingOutcome,
        },
        persistent::release_pre_boundary_failure,
        reconcile::{
            attempts_in_window, load_or_prepare_attempt, mark_attempt_gtd_lookup_failed,
            mark_attempt_rejected, mark_attempt_submitting,
            mark_attempt_uncertain_after_submission_error, open_reconciliation_case,
            permitted_recovery_action, recover_lost_submission_response, CopyExecution,
            LostSubmissionRecoveryOutcome, PreparedOrderEnvelope, ReconcileError, RecoveryAction,
            SubmitError,
        },
    },
    venue::{
        intl_clob::{StrictAccountBalanceReader, StrictTradeHistoryReader},
        OrderReceipt,
    },
};

/// Operator-facing live-run guard. Only the exact value `yes` enables venue
/// writes.
pub fn live_execute_enabled(value: Option<&str>) -> bool {
    value == Some("yes")
}

/// Builds a `PreparedOrderEnvelope` from a persisted decision. A live
/// implementation signs once; tests inject a deterministic fake.
pub trait EnvelopeFactory {
    /// Advisory metadata only: errors cannot reject an intent, and this must
    /// never sign an order or mutate the execution ledger.
    fn warm_metadata<'a>(
        &'a self,
        _token_id: &'a str,
        _condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    /// Advisory: fills the market cache that `market_spec_for_gtd` and
    /// `market_spec_until_close` read, so a GTD that follows does not wait for
    /// a cold market lookup. Errors are ignored; the later spec read still
    /// validates the market and fails closed on its own.
    fn warm_gtd_market<'a>(
        &'a self,
        _condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }

    fn prepare(
        &self,
        decision: &SizedDecision,
    ) -> impl std::future::Future<Output = Result<PreparedOrderEnvelope, String>> + Send;

    /// Cache-only advisory minimum. A cold, stale or contended cache is unknown;
    /// implementations must never fetch metadata or wait for a cache refresh.
    fn cached_gtd_minimum_order_size(&self, _condition_id: &str) -> Option<Decimal> {
        None
    }

    /// Reads a fresh ask sweep only for the single explicit no-FAK retry.
    /// The default is fail-closed so test or alternate factories cannot
    /// accidentally gain a price-chasing path.
    fn sweep_quote_for_no_fak_retry<'a>(
        &'a self,
        _token_id: &'a str,
        _target_shares: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<NoFakSweepQuote, String>> + Send + 'a>> {
        Box::pin(async { Err("no-FAK fresh-book sweep retry is unavailable".to_owned()) })
    }

    /// Validates that the fetched market is still open and returns the
    /// bounded GTD maker spec used by the post-only retry. The default is
    /// fail-closed so alternate factories cannot accidentally relax the
    /// "no maker order without a proven spec" invariant.
    fn market_spec_for_gtd<'a>(
        &'a self,
        _condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async { Err("market end lookup for GTD maker retry is unavailable".to_owned()) })
    }

    fn market_spec_until_close<'a>(
        &'a self,
        _condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async { Err("market close lookup unavailable".into()) })
    }

    /// Fetches the real-time best ask for `token_id` and returns just the
    /// price. Also used as an advisory read for FAK-first maker fallbacks;
    /// only maker-only execution fails closed on read errors. Caps GTD price
    /// when it is more favorable than the leader-derived ceiling. Distinct
    /// from `sweep_quote_for_no_fak_retry`: that helper answers a VWAP
    /// question for a dead FAK retry and is intentionally a different
    /// shape; this one answers a single-price question. Maker-only callers
    /// reject a failed read. FAK-first fallback callers retain the leader
    /// tick price when this advisory read is unavailable.
    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        _token_id: &'a str,
        _leader_price: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
        Box::pin(async {
            Err("best-ask lookup for maker-only execution is unavailable".to_owned())
        })
    }

    /// Signs the third, post-only GTD maker attempt. It receives the exact
    /// persisted sizing decision plus the independently fetched end time;
    /// implementations must retain both in the signed envelope.
    fn prepare_post_only_gtd_buy<'a>(
        &'a self,
        _decision: &'a SizedDecision,
        _expires_at: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        Box::pin(async { Err("post-only GTD maker retry is unavailable".to_owned()) })
    }

    fn prepare_post_only_gtd<'a>(
        &'a self,
        decision: &'a SizedDecision,
        expires_at: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        if decision.side == super::execute::Side::Buy {
            self.prepare_post_only_gtd_buy(decision, expires_at)
        } else {
            Box::pin(async { Err("post-only SELL construction unavailable".into()) })
        }
    }
}

pub trait SubmitAttemptMarker {
    /// Unknown marker implementations do not authorize cancellation writes.
    fn allows_repricing(&self) -> bool {
        false
    }

    fn mark_submitting<'a>(
        &'a self,
        pool: &'a SqlitePool,
        intent_id: i64,
        attempt_id: i64,
        now: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<(), OrchestrateError>> + Send + 'a>>;
}

/// The marker for a caller with no budget reservation of its own.
///
/// It still honours the admission gate when it is given one: the gate is a
/// property of "may this submission leave the process", not of "does this
/// caller reserve a budget", so a runner that builds this marker must still
/// be able to stop a submission that is already past dispatch.
#[derive(Debug, Clone, Default)]
pub struct StandardSubmitAttemptMarker {
    pub gate: Option<Arc<SupervisorGate>>,
}

impl SubmitAttemptMarker for StandardSubmitAttemptMarker {
    fn allows_repricing(&self) -> bool {
        submission_admitted(self.gate.as_deref())
    }

    fn mark_submitting<'a>(
        &'a self,
        pool: &'a SqlitePool,
        intent_id: i64,
        attempt_id: i64,
        now: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<(), OrchestrateError>> + Send + 'a>> {
        Box::pin(async move {
            if !submission_admitted(self.gate.as_deref()) {
                return Err(OrchestrateError::Persistent(
                    crate::copytrading::persistent::PersistentError::AdmissionClosed,
                ));
            }
            mark_attempt_submitting(pool, intent_id, attempt_id, now)
                .await
                .map_err(|error| match error {
                    ReconcileError::Database(ref message)
                        if message == super::venue_cash_cache::ADMISSION_CLOSED =>
                    {
                        OrchestrateError::Persistent(
                            crate::copytrading::persistent::PersistentError::AdmissionClosed,
                        )
                    }
                    _ => OrchestrateError::Reconcile(error),
                })
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrchestrateOutcome {
    Filled {
        filled_qty: Decimal,
    },
    /// A GTD or delayed FAK is accepted and awaits terminal evidence. Its
    /// reservation stays active; the next runner tick polls the exact order.
    Resting,
    /// The live-order read failed while the GTD is within its expiry margin.
    /// No order state or reservation changed; retry the read on the next tick.
    GtdLookupRetry {
        detail: String,
        remaining: chrono::Duration,
    },
    Uncertain,
    /// Account-level funds state is unknown (collateral balance or allowance
    /// could not be read strictly). Unlike token-scoped reconciliation this
    /// keeps the account circuit breaker: no token can be sized safely.
    AccountFundsUncertain(&'static str),
    NeedsReconcile(&'static str),
    Expired,
    Rejected,
    Blocked(&'static str),
    NotClaimed,
    /// The shared admission gate closed after this intent was dispatched but
    /// before it reached the venue boundary. Nothing was submitted, no
    /// reservation was taken, and the intent stays runnable.
    NotAdmitted,
}

/// Blast radius of an outcome. Only account-level funds uncertainty may latch
/// the account circuit breaker. Token/intent-scoped outcomes already opened a
/// reconciliation case and blocked their account/token, so other tokens keep
/// trading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultDomain {
    Account,
    Token,
}

impl OrchestrateOutcome {
    pub fn fault_domain(&self) -> FaultDomain {
        match self {
            Self::Uncertain | Self::AccountFundsUncertain(_) => FaultDomain::Account,
            _ => FaultDomain::Token,
        }
    }
}

/// Sizing failures that mean the account's cash or allowance state is unknown
/// rather than one token's state. Everything else (token position, policy
/// snapshots, state races) is isolated to the intent/token.
pub fn sizing_failure_outcome(reason: &'static str) -> OrchestrateOutcome {
    match reason {
        "strict collateral balance query failed" | "strict collateral allowance query failed" => {
            OrchestrateOutcome::AccountFundsUncertain(reason)
        }
        _ => OrchestrateOutcome::NeedsReconcile(reason),
    }
}

/// Retryable GTD lookup failures leave new work eligible; only account-level
/// uncertainty stops the tick before any further submission.
pub fn gtd_poll_requires_fuse(outcome: &OrchestrateOutcome) -> bool {
    outcome.fault_domain() == FaultDomain::Account
}

#[derive(Debug)]
pub enum OrchestrateError {
    Execute(ExecuteError),
    Reconcile(ReconcileError),
    Persistent(crate::copytrading::persistent::PersistentError),
    Prepare(String),
    Submit(SubmitError),
    Receipt(String),
}

impl std::fmt::Display for OrchestrateError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Execute(error) => write!(formatter, "{error}"),
            Self::Reconcile(error) => write!(formatter, "{error}"),
            Self::Persistent(error) => write!(formatter, "{error}"),
            Self::Prepare(error) => write!(formatter, "envelope prepare failed: {error}"),
            Self::Submit(error) => write!(formatter, "{error}"),
            Self::Receipt(error) => write!(formatter, "receipt mapping failed: {error}"),
        }
    }
}

impl std::error::Error for OrchestrateError {}

impl From<ExecuteError> for OrchestrateError {
    fn from(error: ExecuteError) -> Self {
        Self::Execute(error)
    }
}

impl From<ReconcileError> for OrchestrateError {
    fn from(error: ReconcileError) -> Self {
        Self::Reconcile(error)
    }
}

impl From<crate::copytrading::persistent::PersistentError> for OrchestrateError {
    fn from(error: crate::copytrading::persistent::PersistentError) -> Self {
        Self::Persistent(error)
    }
}

#[cfg(test)]
mod tests;
