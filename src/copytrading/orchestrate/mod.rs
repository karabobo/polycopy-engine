//! Walks one intent through the Phase 5 recovery matrix using already-tested
//! claim/size/prepare/submit primitives. Tests use fakes; they never contact
//! the venue.

pub(crate) mod continuation;
pub(crate) mod delayed_fak;
pub use delayed_fak::{resolve_isolated_fak, IsolatedFakResolution};
mod gtd_eligibility;
pub(crate) mod post_only_repricing;

use crate::copytrading::book_observation::{observe_book, BookObservation};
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
        intl_clob_exec::receipt_from_submitted_envelope,
        OrderReceipt,
    },
};

/// A fresh-book best ask for the single FAK retry after a deterministic
/// no-match.  This is deliberately one displayed level, never a depth sweep:
/// the retry may take only immediately available liquidity at the best ask.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct NoFakSweepQuote {
    pub limit_price: Decimal,
    pub visible_shares: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GtdMarketSpec {
    pub expires_at: DateTime<Utc>,
    pub tick_size: Decimal,
    pub minimum_order_size: Decimal,
    /// Sports kickoff from the venue market; `None` for non-game markets.
    pub game_start_time: Option<DateTime<Utc>>,
}

/// Venue lifetime that must remain between a pre-game GTD's expiry and kickoff.
pub const GAME_START_MARGIN: chrono::Duration = chrono::Duration::seconds(30);

/// Sports markets cancel every resting order at game start, after which the
/// order-by-ID lookup can stop serving it and the zero fill becomes unprovable
/// without chain evidence. A pre-game GTD therefore expires before kickoff;
/// orders placed after kickoff are not cancelled and keep the policy expiry.
/// The venue expires a GTD 60 seconds before its signed timestamp.
pub fn cap_before_game_start(
    mut spec: GtdMarketSpec,
    now: DateTime<Utc>,
) -> Result<GtdMarketSpec, String> {
    let Some(start) = spec.game_start_time else {
        return Ok(spec);
    };
    if start <= now {
        return Ok(spec);
    }
    let latest = start - GAME_START_MARGIN + chrono::Duration::seconds(60);
    if spec.expires_at <= latest {
        return Ok(spec);
    }
    if latest < now + GTD_MAKER_EXPIRY {
        return Err("game starts too soon for a pre-game GTD order".to_owned());
    }
    spec.expires_at = latest;
    Ok(spec)
}

/// Bounded resting lifetime for the post-only GTD maker retry. Deliberately
/// unrelated to `MarketResponse.end_date_iso`: that field is a day-level
/// placeholder for auto-generated recurring crypto slots, not the real
/// per-window resolution instant, so anchoring a maker order's expiry to it
/// leaves resting orders open far longer than intended (and, in some
/// genuinely-still-open markets, rejects the order outright). The value is
/// pinned above the venue's hard floor of 180 seconds (Polymarket rejects
/// GTD expirations closer than that with `"expiration is less than 180
/// seconds in the future"`), with a small margin to absorb clock skew and
/// the time between computing `expires_at` here and the venue receiving the
/// signed request. It remains short relative to a market's actual lifetime
/// (these are 5/15-minute crypto slots), so the original design goal --
/// bounded resting exposure, decoupled from the unreliable `end_date_iso`
/// field -- is unaffected.
pub const GTD_MAKER_EXPIRY: chrono::Duration = chrono::Duration::seconds(200);

/// Validates a freshly-fetched `MarketResponse` and derives the bounded GTD
/// maker spec used by the post-only retry. Pure: takes `now` explicitly so
/// callers (and tests) can pin the expected `expires_at`. The "is this
/// market still open?" question is answered by `closed`/`accepting_orders`,
/// not by `end_date_iso`, because the latter is not a reliable per-window
/// timestamp on Polymarket's recurring crypto slots.
pub fn derive_gtd_market_spec(
    market: &polymarket_client_sdk_v2::clob::types::response::MarketResponse,
    now: DateTime<Utc>,
) -> Result<GtdMarketSpec, String> {
    if market.closed || !market.accepting_orders {
        return Err(
            "market is closed or not accepting orders; refusing GTD maker order".to_owned(),
        );
    }
    if market.minimum_tick_size <= Decimal::ZERO {
        return Err("market end lookup returned invalid minimum_tick_size".to_owned());
    }
    if market.minimum_order_size <= Decimal::ZERO {
        return Err("market lookup returned invalid minimum_order_size".to_owned());
    }
    Ok(GtdMarketSpec {
        expires_at: now + GTD_MAKER_EXPIRY,
        tick_size: market.minimum_tick_size,
        minimum_order_size: market.minimum_order_size,
        game_start_time: market.game_start_time,
    })
}

/// Returns the lowest-displayed ask price from a fresh book, ignoring the
/// advertised size at that level. The maker-only execution path caps a
/// post-only GTD BUY at this value (when it is more favorable than the
/// leader-derived ceiling) so the resting order never crosses an existing
/// ask on arrival. Unlike `no_fak_sweep_quote`, this helper does NOT
/// validate against a target share count: the maker-only path is shares-
/// pinned by `SizeRatio` *or* `max_order_shares`, and the price is the
/// only thing the live book informs. Empty book returns `Ok(None)` so the
/// caller (orchestrate) can fail closed with a distinct message rather
/// than parsing a "no asks" error string.
pub fn best_ask_price<I>(asks: I) -> Result<Option<Decimal>, String>
where
    I: IntoIterator<Item = (Decimal, Decimal)>,
{
    let mut levels: Vec<_> = asks.into_iter().collect();
    levels.sort_by_key(|(price, _)| *price);
    let Some((price, size)) = levels.into_iter().next() else {
        return Ok(None);
    };
    if price <= Decimal::ZERO || price >= Decimal::ONE || size <= Decimal::ZERO {
        return Err("fresh order book contains an invalid best ask level".to_owned());
    }
    Ok(Some(price))
}

/// Returns the best valid displayed ask from a fresh book. `target_shares` is
/// retained as a mandatory positive guard for the fixed-share retry contract;
/// it must not influence the price ceiling, otherwise a thin book turns a
/// retry into an unbounded multi-level sweep.
pub fn no_fak_sweep_quote<I>(
    asks: I,
    target_shares: Decimal,
) -> Result<NoFakSweepQuote, String>
where
    I: IntoIterator<Item = (Decimal, Decimal)>,
{
    if target_shares <= Decimal::ZERO {
        return Err("fixed-share no-FAK retry has a non-positive target".to_owned());
    }

    let mut levels: Vec<_> = asks.into_iter().collect();
    levels.sort_by_key(|(price, _)| *price);
    let Some((price, size)) = levels.into_iter().next() else {
        return Err("fresh order book has no asks".to_owned());
    };
    if price <= Decimal::ZERO || price >= Decimal::ONE || size <= Decimal::ZERO {
        return Err("fresh order book contains an invalid ask level".to_owned());
    }
    Ok(NoFakSweepQuote {
        limit_price: price,
        visible_shares: size,
    })
}

/// Operator-facing live-run guard. Only the exact value `yes` enables venue
/// writes, matching the canary probe.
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
        &'a self, _condition_id: &'a str,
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

    fn prepare_post_only_gtd<'a>(&'a self,decision:&'a SizedDecision,expires_at:DateTime<Utc>)
        -> Pin<Box<dyn Future<Output=Result<PreparedOrderEnvelope,String>>+Send+'a>> {
        if decision.side==super::execute::Side::Buy {self.prepare_post_only_gtd_buy(decision,expires_at)}
        else {Box::pin(async {Err("post-only SELL construction unavailable".into())})}
    }
}

pub trait SubmitAttemptMarker {
    /// Unknown marker implementations do not authorize cancellation writes.
    fn allows_repricing(&self) -> bool { false }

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
        self.gate.as_ref().is_none_or(|gate| gate.admission_is_open())
    }

    fn mark_submitting<'a>(
        &'a self,
        pool: &'a SqlitePool,
        intent_id: i64,
        attempt_id: i64,
        now: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<(), OrchestrateError>> + Send + 'a>> {
        Box::pin(async move {
            if self.gate.as_ref().is_some_and(|gate| !gate.admission_is_open()) {
                return Err(OrchestrateError::Persistent(
                    crate::copytrading::persistent::PersistentError::AdmissionClosed,
                ));
            }
            mark_attempt_submitting(pool, intent_id, attempt_id, now)
                .await
                .map_err(|error|match error {
                    ReconcileError::Database(ref message) if message==super::shared_funding::ADMISSION_CLOSED =>
                        OrchestrateError::Persistent(crate::copytrading::persistent::PersistentError::AdmissionClosed),
                    _=>OrchestrateError::Reconcile(error),
                })
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrchestrateOutcome {
    Filled { filled_qty: Decimal },
    /// A GTD or delayed FAK is accepted and awaits terminal evidence. Its
    /// reservation stays active; the next runner tick polls the exact order.
    Resting,
    /// The live-order read failed while the GTD is within its expiry margin.
    /// No order state or reservation changed; retry the read on the next tick.
    GtdLookupRetry { detail: String, remaining: chrono::Duration },
    Uncertain,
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

/// Retryable GTD lookup failures leave new work eligible; unknown venue truth
/// requiring reconciliation stops the tick before any further submission.
pub fn gtd_poll_requires_fuse(outcome: &OrchestrateOutcome) -> bool {
    matches!(outcome, OrchestrateOutcome::Uncertain
        | OrchestrateOutcome::NeedsReconcile(_)
        | OrchestrateOutcome::Blocked(_))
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

/// Divide read-only accepted GTD polling from work that may submit. Polls
/// bypass the runnable-work reconciliation filter so a locked GTD fails
/// closed instead of disappearing while new work proceeds.
///
/// All accepted attempts are excluded from hot work. Mature FAK cooldowns
/// are filtered only after that exclusion, before they consume poll slots.
pub async fn list_runnable_intents_by_phase(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<(Vec<i64>, Vec<i64>), OrchestrateError> {
    let candidates: Vec<(i64, String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT ci.id, json_extract(oa.envelope_json, '$.order_type'), oa.submission_started_at, oa.last_polled_at FROM copy_intents ci JOIN order_attempts oa ON oa.intent_id = ci.id \
         WHERE ci.account_id = ? AND ci.status = 'in_progress' \
           AND oa.status = 'accepted' \
           AND json_extract(oa.envelope_json, '$.order_type') IN ('GTD', 'FAK') \
           AND oa.attempt_number = (SELECT MAX(latest.attempt_number) FROM order_attempts latest \
                                    WHERE latest.intent_id = ci.id) \
         ORDER BY oa.last_polled_at IS NOT NULL, oa.last_polled_at ASC, ci.id ASC",
    )
    .bind(account_id)
    .fetch_all(pool)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    let all_polls: Vec<i64> = candidates.iter().map(|row| row.0).collect();
    let blocked = super::execution_dependencies::blocked_for_account(pool, account_id)
        .await.map_err(ExecuteError::Database)?;
    let poll_ids: HashSet<i64> = all_polls.iter().copied().collect();
    let blocked_ids: HashSet<i64> = blocked.into_iter().collect();
    let work = list_runnable_intents(pool, account_id).await?.into_iter()
        .filter(|id| !poll_ids.contains(id) && !blocked_ids.contains(id)).collect();
    let now = Utc::now();
    let polls = candidates
        .into_iter()
        .filter(|(_, kind, submitted, last)| {
            kind != "FAK" || delayed_fak::poll_is_due(submitted.as_deref(), last.as_deref(), now)
        })
        .map(|row| row.0)
        .collect();
    Ok((polls, work))
}

/// `+ci.account_id` keeps SQLite on copy_intents_status (live rows only)
/// instead of the account-prefixed index, which walks the full history on
/// every scheduler round.
pub(crate) const RUNNABLE_INTENTS_SQL: &str = "SELECT ci.id FROM copy_intents ci \
         WHERE +ci.account_id = ? AND ci.status IN ('pending', 'in_progress') AND NOT EXISTS(SELECT 1 FROM market_entry_waits w WHERE w.intent_id=ci.id) \
           AND NOT EXISTS ( \
               SELECT 1 FROM copy_intents blocked \
               WHERE blocked.account_id = ci.account_id \
                 AND blocked.token_id = ci.token_id \
                 AND blocked.status = 'needs_reconcile' \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM reconciliation_cases rc \
               WHERE rc.account_id = ci.account_id \
                 AND rc.token_id = ci.token_id \
                 AND rc.resolved_at IS NULL \
           ) \
         -- A short decision window is a freshness bound, not a queueing
         -- hint. Token ordering can put an almost-expired intent behind an
         -- unrelated, later-deadline token and make expiry deterministic
         -- during a burst. Null is last for legacy/corrupt rows; normal
         -- planned intents always carry a durable deadline.
         ORDER BY CASE WHEN ci.decision_deadline_at IS NULL THEN 1 ELSE 0 END, \
                  ci.decision_deadline_at ASC, ci.id ASC";

pub async fn list_runnable_intents(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<Vec<i64>, OrchestrateError> {
    super::market_slots::refresh_waiters(pool, account_id)
        .await
        .map_err(ExecuteError::Database)?;
    sqlx::query_scalar(RUNNABLE_INTENTS_SQL)
        .bind(account_id)
        .fetch_all(pool)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))
}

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

async fn record_gtd_poll(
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
struct AttemptRow {
    id: i64,
    status: String,
    envelope: PreparedOrderEnvelope,
}

/// Claims, sizes, prepares (at most once per attempt), and walks the
/// submission recovery matrix for one intent.
pub async fn execute_one_intent<B, E, F, H>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    trade_history: &H,
    intent_id: i64,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    H: StrictTradeHistoryReader,
{
    execute_one_intent_with_marker(
        pool,
        balance_reader,
        execution,
        envelopes,
        trade_history,
        &StandardSubmitAttemptMarker::default(),
        intent_id,
        now,
    )
    .await
}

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
type PrefetchedMakerBook = (super::plan::PolicySnapshot, Result<BookObservation, String>);

async fn prefetch_maker_book<F: EnvelopeFactory>(pool: &SqlitePool, envelopes: &F, claimed: &ClaimedIntent) -> Option<PrefetchedMakerBook> {
    // Advisory read only: sizing remains authoritative for policy errors and gates.
    let policy = super::execute::load_policy_snapshot(pool, claimed.intent_id).await.ok()?;
    if !super::strategy::post_only(policy.execution_strategy.as_deref(),policy.maker_only,claimed.side).ok()? {return None;}
    let _span = super::timing::span(super::timing::Stage::Book);
    let book = envelopes.fetch_best_ask_for_maker_only(&claimed.token_id, claimed.leader_price).await;
    Some((policy, book))
}

async fn market_spec_for_intent<F: EnvelopeFactory>(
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
    let policy: super::plan::PolicySnapshot =
        serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    let spec = match policy.gtd_expiry_mode.as_deref() {
        Some("market_close") if policy.gtd_duration_seconds.is_none() => {
            envelopes.market_spec_until_close(condition).await?
        }
        None | Some("fixed_200s") => {
            let mut spec = envelopes.market_spec_for_gtd(condition).await?;
            if let Some(seconds) = policy.gtd_duration_seconds {
                spec.expires_at = super::strategy::fixed_gtd_expiration(seconds, Utc::now())?;
            }
            spec
        }
        Some(_) => return Err("invalid or conflicting GTD expiry policy snapshot".into()),
    };
    cap_before_game_start(spec, Utc::now())
}

async fn prepare_maker_only_envelope<F>(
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
            "maker-only GTD requires a positive share quantity with at most two decimals".to_owned(),
        ));
    }
    let market_span = super::timing::span(super::timing::Stage::Market);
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
            let policy = super::execute::load_policy_snapshot(pool, claimed.intent_id).await
                .map_err(|error| MakerOnlyError::Prepare(error.to_string()))?;
            let _span = super::timing::span(super::timing::Stage::Book);
            (policy, envelopes.fetch_best_ask_for_maker_only(&decision.token_id, leader_price).await)
        }
    };
    if policy.execution_strategy.as_deref() == Some("post_only_gtd_v1") {
        if let Some(expiry) = sqlx::query_scalar::<_, String>("SELECT original_expiry FROM post_only_repricing WHERE intent_id=?")
            .bind(claimed.intent_id).fetch_optional(pool).await.map_err(|e|MakerOnlyError::Prepare(e.to_string()))? {
            market.expires_at = expiry.parse().map_err(|_|MakerOnlyError::Prepare("invalid original GTD expiry".into()))?;
        }
    }
    let book = book.map_err(MakerOnlyError::BestAsk)?;
    let is_buy=decision.side==super::execute::Side::Buy;
    let opposite=if is_buy {book.best_ask} else {book.best_bid}
        .ok_or_else(||MakerOnlyError::BestAsk("order book lacks the required opposite side".into()))?;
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
    let maker_price = if !is_buy || policy.execution_strategy.as_deref()==Some("post_only_gtd_v1") {
        let age=Utc::now()-book.fetched_at;
        if age<chrono::Duration::zero() || age>chrono::Duration::seconds(2) {return Err(MakerOnlyError::BestAsk("post-only book is stale".into()));}
        super::strategy::MakerPrice {side:decision.side,limit:decision.limit_price,opposite,tick:market.tick_size,
            min:policy.min_price.parse().map_err(|_|MakerOnlyError::Prepare("invalid policy floor".into()))?,
            max:policy.max_price.parse().map_err(|_|MakerOnlyError::Prepare("invalid policy ceiling".into()))?}
            .resolve().map_err(MakerOnlyError::Prepare)?
    } else {(ceiling / market.tick_size).floor() * market.tick_size};
    if maker_price <= Decimal::ZERO || maker_price >= Decimal::ONE {
        return Err(MakerOnlyError::Prepare(
            "no positive tick-aligned maker price below the best ask".to_owned(),
        ));
    }
    let exact_cost = (decision.qty * maker_price).normalize();
    if is_buy && decision.buy_budget.is_none_or(|reserved| exact_cost > reserved) {
        return Err(MakerOnlyError::Prepare(
            "maker-only GTD cost exceeds persisted buy budget".to_owned(),
        ));
    }
    let floor_max = policy.maker_floor_below_leader.as_deref().filter(|_|is_buy)
        .map(str::parse::<Decimal>).transpose()
        .map_err(|error| MakerOnlyError::Prepare(format!("invalid maker floor snapshot: {error}")))?;
    let gap = leader_price - maker_price;
    let floor_verdict = floor_max.map(|max| {
        if gap <= max { "pass" }
        else if policy.maker_floor_mode.as_deref() == Some("enforce") { "skipped" }
        else { "would_skip" }
    });
    let observation = MakerBookSnapshot {
        book, leader_price, limit_price: decision.limit_price, maker_price,
        floor_max, floor_verdict,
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
    let mut tx=pool.begin_with("BEGIN IMMEDIATE").await.map_err(|e|MakerOnlyError::Prepare(e.to_string()))?;
    if !continuation::deadline_open(&mut tx,claimed.intent_id,Utc::now()).await.map_err(MakerOnlyError::Prepare)? {return Err(MakerOnlyError::Expired);}
    let changed=sqlx::query("UPDATE copy_intents SET execution_price_usdc=?,execution_notional_usdc=?,planned_fee_usdc='0',tick_size=?,execution_tif='GTD',gtd_expires_at=?
        WHERE id=? AND status='in_progress'")
        .bind(maker_price.to_string()).bind(exact_cost.to_string()).bind(market.tick_size.to_string())
        .bind(market.expires_at.to_rfc3339()).bind(claimed.intent_id).execute(&mut *tx).await.map_err(|e|MakerOnlyError::Prepare(e.to_string()))?;
    if changed.rows_affected()!=1 {return Err(MakerOnlyError::Expired);}
    super::shared_funding::reserve_decision_with_conn(&mut tx,claimed.intent_id,if is_buy {exact_cost} else {Decimal::ZERO},Utc::now().timestamp_millis())
        .await.map_err(|message| if message == super::shared_funding::ADMISSION_CLOSED {
            MakerOnlyError::AdmissionClosed
        } else {
            MakerOnlyError::Prepare(message)
        })?;
    if policy.execution_strategy.as_deref() == Some("post_only_gtd_v1") {
        sqlx::query("INSERT OR IGNORE INTO post_only_repricing(intent_id,original_qty,original_limit,original_budget,original_expiry,last_action_ms) VALUES(?,?,?,?,?,?)")
            .bind(claimed.intent_id).bind(decision.qty.to_string()).bind(decision.limit_price.to_string())
            .bind(decision.buy_budget.unwrap_or(Decimal::ZERO).to_string()).bind(market.expires_at.to_rfc3339())
            .bind(now.timestamp_millis()).execute(&mut *tx).await.map_err(|e|MakerOnlyError::Prepare(e.to_string()))?;
    }
    tx.commit().await.map_err(|e|MakerOnlyError::Prepare(e.to_string()))?;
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

async fn record_maker_book_best_effort(pool: &SqlitePool, intent_id: i64, maker: &MakerBookSnapshot) {
    let book = &maker.book;
    let Some(best_ask) = book.best_ask else { return };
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
        Err(_) => eprintln!("maker book snapshot intent {intent_id} timed out; proceeding without it"),
    }
}

/// The successful output of `prepare_maker_only_envelope`. Carries the
/// envelope plus the market-end expiry that drove it (so the caller's
/// `persist_expected_venue_order_id` step doesn't have to re-derive the
/// same value from a second market lookup).
struct MakerOnlyEnvelope {
    envelope: PreparedOrderEnvelope,
    observation: MakerBookSnapshot,
    #[allow(dead_code)]
    market_expires_at: DateTime<Utc>,
}

#[derive(Debug)]
struct MakerBookSnapshot {
    book: BookObservation,
    leader_price: Decimal,
    limit_price: Decimal,
    maker_price: Decimal,
    floor_max: Option<Decimal>,
    floor_verdict: Option<&'static str>,
}

impl MakerBookSnapshot {
    fn log_shadow(&self, intent_id: i64, attempt: i64) {
        if self.floor_verdict == Some("would_skip") {
            eprintln!("maker floor shadow: intent {} attempt {} leader={} maker={} best_ask={} gap={} max={} would_skip=true",
                intent_id, attempt, self.leader_price, self.maker_price,
                self.book.best_ask.expect("priced book has ask"), self.leader_price - self.maker_price,
                self.floor_max.expect("floor verdict requires max"));
        }
    }

    fn rejection_reason(&self) -> String {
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
enum MakerOnlyError {
    BelowLeaderFloor(Box<MakerBookSnapshot>),
    MarketSpec(String),
    BestAsk(String),
    Prepare(String),
    Expired,
    /// Shared-funding admission closed before the pre-sign decision was
    /// persisted. A refusal to act now, never a durable rejection.
    AdmissionClosed,
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_one_intent_with_marker<B, E, F, H, M>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    trade_history: &H,
    marker: &M,
    intent_id: i64,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    H: StrictTradeHistoryReader,
    M: SubmitAttemptMarker,
{
    super::timing::instrument(
        pool,
        intent_id,
        Box::pin(execute_instrumented_intent(
            pool,
            balance_reader,
            execution,
            envelopes,
            trade_history,
            marker,
            intent_id,
            now,
        )),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn execute_instrumented_intent<B, E, F, H, M>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    trade_history: &H,
    marker: &M,
    intent_id: i64,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    H: StrictTradeHistoryReader,
    M: SubmitAttemptMarker,
{
    if token_has_open_reconciliation_lock(pool, intent_id).await? {
        return Ok(OrchestrateOutcome::Blocked(
            "account/token needs reconciliation",
        ));
    }

    let waiting: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM market_entry_waits WHERE intent_id=?)")
            .bind(intent_id)
            .fetch_one(pool)
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?;
    if waiting || super::execution_dependencies::waiting(pool, intent_id)
        .await.map_err(ExecuteError::Database)? {
        crate::venue::telemetry::checkpoint("execution_dependency_wait");
        return Ok(OrchestrateOutcome::NotAdmitted);
    }

    let account: i64 = sqlx::query_scalar("SELECT account_id FROM copy_intents WHERE id=?")
        .bind(intent_id)
        .fetch_one(pool)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    let attempt = load_latest_attempt(pool, intent_id).await?;
    if !super::shared_funding::admission_open(pool, account)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error)))?
        && !attempt.as_ref().is_some_and(|attempt| {
            matches!(attempt.status.as_str(), "submitting" | "uncertain" | "accepted" | "finalized")
        })
    {
        return Ok(OrchestrateOutcome::NotAdmitted);
    }
    // Closed funding admission permits only the query/finalize arms of the
    // recovery matrix. Prepared and rejected attempts cannot reach a writer.

    let Some(claimed) = claim_or_resume_intent(pool, intent_id).await? else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };
    match claimed.side {
        super::execute::Side::Buy => super::timing::mark_buy(),
        super::execute::Side::Sell => super::timing::mark_sell(),
    }

    if let Some(attempt) = attempt {
        return walk_existing_attempt(
            pool,
            balance_reader,
            execution,
            envelopes,
            trade_history,
            marker,
            &claimed,
            attempt,
            now,
        )
        .await;
    }

    // Start advisory token lookups alongside sizing's strict collateral read.
    // Sizing keeps its original gate order and remains the only decision writer.
    let (sizing, book, _) = tokio::join!(
        async {
            let _span = super::timing::span(super::timing::Stage::Sizing);
            size_and_reserve(pool, balance_reader, &claimed).await
        },
        prefetch_maker_book(pool, envelopes, &claimed),
        async {
            if claimed.side == super::execute::Side::Buy && claimed.existing_decision.is_none() {
                let _span = super::timing::span(super::timing::Stage::MetadataWarm);
                let _ = tokio::time::timeout(
                    std::time::Duration::from_millis(500),
                    envelopes.warm_metadata(&claimed.token_id, &claimed.condition_id),
                ).await;
            }
        },
    );
    let decision = match sizing? {
        SizingOutcome::Decision(decision) => decision,
        SizingOutcome::NeedsReconcile(reason) => {
            open_execute_case(pool, &claimed, reason).await?;
            return Ok(OrchestrateOutcome::NeedsReconcile(reason));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(OrchestrateOutcome::Expired);
        }
        SizingOutcome::AdmissionClosed => return Ok(OrchestrateOutcome::NotAdmitted),
        // FUND-10: a cold or stale venue cash cache refuses this order
        // for now. It is recoverable, it is not a fault, and the intent
        // stays runnable. The background worker refreshes the cache; the
        // executor never falls back to a synchronous venue read.
        SizingOutcome::CashCacheNotReady(reason) => {
            super::venue_cash_cache::request_refresh();
            let intent_id = claimed.intent_id;
            eprintln!(
                "intent {intent_id}: venue cash cache is not ready ({reason}); no order was \
                 prepared and no venue request was made"
            );
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        SizingOutcome::Rejected(reason) => {
            if matches!(reason,
                "same-market balancing buy budget exceeds available collateral"
                | "fixed tier buy budget exceeds available collateral"
                | "fixed tier buy principal plus fee exceeds available collateral"
                | "size_ratio buy budget exceeds available collateral"
                | "fixed-share buy budget exceeds available collateral"
                | "concurrent reservations consumed the available collateral") && super::execution_dependencies::cash_may_be_released(pool, claimed.intent_id)
                .await.map_err(ExecuteError::Database)? {
                crate::venue::telemetry::checkpoint("pending_cash_wait");
                return Ok(OrchestrateOutcome::NotAdmitted);
            }
            reject_pre_submit_intent(pool, claimed.intent_id, reason).await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
        SizingOutcome::RejectedDetail(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
    };

    let envelope = if decision.maker_only {
        match prepare_maker_only_envelope(envelopes, pool, &claimed, &decision, now, book).await {
            Err(MakerOnlyError::BelowLeaderFloor(observation)) => {
                reject_pre_submit_intent(pool, intent_id, &observation.rejection_reason()).await?;
                record_maker_book_best_effort(pool, intent_id, &observation).await;
                return Ok(OrchestrateOutcome::Rejected);
            }
            Ok(maker) => {
                let attempt_number = next_attempt_number(pool, intent_id).await?;
                maker.observation.log_shadow(intent_id, attempt_number);
                load_or_prepare_attempt(pool, intent_id, attempt_number, &maker.envelope)
                    .await?;
                let attempt = load_latest_attempt(pool, intent_id).await?.ok_or_else(|| {
                    OrchestrateError::Execute(ExecuteError::Database(
                        "missing attempt after maker-only preparation".into(),
                    ))
                })?;
                persist_expected_venue_order_id(
                    pool,
                    intent_id,
                    attempt.id,
                    &attempt.envelope,
                )
                .await?;
                let outcome = submit_prepared(pool, execution, marker, intent_id, attempt, now).await;
                record_maker_book_best_effort(pool, intent_id, &maker.observation).await;
                return outcome;
            }
            Err(MakerOnlyError::Expired) => {
                cancel_expired_intent(pool, claimed.intent_id).await?;
                return Ok(OrchestrateOutcome::Expired);
            }
            Err(MakerOnlyError::AdmissionClosed) => {
                return Ok(OrchestrateOutcome::NotAdmitted)
            }
            Err(MakerOnlyError::MarketSpec(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    intent_id,
                    &format!("maker-only GTD market-end lookup failed: {detail}"),
                )
                .await?;
                return Ok(OrchestrateOutcome::Rejected);
            }
            Err(MakerOnlyError::BestAsk(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    intent_id,
                    &format!("maker-only best-ask lookup failed: {detail}"),
                )
                .await?;
                return Ok(OrchestrateOutcome::Rejected);
            }
            Err(MakerOnlyError::Prepare(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    intent_id,
                    &format!("maker-only envelope preparation failed: {detail}"),
                )
                .await?;
                return Ok(OrchestrateOutcome::Rejected);
            }
        }
    } else {
        match envelopes.prepare(&decision).await {
            Ok(envelope) => envelope,
            Err(detail) => {
                // No request has crossed the venue boundary: the decision is
                // reserved but signing/preparation failed locally. Release the
                // reservation atomically with a durable pre-submit rejection;
                // never strand an in_progress intent or propagate an error that
                // a runner might blindly retry.
                reject_pre_submit_intent(
                    pool,
                    intent_id,
                    &format!("envelope preparation failed: {detail}"),
                )
                .await?;
                return Ok(OrchestrateOutcome::Rejected);
            }
        }
    };
    let attempt_number = next_attempt_number(pool, intent_id).await?;
    load_or_prepare_attempt(pool, intent_id, attempt_number, &envelope).await?;
    let attempt = load_latest_attempt(pool, intent_id).await?.ok_or_else(|| {
        OrchestrateError::Execute(ExecuteError::Database(
            "missing attempt after prepare".into(),
        ))
    })?;
    persist_expected_venue_order_id(pool, intent_id, attempt.id, &attempt.envelope).await?;
    let (outcome, book) = submit_with_fallback_book(pool, execution, marker, envelopes, &claimed, attempt.clone(), now).await?;
    maybe_retry_no_fak_once(
        pool,
        balance_reader,
        execution,
        envelopes,
        marker,
        &claimed,
        &attempt,
        outcome,
        now,
        book,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn walk_existing_attempt<B, E, F, H, M>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    trade_history: &H,
    marker: &M,
    claimed: &ClaimedIntent,
    attempt: AttemptRow,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    H: StrictTradeHistoryReader,
    M: SubmitAttemptMarker,
{
    if attempt.envelope.order_type == "FAK"
        && attempt.status == "finalized"
        && continuation::scheduled(pool, claimed.intent_id).await?
    {
        if !super::shared_funding::admission_open(pool, claimed.account_id)
            .await
            .map_err(ExecuteError::Database)?
        {
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        return submit_post_only_gtd_after_initial_no_fak(
            pool,
            balance_reader,
            execution,
            envelopes,
            marker,
            claimed,
            now,
            None,
        )
        .await;
    }
    if attempt.envelope.order_type == "FAK" && attempt.status == "accepted" {
        return match delayed_fak::fetch(pool, execution, claimed.intent_id).await? {
            Some(fetched) => delayed_fak::apply(pool, fetched, now).await,
            None => Ok(OrchestrateOutcome::NotClaimed),
        };
    }
    if attempt.envelope.order_type == "GTD" && attempt.status == "accepted" {
        // The same fetch/apply split as the poll path: the venue lookup is
        // the only network call here, and the apply half owns every write.
        let order_id = attempt.envelope.expected_taker_order_id.clone();
        let observation = execution
            .order_for_receipt(&crate::venue::types::OrderId(order_id.clone()))
            .await;
        return post_only_repricing::apply_with_repricing(
            pool, balance_reader, execution, envelopes, marker,
            GtdStatusFetch {
                intent_id: claimed.intent_id,
                attempt_id: attempt.id,
                order_id,
                observed_at: Utc::now(),
                observation,
            },
            now,
        )
        .await;
    }
    if let Some(outcome) = post_only_repricing::resume_ready(
        pool, balance_reader, execution, envelopes, marker, claimed, now).await? {
        return Ok(outcome);
    }
    let window_count = attempts_in_window(pool, claimed.intent_id).await?;
    match permitted_recovery_action(&attempt.status, true, window_count) {
        RecoveryAction::MarkSubmittingThenSubmit => {
            let (outcome, book) = submit_with_fallback_book(
                pool, execution, marker, envelopes, claimed, attempt.clone(), now,
            ).await?;
            maybe_retry_no_fak_once(
                pool,
                balance_reader,
                execution,
                envelopes,
                marker,
                claimed,
                &attempt,
                outcome,
                now,
                book,
            )
            .await
        }
        RecoveryAction::QueryFirst => {
            query_first(
                pool,
                execution,
                trade_history,
                claimed.intent_id,
                attempt,
                now,
            )
            .await
        }
        RecoveryAction::ReconcileOrFinalize => {
            reconcile_or_finalize(pool, execution, claimed.intent_id, attempt).await
        }
        RecoveryAction::MayPrepareNewAttempt => {
            if is_explicit_no_fak_rejection(pool, attempt.id).await? {
                return maybe_retry_no_fak_once(
                    pool,
                    balance_reader,
                    execution,
                    envelopes,
                    marker,
                    claimed,
                    &attempt,
                    OrchestrateOutcome::Rejected,
                    now,
                    None,
                )
                .await;
            }
            match prepare_new_attempt(pool, balance_reader, envelopes, claimed, now).await? {
                RetryPreparation::Prepared => {}
                RetryPreparation::Expired => return Ok(OrchestrateOutcome::Expired),
                RetryPreparation::Rejected => return Ok(OrchestrateOutcome::Rejected),
                RetryPreparation::NotAdmitted => return Ok(OrchestrateOutcome::NotAdmitted),
            }
            let attempt = load_latest_attempt(pool, claimed.intent_id)
                .await?
                .ok_or_else(|| {
                    OrchestrateError::Execute(ExecuteError::Database(
                        "missing attempt after retry prepare".into(),
                    ))
                })?;
            persist_expected_venue_order_id(pool, claimed.intent_id, attempt.id, &attempt.envelope)
                .await?;
            submit_prepared(pool, execution, marker, claimed.intent_id, attempt, now).await
        }
        RecoveryAction::Blocked(reason) => {
            open_reconciliation_case(
                pool,
                claimed.intent_id,
                Some(attempt.id),
                "blocked_recovery",
                reason,
            )
            .await?;
            Ok(OrchestrateOutcome::Blocked(reason))
        }
    }
}

/// Matching is provisional. Keep the original obligation until all members
/// settle; a failed member requires independent reconciliation, never a smaller
/// replacement allowance or a replay of a guessed final receipt.
async fn defer_unsettled_gtd(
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

async fn gtd_settlement_wait(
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

async fn poll_resting_gtd(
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

async fn poll_resting_gtd_inner(
    pool: &SqlitePool,
    fetched: GtdStatusFetch,
    attempt: AttemptRow,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let GtdStatusFetch {
        intent_id, observation, ..
    } = fetched;
    // A failed order lookup during the signed GTD lifetime proves neither
    // a fill nor a zero fill. Keep the accepted attempt and its reservation;
    // subsequent ticks may retry the read, but must never resubmit the order.
    // Only after expiry plus settlement margin may a persistent lookup error
    // escalate to operator reconciliation.
    let ws = if observation.is_err() {
        super::user_feedback::gtd_ws_terminal(pool, attempt.id, &["accepted"])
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
            let expiry = attempt.envelope.expires_at.as_deref()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&Utc));
            if let Some(deadline) = expiry.and_then(|end| end.checked_add_signed(chrono::Duration::minutes(5))) {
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
            let transitioned = mark_attempt_gtd_lookup_failed(
                pool,
                intent_id,
                attempt.id,
                &failure_detail,
            )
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
        super::feedback::record_with_conn(
            &mut tx,
            intent_id,
            attempt.id,
            "order_query",
            super::feedback::Feedback {
                execution: if state.size_matched > Decimal::ZERO {
                    super::feedback::ExecutionState::Matched
                } else {
                    super::feedback::ExecutionState::Accepted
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
        match finalize_gtd_receipt(pool, intent_id, attempt.id, &receipt, &state.gtd_settlement).await {
            Err(ExecuteError::SettlementPending) => return gtd_settlement_wait(pool, intent_id, &attempt, now, false).await,
            result => result?,
        }
        return Ok(OrchestrateOutcome::Filled {
            filled_qty: state.size_matched,
        });
    }
    if state.size_matched < Decimal::ZERO || !matches!(
        state.status.trim().to_ascii_lowercase().as_str(), "cancelled" | "canceled" | "expired") {
        let mut tx = pool.begin().await
            .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
        sqlx::query("UPDATE order_attempts SET status = 'uncertain', failure_detail = 'GTD terminal status contradicts zero matched', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ? AND status = 'accepted'")
            .bind(attempt.id).execute(&mut *tx).await
            .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&mut *tx).await
            .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) SELECT account_id, token_id, id, ?, 'unknown_submission', 'GTD terminal status contradicts zero matched' FROM copy_intents WHERE id = ? AND NOT EXISTS (SELECT 1 FROM reconciliation_cases WHERE order_attempt_id = ? AND case_type = 'unknown_submission' AND resolved_at IS NULL)")
            .bind(attempt.id).bind(intent_id).bind(attempt.id).execute(&mut *tx).await
            .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
        tx.commit().await.map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
        return Ok(OrchestrateOutcome::Uncertain);
    }
    // A terminal zero-fill GTD has reached its venue expiry/cancellation.
    // No submission ambiguity remains, so release its reservation atomically
    // with the terminal local state rather than treating it as a failed FAK.
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    if !super::user_feedback::verify_gtd_members(&mut tx, attempt.id, Decimal::ZERO, &state.gtd_settlement)
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?
    {
        tx.rollback().await.map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
        return gtd_settlement_wait(pool, intent_id, &attempt, now, false).await;
    }
    super::feedback::record_with_conn(
        &mut tx,
        intent_id,
        attempt.id,
        "order_query",
        super::feedback::Feedback {
            execution: super::feedback::ExecutionState::Closed,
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
        &mut tx, attempt.id, "GTD ended with zero fill",
    ).await?;
    super::market_slots::release_if_unused(&mut tx,intent_id).await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?;
    tx.commit()
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    Ok(OrchestrateOutcome::Expired)
}

fn is_terminal_gtd_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "matched" | "filled" | "confirmed" | "mined" | "cancelled" | "canceled" | "expired"
    )
}

enum RetryPreparation {
    Prepared,
    Expired,
    Rejected,
    /// Admission closed before anything was persisted. Nothing is rejected;
    /// the prepared attempt stays for a later round.
    NotAdmitted,
}

/// Only an explicitly rejected post-only crossing can request an early round.
/// The next round still reclaims the intent and runs every normal execution gate.
pub async fn immediate_crossing_retry(pool: &SqlitePool, intent_id: i64) -> Result<bool, OrchestrateError> {
    let Some(attempt) = load_latest_attempt(pool, intent_id).await? else { return Ok(false); };
    if attempt.envelope.order_type != "GTD" || attempt.status != "rejected" { return Ok(false); }
    if permitted_recovery_action(&attempt.status, true, attempts_in_window(pool, intent_id).await?) != RecoveryAction::MayPrepareNewAttempt { return Ok(false); }
    let eligible: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM order_attempts a JOIN copy_intents i ON i.id = a.intent_id WHERE a.id = ? AND i.status = 'in_progress' AND a.failure_detail LIKE '%post-only%' AND a.failure_detail LIKE '%order crosses book%' AND (i.decision_deadline_at IS NULL OR i.decision_deadline_at > ?))"
    ).bind(attempt.id).bind(Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .fetch_one(pool).await.map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    Ok(eligible != 0)
}

async fn is_explicit_no_fak_rejection(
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

async fn no_fak_rejection_count(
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
async fn maybe_retry_no_fak_once<B, E, F, M>(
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
async fn submit_post_only_gtd_after_initial_no_fak<B, E, F, M>(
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
    if let Some(outcome) = prepare_fallback_gtd(pool, balance_reader, envelopes, claimed, now, book).await? {
        return Ok(outcome);
    }
    let attempt = load_latest_attempt(pool, claimed.intent_id).await?.ok_or_else(|| {
        OrchestrateError::Prepare("missing prepared fallback GTD".into())
    })?;
    persist_expected_venue_order_id(pool, claimed.intent_id, attempt.id, &attempt.envelope).await?;
    submit_prepared(pool, execution, marker, claimed.intent_id, attempt, now).await
}

/// Rejection reason when a FAK-to-GTD fallback has no fresh best ask.
pub(crate) const FALLBACK_NEEDS_FRESH_ASK: &str = "post-only GTD fallback needs a fresh best ask";

async fn prepare_fallback_gtd<B: StrictAccountBalanceReader, F: EnvelopeFactory>(
    pool: &SqlitePool, balance_reader: &B, envelopes: &F, claimed: &ClaimedIntent,
    now: DateTime<Utc>, book: Option<Result<BookObservation, String>>,
) -> Result<Option<OrchestrateOutcome>, OrchestrateError> {
    let _prepare_span = super::timing::span(super::timing::Stage::FallbackPrepare);
    let Some(retry_claimed) = claim_or_resume_intent(pool, claimed.intent_id).await? else {
        return Ok(Some(OrchestrateOutcome::NotClaimed));
    };
    if !continuation::deadline_open(&mut *pool.acquire().await.map_err(|e|ExecuteError::Database(e.to_string()))?, claimed.intent_id, Utc::now()).await.map_err(ExecuteError::Database)? {
        cancel_expired_intent(pool, claimed.intent_id).await?;
        return Ok(Some(OrchestrateOutcome::Expired));
    }
    if retry_claimed.side == super::execute::Side::Sell {
        return prepare_sell_fallback(pool,balance_reader,envelopes,&retry_claimed,now).await;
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
    let original_qty: Option<String> = if retry_claimed.side == super::execute::Side::Buy {
        sqlx::query_scalar(
            "SELECT json_extract(envelope_json, '$.size') FROM order_attempts WHERE intent_id=? AND json_extract(envelope_json, '$.order_type')='FAK' ORDER BY attempt_number LIMIT 1",
        ).bind(claimed.intent_id).fetch_optional(pool).await
            .map_err(|error| ExecuteError::Database(error.to_string()))?
    } else { None };
    let original_qty = original_qty.map(|qty| qty.parse::<Decimal>()
        .map_err(|_| ExecuteError::InvalidDecimal("original FAK size"))).transpose()?;
    let eligibility = if retry_claimed.side == super::execute::Side::Buy {
        gtd_eligibility::cached_eligibility(envelopes, &retry_claimed.condition_id, original_qty)
    } else {
        gtd_eligibility::GtdEligibility::Unknown
    };
    if let Some(reason) = eligibility.reason() {
        reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
        return Ok(OrchestrateOutcome::Rejected);
    }
    let target_qty = original_qty.unwrap_or(target_qty);
    let market_span = super::timing::span(super::timing::Stage::FallbackMarket);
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
            let _span = super::timing::span(super::timing::Stage::FallbackBookWait);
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
    let reprice_span = super::timing::span(super::timing::Stage::FallbackReprice);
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
            return Ok(OrchestrateOutcome::NeedsReconcile(reason));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(OrchestrateOutcome::Expired);
        }
        SizingOutcome::AdmissionClosed => return Ok(OrchestrateOutcome::NotAdmitted),
        // FUND-10: a cold or stale venue cash cache refuses this order
        // for now. It is recoverable, it is not a fault, and the intent
        // stays runnable. The background worker refreshes the cache; the
        // executor never falls back to a synchronous venue read.
        SizingOutcome::CashCacheNotReady(reason) => {
            super::venue_cash_cache::request_refresh();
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
    if !continuation::deadline_open(&mut tx, claimed.intent_id, Utc::now())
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
    let build_span = super::timing::span(super::timing::Stage::FallbackBuild);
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
    Ok(if outcome == OrchestrateOutcome::Resting { None } else { Some(outcome) })
}

/// Continue the original SELL quantity, bounded by its leader lot and the
/// strict account balance. No other leader's inventory enters this order.
async fn prepare_sell_fallback<B: StrictAccountBalanceReader, F: EnvelopeFactory>(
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
    let qty = super::execute::round_order_qty_down(qty.min(available).min(lot));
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

fn floor_to_valid_maker_price(
    price_cap: Decimal,
    tick_size: Decimal,
    _qty: Decimal,
) -> Result<Decimal, OrchestrateError> {
    if price_cap <= Decimal::ZERO || price_cap >= Decimal::ONE || tick_size <= Decimal::ZERO {
        return Err(OrchestrateError::Prepare("invalid FAK price limit or market tick for GTD maker order".to_owned()));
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
        return Err(OrchestrateError::Prepare("no positive tick-aligned maker price at or below the original FAK limit".to_owned()));
    }
    Ok(price.normalize())
}

async fn prepare_new_attempt<B, F>(
    pool: &SqlitePool,
    balance_reader: &B,
    envelopes: &F,
    claimed: &ClaimedIntent,
    now: DateTime<Utc>,
) -> Result<RetryPreparation, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    F: EnvelopeFactory,
{
    if (claimed.side == super::execute::Side::Buy && no_fak_rejection_count(pool, claimed.intent_id).await? > 0)
        || continuation::scheduled(pool, claimed.intent_id).await?
    {
        return match prepare_fallback_gtd(pool, balance_reader, envelopes, claimed, now, None)
            .await?
        {
            None => Ok(RetryPreparation::Prepared),
            Some(OrchestrateOutcome::Expired) => Ok(RetryPreparation::Expired),
            Some(OrchestrateOutcome::NeedsReconcile(reason)) => Err(OrchestrateError::Prepare(reason.into())),
            Some(OrchestrateOutcome::NotAdmitted) => Ok(RetryPreparation::NotAdmitted),
            Some(_) => Ok(RetryPreparation::Rejected),
        };
    }
    let (sizing, book) = tokio::join!(
        size_and_reserve(pool, balance_reader, claimed),
        prefetch_maker_book(pool, envelopes, claimed),
    );
    let decision = match sizing? {
        SizingOutcome::Decision(decision) => decision,
        SizingOutcome::NeedsReconcile(reason) => {
            open_execute_case(pool, claimed, reason).await?;
            return Err(OrchestrateError::Execute(ExecuteError::Database(
                reason.to_owned(),
            )));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(RetryPreparation::Expired);
        }
        SizingOutcome::AdmissionClosed => return Ok(RetryPreparation::NotAdmitted),
        // FUND-10: see the fresh-path arm above. A cold or stale venue
        // cash cache defers this retry; it never becomes a venue request.
        SizingOutcome::CashCacheNotReady(reason) => {
            super::venue_cash_cache::request_refresh();
            let intent_id = claimed.intent_id;
            eprintln!(
                "intent {intent_id}: venue cash cache is not ready ({reason}); the retry stays \
                 unprepared and no venue request was made"
            );
            return Ok(RetryPreparation::NotAdmitted);
        }
        SizingOutcome::Rejected(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, reason).await?;
            return Ok(RetryPreparation::Rejected);
        }
        SizingOutcome::RejectedDetail(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
            return Ok(RetryPreparation::Rejected);
        }
    };
    let envelope = if decision.maker_only {
        // `prepare_new_attempt` is only reached for a resumed intent that
        // already cleared the planning-time expiry check (via
        // `claim_or_resume_intent`'s decision_deadline_at gate). Re-running
        // a wall-clock comparison here would either double-gate the same
        // condition or, worse, race the deadline by the few hundred
        // microseconds between resume and prepare. The fresh-path check
        // stands; this resume path inherits it.
        match prepare_maker_only_envelope(envelopes, pool, claimed, &decision, now, book).await {
            Err(MakerOnlyError::BelowLeaderFloor(observation)) => {
                reject_pre_submit_intent(pool, claimed.intent_id, &observation.rejection_reason()).await?;
                record_maker_book_best_effort(pool, claimed.intent_id, &observation).await;
                return Ok(RetryPreparation::Rejected);
            }
            Ok(maker) => {
                record_maker_book_best_effort(pool, claimed.intent_id, &maker.observation).await;
                let attempt_number = next_attempt_number(pool, claimed.intent_id).await?;
                maker.observation.log_shadow(claimed.intent_id, attempt_number);
                load_or_prepare_attempt(
                    pool,
                    claimed.intent_id,
                    attempt_number,
                    &maker.envelope,
                )
                .await?;
                return Ok(RetryPreparation::Prepared);
            }
            Err(MakerOnlyError::Expired) => {
                cancel_expired_intent(pool, claimed.intent_id).await?;
                return Ok(RetryPreparation::Expired);
            }
            Err(MakerOnlyError::AdmissionClosed) => {
                return Ok(RetryPreparation::NotAdmitted)
            }
            Err(MakerOnlyError::MarketSpec(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("maker-only GTD market-end lookup failed: {detail}"),
                )
                .await?;
                return Ok(RetryPreparation::Rejected);
            }
            Err(MakerOnlyError::BestAsk(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("maker-only best-ask lookup failed: {detail}"),
                )
                .await?;
                return Ok(RetryPreparation::Rejected);
            }
            Err(MakerOnlyError::Prepare(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("maker-only envelope preparation failed: {detail}"),
                )
                .await?;
                return Ok(RetryPreparation::Rejected);
            }
        }
    } else {
        match envelopes.prepare(&decision).await {
            Ok(envelope) => envelope,
            Err(detail) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("envelope preparation failed: {detail}"),
                )
                .await?;
                return Ok(RetryPreparation::Rejected);
            }
        }
    };
    let attempt_number = next_attempt_number(pool, claimed.intent_id).await?;
    load_or_prepare_attempt(pool, claimed.intent_id, attempt_number, &envelope).await?;
    Ok(RetryPreparation::Prepared)
}

async fn submit_with_fallback_book<E: CopyExecution, F: EnvelopeFactory>(
    pool: &SqlitePool, execution: &E, marker: &impl SubmitAttemptMarker,
    envelopes: &F, claimed: &ClaimedIntent, attempt: AttemptRow, now: DateTime<Utc>,
) -> Result<(OrchestrateOutcome, Option<Result<BookObservation, String>>), OrchestrateError> {
    let mut eligible = attempt.envelope.order_type == "FAK" && claimed.side == super::execute::Side::Buy;
    if eligible {
        let eligibility = gtd_eligibility::cached_eligibility(
            envelopes, &claimed.condition_id, attempt.envelope.size.parse::<Decimal>().ok(),
        );
        eligibility.log(claimed.intent_id);
        eligible = !matches!(eligibility, gtd_eligibility::GtdEligibility::FakOnly { .. });
    }
    let mut book = None;
    let read = async {
        if eligible {
            Some(envelopes.fetch_best_ask_for_maker_only(&claimed.token_id, claimed.leader_price).await)
        } else { None }
    };
    let outcome = submit_prepared_with_book(pool, execution, marker, claimed.intent_id, attempt, now, read, &mut book).await?;
    Ok((outcome, book))
}

async fn submit_prepared<E: CopyExecution>(
    pool: &SqlitePool, execution: &E, marker: &impl SubmitAttemptMarker,
    intent_id: i64, attempt: AttemptRow, now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    submit_prepared_with_book(pool, execution, marker, intent_id, attempt, now,
        std::future::ready(None), &mut None).await
}

#[allow(clippy::too_many_arguments)]
async fn submit_prepared_with_book<E, R>(
    pool: &SqlitePool,
    execution: &E,
    marker: &impl SubmitAttemptMarker,
    intent_id: i64,
    attempt: AttemptRow,
    _now: DateTime<Utc>,
    read: R,
    book: &mut Option<Result<BookObservation, String>>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    E: CopyExecution,
    R: std::future::Future<Output = Option<Result<BookObservation, String>>>,
{
    if attempt.envelope.order_type == "GTD" {
        if let Err(error) = ensure_gtd_order_id_before_submit(pool, intent_id, &attempt).await {
            open_reconciliation_case(
                pool,
                intent_id,
                Some(attempt.id),
                "blocked_recovery",
                &format!("GTD prepared order ID could not be verified before submission: {error}"),
            )
            .await?;
            return Ok(OrchestrateOutcome::NeedsReconcile(
                "GTD prepared order ID is not verified",
            ));
        }
    }
    // Preparation may have consumed the entire decision window. All marker
    // types share this last pre-boundary check with a freshly sampled clock.
    let now = Utc::now();
    if !continuation::deadline_open(&mut *pool.acquire().await.map_err(|e|ExecuteError::Database(e.to_string()))?, intent_id, now).await.map_err(ExecuteError::Database)? {
        cancel_expired_intent(pool, intent_id).await?;
        release_pre_boundary_failure(pool, attempt.id, "decision deadline expired before submission").await?;
        return Ok(OrchestrateOutcome::Expired);
    }
    if let Err(error) = marker
        .mark_submitting(pool, intent_id, attempt.id, now)
        .await
    {
        let reason = match &error {
            OrchestrateError::Persistent(crate::copytrading::persistent::PersistentError::Database(s))
            | OrchestrateError::Reconcile(ReconcileError::Database(s)) => s.as_str(),
            _ => "",
        };
        if reason == super::execution_dependencies::WAIT {
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        if matches!(reason, continuation::CONFLICT | post_only_repricing::REPLACEMENT_CONFLICT) {
            let (conflicting_attempt, detail) = if reason == post_only_repricing::REPLACEMENT_CONFLICT {
                let mut conn = pool.acquire().await.map_err(|e| ExecuteError::Database(e.to_string()))?;
                let old_attempt = post_only_repricing::conflicting_canceled_attempt(&mut conn, intent_id)
                    .await.map_err(ExecuteError::Database)?;
                (old_attempt, post_only_repricing::REPLACEMENT_CONFLICT)
            } else {
                (Some(attempt.id), continuation::CONFLICT)
            };
            open_reconciliation_case(
                pool,
                intent_id,
                conflicting_attempt,
                "unknown_submission",
                detail,
            )
            .await?;
            return Ok(OrchestrateOutcome::NeedsReconcile(detail));
        }
        // The supervisor or the funding ledger closed admission while this
        // intent was in flight -- most often because the realtime link dropped,
        // the circuit breaker opened, the health lease expired, or another
        // lane's reconciliation closed the gate while this order was waiting
        // on a lock or a balance read. It is a refusal to act *now*, not a
        // failed attempt: keep the prepared attempt and its durable decision
        // so a later round can submit it, and release only the non-funding
        // pre-boundary reservation. Rejecting the attempt here stranded the
        // in_progress intent: the recovery scheduler drops rejected attempts,
        // planning is skipped while admission is closed, no expiry sweeper
        // existed, and the in_progress row kept the ledger non-quiescent, so
        // reconciliation could never reopen the gate.
        if matches!(
            error,
            OrchestrateError::Persistent(
                crate::copytrading::persistent::PersistentError::AdmissionClosed
            )
        ) {
            release_pre_boundary_failure(
                pool,
                attempt.id,
                "submission admission is closed",
            )
            .await?;
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        if matches!(error, OrchestrateError::Persistent(
            crate::copytrading::persistent::PersistentError::DecisionExpired)) {
            cancel_expired_intent(pool, intent_id).await?;
            release_pre_boundary_failure(pool, attempt.id, "decision deadline expired before submission").await?;
            return Ok(OrchestrateOutcome::Expired);
        }
        // Three budget refusals mean the limit is working, not a fault: a
        // per-order ceiling (`OrderNotionalExceeded`, mapped by the marker
        // from the legacy BudgetExceeded branch), a per-Leader rolling
        // window (`LeaderBudgetExhausted`), and the account rolling window
        // (`AccountBudgetExhausted`). Every other error here is a reason to
        // stop; these are reasons to skip a signal. Without this arm they
        // reach the runner as EXIT_BUDGET_STATE, which systemd is told not
        // to restart, so the busiest Leader (or one full window) silently
        // halts copying for all the others -- precisely the coupling
        // per-Leader and account budgets exist to remove. It did: "leader
        // 2 rolling budget exhausted: used=9.36 requested=9.3590 cap=10"
        // stopped the engine for eight hours, and at the planned leader 2
        // ratio bump the account ceiling would do the same for everyone.
        // Nothing crossed the venue boundary, and no reservation was taken,
        // so the attempt and its intent close out exactly like any other
        // pre-submit rejection.
        if matches!(
            error,
            OrchestrateError::Persistent(
                crate::copytrading::persistent::PersistentError::LeaderBudgetExhausted { .. }
                    | crate::copytrading::persistent::PersistentError::OrderNotionalExceeded { .. }
                    | crate::copytrading::persistent::PersistentError::AccountBudgetExhausted { .. }
            )
        ) {
            // A budget exhaustion is that limit working, not a fault: nothing
            // crossed the venue boundary, no reservation was taken, and the
            // other signals are unaffected. The runner reads the persisted
            // `rejection_reason` afterwards to log a "rejected: <reason>"
            // line that satisfies the ops panel's important-only filter
            // (which keys on the token "rejected").
            let reason = error.to_string();
            if !mark_attempt_rejected(pool, intent_id, attempt.id, &reason).await? {
                return Ok(OrchestrateOutcome::NeedsReconcile(
                    "rejection conflicts with execution evidence",
                ));
            }
            reject_pre_submit_intent(pool, intent_id, &reason).await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
        return Err(error);
    }
    super::timing::submit_started();
    let submit_span = super::timing::span(super::timing::Stage::Submit);
    let submit = async {
        let reply = execution.submit_feedback(&attempt.envelope).await;
        drop(submit_span);
        super::timing::submit_replied();
        reply
    };
    // Poll submission first, after the durable boundary marker. The book is
    // advisory and bounded; it cannot turn an uncertain write into a retry.
    let read = async {
        tokio::time::timeout(std::time::Duration::from_millis(500), read).await
            .unwrap_or_else(|_| Some(Err("fallback book read timed out".into())))
    };
    tokio::pin!(submit, read);
    let reply = tokio::select! {
        biased;
        reply = &mut submit => {
            // Filled/partial/uncertain orders never need a fallback book and
            // must not wait for this optional read.
            if matches!(&reply, Err(SubmitError::Rejected(detail)) if detail.contains("no orders found to match with FAK order")) {
                let _span = super::timing::span(super::timing::Stage::FallbackBookWait);
                *book = read.await;
            }
            reply
        }
        observation = &mut read => {
            *book = observation;
            submit.await
        }
    };
    use super::feedback::{ExecutionState, Feedback};
    use crate::venue::execution_contract::SubmissionFeedback;
    match reply {
        Ok(SubmissionFeedback::Matched(receipt)) => {
            accept_feedback(
                pool,
                intent_id,
                attempt.id,
                Feedback {
                    execution: ExecutionState::Matched,
                    matched_qty: Some(receipt.filled_qty()),
                    confirmed_qty: None,
                    principal: receipt.executed_principal(),
                },
            )
            .await?;
            Ok(OrchestrateOutcome::Resting)
        }
        Ok(SubmissionFeedback::Accepted) => {
            mark_attempt_accepted(pool, intent_id, attempt.id).await?;
            Ok(OrchestrateOutcome::Resting)
        }
        Ok(SubmissionFeedback::Settled(receipt)) => {
            if attempt.envelope.order_type == "GTD" {
                mark_attempt_accepted(pool, intent_id, attempt.id).await?;
                return Ok(OrchestrateOutcome::Resting);
            }
            // A confirmed receipt and accepted/finalized state commit together.
            match finalize_receipt(pool, intent_id, attempt.id, &receipt).await {
                Err(ExecuteError::SettlementPending) => return Ok(OrchestrateOutcome::Resting),
                result => result?,
            }
            Ok(OrchestrateOutcome::Filled {
                filled_qty: receipt.filled_qty(),
            })
        }
        Err(SubmitError::Delayed(_)) if attempt.envelope.order_type == "FAK" => {
            accept_feedback(
                pool,
                intent_id,
                attempt.id,
                Feedback::state(ExecutionState::Delayed),
            )
            .await?;
            Ok(OrchestrateOutcome::Resting)
        }
        Err(SubmitError::Delayed(detail) | SubmitError::Transport(detail)) => {
            mark_attempt_uncertain_after_submission_error(pool, intent_id, attempt.id, &detail)
                .await?;
            crate::venue::telemetry::checkpoint("uncertain_commit");
            Ok(OrchestrateOutcome::Uncertain)
        }
        Err(SubmitError::Rejected(detail)) => {
            if !mark_attempt_rejected(pool, intent_id, attempt.id, &detail).await? {
                return Ok(OrchestrateOutcome::NeedsReconcile(
                    "rejection conflicts with execution evidence",
                ));
            }
            release_pre_boundary_failure(pool, attempt.id, "venue definitively rejected order")
                .await?;
            crate::venue::telemetry::checkpoint("rejection_commit");
            // A precision/amount rejection of a post-only GTD is not a
            // moving-book condition. Retrying the same invalid quantity with
            // another signature can exhaust the account-wide retry budget.
            // The venue definitively refused this attempt; close its intent
            // before a runner tick can prepare another one.
            if attempt.envelope.order_type == "GTD" && is_gtd_amount_rejection(&detail) {
                reject_pre_submit_intent(pool, intent_id, &detail).await?;
            }
            // An explicit no-FAK response is a definitive zero-fill result.
            // The caller may perform exactly one fresh-book retry with a new
            // envelope; all other definitive rejections remain ordinary
            // rejected attempts. Transport errors stay query-first above.
            Ok(OrchestrateOutcome::Rejected)
        }
        Err(SubmitError::Local(detail)) => {
            // AGENTS.md distinguishes three classes of submit error.
            // `Local` is the *most* definitively pre-boundary: the
            // request never left the process (reconstruction / signing /
            // serialization failed before the HTTP boundary). Unlike
            // `Rejected` (venue definitively refused before creating
            // an order -- it *was* sent), `Local` cannot have crossed
            // the boundary by definition, so the rolling-budget
            // reservation is unconditionally releaseable here, and the
            // reconciliation case must be opened so the operator
            // dashboard can read the audit trail.
            //
            // The release + case-open MUST happen atomically. P0-3 step 5
            // (regression-audit high finding) collapsed the two
            // transactions into a single helper so a crash between the
            // release and the case-open can no longer free the rolling-
            // budget USDC without leaving an audit case behind.
            crate::copytrading::reconcile::open_local_submission_failure_case(
                pool, intent_id, attempt.id, &detail,
            )
            .await?;
            Ok(OrchestrateOutcome::NeedsReconcile(
                "local submission failure",
            ))
        }
    }
}

/// A historical prepared GTD may have committed its immutable envelope just
/// before the process died, leaving the separate order-ID write undone. It is
/// safe to complete that write only while the row is still prepared and only
/// with the ID already recorded in that same envelope. This commits before
/// the submission marker, which in turn commits before venue I/O.
async fn ensure_gtd_order_id_before_submit(
    pool: &SqlitePool,
    intent_id: i64,
    attempt: &AttemptRow,
) -> Result<(), OrchestrateError> {
    let mut tx = pool.begin().await.map_err(|error| {
        OrchestrateError::Execute(ExecuteError::Database(error.to_string()))
    })?;
    let row: Option<(String, Option<String>, String)> = sqlx::query_as(
        "SELECT status, venue_order_id, envelope_json FROM order_attempts WHERE id = ? AND intent_id = ?",
    )
    .bind(attempt.id)
    .bind(intent_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    let Some((status, stored_id, raw_envelope)) = row else {
        return Err(OrchestrateError::Reconcile(ReconcileError::AttemptNotFound));
    };
    let stored_envelope: PreparedOrderEnvelope = serde_json::from_str(&raw_envelope)
        .map_err(|_| OrchestrateError::Reconcile(ReconcileError::InvalidEnvelope))?;
    let expected_id = attempt.envelope.expected_taker_order_id.as_str();
    if status != "prepared"
        || stored_envelope != attempt.envelope
        || stored_envelope.order_type != "GTD"
        || expected_id.trim().is_empty()
        || expected_id.trim() != expected_id
    {
        return Err(OrchestrateError::Reconcile(ReconcileError::InvalidEnvelope));
    }
    match stored_id.as_deref() {
        Some(id) if id == expected_id => {}
        Some(_) => {
            return Err(OrchestrateError::Reconcile(
                ReconcileError::ConflictingRecoveredOrderId,
            ));
        }
        None => {
            let updated = sqlx::query(
                "UPDATE order_attempts SET venue_order_id = ? \
                 WHERE id = ? AND intent_id = ? AND status = 'prepared' AND venue_order_id IS NULL",
            )
            .bind(expected_id)
            .bind(attempt.id)
            .bind(intent_id)
            .execute(&mut *tx)
            .await
            .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
            if updated.rows_affected() != 1 {
                return Err(OrchestrateError::Reconcile(
                    ReconcileError::InvalidAttemptTransition,
                ));
            }
        }
    }
    tx.commit().await.map_err(|error| {
        OrchestrateError::Execute(ExecuteError::Database(error.to_string()))
    })
}

fn is_gtd_amount_rejection(detail: &str) -> bool {
    let message = detail.to_ascii_lowercase();
    (message.contains("amount") || message.contains("size"))
        && (message.contains("precision")
            || message.contains("decimal")
            || message.contains("minimum")
            || message.contains("invalid"))
}

async fn query_first<E, H>(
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
        LostSubmissionRecoveryOutcome::Recovered { order_id, matched_qty } => {
            if attempt.envelope.order_type == "FAK" && attempt.envelope.side == "SELL" {
                // The adapter's GTD settlement marker does not describe a FAK.
                // Use the exact signed envelope's confirmed trade receipt.
                match execution.query_delayed_fak(&attempt.envelope).await {
                    Ok(Some(receipt)) if receipt.filled_qty() >= matched_qty
                        && receipt.remaining_qty() == Decimal::ZERO => {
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
            let state = match execution.order_for_receipt(&order_id).await {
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
                    return Ok(OrchestrateOutcome::NeedsReconcile("recovered settlement unresolved"));
                }
                result => result?,
            }
            Ok(OrchestrateOutcome::Filled {
                filled_qty: receipt.filled_qty(),
            })
        }
    }
}

async fn reconcile_or_finalize<E>(
    pool: &SqlitePool,
    execution: &E,
    intent_id: i64,
    attempt: AttemptRow,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    E: CopyExecution,
{
    let receipt = match execution.query_prepared_envelope(&attempt.envelope).await {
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

fn receipt_from_terminal_order_state(
    envelope: &PreparedOrderEnvelope,
    state: &crate::venue::types::VenueOrderState,
) -> Result<OrderReceipt, String> {
    if !is_terminal_filled_order_status(&state.status) {
        return Err(format!(
            "strict order lookup returned non-terminal status {} for {}",
            state.status, state.order_id.0
        ));
    }
    if state.order_id.0 != envelope.expected_taker_order_id
        || !state.gtd_settlement.is_confirmed()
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
        let requested = envelope.size.parse::<Decimal>().map_err(|_| "invalid GTD size")?;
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
    receipt_from_submitted_envelope(envelope, state.size_matched, state.size_matched)
}

fn is_terminal_filled_order_status(status: &str) -> bool {
    let normalized = status.trim().to_ascii_lowercase();
    matches!(
        normalized.as_str(),
        "matched" | "filled" | "confirmed" | "mined"
    )
}

/// EVIDENCE-02: an order without venue terminal evidence isolates only its
/// account/token. The case blocks new work on the token (see
/// `list_runnable_intents`) and stays visible; the intent keeps its accepted
/// attempt, reservation and own polling, and no account fuse is latched.
pub(super) async fn isolate_token(
    pool: &SqlitePool,
    intent: i64,
    attempt: i64,
    detail: &str,
) -> Result<(), OrchestrateError> {
    debug_assert!(detail.ends_with(ISOLATION_SUFFIX));
    crate::copytrading::reconcile::open_superseded_attempt_case(
        pool,
        intent,
        attempt,
        delayed_fak::ISOLATION_CASE,
        detail,
    )
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))
}

const ISOLATION_SUFFIX: &str = "; token isolated";
/// Exact GTD isolation case detail; exempt from startup/resume only on an
/// accepted GTD (EXEC-17 rule, extended by EVIDENCE-02 GTD).
pub(crate) const GTD_ISOLATION_DETAIL: &str =
    "accepted GTD has no venue terminal evidence after expiry margin; token isolated";

/// Closes this attempt's isolation case once venue terminal evidence has been
/// applied (the attempt is no longer accepted).
pub(super) async fn resolve_isolation(pool: &SqlitePool, attempt: i64) -> Result<(), OrchestrateError> {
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

async fn token_has_open_reconciliation_lock(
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

async fn load_latest_attempt(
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

async fn persist_expected_venue_order_id(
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

async fn mark_attempt_accepted(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
) -> Result<(), OrchestrateError> {
    accept_feedback(
        pool,
        intent_id,
        attempt_id,
        super::feedback::Feedback::state(super::feedback::ExecutionState::Accepted),
    )
    .await
}

async fn accept_feedback(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    feedback: super::feedback::Feedback,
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
    super::feedback::record_with_conn(&mut tx, intent_id, attempt_id, "submit", feedback)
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

#[allow(clippy::manual_async_fn)]
impl EnvelopeFactory for crate::venue::intl_clob_exec::IntlClobCopyAdapter {
    fn prepare_post_only_gtd<'a>(&'a self,decision:&'a SizedDecision,expires_at:DateTime<Utc>)
        ->Pin<Box<dyn Future<Output=Result<PreparedOrderEnvelope,String>>+Send+'a>> {
        Box::pin(async move {
            let resolver=crate::copytrading::prepare::SdkNegRiskResolver {client:self.client()};
            let preparer=crate::copytrading::prepare::EnvelopePreparer {client:self.client(),signer:self.signer(),neg_risk_resolver:&resolver};
            preparer.prepare_post_only_gtd(decision,expires_at).await.map(|p|p.envelope).map_err(|e|e.to_string())
        })
    }
    fn warm_metadata<'a>(
        &'a self,
        token_id: &'a str,
        condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move { self.warm_token_metadata(token_id, Some(condition_id)).await })
    }

    fn prepare(
        &self,
        decision: &SizedDecision,
    ) -> impl std::future::Future<Output = Result<PreparedOrderEnvelope, String>> + Send {
        let client = self.client().clone();
        let signer = self.signer().clone();
        let decision = decision.clone();
        async move {
            let resolver = crate::copytrading::prepare::SdkNegRiskResolver { client: &client };
            let preparer = crate::copytrading::prepare::EnvelopePreparer {
                client: &client,
                signer: &signer,
                neg_risk_resolver: &resolver,
            };
            preparer
                .prepare(&decision)
                .await
                .map(|prepared| prepared.envelope)
                .map_err(|error| error.to_string())
        }
    }

    fn sweep_quote_for_no_fak_retry<'a>(
        &'a self,
        token_id: &'a str,
        target_shares: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<NoFakSweepQuote, String>> + Send + 'a>> {
        let client = self.client().clone();
        let token_id = token_id.to_owned();
        Box::pin(async move {
            let token_id = token_id
                .parse::<alloy::primitives::U256>()
                .map_err(|_| "invalid outcome token ID for no-FAK best-ask retry".to_owned())?;
            let request = polymarket_client_sdk_v2::clob::types::request::OrderBookSummaryRequest::builder()
                .token_id(token_id)
                .build();
            let book = client
                .order_book(&request)
                .await
                .map_err(|error| format!("fresh order-book read failed: {error}"))?;
            no_fak_sweep_quote(
                book.asks.into_iter().map(|level| (level.price, level.size)),
                target_shares,
            )
        })
    }

    fn cached_gtd_minimum_order_size(&self, condition_id: &str) -> Option<Decimal> {
        self.cached_market_only(condition_id).map(|market| market.minimum_order_size)
    }

    fn market_spec_until_close<'a>(
        &'a self, condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async move {
            let market = self.cached_market(condition_id).await?;
            let mut spec = derive_gtd_market_spec(&market, Utc::now())?;
            let rows: Vec<serde_json::Value> = crate::venue::telemetry::measure("gtd_market_close_fetch", async {
                reqwest::Client::builder().timeout(std::time::Duration::from_secs(5)).build()
                    .map_err(|e| e.to_string())?.get("https://gamma-api.polymarket.com/markets")
                    .query(&[("condition_ids", condition_id)]).send().await.map_err(|e| e.to_string())?
                    .error_for_status().map_err(|e| e.to_string())?.json().await.map_err(|e| e.to_string())
            }).await?;
            spec.expires_at = crate::venue::market_close::expiration(&rows, condition_id, &market.market_slug, Utc::now())?;
            Ok(spec)
        })
    }

    fn market_spec_for_gtd<'a>(
        &'a self,
        condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async move {
            let market = self.cached_market(condition_id).await?;
            derive_gtd_market_spec(&market, Utc::now())
        })
    }

    fn prepare_post_only_gtd_buy<'a>(
        &'a self,
        decision: &'a SizedDecision,
        expires_at: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        let client = self.client().clone();
        let signer = self.signer().clone();
        let decision = decision.clone();
        Box::pin(async move {
            let resolver = crate::copytrading::prepare::SdkNegRiskResolver { client: &client };
            let preparer = crate::copytrading::prepare::EnvelopePreparer {
                client: &client,
                signer: &signer,
                neg_risk_resolver: &resolver,
            };
            preparer
                .prepare_post_only_gtd_buy(&decision, expires_at)
                .await
                .map(|prepared| prepared.envelope)
                .map_err(|error| error.to_string())
        })
    }

    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        token_id: &'a str,
        leader_price: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
        let client = self.client().clone();
        let token_id = token_id.to_owned();
        Box::pin(async move {
            let token_id = token_id
                .parse::<alloy::primitives::U256>()
                .map_err(|_| "invalid outcome token ID for best-ask lookup".to_owned())?;
            let request = polymarket_client_sdk_v2::clob::types::request::OrderBookSummaryRequest::builder()
                .token_id(token_id)
                .build();
            let book = client
                .order_book(&request)
                .await
                .map_err(|error| format!("fresh order-book read failed: {error}"))?;
            observe_book(
                book.bids.into_iter().map(|level| (level.price, level.size)),
                book.asks.into_iter().map(|level| (level.price, level.size)),
                leader_price,
                Utc::now(),
            )
        })
    }
}

#[cfg(test)]
mod tests;
