//! The production execution runner: one scheduling round, and the loop that
//! repeats it.
//!
//! This module exists so the loop that places real orders is callable from a
//! test. Before it, the loop lived entirely inside
//! `src/bin/copy_persistent.rs::live::run`: a `for` over the runnable intents
//! that awaited every operation before starting the next. That made it
//! impossible to test anything about the loop itself -- `docs/archive/concurrency-review-history.md`
//! records the resulting gap ("Runner drain: loop wiring untested", where
//! reverting the loop to the old behaviour still passed every test).
//!
//! ## What is preserved
//!
//! The durable ledger remains the source of executable work. In-memory wakeups
//! are hints only: `run_round` re-reads the ledger every round, so a lost
//! notification delays work by at most one round and never loses it. A single
//! lane reproduces the old sequential loop's order and its outcome handling
//! exactly, including the fuse decisions.
//!
//! ## What is new
//!
//! Work is routed to the shard it was *persisted* under, one executable
//! operation per lane at a time, and a single in-flight owner covers both hot
//! execution and the poll/apply of the same intent. Nothing is dropped when a
//! queue is full: the intent stays in the ledger for the next round.
//!
//! Ordering inside a round, per the concurrency specification:
//!
//! * intents are grouped by their persisted `shard_id`;
//! * within a shard, the head of each token's queue is chosen by persisted
//!   order, so a later SELL can never overtake an earlier BUY for one token;
//! * between those token heads the earliest deadline wins, with a missing
//!   deadline last.
//!
//! An intent whose persisted shard is outside the active lane count is refused
//! rather than routed: misrouting would let two lanes believe they own it.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures_util::{stream::FuturesUnordered, StreamExt};
use rust_decimal::Decimal;
use sqlx::{QueryBuilder, Sqlite, SqlitePool};

use super::{
    db::{is_sqlite_busy, BUSY_RETRY_DELAYS},
    execute::ExecuteError,
    orchestrate::{
        execute_one_intent_with_marker, list_runnable_intents_by_phase, OrchestrateError,
        OrchestrateOutcome,
    },
    persistent::{pause_fuse, PersistentError, EXIT_CONFIG, EXIT_LOCK_COLLISION},
    plan::PolicySnapshot,
    registry::{ExecutionRegistry, IntentOwner},
    runner_batch::{polls_due, should_skip_wait_by_count, wait_unless_retry},
};
use super::{
    orchestrate::{EnvelopeFactory, SubmitAttemptMarker},
    persistent::ensure_fuse_clear,
    reconcile::CopyExecution,
};
use crate::venue::intl_clob::{
    StrictAccountBalanceReader, StrictTradeHistoryReader, TickCollateralCache,
};

/// The ingestion hint and health source used for planning and lane dispatch.
/// Object safe so the real ingest guard and a test double are
/// interchangeable.
pub trait RunnerWakeup: Send + Sync {
    /// True when either execution feed is healthy. All-source loss pauses
    /// planning and submission without discarding durable work.
    fn execution_available(&self) -> bool;
    /// True once both independent ingestion supervisors have stopped.
    fn ingestion_finished(&self) -> bool;
    /// Cancellation-safe wait for a coalesced work hint or the supplied timeout.
    /// Without a hint, implementations must wait rather than immediately return.
    fn wait_for_work(&self, tick: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

pub use super::gate::SupervisorGate;

#[derive(Debug, Clone)]
pub struct RunnerSettings {
    pub account_id: i64,
    pub allowed_leader_ids: BTreeSet<i64>,
    pub max_order_notional: Decimal,
    pub tick: Duration,
    /// Must match the persisted `execution_schedule.lane_count`. The startup
    /// gate (`verify_schedule_compatible_with_pending_work`) is what makes a
    /// mismatch safe; this runner never picks a lane count of its own.
    pub lane_count: u32,
    /// Upper bound on simultaneous GTD lookups, independent of the hot lanes.
    pub max_gtd_queries: usize,
    /// Opt-in hot-operation capacity. `None` keeps the legacy lane
    /// scheduling: one hot operation per persisted shard at a time.
    ///
    /// A value only takes effect for an account with an enabled venue cash
    /// cache; an account without it keeps the legacy behaviour whatever this
    /// says, because the cash cache is what makes several independent
    /// operations safe to fund at once.
    pub max_inflight_orders: Option<u32>,
    /// Hard upper bound on how long the runner will keep dispatching and
    /// waiting after a fuse has been latched. The deadline starts the first
    /// time `state.stop` is set and bounds the in-flight drain: a submit
    /// that never returns must not pin the process here. The in-flight
    /// attempt survives in a recoverable state on exit.
    pub finalization_deadline: Duration,
}

impl RunnerSettings {
    /// Production-compatible single lane. Concurrency is opt-in and must match
    /// the persisted schedule.
    pub fn single_lane(account_id: i64, max_order_notional: Decimal) -> Self {
        Self {
            account_id,
            allowed_leader_ids: BTreeSet::new(),
            max_order_notional,
            tick: Duration::from_millis(250),
            lane_count: 1,
            max_gtd_queries: 2,
            max_inflight_orders: None,
            finalization_deadline: Duration::from_secs(30),
        }
    }

    /// Opts this runner into the bounded enhanced scheduler with the given
    /// hot-operation capacity. `None` (the default) keeps the legacy lane
    /// scheduling unchanged.
    pub fn with_max_inflight_orders(mut self, max_inflight_orders: u32) -> Self {
        self.max_inflight_orders = Some(max_inflight_orders);
        self
    }

    pub fn with_lane_count(mut self, lane_count: u32) -> Self {
        self.lane_count = lane_count.max(1);
        self
    }

    pub fn with_allowed_leaders(mut self, allowed_leader_ids: BTreeSet<i64>) -> Self {
        self.allowed_leader_ids = allowed_leader_ids;
        self
    }

    /// Override the post-fuse finalization deadline. The default is sized
    /// for production; tests use a value tight enough to fail the loop
    /// before wall-clock timeouts but long enough to absorb scheduling
    /// jitter on busy CI.
    pub fn with_finalization_deadline(mut self, deadline: Duration) -> Self {
        self.finalization_deadline = deadline;
        self
    }
}

/// One scheduled unit of executable work.
#[derive(Debug, Clone)]
struct Candidate {
    intent_id: i64,
    shard_id: i64,
    /// The leader the intent was planned from. The same-market guard is keyed
    /// by it, so the dispatcher needs it before it can take that guard.
    leader_id: i64,
    token_id: String,
    /// The market the intent belongs to. The same-market guard is keyed by
    /// it, so the dispatcher needs it before it can take that guard.
    condition_id: String,
    deadline: Option<DateTime<Utc>>,
    /// A `balance_within_market` BUY takes the same-market guard exclusively.
    exclusive_market: bool,
}

/// One executable intent the dispatcher may start, with everything the
/// dispatcher needs to take its guards before the operation begins.
#[derive(Debug, Clone)]
struct SelectedHead {
    shard_id: i64,
    intent_id: i64,
    leader_id: i64,
    token_id: String,
    condition_id: String,
    deadline: Option<DateTime<Utc>>,
    exclusive_market: bool,
}

impl SelectedHead {
    /// The order key of a head: a missing deadline sorts last, matching the
    /// ledger query's own `ORDER BY CASE WHEN deadline IS NULL THEN 1 ELSE 0
    /// END, deadline ASC, id ASC`.
    fn order_key(&self) -> (u8, DateTime<Utc>, i64) {
        match self.deadline {
            Some(deadline) => (0u8, deadline, self.intent_id),
            None => (1u8, DateTime::<Utc>::MIN_UTC, self.intent_id),
        }
    }
}

/// A `RunnerEvent` is something the operator must be able to see. The binary
/// renders them; the runner decides them, so the fuse and rejection rules are
/// covered by tests rather than by the binary's formatting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunnerEvent {
    Filled {
        intent_id: i64,
        filled_qty: String,
    },
    Resting {
        intent_id: i64,
    },
    GtdLookupRetry {
        intent_id: i64,
        detail: String,
        remaining_seconds: i64,
    },
    Rejected {
        intent_id: i64,
        reason: String,
    },
    NonSubmitted {
        intent_id: i64,
    },
    Blocked {
        intent_id: i64,
        reason: String,
    },
    /// The runner latched the fuse. `intent_id` is absent when no single
    /// intent is responsible (supervisor-level stop).
    FuseLatched {
        intent_id: Option<i64>,
        reason: String,
    },
    Busy {
        operation: &'static str,
        detail: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    FuseOpen,
    RealtimeStopped,
    StopRequested,
}

#[derive(Debug, Clone, Default)]
pub struct RoundReport {
    /// Intent ids this round actually handed to an executor, in dispatch
    /// order.
    pub executed: Vec<i64>,
    pub events: Vec<RunnerEvent>,
    pub remaining_work: usize,
    /// True when the loop must not sleep: more work is known to be queued.
    pub skip_wait: bool,
    pub stop: Option<StopReason>,
}

/// Everything a worker needs, cloned cheaply per lane task.
struct LaneDeps<B, E, F, H, M> {
    pool: SqlitePool,
    settings: RunnerSettings,
    balance: Arc<B>,
    execution: Arc<E>,
    envelopes: Arc<F>,
    history: Arc<H>,
    marker: Arc<M>,
    registry: Arc<ExecutionRegistry>,
    gate: Arc<SupervisorGate>,
}

/// How far the driving loop should keep going.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Schedule {
    /// Production: keep scheduling until something latches the fuse, the
    /// realtime supervisor stops, or a stop is requested.
    UntilStop,
    /// Tests: at most this many cycles, then hand back.
    Rounds(usize),
}

type HotCompletion = Pin<
    Box<
        dyn std::future::Future<
                Output = (
                    i64,
                    i64,
                    Result<Result<OrchestrateOutcome, OrchestrateError>, tokio::task::JoinError>,
                ),
            > + Send,
    >,
>;
type PollCompletion = Pin<
    Box<
        dyn std::future::Future<Output = (i64, Result<OrchestrateOutcome, OrchestrateError>)>
            + Send,
    >,
>;

/// Poll workers may progress independently, but must not outlive their
/// scheduler. Cancelling a pending query drops its transaction/acquisition;
/// the accepted venue order remains in the ledger for the next runner.
struct AbortPollOnDrop(tokio::task::AbortHandle);

impl Drop for AbortPollOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How long an intent refused with `NotAdmitted` waits before the scheduler
/// tries it again (PERF-13). The refusal means "not now": an earlier order,
/// a cash snapshot or the admission gate has to change first. Without a pause
/// the freed slot re-ran the same admission path back to back and competed
/// with receipts for the single database connection. Short against the venue
/// round trip, and any other completed operation ends the pause early.
const NOT_ADMITTED_RECHECK: Duration = Duration::from_millis(25);

/// Live scheduling state. In-flight work is held as futures that resolve to
/// their outcome, so "whichever finishes first" is a real join rather than a
/// poll loop, and a finished lane is refilled on the very next dispatch.
#[derive(Default)]
struct Scheduler {
    /// Intents refused with `NotAdmitted`, and when each may be tried again.
    /// Scheduling state only: the ledger still owns the intent, so losing
    /// this map merely means an earlier recheck.
    deferred: HashMap<i64, tokio::time::Instant>,
    busy_shards: std::collections::BTreeSet<i64>,
    hot: FuturesUnordered<HotCompletion>,
    polls: FuturesUnordered<PollCompletion>,
    /// Whether the bounded enhanced scheduler applies to this account in
    /// this round. It is refreshed by the dispatcher, which is the only
    /// place that reads the account's funding authority.
    enhanced: bool,
    events: Vec<RunnerEvent>,
    executed: Vec<i64>,
    consecutive: u32,
    last_polls: Option<tokio::time::Instant>,
    /// Due poll candidates seen by the first (hot-only) selection pass.
    polls_ready: bool,
    /// When the ledger was last re-read. Sets the fallback scan deadline;
    /// an ingestion hint may request an earlier scan of an idle lane.
    last_select: Option<tokio::time::Instant>,
    /// Planning has its own backlog and fallback clock, independent of lane capacity.
    planning_pending: bool,
    next_plan: Option<tokio::time::Instant>,
    /// When the supervision timer last fired. The supervisor itself is
    /// called at the top of every loop iteration; the timer arm exists
    /// only to wake `complete_next` when every lane is busy, so a WS drop
    /// during that window reaches `supervise()` within a tick rather than
    /// after the next in-flight completion.
    last_supervise: Option<tokio::time::Instant>,

    /// When the runner first observed a stop condition during this run.
    /// Used as the starting point for the finalization deadline: a submit
    /// that never returns must not pin the process to the in-flight drain
    /// for longer than the configured bound. Populated the first time
    /// `state.stop` transitions to `Some`, never refreshed after that --
    /// otherwise a noisy supervise() would silently extend the deadline.
    finalization_started_at: Option<tokio::time::Instant>,
    /// True when the finalization deadline elapsed with work still in
    /// flight. The runner exits in this state without waiting for the
    /// detached task to complete; the in-flight attempt keeps its
    /// `submitting` status so the next process queries the venue rather
    /// than re-submitting.
    finalization_deadline_exceeded: bool,
    immediate_retry: bool,
    stop: Option<StopReason>,
    fatal: Option<RunnerError>,
    /// A planner failure closes admission but must not discard an outstanding receipt.
    planning_error: Option<RunnerError>,
}

impl Scheduler {
    /// Hold back a refused intent briefly. It stays runnable in the ledger.
    fn defer(&mut self, intent_id: i64) {
        self.deferred.insert(
            intent_id,
            tokio::time::Instant::now() + NOT_ADMITTED_RECHECK,
        );
    }

    fn is_deferred(&self, intent_id: i64) -> bool {
        self.deferred
            .get(&intent_id)
            .is_some_and(|until| *until > tokio::time::Instant::now())
    }

    /// Drops elapsed entries; an intent is dispatchable again without one.
    fn expire_deferrals(&mut self) {
        let now = tokio::time::Instant::now();
        self.deferred.retain(|_, until| *until > now);
    }

    fn next_deferral(&self) -> Option<tokio::time::Instant> {
        self.deferred.values().min().copied()
    }

    fn has_in_flight(&self) -> bool {
        !self.hot.is_empty() || !self.polls.is_empty()
    }

    fn poll_count(&self) -> usize {
        self.polls.len()
    }

    fn into_report(mut self, stop: Option<StopReason>) -> RoundReport {
        self.stop = stop;
        RoundReport {
            executed: self.executed,
            events: self.events,
            remaining_work: 0,
            skip_wait: false,
            stop: self.stop,
        }
    }
}

pub struct Runner<B, E, F, H, M> {
    deps: Arc<LaneDeps<B, E, F, H, M>>,
    wakeup: Arc<dyn RunnerWakeup>,
}

impl<B, E, F, H, M> Runner<B, E, F, H, M>
where
    B: StrictAccountBalanceReader + Send + Sync + 'static,
    E: CopyExecution + Send + Sync + 'static,
    F: EnvelopeFactory + Send + Sync + 'static,
    H: StrictTradeHistoryReader + Send + Sync + 'static,
    M: SubmitAttemptMarker + Send + Sync + 'static,
{
    pub fn new(
        pool: SqlitePool,
        settings: RunnerSettings,
        balance: Arc<B>,
        execution: Arc<E>,
        envelopes: Arc<F>,
        history: Arc<H>,
        marker: Arc<M>,
    ) -> Self {
        Self::with_wakeup(
            pool,
            settings,
            balance,
            execution,
            envelopes,
            history,
            marker,
            Arc::new(ImmediateWakeup),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_wakeup(
        pool: SqlitePool,
        settings: RunnerSettings,
        balance: Arc<B>,
        execution: Arc<E>,
        envelopes: Arc<F>,
        history: Arc<H>,
        marker: Arc<M>,
        wakeup: Arc<dyn RunnerWakeup>,
    ) -> Self {
        Self::with_wakeup_and_gate(
            pool,
            settings,
            balance,
            execution,
            envelopes,
            history,
            marker,
            wakeup,
            Arc::new(SupervisorGate::new()),
        )
    }

    /// Production constructor: the caller owns the gate so the submit marker
    /// can hold the *same* one. A marker holding a second copy would be a
    /// gate the scheduler could close and the submission would never see.
    #[allow(clippy::too_many_arguments)]
    pub fn with_wakeup_and_gate(
        pool: SqlitePool,
        settings: RunnerSettings,
        balance: Arc<B>,
        execution: Arc<E>,
        envelopes: Arc<F>,
        history: Arc<H>,
        marker: Arc<M>,
        wakeup: Arc<dyn RunnerWakeup>,
        gate: Arc<SupervisorGate>,
    ) -> Self {
        let registry = Arc::new(ExecutionRegistry::with_query_limit(
            settings.max_gtd_queries,
        ));
        Self {
            deps: Arc::new(LaneDeps {
                pool,
                settings,
                balance,
                execution,
                envelopes,
                history,
                marker,
                registry,
                gate,
            }),
            wakeup,
        }
    }

    pub fn gate(&self) -> Arc<SupervisorGate> {
        Arc::clone(&self.deps.gate)
    }

    pub fn registry(&self) -> Arc<ExecutionRegistry> {
        Arc::clone(&self.deps.registry)
    }

    /// A cloneable handle that can request a graceful stop from another task
    /// (the process signal listener) and wake the loop at once.
    pub fn stop_handle(&self) -> RunnerStopHandle {
        RunnerStopHandle {
            gate: self.gate(),
            registry: self.registry(),
        }
    }

    pub fn settings(&self) -> &RunnerSettings {
        &self.deps.settings
    }

    /// The production loop: a continuous dispatcher, not a batch loop.
    ///
    /// A lane is refilled the moment its current operation finishes, so one
    /// slow shard no longer holds back the others, and a signal that arrives
    /// mid-flight is picked up by an idle lane instead of waiting for a whole
    /// round to drain.
    pub async fn run(&self) -> Result<(), RunnerError> {
        self.run_with_observer(|_| {}).await
    }

    pub async fn run_with_observer<O>(&self, mut observer: O) -> Result<(), RunnerError>
    where
        O: FnMut(&RoundReport),
    {
        self.pump(Schedule::UntilStop, &mut observer).await
    }

    /// Bounded loop for tests: runs at most `max_rounds` cycles, waiting on
    /// the wakeup source between cycles exactly as the production loop does.
    pub async fn run_rounds(&self, max_rounds: usize) -> Result<(), RunnerError> {
        self.run_rounds_with_observer(max_rounds, |_| {}).await
    }

    pub async fn run_rounds_with_observer<O>(
        &self,
        max_rounds: usize,
        mut observer: O,
    ) -> Result<(), RunnerError>
    where
        O: FnMut(&RoundReport),
    {
        self.pump(Schedule::Rounds(max_rounds), &mut observer).await
    }

    /// One deterministic cycle, exposed for tests that step the runner
    /// instead of sleeping. It selects once and drains what it selected; it
    /// deliberately does *not* refill a lane mid-cycle, so a test can assert
    /// "one round executed exactly these intents". The production loop is
    /// [`Runner::run`].
    pub async fn run_round(&self) -> Result<RoundReport, RunnerError> {
        let mut state = Scheduler::default();
        if let Some(stop) = self.supervise(&mut state).await? {
            return Ok(state.into_report(Some(stop)));
        }
        if let Some(fatal) = state.fatal.take() {
            return Err(fatal);
        }
        self.plan_work(&mut state, false).await?;
        self.dispatch(&mut state, true).await?;
        while state.has_in_flight() && state.stop.is_none() && state.fatal.is_none() {
            self.complete_next(&mut state, false).await?;
        }
        if let Some(fatal) = state.fatal.take() {
            return Err(fatal);
        }
        self.finish_cycle(&mut state).await
    }

    /// Drives the scheduler until the requested stopping condition.
    async fn pump<O>(&self, schedule: Schedule, observer: &mut O) -> Result<(), RunnerError>
    where
        O: FnMut(&RoundReport),
    {
        let mut state = Scheduler::default();
        let mut cycles = 0usize;
        loop {
            if !state.has_in_flight() {
                if let Some(error) = state.planning_error.take() {
                    let stop = state.stop;
                    observer(&state.into_report(stop));
                    return Err(error);
                }
            }
            // Lock the deadline in the moment stop transitions to Some.
            // Subsequent loops must not refresh it -- otherwise a fresh
            // supervise() on every iteration would silently extend the
            // bound.
            if state.stop.is_some() && state.finalization_started_at.is_none() {
                state.finalization_started_at = Some(tokio::time::Instant::now());
            }
            // Supervisor checks come first on every pass, so a fuse, a
            // realtime drop or a worker panic is acted on before the next
            // dispatch rather than after a whole batch drains.
            if let Some(stop) = self.supervise(&mut state).await? {
                if !state.has_in_flight() {
                    let report = state.into_report(Some(stop));
                    observer(&report);
                    return Self::finish(stop, schedule);
                }
                // In-flight work keeps its ledger state; the gate is already
                // closed, so nothing new is admitted while it finishes.
            }
            // The deadline is bounded: a submit that never returns must
            // not pin the process here. Surfacing the timeout as a
            // run-stopping error is the right shape -- a systemd
            // supervisor can restart the runner, the in-flight attempt
            // stays in `submitting` so the recovery path queries the
            // venue rather than re-sending.
            if state.finalization_started_at.is_some()
                && state.has_in_flight()
                && Self::finalization_deadline_exceeded(&state, &self.deps.settings)
            {
                state.finalization_deadline_exceeded = true;
                let stop = state.stop.unwrap_or(StopReason::FuseOpen);
                let report = state.into_report(Some(stop));
                observer(&report);
                return Err(RunnerError::FinalizationDeadline);
            }
            if let Some(fatal) = state.fatal.take() {
                return Err(fatal);
            }
            if !state.has_in_flight() {
                if let Some(stop) = state.stop {
                    let report = state.into_report(Some(stop));
                    observer(&report);
                    return Self::finish(stop, schedule);
                }
            }

            // Start ready hot work first. Launch due GTD queries after planning,
            // immediately before selecting completions: a poll can need the sole
            // DB connection while the scheduler is supervising it.
            self.dispatch(&mut state, false).await?;
            let planned = match self.plan_work(&mut state, true).await {
                Ok(planned) => planned,
                Err(error) => {
                    self.deps.gate.request_stop();
                    state.stop = Some(StopReason::StopRequested);
                    state
                        .finalization_started_at
                        .get_or_insert_with(tokio::time::Instant::now);
                    state.planning_error = Some(error);
                    false
                }
            };
            if planned
                || (state.polls_ready
                    && self.polls_are_due(&state, tokio::time::Instant::now())
                    && self.poll_room(&state) > 0)
            {
                self.dispatch(&mut state, true).await?;
            }

            if state.has_in_flight() {
                // Handle exactly one completion, then go straight back to the
                // top: the next thing that happens is a dispatch, so a lane
                // that just freed is refilled on this very iteration.
                self.complete_next(&mut state, true).await?;
                continue;
            }

            if state.planning_error.is_some() {
                continue;
            }
            if state.planning_pending && self.deps.gate.admission_is_open() {
                tokio::task::yield_now().await;
                continue;
            }
            let report = self.finish_cycle(&mut state).await?;
            cycles += 1;
            observer(&report);
            // A returned hint or fallback wait requests a fresh durable scan.
            state.planning_pending = true;
            let idle_wait = self.idle_wait(&state);
            match schedule {
                Schedule::Rounds(limit) => {
                    wait_unless_retry(report.skip_wait, self.wait_for_work(idle_wait)).await;
                    if cycles >= limit {
                        return Ok(());
                    }
                }
                Schedule::UntilStop => {
                    wait_unless_retry(report.skip_wait, self.wait_for_work(idle_wait)).await;
                }
            }
        }
    }

    /// The idle wait: one tick, or less when a refused intent is due sooner.
    fn idle_wait(&self, state: &Scheduler) -> Duration {
        let tick = self.deps.settings.tick;
        state.next_deferral().map_or(tick, |until| {
            tick.min(until.saturating_duration_since(tokio::time::Instant::now()))
        })
    }

    async fn wait_for_work(&self, wait: Duration) {
        tokio::select! {
            _ = self.deps.registry.wait_for_commit() => {},
            _ = self.wakeup.wait_for_work(wait) => {},
        }
    }

    /// Maps a stop condition onto the loop's exit for the active schedule.
    fn finish(stop: StopReason, schedule: Schedule) -> Result<(), RunnerError> {
        match (schedule, stop) {
            (_, StopReason::StopRequested) => Ok(()),
            (Schedule::Rounds(_), _) => Ok(()),
            (Schedule::UntilStop, _) => Err(RunnerError::Persistent(PersistentError::FuseOpen)),
        }
    }

    /// True iff the runner has been stopped for longer than the configured
    /// finalization deadline and there is still in-flight work. A submit
    /// that never returns cannot pin the process past this bound.
    fn finalization_deadline_exceeded(state: &Scheduler, settings: &RunnerSettings) -> bool {
        let Some(started_at) = state.finalization_started_at else {
            return false;
        };
        started_at.elapsed() >= settings.finalization_deadline
    }

    /// Supervisor checks that gate every admission decision.
    ///
    /// The gate is shared with the submit marker, so closing it here also
    /// stops an operation that is already waiting on a lock or on a balance
    /// read -- not merely the next dispatch.
    async fn supervise(&self, state: &mut Scheduler) -> Result<Option<StopReason>, RunnerError> {
        if self.wakeup.ingestion_finished() {
            // A supervisor that has stopped for good is not a reconnect gap:
            // nothing will ever reopen the link, so this latches.
            self.deps.gate.latch_breaker();
            pause_fuse(
                &self.deps.pool,
                self.deps.settings.account_id,
                "all activity ingestion supervisors stopped",
                "copy_persistent",
            )
            .await
            .map_err(RunnerError::Persistent)?;
            return Ok(Some(StopReason::RealtimeStopped));
        }
        // The supervisor gate controls feed/stop/breaker state. Funding has
        // its own durable submit barrier; closing it must still allow reads
        // that resolve orders which already crossed the submission boundary.
        if self.wakeup.execution_available() {
            self.deps.gate.open_admission();
        } else {
            // Neither feed currently has observed health. This is a pause,
            // not a breaker: either source can restore admission, but cannot
            // clear an account fuse or an already latched breaker.
            self.deps.gate.close_admission();
        }
        if self.deps.gate.stop_is_requested() {
            self.deps.gate.close_admission();
            // Record the stop so the bounded finalization clock starts even
            // while work is in flight; otherwise an external stop (SIGTERM)
            // with a parked submit would wait for it forever.
            state.stop.get_or_insert(StopReason::StopRequested);
            if !state.has_in_flight() {
                return Ok(Some(StopReason::StopRequested));
            }
        }

        match retry_local_busy("ensure_fuse_clear", || {
            ensure_fuse_clear(&self.deps.pool, self.deps.settings.account_id)
        })
        .await
        {
            Ok(()) => {}
            Err(error) => {
                if is_sqlite_busy(&error.to_string()) {
                    state.events.push(RunnerEvent::Busy {
                        operation: "ensure_fuse_clear",
                        detail: error.to_string(),
                    });
                    return Ok(None);
                }
                // An open fuse is *not* a runner-fatal error. The previous
                // implementation propagated this via `?` and exited
                // `pump()` without checking `state.has_in_flight()`, which
                // meant an order already past the admission gate and
                // waiting on its submit reply could be lost -- the
                // process exited before the receipt came back. The
                // correct shape is "close admission, enter bounded
                // finalization": close the gate, record the stop on
                // `state.stop`, return Ok(None) so the outer loop's
                // existing in-flight draining logic processes every
                // dispatched task to its outcome, and only then exits.
                if matches!(error, PersistentError::FuseOpen) {
                    self.deps.gate.latch_breaker();
                    state.stop = Some(StopReason::FuseOpen);
                    return Ok(None);
                }
                return Err(RunnerError::Persistent(error));
            }
        }
        Ok(None)
    }

    /// One ordered planner progresses even while all HTTP slots are occupied.
    /// Transactions finish before returning; no planner is detached on shutdown.
    async fn plan_work(&self, state: &mut Scheduler, sliced: bool) -> Result<bool, RunnerError> {
        let now = tokio::time::Instant::now();
        if !state.planning_pending && state.next_plan.is_some_and(|next| now < next) {
            return Ok(false);
        }
        state.planning_pending = false;
        state.next_plan = Some(now + self.deps.settings.tick);
        if state.stop.is_some()
            || !self.wakeup.execution_available()
            || !self.deps.gate.admission_is_open()
        {
            return Ok(false);
        }
        let started = tokio::time::Instant::now();
        match retry_local_busy("plan_next_batch", || async {
            if sliced {
                super::plan::plan_next_slice(
                    &self.deps.pool,
                    self.deps.settings.account_id,
                    Duration::from_millis(10),
                )
                .await
            } else {
                super::plan_next_batch(&self.deps.pool, self.deps.settings.account_id)
                    .await
                    .map(|summary| super::plan::PlanSlice {
                        summary,
                        has_more: false,
                    })
            }
        })
        .await
        {
            Ok(slice) => {
                state.planning_pending = slice.has_more;
                state.next_plan = Some(tokio::time::Instant::now() + self.deps.settings.tick);
                if slice.summary.processed > 0 {
                    println!("scheduler_timing: stage=planning elapsed_us={} processed={} has_more={} unit=us",
                        started.elapsed().as_micros(), slice.summary.processed, slice.has_more);
                }
                Ok(slice.summary.pending > 0)
            }
            Err(error) if is_sqlite_busy(&error.to_string()) => {
                state.next_plan = Some(tokio::time::Instant::now() + self.deps.settings.tick);
                state.events.push(RunnerEvent::Busy {
                    operation: "plan_next_batch",
                    detail: error.to_string(),
                });
                Ok(false)
            }
            Err(error) => Err(RunnerError::Other(error.to_string())),
        }
    }

    /// Selects and dispatches already planned work to whatever is idle. Returns whether
    /// anything was dispatched.
    ///
    /// The ledger is re-read only when re-reading can actually admit
    /// something: free hot capacity, or a GTD lookup that has become due.
    /// With every slot busy this is a no-op, so a drain costs one select per
    /// free slot rather than one select per completed intent.
    async fn dispatch(
        &self,
        state: &mut Scheduler,
        allow_polls: bool,
    ) -> Result<bool, RunnerError> {
        // Whether the bounded enhanced scheduler applies is a property of the
        // account's funding authority. It is consulted once per round, and
        // only when the operator configured a capacity, so the legacy path
        // pays nothing for it.
        state.enhanced = self.enhanced_scheduling().await?;
        // Before any early return: an elapsed entry left behind would turn
        // the bounded waits below into a busy loop.
        state.expire_deferrals();
        if !self.wakeup.execution_available() || !self.deps.gate.admission_is_open() {
            return Ok(false);
        }

        let now = tokio::time::Instant::now();
        // Discover due polls even when every hot slot is occupied. The first
        // pass defers launching them, not reading their durable candidates.
        let poll_due = self.polls_are_due(state, now);
        let poll_room = self.poll_room(state) > 0;
        let has_room = state.hot.len() < self.hot_capacity(state);
        if !has_room && !(poll_due && poll_room) {
            return Ok(false);
        }

        // Sweep intents whose decision expired before any attempt could have
        // crossed the boundary, releasing their holds in the same
        // transaction.
        match retry_local_busy("sweep_expired_pre_submit", || {
            super::execute::sweep_expired_never_submitted_unowned(
                &self.deps.pool,
                self.deps.settings.account_id,
                Some(&self.deps.registry),
            )
        })
        .await
        {
            Ok(0) => {}
            Ok(cancelled) => {
                eprintln!("admission recovery: cancelled {cancelled} expired pre-submit intent(s)");
            }
            Err(error) => {
                if is_sqlite_busy(&error.to_string()) {
                    state.events.push(RunnerEvent::Busy {
                        operation: "sweep_expired_pre_submit",
                        detail: error.to_string(),
                    });
                    return Ok(false);
                }
                return Err(RunnerError::Other(error.to_string()));
            }
        }
        let scan_started = tokio::time::Instant::now();
        let selection = match retry_local_busy("list_runnable_intents", || {
            select_work(&self.deps.pool, &self.deps.settings, state.enhanced)
        })
        .await
        {
            Ok(selection) => selection,
            Err(error) => {
                if is_sqlite_busy(&error.to_string()) {
                    state.events.push(RunnerEvent::Busy {
                        operation: "list_runnable_intents",
                        detail: error.to_string(),
                    });
                    return Ok(false);
                }
                return Err(RunnerError::Persistent(error));
            }
        };
        if !selection.hot_work.is_empty() || !selection.polls.is_empty() {
            println!("scheduler_timing: stage=dispatch_scan elapsed_us={} hot_candidates={} poll_candidates={} unit=us",
                scan_started.elapsed().as_micros(), selection.hot_work.len(), selection.polls.len());
        }
        state.polls_ready = !selection.polls.is_empty();
        state.last_select = Some(tokio::time::Instant::now());

        let mut dispatched = false;

        if state.enhanced {
            // Fill the hot capacity. Unlike the legacy cut, more than one
            // operation may run in the same shard: what keeps them apart is
            // not the shard but the guards each one takes.
            dispatched |= self.dispatch_enhanced(state, selection.hot_work).await?;
        } else {
            // Fill every idle lane. A shard already running one operation is
            // skipped, so "one hot operation per lane" is structural rather
            // than something a queue has to police.
            for head in selection.hot_work {
                let shard = head.shard_id;
                let intent_id = head.intent_id;
                if state.busy_shards.contains(&shard)
                    || state.is_deferred(intent_id)
                    || !self.deps.gate.admission_is_open()
                {
                    continue;
                }
                let deps = Arc::clone(&self.deps);
                let Some(owner) = deps.registry.try_claim_intent(intent_id) else {
                    continue;
                };
                state.busy_shards.insert(shard);
                let dispatched_at = tokio::time::Instant::now();
                let task = tokio::spawn(async move {
                    // A fresh collateral cache per operation. A longer lived
                    // cache shared by all workers would serve a figure the
                    // account has since moved past; one per operation cannot
                    // outlive the intent that read it.
                    let balance = Arc::clone(&deps.balance);
                    let collateral = TickCollateralCache::new(balance.as_ref());
                    execute_owned(deps, &collateral, owner, dispatched_at, None).await
                });
                state
                    .hot
                    .push(Box::pin(async move { (shard, intent_id, task.await) }));
                dispatched = true;
            }
        }

        // Poll throttling happens here, before anything is dispatched. A
        // throttle applied after dispatch drops the result of a lookup that
        // already ran -- including a NeedsReconcile or an uncertain outcome
        // that has to reach the fuse.
        let now = tokio::time::Instant::now();
        if allow_polls && self.polls_are_due(state, now) && self.poll_room(state) > 0 {
            let budget = self.poll_room(state).min(selection.polls.len());
            if budget > 0 {
                state.last_polls = Some(now);
                for intent_id in selection.polls.iter().copied().take(budget) {
                    let Some(permit) = self.deps.registry.try_claim_query() else {
                        break;
                    };
                    let deps = Arc::clone(&self.deps);
                    // A poll can own the sole SQLite connection while an
                    // async query is pending. It must keep running when the
                    // scheduler awaits its own DB work (supervision, dispatch
                    // or another completion), or neither side can progress.
                    let task =
                        tokio::spawn(async move { poll_owned(deps, intent_id, permit).await });
                    let abort_on_drop = AbortPollOnDrop(task.abort_handle());
                    state.polls.push(Box::pin(async move {
                        let _abort_on_drop = abort_on_drop;
                        (intent_id, unwrap_join(task.await, "GTD poll task"))
                    }));
                }
                dispatched = true;
            }
        }

        Ok(dispatched)
    }

    /// How many hot operations may be in flight at once.
    ///
    /// The legacy scheduler runs one hot operation per persisted shard. The
    /// enhanced scheduler runs up to the configured capacity in total, across
    /// shards. The capacity counts whole hot operations, not venue requests:
    /// one operation issues its venue calls one after another, so it never
    /// holds more than one request open at a time.
    fn hot_capacity(&self, state: &Scheduler) -> usize {
        if state.enhanced {
            self.deps.settings.max_inflight_orders.unwrap_or(1).max(1) as usize
        } else {
            self.deps.settings.lane_count.max(1) as usize
        }
    }

    /// Whether the bounded enhanced scheduler applies to this account.
    ///
    /// An explicit capacity requires atomic cash admission, supplied by the
    /// venue cash cache. Freshness is checked during sizing and again at the
    /// submit marker; enabling scheduling does not warm cash.
    async fn enhanced_scheduling(&self) -> Result<bool, RunnerError> {
        let Some(capacity) = self.deps.settings.max_inflight_orders else {
            return Ok(false);
        };
        if capacity == 0 {
            return Ok(false);
        }
        if super::venue_cash_cache::load_settings(&self.deps.pool, self.deps.settings.account_id)
            .await
            .map_err(RunnerError::Other)?
            .is_some()
        {
            return Ok(true);
        }
        Ok(false)
    }

    /// Starts as many independent operations as the hot capacity allows.
    ///
    /// Each operation takes its guards *before* it starts, and it takes them
    /// in the order ownership, token, same-market. A guard that is already
    /// held is never waited for: the candidate is skipped and the dispatcher
    /// moves on to the next one, and everything acquired so far is released
    /// on the way out. That is what keeps the scheduler from parking a waiter
    /// on a lock and what keeps an unrelated intent from queueing behind a
    /// slow response.
    async fn dispatch_enhanced(
        &self,
        state: &mut Scheduler,
        heads: Vec<SelectedHead>,
    ) -> Result<bool, RunnerError> {
        let capacity = self.hot_capacity(state);
        let account_id = self.deps.settings.account_id;
        let mut dispatched = false;
        for head in heads {
            if state.hot.len() >= capacity {
                break;
            }
            if !self.deps.gate.admission_is_open() {
                break;
            }
            // Recently refused. Later intents of the same token still wait
            // behind it, exactly as they do while it is in flight.
            if state.is_deferred(head.intent_id) {
                continue;
            }
            let deps = Arc::clone(&self.deps);
            // Ownership first: only one unit of work may own an intent.
            let Some(owner) = deps.registry.try_claim_intent(head.intent_id) else {
                continue;
            };
            let guards_started = tokio::time::Instant::now();
            // Then the token guard, then the same-market guard. Both are
            // taken without waiting, so a contended guard releases what was
            // already taken and lets independent work start instead.
            let token_guard = deps.registry.token_guard(account_id, &head.token_id);
            let Ok(token) = token_guard.clone().try_lock_owned() else {
                continue;
            };
            let token_acquired = tokio::time::Instant::now();
            let Some(market) = deps.registry.try_lock_market(
                account_id,
                head.leader_id,
                &head.condition_id,
                head.exclusive_market,
            ) else {
                continue;
            };
            let market_acquired = tokio::time::Instant::now();
            let dispatched_at = guards_started;
            let marks = super::timing::DispatchMarks {
                dispatched: dispatched_at,
                guards_started,
                token_acquired,
                market_acquired,
            };
            let shard = head.shard_id;
            let intent_id = head.intent_id;
            let task = tokio::spawn(async move {
                // A fresh collateral cache per operation. A longer lived cache
                // shared by all workers would serve a figure the account has
                // since moved past; one per operation cannot outlive the
                // intent that read it.
                let balance = Arc::clone(&deps.balance);
                let collateral = TickCollateralCache::new(balance.as_ref());
                execute_owned(
                    deps,
                    &collateral,
                    owner,
                    dispatched_at,
                    Some(HeldGuards {
                        token,
                        market,
                        marks,
                    }),
                )
                .await
            });
            state
                .hot
                .push(Box::pin(async move { (shard, intent_id, task.await) }));
            dispatched = true;
        }
        Ok(dispatched)
    }

    fn polls_are_due(&self, state: &Scheduler, now: tokio::time::Instant) -> bool {
        let _ = state;
        polls_due(state.last_polls, now, self.deps.settings.tick)
    }

    fn poll_room(&self, state: &Scheduler) -> usize {
        self.deps
            .settings
            .max_gtd_queries
            .max(1)
            .saturating_sub(state.poll_count())
    }

    /// Awaits whichever operation finishes first and handles exactly that one.
    /// Handling one at a time is the point: a failed worker is latched as
    /// soon as it fails, not after its whole batch drains, and a freed lane is
    /// refilled on the very next dispatch.
    ///
    /// With `allow_redispatch`, ingestion hints wake planning even with all
    /// lanes occupied. Known planner backlog yields between slices; a lost
    /// hint is recovered by the planner's fallback clock.
    async fn complete_next(
        &self,
        state: &mut Scheduler,
        allow_redispatch: bool,
    ) -> Result<(), RunnerError> {
        // Hot work wins a tie so a steady stream of resting-order lookups
        // cannot starve submissions.
        //
        // Hints never contain executable work: every wake returns through
        // supervision and ledger selection. Notify coalesces repeated hints;
        // independent planning and selection clocks bound the fallback wait.
        //
        // "Idle" means free hot capacity: one free lane under the legacy
        // scheduler, one free slot under the enhanced one.
        let has_idle_lane = state.hot.len() < self.hot_capacity(state);
        let next_select_at = state
            .last_select
            .map(|last| last + self.deps.settings.tick)
            .unwrap_or_else(tokio::time::Instant::now);
        let next_select_at = state
            .next_deferral()
            .map_or(next_select_at, |until| until.min(next_select_at));
        // The supervision arm must run regardless of whether a lane is free.
        // With every lane busy, the previous implementation only had a
        // timer in the idle-lane branch; a slow submit, a balance read
        // that hangs, or a lock-holding peer would pin every lane, and
        // during that whole window a WS drop could not reach
        // `supervise()`. The arm fires at most one tick from now and
        // yields `Step::Supervise`; the match arm below calls
        // `supervise()` directly so the gate closes inside this call,
        // not after the next completion.
        let supervise_at = tokio::time::Instant::now() + self.deps.settings.tick;
        let step = if allow_redispatch && state.stop.is_none() {
            let next_plan_at = state.next_plan.unwrap_or_else(tokio::time::Instant::now);
            let next_work_at = if !self.deps.gate.admission_is_open() {
                supervise_at
            } else if has_idle_lane {
                next_select_at.min(next_plan_at)
            } else {
                next_plan_at
            };
            let wakeup = self
                .wakeup
                .wait_for_work(next_work_at.saturating_duration_since(tokio::time::Instant::now()));
            let supervise_tick = tokio::time::sleep_until(supervise_at);
            tokio::pin!(wakeup);
            tokio::pin!(supervise_tick);
            tokio::select! {
                biased;
                Some((shard, intent_id, result)) = state.hot.next() => {
                    Step::Hot { shard, intent_id, result }
                }
                Some((intent_id, result)) = state.polls.next() => {
                    Step::Poll { intent_id, result }
                }
                _ = tokio::task::yield_now(), if state.planning_pending => Step::Redispatch,
                _ = self.deps.registry.wait_for_commit() => Step::Redispatch,
                _ = &mut wakeup => Step::Redispatch,
                _ = &mut supervise_tick => Step::Supervise,
            }
        } else {
            let supervise_tick = tokio::time::sleep_until(supervise_at);
            tokio::pin!(supervise_tick);
            tokio::select! {
                biased;
                Some((shard, intent_id, result)) = state.hot.next() => {
                    Step::Hot { shard, intent_id, result }
                }
                Some((intent_id, result)) = state.polls.next() => {
                    Step::Poll { intent_id, result }
                }
                _ = &mut supervise_tick => Step::Supervise,
            }
        };

        match step {
            Step::Hot {
                shard,
                intent_id,
                result,
            } => {
                state.busy_shards.remove(&shard);
                self.handle_outcome(state, intent_id, unwrap_join(result, "lane task"), false)
                    .await?;
            }
            Step::Poll { intent_id, result } => {
                self.handle_outcome(state, intent_id, result, true).await?;
            }
            Step::Redispatch => {
                state.planning_pending = true;
            }
            Step::Supervise => {
                state.last_supervise = Some(tokio::time::Instant::now());
                if let Some(stop) = self.supervise(state).await? {
                    state.stop = Some(stop);
                }
            }
        }
        Ok(())
    }

    /// Turns one operation's outcome into events, and applies the fuse rules.
    #[allow(clippy::too_many_lines)]
    async fn handle_outcome(
        &self,
        state: &mut Scheduler,
        intent_id: i64,
        outcome: Result<OrchestrateOutcome, OrchestrateError>,
        is_poll: bool,
    ) -> Result<(), RunnerError> {
        if matches!(outcome, Ok(OrchestrateOutcome::NotAdmitted)) {
            state.defer(intent_id);
        } else {
            // Any other result may have released the cash, position or
            // evidence a refused intent is waiting for: recheck right away.
            state.deferred.clear();
        }
        match outcome {
            Ok(OrchestrateOutcome::Filled { filled_qty }) => {
                state.events.push(RunnerEvent::Filled {
                    intent_id,
                    filled_qty: filled_qty.to_string(),
                });
            }
            Ok(OrchestrateOutcome::Resting) => {
                state.events.push(RunnerEvent::Resting { intent_id });
            }
            Ok(OrchestrateOutcome::GtdLookupRetry { detail, remaining }) => {
                state.events.push(RunnerEvent::GtdLookupRetry {
                    intent_id,
                    detail,
                    remaining_seconds: remaining.num_seconds(),
                });
            }
            Ok(OrchestrateOutcome::Rejected) => {
                let reason: Option<String> =
                    sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
                        .bind(intent_id)
                        .fetch_one(&self.deps.pool)
                        .await
                        .unwrap_or(None);
                state.events.push(RunnerEvent::Rejected {
                    intent_id,
                    reason: reason.unwrap_or_default(),
                });
                if !is_poll {
                    // A crossing retry is an immediate, one-shot decision the
                    // orchestrator already owns; it is not a new dispatch.
                    if super::orchestrate::immediate_crossing_retry(&self.deps.pool, intent_id)
                        .await
                        .map_err(|error| RunnerError::Other(error.to_string()))?
                    {
                        state.immediate_retry = true;
                    }
                }
            }
            Ok(OrchestrateOutcome::Expired | OrchestrateOutcome::NotClaimed) => {
                state.events.push(RunnerEvent::NonSubmitted { intent_id });
            }
            Ok(OrchestrateOutcome::NotAdmitted) => {
                // Refused at the boundary, not failed. The intent is still in
                // the ledger and the gate says why, so the operator sees the
                // stop rather than a per-order error.
                state.events.push(RunnerEvent::NonSubmitted { intent_id });
            }
            Ok(OrchestrateOutcome::Blocked(reason))
            | Ok(OrchestrateOutcome::NeedsReconcile(reason)) => {
                // Token/intent-scoped: the orchestrator already opened a
                // reconciliation case and moved the intent to
                // `needs_reconcile`, which blocks only this account/token.
                // Other tokens keep trading; no account fuse is latched.
                state.events.push(RunnerEvent::Blocked {
                    intent_id,
                    reason: reason.to_owned(),
                });
            }
            Ok(OrchestrateOutcome::AccountFundsUncertain(reason)) => {
                open_runtime_fuse(&self.deps.pool, self.deps.settings.account_id, reason).await?;
                state.events.push(RunnerEvent::FuseLatched {
                    intent_id: Some(intent_id),
                    reason: reason.to_owned(),
                });
                self.deps.gate.latch_breaker();
                state.stop = Some(StopReason::FuseOpen);
            }
            Ok(OrchestrateOutcome::Uncertain) => {
                open_runtime_fuse(
                    &self.deps.pool,
                    self.deps.settings.account_id,
                    "uncertain submission",
                )
                .await?;
                self.deps.gate.latch_breaker();
                state.stop = Some(StopReason::FuseOpen);
            }
            Err(OrchestrateError::Persistent(PersistentError::DecisionExpired)) if !is_poll => {
                state.events.push(RunnerEvent::NonSubmitted { intent_id });
            }
            Err(OrchestrateError::Persistent(PersistentError::FuseOpen)) => {
                state.events.push(RunnerEvent::FuseLatched {
                    intent_id: None,
                    reason: "fuse already open".to_owned(),
                });
                self.deps.gate.latch_breaker();
                state.stop = Some(StopReason::FuseOpen);
            }
            Err(OrchestrateError::Persistent(error)) => {
                if is_poll {
                    open_runtime_fuse(
                        &self.deps.pool,
                        self.deps.settings.account_id,
                        &error.to_string(),
                    )
                    .await?;
                    self.deps.gate.latch_breaker();
                    state.stop = Some(StopReason::FuseOpen);
                } else if !matches!(
                    error,
                    // A budget refusal is a limit doing its job: the ledger is
                    // consistent and no operator is needed, so it stops this
                    // run without latching the fuse that would block the next
                    // one. `OrderNotionalExceeded` is deliberately absent: it
                    // is intercepted by `submit_prepared` long before this
                    // point, so reaching it means the interception regressed.
                    PersistentError::BudgetExceeded { .. }
                        | PersistentError::LeaderBudgetExhausted { .. }
                        | PersistentError::AccountBudgetExhausted { .. }
                ) {
                    open_runtime_fuse(
                        &self.deps.pool,
                        self.deps.settings.account_id,
                        &error.to_string(),
                    )
                    .await?;
                    state.events.push(RunnerEvent::FuseLatched {
                        intent_id: Some(intent_id),
                        reason: error.to_string(),
                    });
                    self.deps.gate.latch_breaker();
                    state.stop = Some(StopReason::FuseOpen);
                } else {
                    state.fatal = Some(RunnerError::Persistent(error));
                }
            }
            Err(error) => {
                open_runtime_fuse(
                    &self.deps.pool,
                    self.deps.settings.account_id,
                    &error.to_string(),
                )
                .await?;
                state.events.push(RunnerEvent::FuseLatched {
                    intent_id: Some(intent_id),
                    reason: error.to_string(),
                });
                self.deps.gate.latch_breaker();
                state.stop = Some(StopReason::FuseOpen);
            }
        }
        if !is_poll {
            state.executed.push(intent_id);
        }
        Ok(())
    }

    /// Ends one cycle: reconcile the drain decision and hand back the report.
    async fn finish_cycle(&self, state: &mut Scheduler) -> Result<RoundReport, RunnerError> {
        let executed = std::mem::take(&mut state.executed);
        let mut events = std::mem::take(&mut state.events);
        let immediate_retry = state.immediate_retry;
        let remaining = if !executed.is_empty() && !immediate_retry {
            match retry_local_busy("remaining_runnable_intents", || {
                count_remaining_work(&self.deps.pool, &self.deps.settings)
            })
            .await
            {
                Ok(remaining) => remaining,
                Err(error) if is_sqlite_busy(&error.to_string()) => {
                    events.push(RunnerEvent::Busy {
                        operation: "remaining_runnable_intents",
                        detail: error.to_string(),
                    });
                    0
                }
                Err(error) => return Err(RunnerError::Persistent(error)),
            }
        } else {
            0
        };
        let skip_wait = should_skip_wait_by_count(
            !executed.is_empty(),
            remaining,
            immediate_retry,
            state.consecutive,
        );
        state.consecutive = if skip_wait {
            state.consecutive.saturating_add(1)
        } else {
            0
        };
        state.immediate_retry = false;
        Ok(RoundReport {
            executed,
            events,
            remaining_work: remaining,
            skip_wait,
            stop: state.stop,
        })
    }
}

/// What one `complete_next` pass resolved to.
enum Step {
    Hot {
        shard: i64,
        intent_id: i64,
        result: Result<Result<OrchestrateOutcome, OrchestrateError>, tokio::task::JoinError>,
    },
    Poll {
        intent_id: i64,
        result: Result<OrchestrateOutcome, OrchestrateError>,
    },
    /// A work hint, known planner backlog or a fallback deadline requests
    /// another planning slice and selection of runnable ledger work.
    Redispatch,
    /// The supervision timer fired. The scheduler's `select!` would otherwise
    /// only wake on completions; with every lane busy, a WS drop during that
    /// window would not reach `supervise()` until the next completion. The
    /// outer loop calls `supervise()` at the top of every iteration, so
    /// returning here is enough -- no work to do.
    Supervise,
}

/// A panicked worker must not be mistaken for a completed one: the intent
/// keeps its ledger state and the failure is surfaced, never swallowed as a
/// silent no-op.
fn unwrap_join<T>(
    result: Result<Result<T, OrchestrateError>, tokio::task::JoinError>,
    what: &str,
) -> Result<T, OrchestrateError> {
    result.unwrap_or_else(|join_error| {
        Err(OrchestrateError::Execute(ExecuteError::Database(format!(
            "{what} did not complete: {join_error}"
        ))))
    })
}

/// Runs one hot intent under its unique owner, the token serialization guard
/// and, when the leader's persisted policy balances within a market, the
/// same-market guard.
///
/// Lock order is owner -> token -> market, and no database transaction is open
/// while a guard is being acquired.
async fn execute_owned<B, E, F, H, M>(
    deps: Arc<LaneDeps<B, E, F, H, M>>,
    collateral: &TickCollateralCache<'_, B>,
    owner: IntentOwner,
    dispatched_at: tokio::time::Instant,
    held: Option<HeldGuards>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader + Send + Sync + 'static,
    E: CopyExecution + Send + Sync + 'static,
    F: EnvelopeFactory + Send + Sync + 'static,
    H: StrictTradeHistoryReader + Send + Sync + 'static,
    M: SubmitAttemptMarker + Send + Sync + 'static,
{
    let intent_id = owner.intent_id();

    // Admission closed: the circuit breaker refuses new submissions, but the
    // intent stays in the ledger for recovery rather than being rejected.
    if !deps.gate.admission_is_open() {
        return Ok(OrchestrateOutcome::NotClaimed);
    }

    // The guards this operation holds. The dispatcher may hand them over
    // already taken -- that is the point of the enhanced scheduler, which
    // takes them without waiting so a contended guard skips to independent
    // work instead of parking a waiter on a lock. They must not be taken
    // again here: taking the same guard twice is either a deadlock or a
    // silently widened guard, and this function is where the venue call and
    // the accounting happen.
    let mut held = held;
    if held.is_none() {
        let Some(identity) = load_intent_identity(&deps.pool, intent_id).await? else {
            return Ok(OrchestrateOutcome::NotClaimed);
        };

        // Queue time covers the serialization guards; dispatch/task/identity
        // setup is recorded separately. It is measured here because the
        // instrumented future does not exist yet: this wait is a different
        // thing from any stage inside the order's own work, and conflating the
        // two is how a queueing regression hides inside a latency number.
        let queued_at = tokio::time::Instant::now();
        let token_guard = deps
            .registry
            .token_guard(identity.account_id, &identity.token_id);
        let token = token_guard.clone().lock_owned().await;
        let token_acquired = tokio::time::Instant::now();

        // The same-market guard is taken unconditionally. Tying it to *this*
        // intent's own `balance_within_market` snapshot was wrong: an intent
        // planned while the flag was off -- an older resting order, a SELL, a
        // poll apply -- would write the opposite token's lots without the guard
        // while a new balancing intent held it and was sizing from the same
        // rows. The resource is the confirmed-lot group, so every writer of
        // that group takes it, whatever its own policy says.
        let market = deps
            .registry
            .lock_market(
                identity.account_id,
                identity.leader_id,
                &identity.condition_id,
                identity.exclusive_market,
            )
            .await;

        held = Some(HeldGuards {
            token,
            market,
            marks: super::timing::DispatchMarks {
                dispatched: dispatched_at,
                guards_started: queued_at,
                token_acquired,
                market_acquired: tokio::time::Instant::now(),
            },
        });
    }
    let held = held.expect("the guards are taken above when they were not handed over");
    // The guards stay bound until this function returns: holding them is the
    // point, and releasing them earlier would let another writer of the same
    // token or the same confirmed-lot group read a figure this operation has
    // not written yet.
    let HeldGuards {
        token: _token,
        market: _market,
        marks,
    } = held;

    super::timing::with_dispatch(
        marks,
        execute_one_intent_with_marker(
            &deps.pool,
            collateral,
            deps.execution.as_ref(),
            deps.envelopes.as_ref(),
            deps.history.as_ref(),
            deps.marker.as_ref(),
            intent_id,
            Utc::now(),
        ),
    )
    .await
}

/// The guards one operation holds for its whole life, and the timing marks of
/// the moment they were taken.
///
/// The guards are held through the venue call and through the accounting:
/// releasing them earlier would let another writer of the same token or the
/// same confirmed-lot group read a figure the first operation has not
/// written yet.
struct HeldGuards {
    token: tokio::sync::OwnedMutexGuard<()>,
    market: super::registry::MarketHold,
    marks: super::timing::DispatchMarks,
}

impl<B, E, F, H> Runner<B, E, F, H, super::orchestrate::StandardSubmitAttemptMarker>
where
    B: StrictAccountBalanceReader + Send + Sync + 'static,
    E: CopyExecution + Send + Sync + 'static,
    F: EnvelopeFactory + Send + Sync + 'static,
    H: StrictTradeHistoryReader + Send + Sync + 'static,
{
    /// Convenience constructor for the standard marker, which performs no
    /// budget reservation of its own. Production uses
    /// [`super::persistent::PersistentSubmitMarker`] through [`Runner::new`].
    pub fn new_standard(
        pool: SqlitePool,
        settings: RunnerSettings,
        balance: Arc<B>,
        execution: Arc<E>,
        envelopes: Arc<F>,
        history: Arc<H>,
    ) -> Self {
        // One gate for the scheduler and the marker. Handing the marker its
        // own, or none, would leave the boundary unenforced for this marker
        // type -- and an unenforced boundary is exactly what makes a stopped
        // order keep reaching the venue.
        let gate = Arc::new(SupervisorGate::new());
        Self::with_wakeup_and_gate(
            pool,
            settings,
            balance,
            execution,
            envelopes,
            history,
            Arc::new(super::orchestrate::StandardSubmitAttemptMarker {
                gate: Some(Arc::clone(&gate)),
            }),
            Arc::new(ImmediateWakeup),
            gate,
        )
    }
}

/// Polls one resting GTD: a read-only venue fetch, then a guarded apply.
///
/// The split is what keeps a slow lookup off the execution slots. Ownership
/// of the intent is claimed for the whole operation so a hot execution for the
/// same intent can never overlap its own apply, and the apply half takes the
/// token guard so a lot write cannot interleave with another token's sizing.
async fn poll_owned<B, E, F, H, M>(
    deps: Arc<LaneDeps<B, E, F, H, M>>,
    intent_id: i64,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader + Send + Sync + 'static,
    E: CopyExecution + Send + Sync + 'static,
    F: EnvelopeFactory + Send + Sync + 'static,
    H: StrictTradeHistoryReader + Send + Sync + 'static,
    M: SubmitAttemptMarker + Send + Sync + 'static,
{
    super::timing::instrument(&deps.pool, intent_id, async {
        let Some(owner) = deps.registry.try_claim_intent(intent_id) else {
            return Ok(OrchestrateOutcome::NotClaimed);
        };
        let Some(identity) = load_intent_identity(&deps.pool, owner.intent_id()).await? else {
            return Ok(OrchestrateOutcome::NotClaimed);
        };
        // The query permit covers only the read-only venue request. It is
        // returned before any guard is awaited, so a lookup whose token is
        // busy submitting cannot pin the shared lookup budget (PERF-11).
        let fetched = tokio::select! {
            biased;
            _ = deps.registry.feedback_changed() => return Ok(OrchestrateOutcome::NotClaimed),
            result = super::orchestrate::delayed_fak::fetch_any(
                &deps.pool, deps.execution.as_ref(), intent_id,
            ) => result?,
        };
        drop(permit);
        // Book authenticated stream confirmations first; it takes and
        // releases the same guards itself. The apply below re-checks the
        // attempt identity and status inside its own transaction.
        super::user_feedback::account_confirmed_owned(&deps.pool, intent_id, &deps.registry)
            .await
            .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?;
        let Some(fetched) = fetched else {
            return Ok(OrchestrateOutcome::NotClaimed);
        };
        let token_guard = deps
            .registry
            .token_guard(identity.account_id, &identity.token_id);
        let _token = token_guard.lock().await;
        // Poll apply writes only this token's lots: a shared market hold.
        let _market = deps
            .registry
            .lock_market(
                identity.account_id,
                identity.leader_id,
                &identity.condition_id,
                false,
            )
            .await;
        match fetched {
            super::orchestrate::delayed_fak::AcceptedFetch::Fak(fetched) => {
                super::orchestrate::delayed_fak::apply(&deps.pool, fetched, Utc::now()).await
            }
            super::orchestrate::delayed_fak::AcceptedFetch::Gtd(fetched) => {
                super::orchestrate::apply_gtd_status(&deps.pool, fetched, Utc::now()).await
            }
        }
    })
    .await
}

struct IntentIdentity {
    account_id: i64,
    leader_id: i64,
    token_id: String,
    condition_id: String,
    /// A `balance_within_market` BUY; an unreadable snapshot is treated as
    /// one, which only narrows concurrency.
    exclusive_market: bool,
}

/// Reads the minimum identity the locks need. One round trip per hot intent,
/// before any guard is taken.
async fn load_intent_identity(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Option<IntentIdentity>, OrchestrateError> {
    let row: Option<(i64, i64, String, String, String, String)> = sqlx::query_as(
        "SELECT ci.account_id, ci.leader_id, ci.token_id, le.condition_id, ci.side, \
         ci.config_snapshot_json \
         FROM copy_intents ci JOIN leader_events le ON le.id = ci.event_id WHERE ci.id = ?",
    )
    .bind(intent_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        OrchestrateError::Execute(super::execute::ExecuteError::Database(error.to_string()))
    })?;
    let Some((account_id, leader_id, token_id, condition_id, side, snapshot_json)) = row else {
        return Ok(None);
    };
    let exclusive_market = side == "BUY"
        && serde_json::from_str::<PolicySnapshot>(&snapshot_json)
            .map(|snapshot| snapshot.balance_within_market)
            .unwrap_or(true);
    Ok(Some(IntentIdentity {
        account_id,
        leader_id,
        token_id,
        condition_id,
        exclusive_market,
    }))
}

// ---------------------------------------------------------------- selection --

#[derive(Debug, Default)]
struct WorkSelection {
    /// One intent per active shard, with the shard it was persisted under.
    /// Under the enhanced scheduler this is every eligible head, not one per
    /// shard.
    hot_work: Vec<SelectedHead>,
    polls: Vec<i64>,
}

/// Reads the runnable set and applies the per-round scheduling rules.
///
/// One query hydrates every candidate, so a round is a fixed number of
/// database round trips regardless of how much work is queued.
async fn select_work(
    pool: &SqlitePool,
    settings: &RunnerSettings,
    enhanced: bool,
) -> Result<WorkSelection, PersistentError> {
    let (poll_ids, work_ids) = list_runnable_intents_by_phase(pool, settings.account_id)
        .await
        .map_err(|error| PersistentError::Database(error.to_string()))?;
    let polls = hydrate(pool, settings, &poll_ids).await?;
    let work = hydrate(pool, settings, &work_ids).await?;
    let hot_work = if enhanced {
        pick_expanded_heads(work, settings.lane_count)
    } else {
        pick_lane_heads(work, settings.lane_count)
    };
    Ok(WorkSelection {
        hot_work,
        polls: polls
            .into_iter()
            .map(|candidate| candidate.intent_id)
            .collect(),
    })
}

/// Loads each candidate's immutable scheduling identity and keeps only the
/// ones this process is allowed to act for.
async fn hydrate(
    pool: &SqlitePool,
    settings: &RunnerSettings,
    ids: &[i64],
) -> Result<Vec<Candidate>, PersistentError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }

    // Candidate selection can return a large backlog. Keep the query count
    // bounded while avoiding one SQLite round trip per intent. The chunk is
    // below SQLite's default bind-parameter limit and also keeps the SQL
    // statement small for recovery scans.
    const MAX_BIND_IDS: usize = 500;
    type CandidateRow = (
        i64,
        i64,
        i64,
        String,
        String,
        Option<String>,
        String,
        String,
    );
    let mut by_id = HashMap::with_capacity(ids.len());
    for chunk in ids.chunks(MAX_BIND_IDS) {
        let mut query = QueryBuilder::<Sqlite>::new(
            "SELECT i.id, i.leader_id, i.shard_id, i.token_id, e.condition_id, \
             i.decision_deadline_at, i.config_snapshot_json, i.side \
             FROM copy_intents i JOIN leader_events e ON e.id = i.event_id \
             WHERE i.id IN (",
        );
        let mut separated = query.separated(", ");
        for id in chunk {
            separated.push_bind(id);
        }
        separated.push_unseparated(")");
        let rows: Vec<CandidateRow> = query
            .build_query_as()
            .fetch_all(pool)
            .await
            .map_err(|error| PersistentError::Database(error.to_string()))?;

        for (id, leader_id, shard_id, token_id, condition_id, deadline, snapshot_json, side) in rows
        {
            by_id.insert(
                id,
                (
                    leader_id,
                    shard_id,
                    token_id,
                    condition_id,
                    deadline,
                    snapshot_json,
                    side,
                ),
            );
        }
    }

    let mut candidates = Vec::with_capacity(ids.len());
    for id in ids {
        let Some((leader_id, shard_id, token_id, condition_id, deadline, snapshot_json, side)) =
            by_id.remove(id)
        else {
            continue;
        };
        if !settings.allowed_leader_ids.contains(&leader_id) {
            continue;
        }
        let snapshot: PolicySnapshot = serde_json::from_str(&snapshot_json)
            .map_err(|_| PersistentError::MalformedBudgetState)?;
        let snapshot_max: Decimal = snapshot
            .max_order_notional
            .parse()
            .map_err(|_| PersistentError::MalformedBudgetState)?;
        if snapshot_max > settings.max_order_notional {
            return Err(PersistentError::ConfigMismatch);
        }
        let exclusive_market = side == "BUY" && snapshot.balance_within_market;
        candidates.push(Candidate {
            exclusive_market,
            intent_id: *id,
            shard_id,
            leader_id,
            token_id,
            condition_id,
            deadline: deadline
                .as_deref()
                .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&Utc)),
        });
    }
    Ok(candidates)
}

/// The order key of a candidate: a missing deadline sorts last, matching the
/// ledger query's own `ORDER BY CASE WHEN deadline IS NULL THEN 1 ELSE 0 END,
/// deadline ASC, id ASC`. `Option`'s natural order is the opposite, so the key
/// carries an explicit rank rather than leaning on it.
fn candidate_order_key(candidate: &Candidate) -> (u8, DateTime<Utc>, i64) {
    match candidate.deadline {
        Some(deadline) => (0u8, deadline, candidate.intent_id),
        None => (1u8, DateTime::<Utc>::MIN_UTC, candidate.intent_id),
    }
}

/// Chooses at most one executable intent per shard.
///
/// Within a shard, each token contributes only its queue head (lowest
/// persisted id) so a later intent for the same token can never overtake an
/// earlier one; between those heads the earliest deadline wins.
fn pick_lane_heads(work: Vec<Candidate>, lane_count: u32) -> Vec<SelectedHead> {
    if work.is_empty() {
        return Vec::new();
    }
    let lanes = lane_count.max(1) as i64;
    let mut per_lane: BTreeMap<i64, Vec<Candidate>> = BTreeMap::new();
    for candidate in work {
        // A shard outside the active schedule is never rerouted: misrouting
        // would let two lanes believe they own the intent.
        if candidate.shard_id < 0 || candidate.shard_id >= lanes {
            continue;
        }
        per_lane
            .entry(candidate.shard_id)
            .or_default()
            .push(candidate);
    }

    let mut heads = Vec::with_capacity(per_lane.len());
    for (shard, mut lane) in per_lane {
        lane.sort_by_key(|candidate| candidate.intent_id);
        let mut token_heads: HashMap<String, Candidate> = HashMap::new();
        for candidate in lane {
            token_heads
                .entry(candidate.token_id.clone())
                .or_insert(candidate);
        }
        let head = token_heads
            .into_values()
            .min_by(|left, right| candidate_order_key(left).cmp(&candidate_order_key(right)))
            .expect("a lane always has at least one candidate");
        heads.push(SelectedHead {
            shard_id: shard,
            intent_id: head.intent_id,
            leader_id: head.leader_id,
            token_id: head.token_id,
            condition_id: head.condition_id,
            deadline: head.deadline,
            exclusive_market: head.exclusive_market,
        });
    }
    heads.sort_unstable_by_key(|head| (head.shard_id, head.intent_id));
    heads
}

/// Chooses every executable intent that may start now, not one per shard.
///
/// The legacy cut -- one head per shard -- is what makes a slow response for
/// one intent hold back an unrelated one in the same shard. The enhanced
/// scheduler keeps the two rules that make concurrent execution safe and
/// drops only that cut:
///
/// * each token still contributes only its queue head (lowest persisted id),
///   so a later intent for the same token can never overtake an earlier one;
/// * a shard outside the active schedule is still never rerouted.
///
/// The heads are ordered by the same rule the legacy cut uses inside a shard
/// (earliest deadline first, a missing deadline last), so the earliest
/// eligible work starts first and a busy head cannot starve the rest: the
/// dispatcher simply moves on to the next head it can start.
fn pick_expanded_heads(work: Vec<Candidate>, lane_count: u32) -> Vec<SelectedHead> {
    if work.is_empty() {
        return Vec::new();
    }
    let lanes = lane_count.max(1) as i64;
    let mut token_heads: HashMap<String, Candidate> = HashMap::new();
    for candidate in work {
        // A shard outside the active schedule is never rerouted, exactly as
        // in the legacy cut.
        if candidate.shard_id < 0 || candidate.shard_id >= lanes {
            continue;
        }
        let head = token_heads
            .entry(candidate.token_id.clone())
            .or_insert_with(|| candidate.clone());
        if candidate.intent_id < head.intent_id {
            *head = candidate;
        }
    }
    let mut heads: Vec<SelectedHead> = token_heads
        .into_values()
        .map(|candidate| SelectedHead {
            shard_id: candidate.shard_id,
            intent_id: candidate.intent_id,
            leader_id: candidate.leader_id,
            token_id: candidate.token_id,
            condition_id: candidate.condition_id,
            deadline: candidate.deadline,
            exclusive_market: candidate.exclusive_market,
        })
        .collect();
    heads.sort_by_key(|head| head.order_key());
    heads
}

/// How much runnable work is still queued, used for the drain decision. The
/// same eligibility rules as selection, without the one-per-lane cut, so a
/// truncated lane never looks like an empty queue.
async fn count_remaining_work(
    pool: &SqlitePool,
    settings: &RunnerSettings,
) -> Result<usize, PersistentError> {
    let (_, work_ids) = list_runnable_intents_by_phase(pool, settings.account_id)
        .await
        .map_err(|error| PersistentError::Database(error.to_string()))?;
    let work = hydrate(pool, settings, &work_ids).await?;
    Ok(work.len())
}

async fn open_runtime_fuse(
    pool: &SqlitePool,
    account_id: i64,
    reason: &str,
) -> Result<(), RunnerError> {
    pause_fuse(pool, account_id, reason, "copy_persistent")
        .await
        .map_err(RunnerError::Persistent)
}

async fn retry_local_busy<T, E, F, Fut>(operation: &str, mut work: F) -> Result<T, E>
where
    E: fmt::Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    for (attempt, delay) in BUSY_RETRY_DELAYS.iter().enumerate() {
        match work().await {
            Err(error) if is_sqlite_busy(&error.to_string()) => {
                eprintln!(
                    "DB_BUSY: component=runner operation={operation} retry={} delay_ms={}",
                    attempt + 1,
                    delay.as_millis()
                );
                tokio::time::sleep(*delay).await;
            }
            result => return result,
        }
    }
    work().await
}

/// Timer-only fallback for callers without an ingestion notification source.
/// A one-shot round does not wait; continuous operation still needs pacing.
struct ImmediateWakeup;

impl RunnerWakeup for ImmediateWakeup {
    fn execution_available(&self) -> bool {
        true
    }

    fn ingestion_finished(&self) -> bool {
        false
    }

    fn wait_for_work(&self, tick: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::time::sleep(tick))
    }
}

/// Requests a graceful stop of a running [`Runner`] from outside its loop.
///
/// Closing the gate stops new admission; in-flight work still finishes,
/// bounded by [`RunnerSettings::finalization_deadline`]. The registry nudge
/// wakes an idle loop that would otherwise sleep until its next tick.
#[derive(Clone)]
pub struct RunnerStopHandle {
    gate: Arc<SupervisorGate>,
    registry: Arc<ExecutionRegistry>,
}

impl RunnerStopHandle {
    pub fn request_stop(&self) {
        self.gate.request_stop();
        self.registry.notify_committed();
    }
}

#[derive(Debug)]
pub enum RunnerError {
    LockCollision,
    Persistent(PersistentError),
    /// The finalization deadline elapsed with work still in flight. The
    /// runner exits without joining the spawned tasks so a parked submit
    /// cannot pin the process forever; the in-flight attempt stays in
    /// `submitting` so the next process queries the venue rather than
    /// re-submitting.
    FinalizationDeadline,
    /// The adapter could not reach the venue during startup, before the
    /// runner admitted any work. Retrying the whole start is safe.
    TransientStartup(String),
    Other(String),
}

impl RunnerError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::LockCollision => EXIT_LOCK_COLLISION,
            Self::Persistent(error) => error.exit_code(),
            Self::Other(_) => EXIT_CONFIG,
            // The runner exited on a fuse-style shutdown, so the
            // process-level exit code is the same as a fuse-driven
            // shutdown. The supervisor restarts on this code.
            Self::FinalizationDeadline => EXIT_CONFIG,
            Self::TransientStartup(_) => crate::copytrading::persistent::EXIT_TRANSIENT_STARTUP,
        }
    }
}

impl fmt::Display for RunnerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LockCollision => write!(formatter, "copy-engine process lock is already held"),
            Self::Persistent(error) => write!(formatter, "{error}"),
            Self::Other(error) => write!(formatter, "{error}"),
            Self::TransientStartup(error) => {
                write!(formatter, "transient startup failure, will retry: {error}")
            }
            Self::FinalizationDeadline => write!(
                formatter,
                "finalization deadline elapsed with in-flight work; \
                 the runner exited so a parked submit cannot pin the process"
            ),
        }
    }
}

#[cfg(test)]
mod exit_code_tests {
    use super::*;
    use crate::copytrading::persistent::EXIT_TRANSIENT_STARTUP;

    const UNIT: &str = include_str!("../../deploy/systemd/polycopy-engine-persistent.service");

    fn unit_value(key: &str) -> String {
        UNIT.lines()
            .rev()
            .find_map(|line| line.strip_prefix(key)?.strip_prefix('='))
            .unwrap_or_default()
            .trim()
            .to_owned()
    }

    // OPS-04: a transient startup failure must exit with a code systemd
    // restarts, while fail-closed codes stay in RestartPreventExitStatus.
    #[test]
    fn transient_startup_exit_is_restarted_by_the_unit_and_fail_closed_exits_are_not() {
        let error = RunnerError::TransientStartup("synthetic".to_owned());
        assert_eq!(error.exit_code(), EXIT_TRANSIENT_STARTUP);
        assert_eq!(unit_value("Restart"), "on-failure");
        let prevented: Vec<i32> = unit_value("RestartPreventExitStatus")
            .split_whitespace()
            .map(|code| code.parse().unwrap())
            .collect();
        assert!(
            !prevented.contains(&EXIT_TRANSIENT_STARTUP),
            "{prevented:?}"
        );
        for code in [
            EXIT_LOCK_COLLISION,
            EXIT_CONFIG,
            crate::copytrading::persistent::EXIT_FUSE_OPEN,
        ] {
            assert!(prevented.contains(&code), "{code} must stay fail-closed");
        }
    }
}

#[cfg(test)]
mod scheduling_tests {
    use super::*;

    fn candidate(
        intent_id: i64,
        shard_id: i64,
        token_id: &str,
        deadline: Option<&str>,
    ) -> Candidate {
        Candidate {
            intent_id,
            shard_id,
            leader_id: 1,
            condition_id: "synthetic-condition".to_owned(),
            token_id: token_id.to_owned(),
            deadline: deadline.map(|value| {
                DateTime::parse_from_rfc3339(value)
                    .expect("deadline literal")
                    .with_timezone(&Utc)
            }),
            exclusive_market: false,
        }
    }

    #[test]
    fn enhanced_heads_choose_oldest_token_id_despite_reversed_deadlines() {
        let heads = pick_expanded_heads(
            vec![
                candidate(2, 0, "900001", Some("2030-01-01T00:00:05Z")),
                candidate(1, 0, "900001", Some("2030-01-01T00:00:30Z")),
                candidate(3, 0, "900002", Some("2030-01-01T00:00:20Z")),
            ],
            1,
        );
        assert_eq!(
            heads.iter().map(|h| h.intent_id).collect::<Vec<_>>(),
            vec![3, 1]
        );
    }

    #[test]
    fn one_head_per_shard_and_a_later_intent_never_overtakes_its_token() {
        let heads = pick_lane_heads(
            vec![
                candidate(1, 0, "900001", Some("2030-01-01T00:00:10Z")),
                candidate(2, 0, "900001", Some("2030-01-01T00:00:05Z")),
                candidate(3, 1, "900002", Some("2030-01-01T00:00:20Z")),
            ],
            2,
        );
        // Lane 0 takes intent 1: it is token 900001's persisted head, even
        // though intent 2 has the earlier deadline.
        assert_eq!(
            heads
                .iter()
                .map(|h| (h.shard_id, h.intent_id))
                .collect::<Vec<_>>(),
            vec![(0, 1), (1, 3)]
        );
    }

    #[test]
    fn between_token_heads_the_earliest_deadline_wins() {
        let heads = pick_lane_heads(
            vec![
                candidate(1, 0, "900001", Some("2030-01-01T00:00:30Z")),
                candidate(2, 0, "900002", Some("2030-01-01T00:00:20Z")),
            ],
            1,
        );
        assert_eq!(
            heads
                .iter()
                .map(|h| (h.shard_id, h.intent_id))
                .collect::<Vec<_>>(),
            vec![(0, 2)]
        );
    }

    #[test]
    fn a_missing_deadline_sorts_last() {
        let heads = pick_lane_heads(
            vec![
                candidate(1, 0, "900001", None),
                candidate(2, 0, "900002", Some("2030-01-01T00:00:20Z")),
            ],
            1,
        );
        assert_eq!(
            heads
                .iter()
                .map(|h| (h.shard_id, h.intent_id))
                .collect::<Vec<_>>(),
            vec![(0, 2)]
        );
    }

    #[test]
    fn an_intent_persisted_for_a_lane_outside_the_schedule_is_never_rerouted() {
        let heads = pick_lane_heads(
            vec![
                candidate(1, 7, "900001", Some("2030-01-01T00:00:20Z")),
                candidate(2, 0, "900002", Some("2030-01-01T00:00:30Z")),
            ],
            2,
        );
        assert_eq!(
            heads
                .iter()
                .map(|h| (h.shard_id, h.intent_id))
                .collect::<Vec<_>>(),
            vec![(0, 2)],
            "shard 7 is refused, not folded into lane 0"
        );
    }

    #[tokio::test]
    async fn a_single_lane_still_returns_work_in_persisted_order() {
        let heads = pick_lane_heads(
            vec![
                candidate(5, 0, "900001", Some("2030-01-01T00:00:30Z")),
                candidate(4, 0, "900002", Some("2030-01-01T00:00:10Z")),
            ],
            1,
        );
        assert_eq!(
            heads
                .iter()
                .map(|h| (h.shard_id, h.intent_id))
                .collect::<Vec<_>>(),
            vec![(0, 4)]
        );
    }
}
