//! The production execution runner: one scheduling round, and the loop that
//! repeats it.
//!
//! This module exists so the loop that places real orders is callable from a
//! test. Before it, the loop lived entirely inside
//! `src/bin/copy_persistent.rs::live::run`: a `for` over the runnable intents
//! that awaited every operation before starting the next. That made it
//! impossible to test anything about the loop itself -- `docs/STATUS.md`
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
    fmt, future::Future,
    pin::Pin,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures_util::{stream::FuturesUnordered, StreamExt};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

use super::{
    db::{is_sqlite_busy, BUSY_RETRY_DELAYS},
    orchestrate::{
        execute_one_intent_with_marker, list_runnable_intents_by_phase, OrchestrateError,
        OrchestrateOutcome,
    },
    execute::ExecuteError,
    persistent::{pause_fuse, PersistentError, EXIT_CONFIG, EXIT_LOCK_COLLISION},
    plan::PolicySnapshot,
    registry::{ExecutionRegistry, IntentOwner},
    runner_batch::{
        polls_due, should_skip_wait_by_count, wait_unless_retry,
    },
};
use crate::venue::intl_clob::{
    OutcomeTokenId, StrictAccountBalanceReader, StrictTradeHistoryError,
    StrictTradeHistoryReader, TickCollateralCache,
};
use super::{
    orchestrate::{EnvelopeFactory, SubmitAttemptMarker},
    persistent::ensure_fuse_clear,
    reconcile::CopyExecution,
};

/// The wakeup and realtime-health source the runner blocks on when it has no
/// work. Object safe so the real ingest guard and a test double are
/// interchangeable.
pub trait RunnerWakeup: Send + Sync {
    /// False during a WebSocket reconnect gap. The runner plans and submits
    /// nothing while this is false, but a REST backfill row still cannot
    /// create executable work, so nothing is lost by pausing.
    fn realtime_connected(&self) -> bool;
    /// True once the realtime supervisor has stopped for good.
    fn realtime_finished(&self) -> bool;
    fn wait_for_work(
        &self,
        tick: Duration,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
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
            finalization_deadline: Duration::from_secs(30),
        }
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
    token_id: String,
    /// Read by the timing attribution stage, which reports BUY and SELL
    /// waits separately.
    #[allow(dead_code)]
    side: String,
    deadline: Option<DateTime<Utc>>,
}

/// A `RunnerEvent` is something the operator must be able to see. The binary
/// renders them; the runner decides them, so the fuse and rejection rules are
/// covered by tests rather than by the binary's formatting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunnerEvent {
    Filled { intent_id: i64, filled_qty: String },
    Resting { intent_id: i64 },
    GtdLookupRetry {
        intent_id: i64,
        detail: String,
        remaining_seconds: i64,
    },
    Rejected { intent_id: i64, reason: String },
    NonSubmitted { intent_id: i64 },
    Blocked { intent_id: i64, reason: String },
    /// The runner latched the fuse. `intent_id` is absent when no single
    /// intent is responsible (supervisor-level stop).
    FuseLatched { intent_id: Option<i64>, reason: String },
    Busy { operation: &'static str, detail: String },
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
    /// Shared flag tracking whether a background reconciliation task is
    /// currently alive. The runner clears it from the spawned task so a
    /// subsequent tick can issue the next pass.
    reconciliation_in_flight: Arc<std::sync::atomic::AtomicBool>,
    /// When the last periodic reconciliation pass was spawned. A new
    /// pass is kicked off every `tick` so the venue's history is
    /// re-queried for still-unconfirmed spends even if no further
    /// Filled events arrive. Held on `LaneDeps` rather than on the
    /// per-round `Scheduler` because the periodic gate has to survive
    /// across `run_round()` boundaries; otherwise a test that calls
    /// `run_round()` repeatedly would lose the previous pass's timestamp
    /// and never schedule a fresh one.
    last_reconcile: Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
}

impl<B, E, F, H, M> LaneDeps<B, E, F, H, M> {
    /// The deadline for the next periodic reconciliation pass, if a
    /// prior pass has already been spawned. Reads `last_reconcile` under
    /// the same mutex the spawn path uses, so the periodic check sees a
    /// consistent timestamp.
    fn last_reconcile_due_at(&self, tick: Duration) -> Option<tokio::time::Instant> {
        self.last_reconcile
            .lock()
            .expect("reconcile lock")
            .map(|last| last + tick)
    }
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
                    Result<
                        Result<OrchestrateOutcome, OrchestrateError>,
                        tokio::task::JoinError,
                    >,
                ),
            > + Send,
    >,
>;
type PollCompletion = Pin<
    Box<
        dyn std::future::Future<
                Output = (i64, Result<OrchestrateOutcome, OrchestrateError>),
            > + Send,
    >,
>;

/// Live scheduling state. In-flight work is held as futures that resolve to
/// their outcome, so "whichever finishes first" is a real join rather than a
/// poll loop, and a finished lane is refilled on the very next dispatch.
#[derive(Default)]
struct Scheduler {
    busy_shards: std::collections::BTreeSet<i64>,
    hot: FuturesUnordered<HotCompletion>,
    polls: FuturesUnordered<PollCompletion>,
    events: Vec<RunnerEvent>,
    executed: Vec<i64>,
    consecutive: u32,
    last_polls: Option<tokio::time::Instant>,
    /// When the ledger was last re-read. Bounds how often an *idle* lane is
    /// allowed to wake up and look for work that arrived while every other
    /// lane was busy, so the loop cannot spin on a wakeup that reports
    /// nothing.
    last_select: Option<tokio::time::Instant>,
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
}

impl Scheduler {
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
        Self {
            deps: Arc::new(LaneDeps {
                pool,
                settings,
                balance,
                execution,
                envelopes,
                history,
                marker,
                registry: Arc::new(ExecutionRegistry::new()),
                gate,
                reconciliation_in_flight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                last_reconcile: Arc::new(std::sync::Mutex::new(None)),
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

    pub fn settings(&self) -> &RunnerSettings {
        &self.deps.settings
    }

    /// Awaits any in-flight background reconciliation pass spawned by
    /// the Filled / periodic-tick paths. Test-only helper: production
    /// callers never wait for a background task. The runner itself
    /// never reads from this future, so a spawned reconciliation task
    /// that finishes before this call returns still completes its work.
    #[allow(dead_code)]
    pub async fn wait_for_reconciliation(&self) {
        while self
            .deps
            .reconciliation_in_flight
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// Test-only: true while a background reconciliation task is
    /// currently alive. Tests use this to prove the spawned task clears
    /// the in-flight flag within a bounded wait even when the history
    /// query parks forever.
    #[allow(dead_code)]
    pub fn reconciliation_in_flight(&self) -> bool {
        self.deps
            .reconciliation_in_flight
            .load(std::sync::atomic::Ordering::SeqCst)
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
        self.dispatch(&mut state).await?;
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

            self.dispatch(&mut state).await?;

            if state.has_in_flight() {
                // Handle exactly one completion, then go straight back to the
                // top: the next thing that happens is a dispatch, so a lane
                // that just freed is refilled on this very iteration.
                self.complete_next(&mut state, true).await?;
                continue;
            }

            let report = self.finish_cycle(&mut state).await?;
            cycles += 1;
            observer(&report);
            // A pending periodic reconciliation pass is served by
            // spawning the background task here; the actual network
            // work happens off the hot path. The same deadline /
            // supervision timers fire from inside the existing wakeup
            // wait below.
            if let Some(due_at) = self.deps.last_reconcile_due_at(self.deps.settings.tick) {
                if tokio::time::Instant::now() >= due_at {
                    self.maybe_spawn_reconciliation(&state, true);
                }
            }
            match schedule {
                Schedule::Rounds(limit) => {
                    wait_unless_retry(
                        report.skip_wait,
                        self.wakeup.wait_for_work(self.deps.settings.tick),
                    )
                    .await;
                    if cycles >= limit {
                        return Ok(());
                    }
                }
                Schedule::UntilStop => {
                    wait_unless_retry(
                        report.skip_wait,
                        self.wakeup.wait_for_work(self.deps.settings.tick),
                    )
                    .await;
                }
            }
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
    fn finalization_deadline_exceeded(
        state: &Scheduler,
        settings: &RunnerSettings,
    ) -> bool {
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
        if self.wakeup.realtime_finished() {
            // A supervisor that has stopped for good is not a reconnect gap:
            // nothing will ever reopen the link, so this latches.
            self.deps.gate.latch_breaker();
            pause_fuse(
                &self.deps.pool,
                self.deps.settings.account_id,
                "activity websocket supervisor stopped",
                "copy_persistent",
            )
            .await
            .map_err(RunnerError::Persistent)?;
            return Ok(Some(StopReason::RealtimeStopped));
        }
        if self.wakeup.realtime_connected() {
            self.deps.gate.open_admission();
        } else {
            // Do not plan or submit during a WS reconnect gap. REST audit
            // health is intentionally not an execution gate: backfill events
            // are ledger-only and cannot create executable work.
            self.deps.gate.close_admission();
        }
        if self.deps.gate.stop_is_requested() {
            self.deps.gate.close_admission();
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

    /// Plans, selects and dispatches work to whatever is idle. Returns whether
    /// anything was dispatched.
    ///
    /// The ledger is re-read only when re-reading can actually admit
    /// something: an idle lane, or a GTD lookup that has become due. With
    /// every lane busy this is a no-op, so a drain costs one select per free
    /// lane rather than one select per completed intent.
    async fn dispatch(&self, state: &mut Scheduler) -> Result<bool, RunnerError> {
        if !self.wakeup.realtime_connected() || !self.deps.gate.admission_is_open() {
            return Ok(false);
        }

        let now = tokio::time::Instant::now();
        let poll_due = self.polls_are_due(state, now);
        let poll_room = self.poll_room(state) > 0;
        let has_idle_lane = (state.busy_shards.len() as u32) < self.deps.settings.lane_count;
        if !has_idle_lane && !(poll_due && poll_room) {
            return Ok(false);
        }

        match retry_local_busy("plan_next_batch", || {
            super::plan_next_batch(&self.deps.pool, self.deps.settings.account_id)
        })
        .await
        {
            Ok(_) => {}
            Err(error) => {
                if is_sqlite_busy(&error.to_string()) {
                    state.events.push(RunnerEvent::Busy {
                        operation: "plan_next_batch",
                        detail: error.to_string(),
                    });
                    return Ok(false);
                }
                return Err(RunnerError::Other(error.to_string()));
            }
        }

        let selection = match retry_local_busy("list_runnable_intents", || {
            select_work(&self.deps.pool, &self.deps.settings)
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
        state.last_select = Some(tokio::time::Instant::now());

        let mut dispatched = false;

        // Fill every idle lane. A shard already running one operation is
        // skipped, so "one hot operation per lane" is structural rather than
        // something a queue has to police.
        for (shard, intent_id) in selection.hot_work {
            if state.busy_shards.contains(&shard) || !self.deps.gate.admission_is_open() {
                continue;
            }
            let deps = Arc::clone(&self.deps);
            let Some(owner) = deps.registry.try_claim_intent(intent_id) else {
                continue;
            };
            state.busy_shards.insert(shard);
            let task = tokio::spawn(async move {
                // A fresh collateral cache per operation. A longer lived cache
                // shared by all workers would serve a figure the account has
                // since moved past; one per operation cannot outlive the
                // intent that read it.
                let balance = Arc::clone(&deps.balance);
                let collateral = TickCollateralCache::new(balance.as_ref());
                execute_owned(deps, &collateral, owner).await
            });
            state.hot.push(Box::pin(async move { (shard, intent_id, task.await) }));
            dispatched = true;
        }

        // Poll throttling happens here, before anything is dispatched. A
        // throttle applied after dispatch drops the result of a lookup that
        // already ran -- including a NeedsReconcile or an uncertain outcome
        // that has to reach the fuse.
        let now = tokio::time::Instant::now();
        if self.polls_are_due(state, now) && self.poll_room(state) > 0 {
            let budget = self.poll_room(state).min(selection.polls.len());
            if budget > 0 {
                state.last_polls = Some(now);
                for intent_id in selection.polls.iter().copied().take(budget) {
                    let deps = Arc::clone(&self.deps);
                    state
                        .polls
                        .push(Box::pin(async move { (intent_id, poll_owned(deps, intent_id).await) }));
                }
                dispatched = true;
            }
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
    /// With `allow_redispatch`, an idle lane also races a `tick`-paced
    /// re-read of the ledger against the next completion. That is what lets a
    /// signal which arrived while every other lane was busy reach an idle
    /// lane without waiting for the slow one to finish. The pacing is what
    /// keeps a wakeup that finds nothing new from turning the loop into a
    /// spin.
    async fn complete_next(
        &self,
        state: &mut Scheduler,
        allow_redispatch: bool,
    ) -> Result<(), RunnerError> {
        // Hot work wins a tie so a steady stream of resting-order lookups
        // cannot starve submissions.
        //
        // When at least one lane is idle the select races the next completion
        // against a `tick`-paced re-read of the ledger. Without the timer
        // arm, a slow in-flight submit would block the loop from noticing a
        // signal that arrived mid-drain: the select would only wake on the
        // slow submit's reply. With it, the idle lane re-reads on every tick
        // and picks up the new signal even if the slow one is still in
        // flight. The `tick` keeps a wakeup that finds nothing new from
        // turning into a spin.
        let has_idle_lane =
            (state.busy_shards.len() as u32) < self.deps.settings.lane_count;
        let next_select_at = state
            .last_select
            .map(|last| last + self.deps.settings.tick)
            .unwrap_or_else(tokio::time::Instant::now);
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
        // The reconciliation arm fires every `tick` once a Filled event
        // has produced an unconfirmed spend. The arm is only armed
        // when at least one unconfirmed spend exists; otherwise it
        // stays inactive and never wakes the loop.
        let reconcile_at = self
            .deps
            .last_reconcile
            .lock()
            .expect("reconcile lock")
            .map(|last| last + self.deps.settings.tick)
            // No prior pass: don't fire the periodic timer until at
            // least one tick has elapsed, so a quiet runner does not
            // spawn an empty reconciliation pass.
            .unwrap_or_else(|| tokio::time::Instant::now() + self.deps.settings.tick);
        let step = if allow_redispatch && has_idle_lane {
            let wakeup = tokio::time::sleep_until(next_select_at);
            let supervise_tick = tokio::time::sleep_until(supervise_at);
            let reconcile_tick = tokio::time::sleep_until(reconcile_at);
            tokio::pin!(wakeup);
            tokio::pin!(supervise_tick);
            tokio::pin!(reconcile_tick);
            tokio::select! {
                biased;
                Some((shard, intent_id, result)) = state.hot.next() => {
                    Step::Hot { shard, intent_id, result }
                }
                Some((intent_id, result)) = state.polls.next() => {
                    Step::Poll { intent_id, result }
                }
                _ = &mut wakeup => Step::Redispatch,
                _ = &mut supervise_tick => Step::Supervise,
                _ = &mut reconcile_tick => Step::ReconcileTick,
            }
        } else {
            let supervise_tick = tokio::time::sleep_until(supervise_at);
            let reconcile_tick = tokio::time::sleep_until(reconcile_at);
            tokio::pin!(supervise_tick);
            tokio::pin!(reconcile_tick);
            tokio::select! {
                biased;
                Some((shard, intent_id, result)) = state.hot.next() => {
                    Step::Hot { shard, intent_id, result }
                }
                Some((intent_id, result)) = state.polls.next() => {
                    Step::Poll { intent_id, result }
                }
                _ = &mut supervise_tick => Step::Supervise,
                _ = &mut reconcile_tick => Step::ReconcileTick,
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
                // A Filled outcome created an unproven spend; kick off a
                // background reconciliation pass so the trade-history
                // lookup does not block dispatch, completion handling,
                // supervision, or the deadline. The spawned task is
                // bounded -- a stuck history query stays inside the
                // task and is never joined from the hot path.
                self.maybe_spawn_reconciliation(state, false);
            }
            Step::Poll {
                intent_id,
                result,
            } => {
                self.handle_outcome(state, intent_id, result, true).await?;
                // A poll that finalized a maker GTD also created an
                // unproven spend; the same background reconciliation
                // pass applies.
                self.maybe_spawn_reconciliation(state, false);
            }
            Step::Redispatch => {}
            Step::Supervise => {
                state.last_supervise = Some(tokio::time::Instant::now());
                if let Some(stop) = self.supervise(state).await? {
                    state.stop = Some(stop);
                }
            }
            Step::ReconcileTick => {
                // Periodic reconciliation: a venue whose history lags
                // past the Filled event must still be re-checked. The
                // tick is gated by the wakeup source's `tick`, so a
                // noisy schedule does not turn the loop into a spin.
                self.maybe_spawn_reconciliation(state, true);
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
        match outcome {
            Ok(OrchestrateOutcome::Filled { filled_qty }) => {
                state.events.push(RunnerEvent::Filled {
                    intent_id,
                    filled_qty: filled_qty.to_string(),
                });
                // The receipt just committed and an unproven spend is now
                // sitting in the ledger. Spawn (not await) a bounded
                // background reconciliation pass so a stuck history
                // query never blocks the hot path -- the spawned task is
                // a separate owner of its own pool connection, and the
                // scheduler keeps dispatching, supervising, and checking
                // the deadline while it runs. The actual retirement
                // happens in the admission path when a fresh balance
                // decrease is observed; this pass only marks the spend
                // as trade-confirmed.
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
                let reason: Option<String> = sqlx::query_scalar(
                    "SELECT rejection_reason FROM copy_intents WHERE id = ?",
                )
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
                state.events.push(RunnerEvent::Blocked {
                    intent_id,
                    reason: reason.to_owned(),
                });
                open_runtime_fuse(&self.deps.pool, self.deps.settings.account_id, reason).await?;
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
            Err(OrchestrateError::Persistent(PersistentError::DecisionExpired))
                if !is_poll =>
            {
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
        // Periodic reconciliation: a venue whose history lags past the
        // Filled event must still be re-queried. Firing here means
        // both the production pump loop and `run_round` see the
        // pass; the spawned task does not block this call.
        if let Some(due_at) = self.deps.last_reconcile_due_at(self.deps.settings.tick) {
            if tokio::time::Instant::now() >= due_at {
                self.maybe_spawn_reconciliation(state, true);
            }
        }
        Ok(RoundReport {
            executed,
            events,
            remaining_work: remaining,
            skip_wait,
            stop: state.stop,
        })
    }

    /// Reconciles every still-unconfirmed spend against the venue's
    /// authenticated trade history. Called from the `Filled` outcome
    /// path so a trade whose id matches an attempt's
    /// `expected_taker_order_id` marks the spend trade-confirmed; the
    /// actual retirement happens in the admission path when a fresh
    /// balance decrease is observed.
    ///
    /// The reconciliation does **not** retire on its own and **does
    /// not** block the scheduler's hot path: the heavy lifting runs in
    /// a separate, bounded task spawned via `maybe_spawn_reconciliation`.
    /// A stuck history lookup stays inside the task; the runner keeps
    /// dispatching, completion handling, supervision, and the deadline
    /// running. A failure here is logged as a `Busy` event so the
    /// operator can see a stuck venue -- a silent swallow would freeze
    /// the hold forever.
    ///
    /// This function used to take a `&mut Scheduler` reference and run
    /// synchronously. Doing so held the production pool's only database
    /// connection across a network wait and pinned the scheduler. Both
    /// failures are addressed by running the lookup on a `tokio::spawn`
    /// task; the only thing this method now does is keep a
    /// `reconciliation_in_flight` flag so two passes do not pile up.
    fn maybe_spawn_reconciliation(&self, _state: &Scheduler, periodic: bool) {
        let _ = periodic;
        // Always advance `last_reconcile` so the periodic gate keeps
        // moving forward even when a previous pass is still in flight.
        // The atomic flag below prevents stacking passes; the timestamp
        // prevents the gate from sticking on a moment that is no longer
        // "due" the next time the gate would have been opened.
        *self
            .deps
            .last_reconcile
            .lock()
            .expect("reconcile lock") = Some(tokio::time::Instant::now());
        if self
            .deps
            .reconciliation_in_flight
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let pool = self.deps.pool.clone();
        let history = self.deps.history.clone();
        let balance = Arc::clone(&self.deps.balance);
        let account_id = self.deps.settings.account_id;
        // The window floor is anchored to the earliest unproven
        // attempt's `submission_started_at` inside
        // `confirm_unproven_spend_via_trade_history`; the value here is
        // only used when there is no unproven attempt yet. Keeping a
        // one-hour lookback matches the previous default and bounds the
        // query for a freshly-started process.
        let fallback_after = chrono::Utc::now() - chrono::Duration::seconds(3600);
        // The completion flag lives on the runner via a shared atomic
        // so the spawned task can clear it without reaching back into
        // `Scheduler`.
        let completion_flag = self.deps.reconciliation_in_flight.clone();
        tokio::spawn(async move {
            let mut last_error: Option<String> = None;
            // A bounded lifetime is the whole point of running this on
            // a separate task: a stuck venue must not park the spawn
            // forever, or the periodic gate never gets a fresh pass.
            // Wrap each network step in a timeout and degrade to a
            // Busy event rather than letting `reconciliation_in_flight`
            // stay latched.
            let network_budget = std::time::Duration::from_secs(5);
            // 1. Mark any matching trade rows as `trade_confirmed = 1`.
            //    The query runs against a fresh pool connection; the
            //    network wait never blocks the hot path or holds a
            //    pool connection across dispatch / supervision.
            let mark_result: Result<(), super::funds::ReconciliationError> = async {
                match tokio::time::timeout(
                    network_budget,
                    super::funds::confirm_unproven_spend_via_trade_history(
                        &pool,
                        history.as_ref(),
                        fallback_after,
                        chrono::Utc::now(),
                    ),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_elapsed) => Err(super::funds::ReconciliationError::HistoryQuery(
                        StrictTradeHistoryError::Query {
                            token_id: OutcomeTokenId::from_str("0")
                                .expect("0 is a valid token id"),
                            source: polymarket_client_sdk_v2::error::Error::validation(
                                "trade-history query exceeded the spawned-task budget",
                            ),
                        },
                    )),
                }
            }
            .await;
            if let Err(error) = mark_result {
                last_error = Some(error.to_string());
            }
            // 2. Trigger the admission-path retirement by reading the
            //    venue's balance and feeding it into
            //    `record_snapshot_and_read_collateral`. The function
            //    computes the decrease against the previously stored
            //    baseline, retires every trade-confirmed spend up to
            //    the decrease, and persists the new observed figure.
            //    Doing this from the spawned task is what makes the
            //    runner's reconciliation self-sufficient when no new
            //    intent is being admitted.
            // Take the read sequence **before** the network round-trip,
            // the same way the admission path does. A pre-fix shape
            // captured the sequence *after* the read returned, so a slow
            // spawned read would get a strictly-higher sequence than a
            // newer admission read and overwrite the newer snapshot
            // with older data. The same out-of-order regression the
            // admission path guards against has to hold here.
            let read_sequence = super::funds::next_read_sequence(&pool).await;
            let balance_read = tokio::time::timeout(
                network_budget,
                balance.collateral_snapshot_strict(),
            )
            .await;
            match balance_read {
                Ok(Ok((balance_value, allowance_value))) => {
                    // Retirement, the pool debit and the baseline update
                    // are one fact about one venue observation. On a plain
                    // connection they were three autocommitted statements:
                    // a failure or a process exit between them left the
                    // spend already retired with the baseline still
                    // reading the old figure, and the next healthy pass
                    // observed the *same* decrease again and used it to
                    // release a second spend. One short `BEGIN IMMEDIATE`
                    // transaction makes the three writes atomic.
                    //
                    // Nothing inside the transaction waits on the network:
                    // both venue reads have already returned above, and
                    // every statement is a single-row write. The admission
                    // path owns the other caller of
                    // `record_snapshot_and_read_collateral` and brings its
                    // own transaction, which is why the boundary is drawn
                    // here rather than inside the shared function.
                    match pool.begin_with("BEGIN IMMEDIATE").await {
                        Ok(mut tx) => {
                            let applied = super::funds::record_snapshot_and_read_collateral(
                                &mut tx,
                                account_id,
                                balance_value,
                                allowance_value,
                                None,
                                read_sequence,
                            )
                            .await;
                            match applied {
                                Ok(_) => {
                                    if let Err(error) = tx.commit().await {
                                        last_error =
                                            Some(format!("funds transaction commit: {error}"));
                                    }
                                }
                                Err(error) => {
                                    let _ = tx.rollback().await;
                                    last_error = Some(format!("snapshot retire: {error}"));
                                }
                            }
                        }
                        Err(error) => {
                            last_error = Some(format!("funds transaction begin: {error}"));
                        }
                    }
                }
                Ok(Err(error)) => {
                    last_error = Some(format!("balance read: {error}"));
                }
                Err(_elapsed) => {
                    last_error = Some(format!(
                        "balance read exceeded the spawned-task budget of {network_budget:?}"
                    ));
                }
            }
            if let Some(error) = last_error {
                // The runner used to silently swallow these. A noisy
                // venue must surface; the operator dashboard reads
                // `Busy` events from the runner_events_log table.
                eprintln!("reconcile_unproven_spends: {error} (account={account_id})");
                if let Ok(mut conn) = pool.acquire().await {
                    let _ = sqlx::query(
                        "INSERT INTO runner_events_log (account_id, event_type, operation, detail) \
                         VALUES (?, 'Busy', 'reconcile_unproven_spends', ?)",
                    )
                    .bind(account_id)
                    .bind(error)
                    .execute(&mut *conn)
                    .await;
                }
            }
            completion_flag.store(false, std::sync::atomic::Ordering::SeqCst);
        });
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
    /// Nothing completed within the tick-paced window: go re-read the ledger
    /// so an idle lane can pick up work that arrived while the others were
    /// busy.
    Redispatch,
    /// The supervision timer fired. The scheduler's `select!` would otherwise
    /// only wake on completions; with every lane busy, a WS drop during that
    /// window would not reach `supervise()` until the next completion. The
    /// outer loop calls `supervise()` at the top of every iteration, so
    /// returning here is enough -- no work to do.
    Supervise,
    /// Periodic reconciliation timer fired. The runner spawns a bounded
    /// background task that re-queries the venue's trade history for
    /// still-unconfirmed spends, so a venue whose history lags past the
    /// Filled event still gets re-checked.
    ReconcileTick,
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
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader + Send + Sync + 'static,
    E: CopyExecution + Send + Sync + 'static,
    F: EnvelopeFactory + Send + Sync + 'static,
    H: StrictTradeHistoryReader + Send + Sync + 'static,
    M: SubmitAttemptMarker + Send + Sync + 'static,
{
    let intent_id = owner.intent_id();
    let Some(identity) = load_intent_identity(&deps.pool, intent_id).await? else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };

    // Admission closed: the circuit breaker refuses new submissions, but the
    // intent stays in the ledger for recovery rather than being rejected.
    if !deps.gate.admission_is_open() {
        return Ok(OrchestrateOutcome::NotClaimed);
    }

    // Queue time is everything between being dispatched and being allowed to
    // execute. It is recorded here, in the dispatcher, because the
    // instrumented future does not exist yet: this wait is a different thing
    // from any stage inside the order's own work, and conflating the two is
    // how a queueing regression hides inside a latency number.
    let queued_at = tokio::time::Instant::now();
    let token_guard = deps.registry.token_guard(identity.account_id, &identity.token_id);
    let _token = token_guard.lock().await;

    // The same-market guard is taken unconditionally. Tying it to *this*
    // intent's own `balance_within_market` snapshot was wrong: an intent
    // planned while the flag was off -- an older resting order, a SELL, a poll
    // apply -- would write the opposite token's lots without the guard while a
    // new balancing intent held it and was sizing from the same rows. The
    // resource is the confirmed-lot group, so every writer of that group
    // takes it, whatever its own policy says.
    let market_guard = deps
        .registry
        .market_guard(identity.account_id, identity.leader_id, &identity.condition_id);
    let _market = market_guard.lock().await;

    super::timing::record_queue_wait(intent_id, queued_at.elapsed());

    execute_one_intent_with_marker(
        &deps.pool,
        collateral,
        deps.execution.as_ref(),
        deps.envelopes.as_ref(),
        deps.history.as_ref(),
        deps.marker.as_ref(),
        intent_id,
        Utc::now(),
    )
    .await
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
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader + Send + Sync + 'static,
    E: CopyExecution + Send + Sync + 'static,
    F: EnvelopeFactory + Send + Sync + 'static,
    H: StrictTradeHistoryReader + Send + Sync + 'static,
    M: SubmitAttemptMarker + Send + Sync + 'static,
{
    let Some(owner) = deps.registry.try_claim_intent(intent_id) else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };
    let identity = load_intent_identity(&deps.pool, owner.intent_id()).await?;
    let outcome = match identity {
        Some(identity) => {
            let fetched = super::orchestrate::fetch_accepted_gtd_status(
                &deps.pool,
                deps.execution.as_ref(),
                intent_id,
            )
            .await?;
            match fetched {
                None => Ok(OrchestrateOutcome::NotClaimed),
                Some(fetched) => {
                    let token_guard =
                        deps.registry.token_guard(identity.account_id, &identity.token_id);
                    let _token = token_guard.lock().await;
                    let market_guard = deps.registry.market_guard(
                        identity.account_id,
                        identity.leader_id,
                        &identity.condition_id,
                    );
                    let _market = market_guard.lock().await;
                    super::orchestrate::apply_gtd_status(&deps.pool, fetched, Utc::now()).await
                }
            }
        }
        None => Ok(OrchestrateOutcome::NotClaimed),
    };
    outcome
}

struct IntentIdentity {
    account_id: i64,
    leader_id: i64,
    token_id: String,
    condition_id: String,
}

/// Reads the minimum identity the locks need. One round trip per hot intent,
/// before any guard is taken.
async fn load_intent_identity(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Option<IntentIdentity>, OrchestrateError> {
    let row: Option<(i64, i64, String, String)> = sqlx::query_as(
        "SELECT ci.account_id, ci.leader_id, ci.token_id, le.condition_id \
         FROM copy_intents ci JOIN leader_events le ON le.id = ci.event_id WHERE ci.id = ?",
    )
    .bind(intent_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        OrchestrateError::Execute(super::execute::ExecuteError::Database(error.to_string()))
    })?;
    let Some((account_id, leader_id, token_id, condition_id)) = row else {
        return Ok(None);
    };
    Ok(Some(IntentIdentity {
        account_id,
        leader_id,
        token_id,
        condition_id,
    }))
}

// ---------------------------------------------------------------- selection --

#[derive(Debug, Default)]
struct WorkSelection {
    /// One intent per active shard, with the shard it was persisted under.
    hot_work: Vec<(i64, i64)>,
    polls: Vec<i64>,
}

/// Reads the runnable set and applies the per-round scheduling rules.
///
/// One query hydrates every candidate, so a round is a fixed number of
/// database round trips regardless of how much work is queued.
async fn select_work(
    pool: &SqlitePool,
    settings: &RunnerSettings,
) -> Result<WorkSelection, PersistentError> {
    let (poll_ids, work_ids) = list_runnable_intents_by_phase(pool, settings.account_id)
        .await
        .map_err(|error| PersistentError::Database(error.to_string()))?;

    let polls = hydrate(pool, settings, &poll_ids).await?;
    let work = hydrate(pool, settings, &work_ids).await?;
    Ok(WorkSelection {
        hot_work: pick_lane_heads(work, settings.lane_count),
        polls: polls.into_iter().map(|candidate| candidate.intent_id).collect(),
    })
}

/// Loads each candidate's immutable scheduling identity and keeps only the
/// ones this process is allowed to act for.
async fn hydrate(
    pool: &SqlitePool,
    settings: &RunnerSettings,
    ids: &[i64],
) -> Result<Vec<Candidate>, PersistentError> {
    let mut candidates = Vec::with_capacity(ids.len());
    for id in ids {
        let row: Option<(i64, i64, String, String, Option<String>, String)> = sqlx::query_as(
            "SELECT leader_id, shard_id, token_id, side, decision_deadline_at, config_snapshot_json \
             FROM copy_intents WHERE id = ?",
        )
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(|error| PersistentError::Database(error.to_string()))?;
        let Some((leader_id, shard_id, token_id, side, deadline, snapshot_json)) = row else {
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
        candidates.push(Candidate {
            intent_id: *id,
            shard_id,
            token_id,
            side,
            deadline: deadline
                .as_deref()
                .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&Utc)),
        });
    }
    Ok(candidates)
}

/// Chooses at most one executable intent per shard.
///
/// Within a shard, each token contributes only its queue head (lowest
/// persisted id) so a later intent for the same token can never overtake an
/// earlier one; between those heads the earliest deadline wins.
fn pick_lane_heads(work: Vec<Candidate>, lane_count: u32) -> Vec<(i64, i64)> {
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
            .min_by(|left, right| {
                // A missing deadline sorts last, matching the ledger query's
                // own `ORDER BY CASE WHEN deadline IS NULL THEN 1 ELSE 0 END,
                // deadline ASC, id ASC`. `Option`'s natural order is the
                // opposite, so the key carries an explicit rank rather than
                // leaning on it.
                let key = |candidate: &Candidate| match candidate.deadline {
                    Some(deadline) => (0u8, deadline, candidate.intent_id),
                    None => (1u8, DateTime::<Utc>::MIN_UTC, candidate.intent_id),
                };
                key(left).cmp(&key(right))
            })
            .expect("a lane always has at least one candidate");
        heads.push((shard, head.intent_id));
    }
    heads.sort_unstable();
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

/// Wakeup source that never blocks. Used by a caller that drives rounds
/// itself (tests, and any operator tool that wants one deterministic pass).
struct ImmediateWakeup;

impl RunnerWakeup for ImmediateWakeup {
    fn realtime_connected(&self) -> bool {
        true
    }

    fn realtime_finished(&self) -> bool {
        false
    }

    fn wait_for_work(&self, _tick: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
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
        }
    }
}

impl fmt::Display for RunnerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LockCollision => write!(formatter, "copy-engine process lock is already held"),
            Self::Persistent(error) => write!(formatter, "{error}"),
            Self::Other(error) => write!(formatter, "{error}"),
            Self::FinalizationDeadline => write!(
                formatter,
                "finalization deadline elapsed with in-flight work; \
                 the runner exited so a parked submit cannot pin the process"
            ),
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
            token_id: token_id.to_owned(),
            side: "BUY".to_owned(),
            deadline: deadline
                .map(|value| {
                    DateTime::parse_from_rfc3339(value)
                        .expect("deadline literal")
                        .with_timezone(&Utc)
                }),
        }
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
        assert_eq!(heads, vec![(0, 1), (1, 3)]);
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
        assert_eq!(heads, vec![(0, 2)]);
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
        assert_eq!(heads, vec![(0, 2)]);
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
        assert_eq!(heads, vec![(0, 2)], "shard 7 is refused, not folded into lane 0");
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
        assert_eq!(heads, vec![(0, 4)]);
    }
}