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
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Utc};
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
    StrictAccountBalanceReader, StrictTradeHistoryReader, TickCollateralCache,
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

/// The runner's own view of "may a new submission be admitted".
///
/// This is the linearization point between a supervisor that stops admitting
/// work and workers that are already in flight. Closing the gate stops *new*
/// admissions; it never retracts a request that already crossed the network
/// boundary, and it never releases a reservation on its own.
#[derive(Default)]
pub struct SupervisorGate {
    admission_open: std::sync::atomic::AtomicBool,
    stop_requested: std::sync::atomic::AtomicBool,
}

impl SupervisorGate {
    pub fn new() -> Self {
        Self {
            admission_open: std::sync::atomic::AtomicBool::new(true),
            stop_requested: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn admission_is_open(&self) -> bool {
        self.admission_open.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Circuit breaker / WS supervisor stop: no new submission is admitted.
    pub fn close_admission(&self) {
        self.admission_open
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Graceful shutdown request. In-flight work finishes first.
    pub fn request_stop(&self) {
        self.stop_requested
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn stop_is_requested(&self) -> bool {
        self.stop_requested
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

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
                gate: Arc::new(SupervisorGate::new()),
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

    /// Repeats `run_round` until it reports a stop, waiting on the wakeup
    /// source between rounds exactly as the production loop does.
    pub async fn run(&self) -> Result<(), RunnerError> {
        self.run_with_observer(|_| {}).await
    }

    /// The production loop, reporting each round as it completes so the
    /// caller can render it. The observer runs outside every lock and after
    /// the round's database work is finished.
    pub async fn run_with_observer<O>(&self, mut observer: O) -> Result<(), RunnerError>
    where
        O: FnMut(&RoundReport),
    {
        let mut consecutive = 0_u32;
        let mut last_polls: Option<tokio::time::Instant> = None;
        loop {
            let report = self.run_round_inner(&mut consecutive, &mut last_polls).await?;
            observer(&report);
            if let Some(stop) = report.stop {
                return match stop {
                    StopReason::FuseOpen => Err(RunnerError::Persistent(PersistentError::FuseOpen)),
                    StopReason::RealtimeStopped => Err(RunnerError::Persistent(
                        PersistentError::FuseOpen,
                    )),
                    StopReason::StopRequested => Ok(()),
                };
            }
            wait_unless_retry(
                report.skip_wait,
                self.wakeup.wait_for_work(self.deps.settings.tick),
            )
            .await;
        }
    }

    /// Bounded loop for tests: runs at most `max_rounds` rounds.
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
        let mut consecutive = 0_u32;
        let mut last_polls = None;
        for _ in 0..max_rounds {
            let report = self.run_round_inner(&mut consecutive, &mut last_polls).await?;
            observer(&report);
            if report.stop.is_some() {
                break;
            }
            wait_unless_retry(
                report.skip_wait,
                self.wakeup.wait_for_work(self.deps.settings.tick),
            )
            .await;
        }
        Ok(())
    }

    async fn run_round_inner(
        &self,
        consecutive: &mut u32,
        last_polls: &mut Option<tokio::time::Instant>,
    ) -> Result<RoundReport, RunnerError> {
        let mut report = RoundReport::default();
        if self.deps.gate.stop_is_requested() {
            report.stop = Some(StopReason::StopRequested);
            return Ok(report);
        }
        if self.wakeup.realtime_finished() {
            pause_fuse(
                &self.deps.pool,
                self.deps.settings.account_id,
                "activity websocket supervisor stopped",
                "copy_persistent",
            )
            .await
            .map_err(RunnerError::Persistent)?;
            report.stop = Some(StopReason::RealtimeStopped);
            return Ok(report);
        }
        if !self.wakeup.realtime_connected() {
            tokio::time::sleep(self.deps.settings.tick).await;
            return Ok(report);
        }

        match retry_local_busy("ensure_fuse_clear", || {
            ensure_fuse_clear(&self.deps.pool, self.deps.settings.account_id)
        })
        .await
        {
            Ok(()) => {}
            Err(error) => {
                if is_sqlite_busy(&error.to_string()) {
                    report.events.push(RunnerEvent::Busy {
                        operation: "ensure_fuse_clear",
                        detail: error.to_string(),
                    });
                    tokio::time::sleep(self.deps.settings.tick).await;
                    return Ok(report);
                }
                return Err(RunnerError::Persistent(error));
            }
        }

        match retry_local_busy("plan_next_batch", || {
            super::plan_next_batch(&self.deps.pool, self.deps.settings.account_id)
        })
        .await
        {
            Ok(_) => {}
            Err(error) => {
                if is_sqlite_busy(&error.to_string()) {
                    report.events.push(RunnerEvent::Busy {
                        operation: "plan_next_batch",
                        detail: error.to_string(),
                    });
                    tokio::time::sleep(self.deps.settings.tick).await;
                    return Ok(report);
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
                    report.events.push(RunnerEvent::Busy {
                        operation: "list_runnable_intents",
                        detail: error.to_string(),
                    });
                    tokio::time::sleep(self.deps.settings.tick).await;
                    return Ok(report);
                }
                return Err(RunnerError::Persistent(error));
            }
        };

        let mut immediate_retry = false;

        // One hot operation per lane, each on its own task. `hot_work` holds
        // at most one intent per shard and the shard count is the lane count,
        // so this spawns at most `lane_count` tasks: the bound is structural,
        // not a queue that has to be policed at runtime. An intent a lane
        // declines (already owned) simply stays in the ledger for a later
        // round; nothing is dropped.
        let mut hot = Vec::with_capacity(selection.hot_work.len());
        for intent_id in selection.hot_work.clone() {
            // Linearization point: once the circuit breaker closes, no new
            // submission is admitted. Work already in flight keeps its state
            // and finishes; work not yet admitted stays queued for recovery.
            if !self.deps.gate.admission_is_open() {
                break;
            }
            let deps = Arc::clone(&self.deps);
            if let Some(owner) = deps.registry.try_claim_intent(intent_id) {
                hot.push((
                    intent_id,
                    tokio::spawn(async move {
                        // A fresh collateral cache per operation. A longer
                        // lived cache shared by every worker would serve a
                        // figure the account has since moved past; one per
                        // operation cannot outlive the intent that read it.
                        // The cache borrows its own handle, not the shared
                        // dependency bundle, so the bundle can still be moved
                        // into the worker.
                        let balance = Arc::clone(&deps.balance);
                        let collateral = TickCollateralCache::new(balance.as_ref());
                        execute_owned(deps, &collateral, owner).await
                    }),
                ));
            }
        }
        // Collected in shard order rather than completion order so a round's
        // report -- and every test asserting on it -- is deterministic even
        // though the work itself overlapped.
        let mut hot_outcomes = Vec::with_capacity(hot.len());
        for (intent_id, task) in hot {
            match task.await {
                Ok(outcome) => hot_outcomes.push((intent_id, outcome)),
                Err(join_error) => {
                    // A panicked worker must not be mistaken for a completed
                    // one: the intent keeps its ledger state and the failure
                    // is surfaced, never swallowed as a silent no-op.
                    hot_outcomes.push((
                        intent_id,
                        Err(OrchestrateError::Execute(ExecuteError::Database(
                            format!("lane task for intent {intent_id} did not complete: {join_error}"),
                        ))),
                    ));
                }
            }
        }

        let mut polled = false;
        // Venue lookups run on their own bounded pool, separate from the hot
        // lanes: a resting GTD waits for the venue, and that wait must not
        // occupy an execution slot or starve new submissions. The permit is
        // held only across the lookup; the apply half takes the token guard
        // and is short.
        let queries = self
            .deps
            .settings
            .max_gtd_queries
            .max(1)
            .min(selection.polls.len().max(1));
        let semaphore = Arc::new(tokio::sync::Semaphore::new(queries));
        let poll_ids = selection.polls.clone();
        let mut poll_handles = Vec::with_capacity(poll_ids.len());
        for intent_id in poll_ids.iter().copied() {
            let deps = Arc::clone(&self.deps);
            let permit = Arc::clone(&semaphore)
                .acquire_owned()
                .await
                .map_err(|_| {
                    OrchestrateError::Execute(ExecuteError::Database(
                        "GTD query scheduler closed".to_owned(),
                    ))
                });
            poll_handles.push((intent_id, tokio::spawn(async move {
                let permit = permit?;
                let outcome = poll_owned(deps, intent_id).await;
                drop(permit);
                outcome
            })));
        }
        let mut poll_outcomes: Vec<(i64, Result<OrchestrateOutcome, OrchestrateError>)> =
            Vec::with_capacity(poll_handles.len());
        for (intent_id, handle) in poll_handles {
            match handle.await {
                Ok(outcome) => poll_outcomes.push((intent_id, outcome)),
                Err(join_error) => poll_outcomes.push((
                    intent_id,
                    Err(OrchestrateError::Execute(ExecuteError::Database(format!(
                        "GTD query task for intent {intent_id} did not complete: {join_error}"
                    )))),
                )),
            }
        }

        // `true` marks a poll, whose outcome has now been fetched and applied;
        // `false` marks hot work whose outcome is already known.
        type ScheduledUnit = (bool, i64, Option<Result<OrchestrateOutcome, OrchestrateError>>);
        let mut poll_iter: Vec<ScheduledUnit> = hot_outcomes
            .into_iter()
            .map(|(intent_id, outcome)| (false, intent_id, Some(outcome)))
            .chain(
                poll_outcomes
                    .into_iter()
                    .map(|(intent_id, outcome)| (true, intent_id, Some(outcome))),
            )
            .collect();

        for (is_poll, intent_id, precomputed) in poll_iter.drain(..) {
            if is_poll && !polled {
                let now = tokio::time::Instant::now();
                // During a drain, polls keep their tick cadence rather than
                // inserting a venue GET between every hot intent.
                if !selection.hot_work.is_empty()
                    && *consecutive > 0
                    && !polls_due(*last_polls, now, self.deps.settings.tick)
                {
                    continue;
                }
                *last_polls = Some(now);
                polled = true;
            }

            let outcome = match precomputed {
                Some(outcome) => outcome,
                None => continue,
            };

            match outcome {
                Ok(OrchestrateOutcome::Filled { filled_qty }) => report.events.push(
                    RunnerEvent::Filled {
                        intent_id,
                        filled_qty: filled_qty.to_string(),
                    },
                ),
                Ok(OrchestrateOutcome::Resting) => {
                    report.events.push(RunnerEvent::Resting { intent_id })
                }
                Ok(OrchestrateOutcome::GtdLookupRetry { detail, remaining }) => {
                    report.events.push(RunnerEvent::GtdLookupRetry {
                        intent_id,
                        detail,
                        remaining_seconds: remaining.num_seconds(),
                    })
                }
                Ok(OrchestrateOutcome::Rejected) => {
                    let reason: Option<String> = sqlx::query_scalar(
                        "SELECT rejection_reason FROM copy_intents WHERE id = ?",
                    )
                    .bind(intent_id)
                    .fetch_one(&self.deps.pool)
                    .await
                    .unwrap_or(None);
                    report.events.push(RunnerEvent::Rejected {
                        intent_id,
                        reason: reason.unwrap_or_default(),
                    });
                    if !is_poll {
                        immediate_retry |= super::orchestrate::immediate_crossing_retry(
                            &self.deps.pool,
                            intent_id,
                        )
                        .await
                        .map_err(|error| RunnerError::Other(error.to_string()))?;
                    }
                }
                Ok(OrchestrateOutcome::Expired | OrchestrateOutcome::NotClaimed) => {
                    report.events.push(RunnerEvent::NonSubmitted { intent_id })
                }
                Ok(OrchestrateOutcome::Blocked(reason))
                | Ok(OrchestrateOutcome::NeedsReconcile(reason)) => {
                    report.events.push(RunnerEvent::Blocked {
                        intent_id,
                        reason: reason.to_owned(),
                    });
                    open_runtime_fuse(&self.deps.pool, self.deps.settings.account_id, reason)
                        .await?;
                    report.stop = Some(StopReason::FuseOpen);
                    return Ok(report);
                }
                Ok(OrchestrateOutcome::Uncertain) => {
                    open_runtime_fuse(
                        &self.deps.pool,
                        self.deps.settings.account_id,
                        "uncertain submission",
                    )
                    .await?;
                    report.stop = Some(StopReason::FuseOpen);
                    return Ok(report);
                }
                Err(OrchestrateError::Persistent(PersistentError::DecisionExpired))
                    if !is_poll =>
                {
                    report.events.push(RunnerEvent::NonSubmitted { intent_id })
                }
                Err(OrchestrateError::Persistent(PersistentError::FuseOpen)) => {
                    report.events.push(RunnerEvent::FuseLatched {
                        intent_id: None,
                        reason: "fuse already open".to_owned(),
                    });
                    report.stop = Some(StopReason::FuseOpen);
                    return Ok(report);
                }
                Err(OrchestrateError::Persistent(error)) => {
                    if is_poll {
                        open_runtime_fuse(
                            &self.deps.pool,
                            self.deps.settings.account_id,
                            &error.to_string(),
                        )
                        .await?;
                        report.stop = Some(StopReason::FuseOpen);
                        return Ok(report);
                    }
                    // A budget refusal is a limit doing its job: the ledger is
                    // consistent and no operator is needed, so it stops this
                    // run without latching the fuse that would block the next
                    // one. `OrderNotionalExceeded` is deliberately absent: it
                    // is intercepted by `submit_prepared` long before this
                    // point, so reaching it means the interception regressed.
                    if !matches!(
                        error,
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
                        report.events.push(RunnerEvent::FuseLatched {
                            intent_id: Some(intent_id),
                            reason: error.to_string(),
                        });
                        report.stop = Some(StopReason::FuseOpen);
                        return Ok(report);
                    }
                    return Err(RunnerError::Persistent(error));
                }
                Err(error) => {
                    open_runtime_fuse(
                        &self.deps.pool,
                        self.deps.settings.account_id,
                        &error.to_string(),
                    )
                    .await?;
                    report.events.push(RunnerEvent::FuseLatched {
                        intent_id: Some(intent_id),
                        reason: error.to_string(),
                    });
                    report.stop = Some(StopReason::FuseOpen);
                    return Ok(report);
                }
            }
            if !is_poll {
                report.executed.push(intent_id);
            }
        }

        let remaining = if !report.executed.is_empty() && !immediate_retry {
            match retry_local_busy("remaining_runnable_intents", || {
                count_remaining_work(&self.deps.pool, &self.deps.settings)
            })
            .await
            {
                Ok(remaining) => remaining,
                Err(error) if is_sqlite_busy(&error.to_string()) => {
                    report.events.push(RunnerEvent::Busy {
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
        report.remaining_work = remaining;
        report.skip_wait = should_skip_wait_by_count(
            !report.executed.is_empty(),
            remaining,
            immediate_retry,
            *consecutive,
        );
        *consecutive = if report.skip_wait {
            consecutive.saturating_add(1)
        } else {
            0
        };
        Ok(report)
    }

    /// A single scheduling round, exposed for tests that need to step the
    /// runner deterministically instead of sleeping.
    pub async fn run_round(&self) -> Result<RoundReport, RunnerError> {
        let mut consecutive = 0_u32;
        let mut last_polls = None;
        self.run_round_inner(&mut consecutive, &mut last_polls).await
    }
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

    let market_guard = if identity.balance_within_market {
        Some(
            deps.registry
                .market_guard(identity.account_id, identity.leader_id, &identity.condition_id),
        )
    } else {
        None
    };
    // Acquired, not yet awaited: the market guard is held across the same
    // operation that reads and writes the confirmed lots it protects.
    let _market = match &market_guard {
        Some(guard) => Some(guard.lock().await),
        None => None,
    };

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
        Self::new(
            pool,
            settings,
            balance,
            execution,
            envelopes,
            history,
            Arc::new(super::orchestrate::StandardSubmitAttemptMarker),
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
                    let market_guard = if identity.balance_within_market {
                        Some(deps.registry.market_guard(
                            identity.account_id,
                            identity.leader_id,
                            &identity.condition_id,
                        ))
                    } else {
                        None
                    };
                    let _market = match &market_guard {
                        Some(guard) => Some(guard.lock().await),
                        None => None,
                    };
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
    balance_within_market: bool,
}

/// Reads the minimum identity the locks need. One round trip per hot intent,
/// before any guard is taken.
async fn load_intent_identity(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Option<IntentIdentity>, OrchestrateError> {
    let row: Option<(i64, i64, String, String, String)> = sqlx::query_as(
        "SELECT ci.account_id, ci.leader_id, ci.token_id, le.condition_id, ci.config_snapshot_json \
         FROM copy_intents ci JOIN leader_events le ON le.id = ci.event_id WHERE ci.id = ?",
    )
    .bind(intent_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        OrchestrateError::Execute(super::execute::ExecuteError::Database(error.to_string()))
    })?;
    let Some((account_id, leader_id, token_id, condition_id, snapshot_json)) = row else {
        return Ok(None);
    };
    let balance_within_market = serde_json::from_str::<PolicySnapshot>(&snapshot_json)
        .map(|snapshot| snapshot.balance_within_market)
        .unwrap_or(false);
    Ok(Some(IntentIdentity {
        account_id,
        leader_id,
        token_id,
        condition_id,
        balance_within_market,
    }))
}

// ---------------------------------------------------------------- selection --

#[derive(Debug, Default)]
struct WorkSelection {
    /// One intent per active shard, in shard order.
    hot_work: Vec<i64>,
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
fn pick_lane_heads(work: Vec<Candidate>, lane_count: u32) -> Vec<i64> {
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
    for (_, mut lane) in per_lane {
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
        heads.push(head.intent_id);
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
    Other(String),
}

impl RunnerError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::LockCollision => EXIT_LOCK_COLLISION,
            Self::Persistent(error) => error.exit_code(),
            Self::Other(_) => EXIT_CONFIG,
        }
    }
}

impl fmt::Display for RunnerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LockCollision => write!(formatter, "copy-engine process lock is already held"),
            Self::Persistent(error) => write!(formatter, "{error}"),
            Self::Other(error) => write!(formatter, "{error}"),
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
        assert_eq!(heads, vec![1, 3]);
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
        assert_eq!(heads, vec![2]);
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
        assert_eq!(heads, vec![2]);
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
        assert_eq!(heads, vec![2], "shard 7 is refused, not folded into lane 0");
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
        assert_eq!(heads, vec![4]);
    }
}