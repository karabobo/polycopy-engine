//! Advisory monotonic intent timing. Never used for execution decisions.
use std::{
    cell::RefCell,
    collections::HashMap,
    future::Future,
    sync::{Mutex, OnceLock},
    time::Duration,
};

// Advisory, bounded process-local observations. Missing, evicted or restarted
// events report unavailable; wall-clock ledger timestamps are never subtracted.
static OBSERVED: OnceLock<Mutex<HashMap<String, EventMarks>>> = OnceLock::new();

#[derive(Clone)]
struct EventMarks {
    committed: Instant,
    ingest_apply: Duration,
    plans: HashMap<i64, PlanMarks>,
}

#[derive(Clone, Copy)]
struct PlanMarks {
    started: Instant,
    committed: Instant,
}

#[cfg(any(test, feature = "ingest"))]
pub(crate) fn observe_ingested(key: &str, apply_started: Instant) {
    let committed = Instant::now();
    let mut observations = OBSERVED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    // A repeated WS/REST delivery must not reset the event's clock.
    if observations.contains_key(key) {
        return;
    }
    if observations.len() >= 4096 {
        if let Some(oldest) = observations
            .iter()
            .min_by_key(|(_, marks)| marks.committed)
            .map(|(key, _)| key.clone())
        {
            observations.remove(&oldest);
        }
    }
    observations.insert(
        key.to_owned(),
        EventMarks {
            committed,
            ingest_apply: committed.duration_since(apply_started),
            plans: HashMap::new(),
        },
    );
}

pub(crate) fn observe_planned(key: &str, account_id: i64, started: Instant) {
    if let Some(observations) = OBSERVED.get() {
        if let Some(event) = observations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(key)
        {
            event.plans.entry(account_id).or_insert(PlanMarks {
                started,
                committed: Instant::now(),
            });
        }
    }
}

/// Carried in the executing task, not in a process-global intent-id map:
/// another lane/database cannot consume or overwrite this operation's waits.
#[derive(Clone, Copy)]
pub(crate) struct DispatchMarks {
    pub dispatched: Instant,
    pub guards_started: Instant,
    pub token_acquired: Instant,
    pub market_acquired: Instant,
}

tokio::task_local! { static DISPATCH: DispatchMarks; }

pub(crate) async fn with_dispatch<T>(marks: DispatchMarks, work: impl Future<Output = T>) -> T {
    DISPATCH.scope(marks, work).await
}

#[derive(Default)]
struct ExecutionWaits {
    ingest_apply: Option<Duration>,
    plan_wait: Option<Duration>,
    plan: Option<Duration>,
    ready_wait: Option<Duration>,
    dispatch_setup: Option<Duration>,
    token_wait: Option<Duration>,
    market_wait: Option<Duration>,
}

impl ExecutionWaits {
    fn measured(
        event: Option<&EventMarks>,
        account_id: i64,
        dispatch: Option<DispatchMarks>,
    ) -> Self {
        let mut waits = Self::default();
        if let Some(event) = event {
            waits.ingest_apply = Some(event.ingest_apply);
            if let Some(plan) = event.plans.get(&account_id) {
                waits.plan_wait = plan.started.checked_duration_since(event.committed);
                waits.plan = plan.committed.checked_duration_since(plan.started);
                waits.ready_wait =
                    dispatch.and_then(|d| d.dispatched.checked_duration_since(plan.committed));
            }
        }
        if let Some(d) = dispatch {
            waits.dispatch_setup = d.guards_started.checked_duration_since(d.dispatched);
            waits.token_wait = d.token_acquired.checked_duration_since(d.guards_started);
            waits.market_wait = d.market_acquired.checked_duration_since(d.token_acquired);
        }
        waits
    }
}

use chrono::{DateTime, Utc};
use tokio::time::Instant;

tokio::task_local! {
    static CURRENT: RefCell<IntentTiming>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Buy,
    Sell,
}

impl Side {
    fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }
}

#[derive(Default)]
struct IntentTiming {
    side: Option<Side>,
    /// Waiting for the dispatcher's ownership, token and same-market guards.
    /// A different wait from every stage below, and the reason a multi-lane
    /// queue can be slower than a single lane even when no order is late.
    queue: Option<Duration>,
    waits: ExecutionWaits,
    /// The funds admission transaction: active reservations and the
    /// collateral snapshot re-derived under the write lock.
    admission: Duration,
    balance: Duration,
    market: Duration,
    book: Duration,
    build: Duration,
    sign: Duration,
    negrisk: Duration,
    /// One entry per submit attempt. The first submit is what an operator
    /// feels as latency; the total is what the venue actually cost. Reporting
    /// only their sum makes a retried order look like a slow one.
    submit_attempts: Vec<Duration>,
    stages: std::collections::BTreeMap<&'static str, (Duration, u32)>,
    submit_at: Option<DateTime<Utc>>,
    reply_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy)]
pub(crate) enum Stage {
    Admission,
    Balance,
    Market,
    Book,
    Build,
    Sign,
    NegRisk,
    Submit,
    Sizing,
    MetadataWarm,
    ColdTick,
    FallbackBookWait,
    FallbackMarket,
    FallbackReprice,
    FallbackPrepare,
    FallbackBuild,
}

pub(crate) struct Span {
    stage: Stage,
    start: Instant,
}

pub(crate) fn span(stage: Stage) -> Span {
    Span {
        stage,
        start: Instant::now(),
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        let _ = CURRENT.try_with(|cell| {
            let mut timing = cell.borrow_mut();
            match self.stage {
                Stage::Sizing
                | Stage::MetadataWarm
                | Stage::ColdTick
                | Stage::FallbackBookWait
                | Stage::FallbackMarket
                | Stage::FallbackReprice
                | Stage::FallbackPrepare
                | Stage::FallbackBuild => {
                    let name = match self.stage {
                        Stage::Sizing => "sizing",
                        Stage::MetadataWarm => "metadata_warm",
                        Stage::ColdTick => "cold_tick",
                        Stage::FallbackBookWait => "fallback_book_wait",
                        Stage::FallbackMarket => "fallback_market",
                        Stage::FallbackReprice => "fallback_reprice",
                        Stage::FallbackPrepare => "fallback_prepare",
                        Stage::FallbackBuild => "fallback_build",
                        _ => unreachable!(),
                    };
                    let entry = timing.stages.entry(name).or_default();
                    entry.0 += elapsed;
                    entry.1 += 1;
                }
                Stage::Admission => timing.admission += elapsed,
                Stage::Balance => timing.balance += elapsed,
                Stage::Market => timing.market += elapsed,
                Stage::Book => timing.book += elapsed,
                Stage::Build => timing.build += elapsed,
                Stage::Sign => timing.sign += elapsed,
                Stage::NegRisk => timing.negrisk += elapsed,
                // Attributed to the attempt that `submit_started` opened.
                // Spans for two attempts are sequential, not nested, so the
                // newest entry is always the one in flight.
                Stage::Submit => match timing.submit_attempts.last_mut() {
                    Some(attempt) => *attempt += elapsed,
                    None => timing.submit_attempts.push(elapsed),
                },
            }
        });
    }
}

pub(crate) fn mark_buy() {
    let _ = CURRENT.try_with(|cell| cell.borrow_mut().side = Some(Side::Buy));
}

/// SELL latency is reported on the same footing as BUY. Leaving it out means
/// an exit's cost is invisible whenever a strategy trades it.
pub(crate) fn mark_sell() {
    let _ = CURRENT.try_with(|cell| cell.borrow_mut().side = Some(Side::Sell));
}

/// Opens a new submit attempt. Every submit gets its own entry, so a retried
/// order reports its first attempt and its cumulative cost separately instead
/// of as one number.
pub(crate) fn submit_started() {
    crate::venue::telemetry::checkpoint("submit_call");
    let _ = CURRENT.try_with(|cell| {
        let mut timing = cell.borrow_mut();
        timing.submit_attempts.push(Duration::ZERO);
        timing.submit_at = Some(Utc::now());
    });
}

pub(crate) fn submit_replied() {
    crate::venue::telemetry::checkpoint("submit_return");
    let _ = CURRENT.try_with(|cell| cell.borrow_mut().reply_at = Some(Utc::now()));
}

impl IntentTiming {
    /// One advisory line per executed intent.
    ///
    /// Every optional wait reports `unavailable` rather than zero. A restart,
    /// an evicted observation, or an intent whose queue wait was never
    /// recorded is genuinely unknown, and printing `0ms` would be a claim
    /// about latency that was never measured.
    fn line(&self, intent_id: i64, total: Duration, tick_wait: Option<Duration>) -> String {
        let millis = |value: Option<Duration>| {
            value
                .map(|d| d.as_millis().to_string())
                .unwrap_or_else(|| "unavailable".to_owned())
        };
        let wall = |value: Option<DateTime<Utc>>| {
            value
                .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                .unwrap_or_else(|| "none".to_owned())
        };
        format!(
            "intent {intent_id} timing: side={} tick_wait={} queue={} admission={} balance={} \
             market={} book={} build={} sign={} negrisk={} submit_attempts={} \
             submit_rtt_first={} submit_rtt_total={} total={} submit_at={} reply_at={} \
             ingest_apply={} plan_wait={} plan={} ready_wait={} dispatch_setup={} token_wait={} market_wait={} unit=ms",
            self.side.map_or("unknown", Side::as_str),
            millis(tick_wait),
            millis(self.queue),
            self.admission.as_millis(),
            self.balance.as_millis(),
            self.market.as_millis(),
            self.book.as_millis(),
            self.build.as_millis(),
            self.sign.as_millis(),
            self.negrisk.as_millis(),
            self.submit_attempts.len(),
            millis(self.submit_attempts.first().copied()),
            millis(Some(self.submit_attempts.iter().sum::<Duration>())),
            total.as_millis(),
            wall(self.submit_at),
            wall(self.reply_at),
            millis(self.waits.ingest_apply),
            millis(self.waits.plan_wait),
            millis(self.waits.plan),
            millis(self.waits.ready_wait),
            millis(self.waits.dispatch_setup),
            millis(self.waits.token_wait),
            millis(self.waits.market_wait),
        )
    }
}

/// Renders the line an intent would produce with nothing recorded: no event
/// observation, no queue wait, no submit. Operator tooling and tests use this
/// to assert that a missing measurement renders as `unavailable` rather than
/// as a fabricated zero.
pub fn line_without_observations(intent_id: i64) -> String {
    IntentTiming::default().line(intent_id, Duration::ZERO, None)
}

pub(crate) async fn instrument<T>(
    pool: &sqlx::SqlitePool,
    intent_id: i64,
    work: impl Future<Output = T>,
) -> T {
    CURRENT.scope(RefCell::new(IntentTiming::default()), async {
        let start = Instant::now();
        let (result, venue_trace) = crate::venue::telemetry::capture(async {
            crate::venue::telemetry::checkpoint("execution_start");
            let result = work.await;
            crate::venue::telemetry::checkpoint("execution_end");
            result
        }).await;
        let total = start.elapsed();
        let dispatch = DISPATCH.try_with(|marks| *marks).ok();
        // Resolve diagnostic identity only after execution; never add a query
        // before submitting. Timing failure cannot change the intent outcome.
        let print_legacy = CURRENT.with(|cell| {
            let mut timing = cell.borrow_mut();
            timing.queue = dispatch.and_then(|d| d.market_acquired.checked_duration_since(d.guards_started));
            timing.side.is_some()
        });
        if print_legacy {
            let identity: Option<(String, i64)> = sqlx::query_as(
                "SELECT e.canonical_event_key, i.account_id FROM leader_events e JOIN copy_intents i ON i.event_id = e.id WHERE i.id = ?",
            ).bind(intent_id).fetch_optional(pool).await.ok().flatten();
            let (event, account_id) = identity.map_or((None, 0), |(key, account_id)| {
                let event = OBSERVED.get().and_then(|map| {
                    let mut observations = map.lock().unwrap_or_else(|e| e.into_inner());
                    let event = observations.get_mut(&key)?;
                    let snapshot = event.clone();
                    // Initial plan/ready attribution belongs to the first
                    // measured execution only. A later retry has new guard
                    // waits but must not call its prior execution queue time.
                    event.plans.remove(&account_id);
                    Some(snapshot)
                });
                (event, account_id)
            });
            let tick_wait = event.as_ref().and_then(|event| start.checked_duration_since(event.committed));
            CURRENT.with(|cell| {
                let mut timing = cell.borrow_mut();
                timing.waits = ExecutionWaits::measured(event.as_ref(), account_id, dispatch);
                eprintln!("{}", timing.line(intent_id, total, tick_wait));
                for (stage, (duration, count)) in &timing.stages {
                    eprintln!("intent {intent_id} stage_timing: stage={stage} elapsed_us={} count={count} unit=us", duration.as_micros());
                }
                let mut submit_index = 0;
                for (index, measurement) in venue_trace.iter().enumerate() {
                    if measurement.operation == "sdk_submit" { submit_index += 1; }
                    let fields = measurement.fields.iter().map(|(name, value)| format!("{name}={value}"))
                        .collect::<Vec<_>>().join(" ");
                    eprintln!("intent {intent_id} venue_timing: observation={} operation={} submit_index={submit_index} elapsed_us={} {fields} unit=us",
                        index + 1, measurement.operation, measurement.elapsed_us);
                }
            });
        }
        for measurement in &venue_trace {
            let timestamp = measurement.monotonic_ns.map(|n|n.to_string()).unwrap_or_else(||"unavailable".into());
            let fields = measurement.fields.iter().map(|(k,v)|format!("{k}={v}")).collect::<Vec<_>>().join(" ");
            eprintln!("intent {intent_id} execution_boundary: scope={} process_epoch_ns={} stage={} monotonic_ns={} elapsed_us={} {fields}",
                measurement.scope_id, measurement.process_epoch_ns, measurement.operation, timestamp, measurement.elapsed_us);
        }
        result
    }).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn market_and_book_delays_are_named_in_the_timing_line() {
        CURRENT
            .scope(RefCell::new(IntentTiming::default()), async {
                let start = Instant::now();
                for stage in [Stage::Market, Stage::Book] {
                    let guard = span(stage);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    drop(guard);
                }
                CURRENT.with(|cell| {
                    let timing = cell.borrow();
                    assert_eq!(timing.market + timing.book, start.elapsed());
                    let line = timing.line(1, start.elapsed(), None);
                    assert!(line.contains("market=200 book=200"));
                    assert!(line.contains("total=400"));
                });
            })
            .await;
    }

    #[test]
    fn timing_line_contains_all_stages_and_separate_wall_clocks() {
        let timing = IntentTiming {
            side: Some(Side::Sell),
            admission: Duration::from_millis(1),
            balance: Duration::from_millis(2),
            market: Duration::from_millis(3),
            submit_attempts: vec![Duration::from_millis(4), Duration::from_millis(5)],
            ..IntentTiming::default()
        };
        let line = timing.line(
            7,
            Duration::from_millis(23),
            Some(Duration::from_millis(12)),
        );
        for field in [
            "intent 7 timing:",
            "side=SELL",
            "tick_wait=12",
            "queue=unavailable",
            "admission=1",
            "balance=2",
            "market=3",
            "submit_attempts=2",
            "submit_rtt_first=4",
            "submit_rtt_total=9",
            "submit_at=none",
            "reply_at=none",
            "total=23",
        ] {
            assert!(line.contains(field), "{field}: {line}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_unknown_wait_is_reported_unavailable_never_as_zero() {
        let timing = IntentTiming::default();
        let line = timing.line(9, Duration::from_millis(1), None);
        assert!(line.contains("tick_wait=unavailable"), "{line}");
        assert!(line.contains("queue=unavailable"), "{line}");
        assert!(line.contains("submit_rtt_first=unavailable"), "{line}");
        assert!(
            !line.contains("queue=0ms"),
            "an unmeasured wait must never look like a zero wait: {line}"
        );
    }

    #[test]
    fn restarted_intents_do_not_fabricate_pre_execution_stage_measurements() {
        let line = line_without_observations(900_101);
        for field in [
            "ingest_apply",
            "plan_wait",
            "plan",
            "ready_wait",
            "dispatch_setup",
            "token_wait",
            "market_wait",
        ] {
            assert!(
                line.contains(&format!("{field}=unavailable")),
                "missing process-local evidence must be explicit: {field}: {line}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn pre_execution_phases_are_disjoint_and_duplicate_observations_preserve_first_clock() {
        let key = "synthetic-timing-phases";
        let received = Instant::now();
        tokio::time::advance(Duration::from_millis(11)).await;
        observe_ingested(key, received);
        tokio::time::advance(Duration::from_millis(13)).await;
        let plan_start = Instant::now();
        tokio::time::advance(Duration::from_millis(17)).await;
        observe_planned(key, 900_201, plan_start);
        tokio::time::advance(Duration::from_millis(19)).await;
        let dispatched = Instant::now();
        tokio::time::advance(Duration::from_millis(23)).await;
        let guards_started = Instant::now();
        tokio::time::advance(Duration::from_millis(29)).await;
        let token_acquired = Instant::now();
        tokio::time::advance(Duration::from_millis(31)).await;
        let market_acquired = Instant::now();
        observe_ingested(key, Instant::now());
        observe_planned(key, 900_201, Instant::now());
        let event = OBSERVED
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .get(key)
            .unwrap()
            .clone();
        let dispatch = DispatchMarks {
            dispatched,
            guards_started,
            token_acquired,
            market_acquired,
        };
        let waits = ExecutionWaits::measured(Some(&event), 900_201, Some(dispatch));
        let tick_wait = market_acquired.duration_since(event.committed);
        assert_eq!(
            tick_wait,
            [
                waits.plan_wait,
                waits.plan,
                waits.ready_wait,
                waits.dispatch_setup,
                waits.token_wait,
                waits.market_wait
            ]
            .into_iter()
            .map(Option::unwrap)
            .sum::<Duration>()
        );
        let line = IntentTiming {
            waits,
            queue: Some(market_acquired.duration_since(guards_started)),
            ..Default::default()
        }
        .line(900_201, Duration::ZERO, Some(tick_wait));
        for field in [
            "ingest_apply=11",
            "plan_wait=13",
            "plan=17",
            "ready_wait=19",
            "dispatch_setup=23",
            "token_wait=29",
            "market_wait=31",
            "queue=60",
            "tick_wait=132",
        ] {
            assert!(line.contains(field), "{field}: {line}");
        }
        let other_account = ExecutionWaits::measured(Some(&event), 900_202, Some(dispatch));
        assert!(other_account.plan.is_none());
        assert!(other_account.ready_wait.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn dispatch_measurements_are_task_local_and_expire_with_the_operation() {
        let now = Instant::now();
        let first = DispatchMarks {
            dispatched: now,
            guards_started: now,
            token_acquired: now + Duration::from_millis(7),
            market_acquired: now + Duration::from_millis(9),
        };
        let second = DispatchMarks {
            token_acquired: now + Duration::from_millis(70),
            market_acquired: now + Duration::from_millis(90),
            ..first
        };
        let (one, two) = tokio::join!(
            with_dispatch(first, async {
                tokio::task::yield_now().await;
                DISPATCH.with(|d| *d)
            }),
            with_dispatch(second, async {
                tokio::task::yield_now().await;
                DISPATCH.with(|d| *d)
            }),
        );
        assert_eq!(
            ExecutionWaits::measured(None, 1, Some(one)).token_wait,
            Some(Duration::from_millis(7))
        );
        assert_eq!(
            ExecutionWaits::measured(None, 1, Some(two)).token_wait,
            Some(Duration::from_millis(70))
        );
        assert!(
            DISPATCH.try_with(|d| *d).is_err(),
            "a later recovery cannot inherit old guards"
        );
        assert!(ExecutionWaits::measured(None, 1, Some(one))
            .ready_wait
            .is_none());
    }

    #[tokio::test]
    async fn retry_does_not_label_prior_execution_as_initial_ready_wait() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE TABLE leader_events(id INTEGER, canonical_event_key TEXT);
            CREATE TABLE copy_intents(id INTEGER, event_id INTEGER, account_id INTEGER);
            INSERT INTO leader_events VALUES(1, 'synthetic-first-dispatch');
            INSERT INTO copy_intents VALUES(1, 1, 900301);",
        )
        .execute(&pool)
        .await
        .unwrap();
        let key = "synthetic-first-dispatch";
        observe_ingested(key, Instant::now());
        observe_planned(key, 900_301, Instant::now());
        let now = Instant::now();
        let dispatch = DispatchMarks {
            dispatched: now,
            guards_started: now,
            token_acquired: now,
            market_acquired: now,
        };
        let value = with_dispatch(
            dispatch,
            instrument(&pool, 1, async {
                mark_buy();
                17
            }),
        )
        .await;
        assert_eq!(value, 17, "diagnostics preserve execution outcomes");
        let event = OBSERVED
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .get(key)
            .unwrap()
            .clone();
        assert!(
            !event.plans.contains_key(&900_301),
            "initial plan/ready timestamps must be consumed after the first measured execution"
        );
        let retry = ExecutionWaits::measured(Some(&event), 900_301, Some(dispatch));
        assert!(
            retry.ready_wait.is_none(),
            "a recovery/retry must not count earlier execution as queueing"
        );
        assert!(
            retry.token_wait.is_some(),
            "current dispatch guards are still measurable"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn each_submit_attempt_is_timed_separately() {
        CURRENT
            .scope(RefCell::new(IntentTiming::default()), async {
                for expected in [200u64, 500] {
                    submit_started();
                    let guard = span(Stage::Submit);
                    tokio::time::sleep(Duration::from_millis(expected)).await;
                    drop(guard);
                }
                CURRENT.with(|cell| {
                    let timing = cell.borrow();
                    assert_eq!(timing.submit_attempts.len(), 2);
                    let line = timing.line(3, Duration::ZERO, None);
                    assert!(line.contains("submit_attempts=2"), "{line}");
                    assert!(line.contains("submit_rtt_first=200"), "{line}");
                    assert!(line.contains("submit_rtt_total=700"), "{line}");
                });
            })
            .await;
    }
    #[tokio::test(start_paused = true)]
    async fn overlapping_preparation_stages_remain_separate() {
        CURRENT
            .scope(RefCell::new(IntentTiming::default()), async {
                let (one, two) = tokio::join!(
                    async {
                        let _span = span(Stage::Sizing);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        7
                    },
                    async {
                        let _span = span(Stage::MetadataWarm);
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        11
                    },
                );
                assert_eq!((one, two), (7, 11));
                CURRENT.with(|cell| {
                    let timing = cell.borrow();
                    assert_eq!(timing.stages["sizing"], (Duration::from_millis(10), 1));
                    assert_eq!(
                        timing.stages["metadata_warm"],
                        (Duration::from_millis(30), 1)
                    );
                    assert!(timing.submit_attempts.is_empty());
                });
            })
            .await;
    }
}
