//! Advisory monotonic intent timing. Never used for execution decisions.
use std::{cell::RefCell, collections::HashMap, future::Future, sync::{Mutex, OnceLock}, time::Duration};

// Advisory, bounded process-local observations. Restarted/evicted events report
// unavailable rather than mixing wall-clock timestamps with monotonic deltas.
static OBSERVED: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();

// How long each intent waited for its serialization guards before execution
// started. Kept outside the task-local scope on purpose: the wait happens in
// the dispatcher, before the instrumented future exists.
static QUEUE_WAITS: OnceLock<Mutex<HashMap<i64, Duration>>> = OnceLock::new();

fn remember(map: &OnceLock<Mutex<HashMap<String, Instant>>>, key: &str) {
    let mut observations = map.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner());
    if observations.contains_key(key) { return; }
    if observations.len() >= 4096 {
        if let Some(oldest) = observations.iter().min_by_key(|(_, time)| **time).map(|(key, _)| key.clone()) {
            observations.remove(&oldest);
        }
    }
    observations.insert(key.to_owned(), Instant::now());
}

pub(crate) fn observe(key: &str) {
    remember(&OBSERVED, key);
}

/// Records how long an intent waited for the ownership, token and same-market
/// guards. This is the "why was this intent late" question, and it is a
/// different wait from every stage inside execution: nothing of the order's
/// own work had started yet.
pub(crate) fn record_queue_wait(intent_id: i64, waited: Duration) {
    let mut waits = QUEUE_WAITS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if waits.len() >= 4096 && !waits.contains_key(&intent_id) {
        if let Some(oldest) = waits.iter().min_by_key(|(_, wait)| **wait).map(|(id, _)| *id) {
            waits.remove(&oldest);
        }
    }
    waits.insert(intent_id, waited);
}

fn take_queue_wait(intent_id: i64) -> Option<Duration> {
    QUEUE_WAITS
        .get()
        .and_then(|waits| waits.lock().unwrap_or_else(|e| e.into_inner()).remove(&intent_id))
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
}

pub(crate) struct Span { stage: Stage, start: Instant }

pub(crate) fn span(stage: Stage) -> Span {
    Span { stage, start: Instant::now() }
}

impl Drop for Span {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        let _ = CURRENT.try_with(|cell| {
            let mut timing = cell.borrow_mut();
            match self.stage {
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
    let _ = CURRENT.try_with(|cell| {
        let mut timing = cell.borrow_mut();
        timing.submit_attempts.push(Duration::ZERO);
        timing.submit_at = Some(Utc::now());
    });
}

pub(crate) fn submit_replied() {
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
        let wall = |value: Option<DateTime<Utc>>| value
            .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            .unwrap_or_else(|| "none".to_owned());
        format!(
            "intent {intent_id} timing: side={} tick_wait={} queue={} admission={} balance={} \
             market={} book={} build={} sign={} negrisk={} submit_attempts={} \
             submit_rtt_first={} submit_rtt_total={} total={} submit_at={} reply_at={} unit=ms",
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

pub(crate) async fn instrument<T>(pool: &sqlx::SqlitePool, intent_id: i64, work: impl Future<Output = T>) -> T {
    CURRENT.scope(RefCell::new(IntentTiming::default()), async {
        let start = Instant::now();
        let result = work.await;
        let total = start.elapsed();
        let queue_wait = take_queue_wait(intent_id);
        // Resolve diagnostic identity only after execution; never add a query
        // before submitting. Timing failure cannot change the intent outcome.
        if CURRENT.with(|cell| {
            let mut timing = cell.borrow_mut();
            timing.queue = queue_wait;
            timing.side.is_some()
        }) {
            let key: Option<String> = sqlx::query_scalar(
                "SELECT e.canonical_event_key FROM leader_events e JOIN copy_intents i ON i.event_id = e.id WHERE i.id = ?",
            ).bind(intent_id).fetch_optional(pool).await.ok().flatten();
            let tick_wait = key.and_then(|key| OBSERVED.get().and_then(|map| {
                map.lock().unwrap_or_else(|e| e.into_inner()).get(&key)
                    .and_then(|observed| start.checked_duration_since(*observed))
            }));
            CURRENT.with(|cell| eprintln!("{}", cell.borrow().line(intent_id, total, tick_wait)));
        }
        result
    }).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn market_and_book_delays_are_named_in_the_timing_line() {
        CURRENT.scope(RefCell::new(IntentTiming::default()), async {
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
        }).await;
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
        let line = timing.line(7, Duration::from_millis(23), Some(Duration::from_millis(12)));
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
        for field in ["ingest_apply", "plan_wait", "plan", "ready_wait",
                      "dispatch_setup", "token_wait", "market_wait"] {
            assert!(line.contains(&format!("{field}=unavailable")),
                "missing process-local evidence must be explicit: {field}: {line}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn each_submit_attempt_is_timed_separately() {
        CURRENT.scope(RefCell::new(IntentTiming::default()), async {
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
}
