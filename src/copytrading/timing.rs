//! Advisory monotonic intent timing. Never used for execution decisions.
use std::{cell::RefCell, collections::HashMap, future::Future, sync::{Mutex, OnceLock}, time::Duration};

// Advisory, bounded process-local observations. Restarted/evicted events report
// unavailable rather than mixing wall-clock timestamps with monotonic deltas.
static OBSERVED: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();

pub(crate) fn observe(key: &str) {
    let mut observations = OBSERVED.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner());
    if observations.contains_key(key) { return; }
    if observations.len() >= 4096 {
        if let Some(oldest) = observations.iter().min_by_key(|(_, time)| **time).map(|(key, _)| key.clone()) {
            observations.remove(&oldest);
        }
    }
    observations.insert(key.to_owned(), Instant::now());
}

use chrono::{DateTime, Utc};
use tokio::time::Instant;

tokio::task_local! {
    static CURRENT: RefCell<IntentTiming>;
}

#[derive(Default)]
struct IntentTiming {
    buy: bool,
    balance: Duration,
    market: Duration,
    book: Duration,
    build: Duration,
    sign: Duration,
    negrisk: Duration,
    submit_rtt: Duration,
    submit_at: Option<DateTime<Utc>>,
    reply_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy)]
pub(crate) enum Stage { Balance, Market, Book, Build, Sign, NegRisk, Submit }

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
                Stage::Balance => timing.balance += elapsed,
                Stage::Market => timing.market += elapsed,
                Stage::Book => timing.book += elapsed,
                Stage::Build => timing.build += elapsed,
                Stage::Sign => timing.sign += elapsed,
                Stage::NegRisk => timing.negrisk += elapsed,
                Stage::Submit => timing.submit_rtt += elapsed,
            }
        });
    }
}

pub(crate) fn mark_buy() {
    let _ = CURRENT.try_with(|cell| cell.borrow_mut().buy = true);
}

pub(crate) fn submit_started() {
    let _ = CURRENT.try_with(|cell| cell.borrow_mut().submit_at = Some(Utc::now()));
}

pub(crate) fn submit_replied() {
    let _ = CURRENT.try_with(|cell| cell.borrow_mut().reply_at = Some(Utc::now()));
}

impl IntentTiming {
    fn line(&self, intent_id: i64, total: Duration, tick_wait: Option<Duration>) -> String {
        let tick_wait = tick_wait.map(|d| d.as_millis().to_string()).unwrap_or_else(|| "unavailable".to_owned());
        let wall = |value: Option<DateTime<Utc>>| value
            .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            .unwrap_or_else(|| "none".to_owned());
        format!(
            "intent {intent_id} timing: tick_wait={tick_wait} balance={} market={} book={} build={} sign={} negrisk={} submit_rtt={} total={} submit_at={} reply_at={} unit=ms",
            self.balance.as_millis(), self.market.as_millis(), self.book.as_millis(), self.build.as_millis(), self.sign.as_millis(),
            self.negrisk.as_millis(), self.submit_rtt.as_millis(), total.as_millis(),
            wall(self.submit_at), wall(self.reply_at),
        )
    }
}

pub(crate) async fn instrument<T>(pool: &sqlx::SqlitePool, intent_id: i64, work: impl Future<Output = T>) -> T {
    CURRENT.scope(RefCell::new(IntentTiming::default()), async {
        let start = Instant::now();
        let result = work.await;
        let total = start.elapsed();
        // Resolve diagnostic identity only after execution; never add a query
        // before submitting. Timing failure cannot change the intent outcome.
        if CURRENT.with(|cell| cell.borrow().buy) {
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
        let timing = IntentTiming::default();
        let line = timing.line(7, Duration::from_millis(23), Some(Duration::from_millis(12)));
        for field in ["intent 7 timing:", "tick_wait=", "balance=", "market=", "book=", "build=", "sign=", "negrisk=", "submit_rtt=", "submit_at=none", "reply_at=none", "total=23"] {
            assert!(line.contains(field), "{field}: {line}");
        }
    }
}
