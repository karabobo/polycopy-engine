//! Task-local, advisory observations. Never used to make venue decisions.
use std::{
    cell::RefCell,
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        OnceLock,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Debug)]
pub struct Measurement {
    pub scope_id: u64,
    pub process_epoch_ns: u128,
    pub monotonic_ns: Option<u128>,
    pub operation: &'static str,
    pub elapsed_us: u128,
    pub fields: Vec<(&'static str, u128)>,
}

tokio::task_local! {
    static SCOPE: u64;
    static CURRENT: RefCell<Vec<Measurement>>;
}

static CLOCK: OnceLock<(Instant, u128)> = OnceLock::new();
static NEXT_SCOPE: AtomicU64 = AtomicU64::new(1);
fn clock() -> &'static (Instant, u128) {
    CLOCK.get_or_init(|| {
        (
            Instant::now(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        )
    })
}

pub async fn capture<T>(work: impl Future<Output = T>) -> (T, Vec<Measurement>) {
    clock();
    SCOPE
        .scope(
            NEXT_SCOPE.fetch_add(1, Ordering::Relaxed),
            capture_inner(work),
        )
        .await
}

async fn capture_inner<T>(work: impl Future<Output = T>) -> (T, Vec<Measurement>) {
    CURRENT
        .scope(RefCell::new(Vec::new()), async {
            let result = work.await;
            let measurements = CURRENT.with(|cell| cell.take());
            (result, measurements)
        })
        .await
}

pub fn record(operation: &'static str, elapsed: Duration, fields: &[(&'static str, u128)]) {
    record_at(operation, Instant::now(), elapsed, fields);
}

pub fn checkpoint(operation: &'static str) {
    record(operation, Duration::ZERO, &[]);
}

pub fn record_at(
    operation: &'static str,
    at: Instant,
    elapsed: Duration,
    fields: &[(&'static str, u128)],
) {
    let (origin, epoch) = clock();
    let _ = CURRENT.try_with(|cell| {
        cell.borrow_mut().push(Measurement {
            scope_id: SCOPE.try_with(|s| *s).unwrap_or(0),
            process_epoch_ns: *epoch,
            monotonic_ns: at.checked_duration_since(*origin).map(|d| d.as_nanos()),
            operation,
            elapsed_us: elapsed.as_micros(),
            fields: fields.to_vec(),
        });
    });
}

pub async fn measure<T>(operation: &'static str, work: impl Future<Output = T>) -> T {
    struct Guard {
        operation: &'static str,
        start: std::time::Instant,
        completed: bool,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            record(
                self.operation,
                self.start.elapsed(),
                &[("completed", u128::from(self.completed))],
            );
        }
    }
    let mut guard = Guard {
        operation,
        start: std::time::Instant::now(),
        completed: false,
    };
    let result = work.await;
    guard.completed = true;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn boundaries_preserve_transport_time_and_separate_execution_scopes() {
        let (_, first) = capture(async {
            checkpoint("execution_start");
            let transport = Instant::now();
            tokio::task::yield_now().await;
            record_at("http_transport_start", transport, Duration::ZERO, &[]);
            checkpoint("execution_commit");
        })
        .await;
        let (_, second) = capture(async {
            checkpoint("execution_start");
        })
        .await;
        assert_eq!(first[0].process_epoch_ns, second[0].process_epoch_ns);
        assert_ne!(first[0].scope_id, second[0].scope_id);
        let times: Vec<_> = first.iter().map(|m| m.monotonic_ns.unwrap()).collect();
        assert!(times.windows(2).all(|w| w[0] <= w[1]));
        assert!(second[0].monotonic_ns.unwrap() >= times[2]);
    }

    #[tokio::test]
    async fn cancelled_measurement_reports_incomplete_without_running_more_work() {
        let (result, measurements) = capture(tokio::time::timeout(
            Duration::from_millis(5),
            measure("slow_metadata", std::future::pending::<()>()),
        ))
        .await;
        assert!(result.is_err());
        assert_eq!(measurements.len(), 1);
        assert_eq!(measurements[0].fields, vec![("completed", 0)]);
        assert!(measurements[0].elapsed_us >= 5000);
    }

    #[tokio::test]
    async fn observations_are_isolated_and_do_not_change_results() {
        let (one, two) = tokio::join!(
            capture(async {
                tokio::task::yield_now().await;
                record("first", Duration::from_micros(7), &[("cache_hit", 1)]);
                Err::<(), _>("unchanged failure")
            }),
            capture(async {
                record("second", Duration::from_micros(11), &[]);
                23
            })
        );
        assert_eq!(one.0, Err("unchanged failure"));
        assert_eq!(one.1.len(), 1);
        assert_eq!(one.1[0].operation, "first");
        assert_eq!(one.1[0].elapsed_us, 7);
        assert_eq!(two.0, 23);
        assert_eq!(two.1[0].operation, "second");
        record("outside_scope", Duration::ZERO, &[]);
        assert!(capture(async {}).await.1.is_empty());
    }
}
