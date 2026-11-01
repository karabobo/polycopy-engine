//! Task-local, advisory observations. Never used to make venue decisions.
use std::{cell::RefCell, future::Future, time::Duration};

#[derive(Debug)]
pub struct Measurement {
    pub operation: &'static str,
    pub elapsed_us: u128,
    pub fields: Vec<(&'static str, u128)>,
}

tokio::task_local! {
    static CURRENT: RefCell<Vec<Measurement>>;
}

pub async fn capture<T>(work: impl Future<Output = T>) -> (T, Vec<Measurement>) {
    CURRENT
        .scope(RefCell::new(Vec::new()), async {
            let result = work.await;
            let measurements = CURRENT.with(|cell| cell.take());
            (result, measurements)
        })
        .await
}

pub fn record(operation: &'static str, elapsed: Duration, fields: &[(&'static str, u128)]) {
    let _ = CURRENT.try_with(|cell| {
        cell.borrow_mut().push(Measurement {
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
