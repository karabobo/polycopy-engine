//! Bounded retry budget for read-only strict venue queries (audit A2).
//!
//! Strict queries are idempotent reads. A timeout, connection reset or 5xx
//! must not immediately park the token and open a reconciliation case, so
//! every read-only strict query gets a small bounded retry budget with
//! backoff. Deterministic failures simply exhaust the budget and the caller
//! escalates exactly as before. Writes and submissions never use this budget.

use std::time::Duration;

/// Backoff before each retry. Its length is the retry budget: a query runs
/// three times in total.
pub(crate) const RETRY_DELAYS: [Duration; 2] =
    [Duration::from_millis(100), Duration::from_millis(250)];

/// Returns the backoff before the next attempt, or `None` when the budget is
/// exhausted and the caller must escalate.
pub(crate) fn retry_delay(attempts_so_far: usize) -> Option<Duration> {
    RETRY_DELAYS.get(attempts_so_far).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_is_bounded_and_ordered() {
        assert!(retry_delay(0).unwrap() < retry_delay(1).unwrap());
        assert!(retry_delay(RETRY_DELAYS.len()).is_none());
        assert!(retry_delay(usize::MAX).is_none());
    }
}
