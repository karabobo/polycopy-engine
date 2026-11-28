//! Shared sequential runner scheduling and resting-order fuse boundary.
use super::{
    orchestrate::{
        gtd_poll_requires_fuse, poll_accepted_gtd_intent, OrchestrateError, OrchestrateOutcome,
    },
    persistent::{pause_fuse, PersistentError},
    reconcile::CopyExecution,
};

/// Bound queue-drain skips; crossing retries retain their existing behaviour.
pub const MAX_IMMEDIATE_ROUNDS: u32 = 20;

pub fn should_skip_wait(
    executed: Option<i64>,
    remaining_work: &[i64],
    immediate_retry: bool,
    consecutive: u32,
) -> bool {
    should_skip_wait_by_count(
        executed.is_some_and(|id| !remaining_work.contains(&id)),
        remaining_work.len(),
        immediate_retry,
        consecutive,
    )
}

/// The same rule as [`should_skip_wait`] for a caller that knows only *how
/// much* work is left, not which ids. Keeping one definition matters: the
/// drain behaviour and the loop that drives it must not be able to disagree.
pub fn should_skip_wait_by_count(
    executed_and_no_longer_queued: bool,
    remaining_work: usize,
    immediate_retry: bool,
    consecutive: u32,
) -> bool {
    immediate_retry
        || (consecutive < MAX_IMMEDIATE_ROUNDS
            && remaining_work > 0
            && executed_and_no_longer_queued)
}

pub fn polls_due(
    last_polls: Option<tokio::time::Instant>,
    now: tokio::time::Instant,
    tick: std::time::Duration,
) -> bool {
    last_polls.is_none_or(|last| now.saturating_duration_since(last) >= tick)
}

/// Skip only the idle wait; the next round still refreshes collateral and gates.
pub async fn wait_unless_retry(immediate: bool, wait: impl std::future::Future<Output = ()>) {
    if !immediate {
        wait.await;
    }
}

pub fn hot_then_polls(work: Vec<i64>, polls: Vec<i64>) -> impl Iterator<Item = (bool, i64)> {
    work.into_iter()
        .map(|id| (false, id))
        .chain(polls.into_iter().map(|id| (true, id)))
}

pub async fn poll_with_fuse<E: CopyExecution>(
    pool: &sqlx::SqlitePool,
    venue: &E,
    account: i64,
    intent: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let outcome = poll_accepted_gtd_intent(pool, venue, intent, now).await;
    if outcome.as_ref().map_or(true, gtd_poll_requires_fuse) {
        let reason = format!("GTD poll intent {intent} requires reconciliation: {outcome:?}");
        pause_fuse(pool, account, &reason, "copy_persistent").await?;
        return Err(OrchestrateError::Persistent(PersistentError::FuseOpen));
    }
    outcome
}

#[cfg(test)]
mod drain_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn unchanged_empty_retry_and_busy_loop_paths() {
        assert!(!should_skip_wait(None, &[], false, 0));
        assert!(!should_skip_wait(Some(1), &[], false, 0));
        assert!(!should_skip_wait(Some(1), &[1, 2], false, 0));
        assert!(!should_skip_wait(None, &[2], false, 0));
        assert!(should_skip_wait(Some(1), &[2], false, 0));
        assert!(should_skip_wait(
            Some(1),
            &[1, 2],
            true,
            MAX_IMMEDIATE_ROUNDS
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn cap_forces_one_wait_then_resets() {
        let mut consecutive = 0;
        let mut waits = Vec::new();
        for id in 0..MAX_IMMEDIATE_ROUNDS + 3 {
            let skip = should_skip_wait(Some(i64::from(id)), &[999], false, consecutive);
            consecutive = if skip { consecutive + 1 } else { 0 };
            if !skip {
                waits.push(id);
            }
            wait_unless_retry(skip, tokio::time::sleep(Duration::from_secs(1))).await;
        }
        assert_eq!(waits, [MAX_IMMEDIATE_ROUNDS]);
        assert_eq!(consecutive, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn resting_poll_keeps_tick_cadence_while_backlog_drains() {
        let start = tokio::time::Instant::now();
        let tick = Duration::from_secs(1);
        let mut last = None;
        let mut times = Vec::new();
        for _ in 0..31 {
            let now = tokio::time::Instant::now();
            if polls_due(last, now, tick) {
                times.push(now.duration_since(start));
                last = Some(now);
            }
            // Serial hot execution consumes 100 ms; no idle wait or notification.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(times, [Duration::ZERO, tick, tick * 2, tick * 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn not_claimed_waits_despite_other_queued_work() {
        let start = tokio::time::Instant::now();
        wait_unless_retry(
            should_skip_wait(Some(1), &[1, 2], false, 0),
            tokio::time::sleep(Duration::from_secs(1)),
        )
        .await;
        assert_eq!(start.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn burst_of_three_drains_without_notifications_or_tick_waits() {
        let start = tokio::time::Instant::now();
        let mut queue = std::collections::VecDeque::from([1, 2, 3]);
        let mut executed = Vec::new();
        while let Some(id) = queue.pop_front() {
            executed.push(id);
            let remaining = queue.iter().copied().collect::<Vec<_>>();
            let skip = should_skip_wait(Some(id), &remaining, false, 0);
            wait_unless_retry(skip, tokio::time::sleep(Duration::from_secs(1))).await;
            if !queue.is_empty() {
                assert_eq!(
                    start.elapsed(),
                    Duration::ZERO,
                    "queued hot work waited a tick"
                );
            }
        }
        assert_eq!(executed, [1, 2, 3]);
    }
}
