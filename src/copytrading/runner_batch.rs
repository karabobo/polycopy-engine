//! Shared sequential runner scheduling and resting-order fuse boundary.
use super::{orchestrate::{poll_accepted_gtd_intent, gtd_poll_requires_fuse, OrchestrateError, OrchestrateOutcome}, persistent::{pause_fuse, PersistentError}, reconcile::CopyExecution};

/// Skip only the idle wait; the next round still refreshes collateral and gates.
pub async fn wait_unless_retry(immediate: bool, wait: impl std::future::Future<Output = ()>) {
    if !immediate { wait.await; }
}

pub fn hot_then_polls(work: Vec<i64>, polls: Vec<i64>) -> impl Iterator<Item = (bool, i64)> {
    work.into_iter().map(|id| (false, id)).chain(polls.into_iter().map(|id| (true, id)))
}

pub async fn poll_with_fuse<E: CopyExecution>(pool: &sqlx::SqlitePool, venue: &E, account: i64, intent: i64, now: chrono::DateTime<chrono::Utc>) -> Result<OrchestrateOutcome, OrchestrateError> {
    let outcome = poll_accepted_gtd_intent(pool, venue, intent, now).await;
    if outcome.as_ref().map_or(true, gtd_poll_requires_fuse) {
        let reason = format!("GTD poll intent {intent} requires reconciliation: {outcome:?}");
        pause_fuse(pool, account, &reason, "copy_persistent").await?;
        return Err(OrchestrateError::Persistent(PersistentError::FuseOpen));
    }
    outcome
}
