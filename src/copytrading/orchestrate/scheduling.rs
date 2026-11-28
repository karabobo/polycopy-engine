use super::*;

/// Divide read-only accepted GTD polling from work that may submit. Polls
/// bypass the runnable-work reconciliation filter so a locked GTD fails
/// closed instead of disappearing while new work proceeds.
///
/// All accepted attempts are excluded from hot work. Mature FAK cooldowns
/// are filtered only after that exclusion, before they consume poll slots.
pub async fn list_runnable_intents_by_phase(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<(Vec<i64>, Vec<i64>), OrchestrateError> {
    let candidates: Vec<(i64, String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT ci.id, json_extract(oa.envelope_json, '$.order_type'), oa.submission_started_at, oa.last_polled_at FROM copy_intents ci JOIN order_attempts oa ON oa.intent_id = ci.id \
         WHERE ci.account_id = ? AND ci.status = 'in_progress' \
           AND oa.status = 'accepted' \
           AND json_extract(oa.envelope_json, '$.order_type') IN ('GTD', 'FAK') \
           AND oa.attempt_number = (SELECT MAX(latest.attempt_number) FROM order_attempts latest \
                                    WHERE latest.intent_id = ci.id) \
         ORDER BY oa.last_polled_at IS NOT NULL, oa.last_polled_at ASC, ci.id ASC",
    )
    .bind(account_id)
    .fetch_all(pool)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    let all_polls: Vec<i64> = candidates.iter().map(|row| row.0).collect();
    let blocked = crate::copytrading::execution_dependencies::blocked_for_account(pool, account_id)
        .await
        .map_err(ExecuteError::Database)?;
    let poll_ids: HashSet<i64> = all_polls.iter().copied().collect();
    let blocked_ids: HashSet<i64> = blocked.into_iter().collect();
    let work = list_runnable_intents(pool, account_id)
        .await?
        .into_iter()
        .filter(|id| !poll_ids.contains(id) && !blocked_ids.contains(id))
        .collect();
    let now = Utc::now();
    let polls = candidates
        .into_iter()
        .filter(|(_, kind, submitted, last)| {
            kind != "FAK" || delayed_fak::poll_is_due(submitted.as_deref(), last.as_deref(), now)
        })
        .map(|row| row.0)
        .collect();
    Ok((polls, work))
}

/// `+ci.account_id` keeps SQLite on copy_intents_status (live rows only)
/// instead of the account-prefixed index, which walks the full history on
/// every scheduler round.
pub(crate) const RUNNABLE_INTENTS_SQL: &str = "SELECT ci.id FROM copy_intents ci \
         WHERE +ci.account_id = ? AND ci.status IN ('pending', 'in_progress') AND NOT EXISTS(SELECT 1 FROM market_entry_waits w WHERE w.intent_id=ci.id) \
           AND NOT EXISTS ( \
               SELECT 1 FROM copy_intents blocked \
               WHERE blocked.account_id = ci.account_id \
                 AND blocked.token_id = ci.token_id \
                 AND blocked.status = 'needs_reconcile' \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM reconciliation_cases rc \
               WHERE rc.account_id = ci.account_id \
                 AND rc.token_id = ci.token_id \
                 AND rc.resolved_at IS NULL \
           ) \
         -- A short decision window is a freshness bound, not a queueing
         -- hint. Token ordering can put an almost-expired intent behind an
         -- unrelated, later-deadline token and make expiry deterministic
         -- during a burst. Null is last for legacy/corrupt rows; normal
         -- planned intents always carry a durable deadline.
         ORDER BY CASE WHEN ci.decision_deadline_at IS NULL THEN 1 ELSE 0 END, \
                  ci.decision_deadline_at ASC, ci.id ASC";

pub async fn list_runnable_intents(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<Vec<i64>, OrchestrateError> {
    crate::copytrading::market_slots::refresh_waiters(pool, account_id)
        .await
        .map_err(ExecuteError::Database)?;
    sqlx::query_scalar(RUNNABLE_INTENTS_SQL)
        .bind(account_id)
        .fetch_all(pool)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))
}
