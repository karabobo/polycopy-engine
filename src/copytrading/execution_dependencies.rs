//! Durable dependencies between separate intents. No network or money writes.
use rust_decimal::Decimal;
use sqlx::{SqliteConnection, SqlitePool};
use std::collections::HashSet;

#[derive(sqlx::FromRow)]
struct Dependency {
    id: i64,
    unknown: bool,
    position_dependency: bool,
    side: String,
    confirmed_qty: String,
}

/// Recovery of the intent's own submitted attempt must remain runnable.
/// Selection uses one batched read; execution rechecks under token/market locks.
pub async fn waiting(pool: &SqlitePool, intent: i64) -> Result<bool, String> {
    Ok(blocked(pool, "i.id=?", intent).await?.contains(&intent))
}

pub(crate) async fn waiting_at_submit(
    conn: &mut SqliteConnection,
    intent: i64,
) -> Result<bool, String> {
    sqlx::query_scalar(&submit_wait_query())
        .bind(intent)
        .fetch_one(conn)
        .await
        .map_err(|e| e.to_string())
}

/// Join order is pinned (CROSS JOIN): start from the few in-flight attempts
/// instead of walking the account's whole intent history on the submit path.
fn submit_wait_query() -> String {
    format!(
        "SELECT EXISTS(SELECT 1 FROM copy_intents i CROSS JOIN order_attempts a \
         CROSS JOIN copy_intents p ON p.id=a.intent_id \
         AND p.account_id=i.account_id AND p.token_id=i.token_id AND p.id<i.id WHERE i.id=? \
         AND a.status IN ('submitting','uncertain','accepted') AND ({WS_BLOCKER}))"
    )
}

const WS_BLOCKER: &str =
    "EXISTS(SELECT 1 FROM user_trade_members u WHERE u.attempt_id=a.id AND (u.failed=1 OR u.conflict=1)) \
     OR EXISTS(SELECT 1 FROM user_feedback_inbox u WHERE u.attempt_id=a.id AND u.applied_at IS NULL \
     AND (u.conflict=1 OR json_extract(u.payload_json,'$.event.state')='failed'))";

/// Why durable evidence stops a prepared order at the submission boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredecessorBlock {
    /// An earlier same-token order still has unresolved execution evidence.
    Wait,
    /// The zero fill this continuation relies on is no longer proved.
    ContinuationConflict,
}

impl std::fmt::Display for PredecessorBlock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Wait => "earlier order execution evidence requires a wait",
            Self::ContinuationConflict => super::attempt_eligibility::CONTINUATION_CONFLICT,
        })
    }
}

/// Durable predecessor checks run inside the submission-marker transaction:
/// an earlier same-token order must not require a wait, and a proved
/// zero-fill continuation must still be zero before it can be re-used.
pub(crate) async fn submission_predecessors(
    conn: &mut SqliteConnection,
    intent: i64,
) -> Result<Option<PredecessorBlock>, String> {
    if waiting_at_submit(conn, intent).await? {
        return Ok(Some(PredecessorBlock::Wait));
    }
    if !super::attempt_eligibility::zero_still_valid(conn, intent).await? {
        return Ok(Some(PredecessorBlock::ContinuationConflict));
    }
    Ok(None)
}

pub async fn blocked_for_account(pool: &SqlitePool, account: i64) -> Result<HashSet<i64>, String> {
    // Unary `+` keeps the account term off the account-prefixed index so the
    // outer scan uses copy_intents_status: only live intents, not history.
    blocked(pool, "+i.account_id=?", account).await
}

async fn blocked(pool: &SqlitePool, filter: &str, value: i64) -> Result<HashSet<i64>, String> {
    let rows: Vec<Dependency> = sqlx::query_as(&blocked_query(filter))
        .bind(value)
        .fetch_all(pool)
        .await
        .map_err(|e| e.to_string())?;
    let mut ids = HashSet::new();
    for row in rows {
        let position_wait = row.position_dependency
            && (row.side == "BUY"
                || row
                    .confirmed_qty
                    .parse::<Decimal>()
                    .map_err(|_| "invalid confirmed lot quantity")?
                    <= Decimal::ZERO);
        if row.unknown || position_wait {
            ids.insert(row.id);
        }
    }
    Ok(ids)
}

fn blocked_query(filter: &str) -> String {
    // filter is one of the two fixed expressions above, never caller data.
    // Both EXISTS probes pin their join order with CROSS JOIN so SQLite starts
    // from the small in-flight attempt set (order_attempts_status) rather than
    // scanning every earlier intent of the account, leader or token. Without
    // statistics the planner otherwise prefers the account-prefixed index and
    // each scheduler round grows with the ledger's history.
    format!(
"SELECT i.id, EXISTS(SELECT 1 FROM order_attempts a CROSS JOIN copy_intents p ON a.intent_id=p.id \
         LEFT JOIN order_execution_state x ON x.attempt_id=a.id \
         WHERE p.account_id=i.account_id AND p.token_id=i.token_id AND p.id<i.id \
         AND a.status IN ('submitting','uncertain','accepted') \
         AND ({WS_BLOCKER} \
         OR a.status IN ('submitting','uncertain') OR COALESCE(x.execution_state,'legacy') IN ('submitting','unknown','delayed') \
         OR (COALESCE(json_extract(a.envelope_json,'$.order_type'),'')!='GTD' AND COALESCE(x.execution_state,'legacy') NOT IN ('matched','closed')))) AS unknown, \
         EXISTS(SELECT 1 FROM order_attempts a CROSS JOIN copy_intents p ON a.intent_id=p.id \
         JOIN leader_events pe ON pe.id=p.event_id \
         WHERE p.account_id=i.account_id AND p.leader_id=i.leader_id AND p.id<i.id AND p.side='BUY' \
         AND a.status IN ('submitting','uncertain','accepted') \
         AND ((i.side='SELL' AND p.token_id=i.token_id) OR \
         (i.side='BUY' AND json_extract(i.config_snapshot_json,'$.balance_within_market')=1 AND pe.condition_id=e.condition_id))) AS position_dependency, \
         i.side, COALESCE((SELECT qty FROM position_lots WHERE account_id=i.account_id AND leader_id=i.leader_id AND token_id=i.token_id),'0') AS confirmed_qty FROM copy_intents i JOIN leader_events e ON e.id=i.event_id \
         WHERE {filter} AND i.status IN ('pending','in_progress') AND julianday(i.decision_deadline_at)>julianday('now') AND NOT EXISTS(SELECT 1 FROM order_attempts own WHERE own.intent_id=i.id \
         AND own.status IN ('submitting','uncertain','accepted','finalized'))"
    )
}

/// A capacity rejection can be temporary while an earlier submitted BUY still
/// owns a reservation. This does not treat that reservation as available cash.
pub async fn cash_may_be_released(pool: &SqlitePool, intent: i64) -> Result<bool, String> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT p.reserved_qty FROM copy_intents p JOIN copy_intents i ON i.account_id=p.account_id \
         JOIN accounts ac ON ac.id=i.account_id WHERE i.id=? AND ac.venue_cash_cache_enabled=1 \
         AND p.id<i.id AND p.side='BUY' AND p.status='in_progress' AND EXISTS(SELECT 1 FROM order_attempts a \
         WHERE a.intent_id=p.id AND a.status IN ('accepted','submitting','uncertain'))",
    ).bind(intent).fetch_all(pool).await.map_err(|e|e.to_string())?;
    for raw in rows {
        if raw
            .parse::<Decimal>()
            .map_err(|_| "invalid pending reservation")?
            > Decimal::ZERO
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    async fn plan(pool: &SqlitePool, sql: &str, binds: usize) -> Vec<String> {
        let explain = format!("EXPLAIN QUERY PLAN {sql}");
        let mut query = sqlx::query_as::<_, (i64, i64, i64, String)>(&explain);
        for _ in 0..binds {
            query = query.bind(1_i64);
        }
        query
            .fetch_all(pool)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.3)
            .collect()
    }

    /// Scheduler and submit-path probes must not walk the ledger's history.
    /// Without ANALYZE statistics SQLite prefers the account-prefixed index,
    /// which made each scheduler round linear in all past intents.
    #[tokio::test]
    async fn scheduler_probes_start_from_live_rows_not_history() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        let history_index = "copy_intents_account_leader_token";

        for (name, sql, binds) in [
            ("blocked_for_account", blocked_query("+i.account_id=?"), 1),
            ("waiting", blocked_query("i.id=?"), 1),
            ("waiting_at_submit", submit_wait_query(), 1),
            (
                "list_runnable_intents",
                crate::copytrading::orchestrate::RUNNABLE_INTENTS_SQL.to_owned(),
                1,
            ),
        ] {
            let steps = plan(&pool, &sql, binds).await;
            assert!(
                steps.iter().all(|step| !step.contains(history_index)),
                "{name} walks account history: {steps:#?}"
            );
            if name != "list_runnable_intents" {
                assert!(
                    steps
                        .iter()
                        .any(|step| step.contains("order_attempts_status")),
                    "{name} must start its probes from in-flight attempts: {steps:#?}"
                );
            }
        }
    }
}
