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
    let query = format!(
        "SELECT EXISTS(SELECT 1 FROM copy_intents i JOIN copy_intents p \
         ON p.account_id=i.account_id AND p.token_id=i.token_id AND p.id<i.id \
         JOIN order_attempts a ON a.intent_id=p.id WHERE i.id=? \
         AND a.status IN ('submitting','uncertain','accepted') AND ({WS_BLOCKER}))"
    );
    sqlx::query_scalar(&query)
        .bind(intent)
        .fetch_one(conn)
        .await
        .map_err(|e| e.to_string())
}

const WS_BLOCKER: &str =
    "EXISTS(SELECT 1 FROM user_trade_members u WHERE u.attempt_id=a.id AND (u.failed=1 OR u.conflict=1)) \
     OR EXISTS(SELECT 1 FROM user_feedback_inbox u WHERE u.attempt_id=a.id AND u.applied_at IS NULL \
     AND (u.conflict=1 OR json_extract(u.payload_json,'$.event.state')='failed'))";

pub(crate) const WAIT: &str = "earlier order execution evidence requires a wait";

pub async fn blocked_for_account(pool: &SqlitePool, account: i64) -> Result<HashSet<i64>, String> {
    blocked(pool, "i.account_id=?", account).await
}

async fn blocked(pool: &SqlitePool, filter: &str, value: i64) -> Result<HashSet<i64>, String> {
    // filter is one of the two fixed expressions above, never caller data.
    let query = format!(
"SELECT i.id, EXISTS(SELECT 1 FROM copy_intents p JOIN order_attempts a ON a.intent_id=p.id \
         LEFT JOIN order_execution_state x ON x.attempt_id=a.id \
         WHERE p.account_id=i.account_id AND p.token_id=i.token_id AND p.id<i.id \
         AND a.status IN ('submitting','uncertain','accepted') \
         AND ({WS_BLOCKER} \
         OR a.status IN ('submitting','uncertain') OR COALESCE(x.execution_state,'legacy') IN ('submitting','unknown','delayed') \
         OR (COALESCE(json_extract(a.envelope_json,'$.order_type'),'')!='GTD' AND COALESCE(x.execution_state,'legacy') NOT IN ('matched','closed')))) AS unknown, \
         EXISTS(SELECT 1 FROM copy_intents p JOIN leader_events pe ON pe.id=p.event_id \
         JOIN order_attempts a ON a.intent_id=p.id \
         WHERE p.account_id=i.account_id AND p.leader_id=i.leader_id AND p.id<i.id AND p.side='BUY' \
         AND a.status IN ('submitting','uncertain','accepted') \
         AND ((i.side='SELL' AND p.token_id=i.token_id) OR \
         (i.side='BUY' AND json_extract(i.config_snapshot_json,'$.balance_within_market')=1 AND pe.condition_id=e.condition_id))) AS position_dependency, \
         i.side, COALESCE((SELECT qty FROM position_lots WHERE account_id=i.account_id AND leader_id=i.leader_id AND token_id=i.token_id),'0') AS confirmed_qty FROM copy_intents i JOIN leader_events e ON e.id=i.event_id \
         WHERE {filter} AND i.status IN ('pending','in_progress') AND julianday(i.decision_deadline_at)>julianday('now') AND NOT EXISTS(SELECT 1 FROM order_attempts own WHERE own.intent_id=i.id \
         AND own.status IN ('submitting','uncertain','accepted','finalized'))"
    );
    let rows: Vec<Dependency> = sqlx::query_as(&query)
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
