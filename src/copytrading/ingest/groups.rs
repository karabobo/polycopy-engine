//! Durable Activity groups. An observation is not a fill count; slots represent
//! rights against an unordered member set, not an invented row-to-order match.
use super::{NormalizedTrade, TradeSide};
use sqlx::SqliteConnection;

pub(super) fn group_key(leader_id: i64, t: &NormalizedTrade) -> String {
    serde_json::json!([
        leader_id,
        t.trader_address.to_ascii_lowercase(),
        t.transaction_hash.to_ascii_lowercase(),
        token(&t.token_id),
        side(t.side)
    ])
    .to_string()
}
pub(super) fn side(s: TradeSide) -> &'static str {
    match s {
        TradeSide::Buy => "BUY",
        TradeSide::Sell => "SELL",
    }
}
pub(super) fn token(t: &str) -> String {
    let t = t.trim().trim_start_matches('0');
    if t.is_empty() {
        "0".into()
    } else {
        t.into()
    }
}

/// Reuse the first Activity credit regardless of display price or aggregation.
/// Existing pre-migration events remain immutable and are adopted as credits;
/// confirmation must cover all of them before granting anything extra.
pub(super) async fn event_key(
    c: &mut SqliteConnection,
    leader_id: i64,
    t: &NormalizedTrade,
    fallback: &str,
) -> Result<String, sqlx::Error> {
    let existing: Option<String> = sqlx::query_scalar(
        "SELECT e.canonical_event_key FROM signal_groups g JOIN signal_group_slots s ON s.group_id=g.id \
         JOIN leader_events e ON e.id=s.event_id WHERE g.group_key=? ORDER BY s.slot LIMIT 1")
        .bind(group_key(leader_id,t)).fetch_optional(&mut *c).await?;
    if let Some(k) = existing {
        return Ok(k);
    }
    let prefix = format!(
        "activity:{}:{}:",
        t.transaction_hash.to_ascii_lowercase(),
        t.trader_address.to_ascii_lowercase()
    );
    let old: Option<String> = sqlx::query_scalar(
        "SELECT canonical_event_key FROM leader_events WHERE leader_id=? AND instr(lower(canonical_event_key),?)=1 \
         AND token_id=? AND side=? ORDER BY id LIMIT 1")
        .bind(leader_id).bind(prefix).bind(token(&t.token_id)).bind(side(t.side)).fetch_optional(&mut *c).await?;
    Ok(old.unwrap_or_else(|| fallback.into()))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn record(
    c: &mut SqliteConnection,
    leader_id: i64,
    t: &NormalizedTrade,
    key: &str,
    source: &str,
    identifier: &str,
    payload: &str,
    at: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT OR IGNORE INTO signal_groups(group_key,leader_id,wallet,tx_hash,token_id,side) VALUES (?,?,?,?,?,?)")
        .bind(group_key(leader_id,t)).bind(leader_id).bind(t.trader_address.to_ascii_lowercase())
        .bind(t.transaction_hash.to_ascii_lowercase()).bind(token(&t.token_id)).bind(side(t.side)).execute(&mut *c).await?;
    let group: i64 = sqlx::query_scalar("SELECT id FROM signal_groups WHERE group_key=?")
        .bind(group_key(leader_id, t))
        .fetch_one(&mut *c)
        .await?;
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM signal_group_slots WHERE group_id=?")
        .bind(group)
        .fetch_one(&mut *c)
        .await?;
    if n == 0 {
        let prefix = format!(
            "activity:{}:{}:",
            t.transaction_hash.to_ascii_lowercase(),
            t.trader_address.to_ascii_lowercase()
        );
        let events: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM leader_events WHERE canonical_event_key=? OR (leader_id=? AND instr(lower(canonical_event_key),?)=1 AND token_id=? AND side=?) ORDER BY id")
            .bind(key).bind(leader_id).bind(prefix).bind(token(&t.token_id)).bind(side(t.side)).fetch_all(&mut *c).await?;
        for (slot, event) in events.iter().enumerate() {
            sqlx::query("INSERT INTO signal_group_slots(group_id,slot,event_id) VALUES (?,?,?)")
                .bind(group)
                .bind(slot as i64)
                .bind(event)
                .execute(&mut *c)
                .await?;
            sqlx::query("INSERT INTO signal_group_claims(account_id,group_id,slot,intent_id) SELECT account_id,?,?,id FROM copy_intents WHERE event_id=?")
                .bind(group).bind(slot as i64).bind(event).execute(&mut *c).await?;
        }
    }
    sqlx::query("INSERT INTO signal_group_observations(group_id,source,source_identifier,payload,price,size,observed_at) VALUES (?,?,?,?,?,?,?)")
        .bind(group).bind(source).bind(identifier).bind(payload).bind(&t.price).bind(&t.size).bind(at).execute(&mut *c).await?;
    Ok(())
}

#[cfg(all(test, feature = "execute"))]
#[path = "groups_tests.rs"]
mod tests;

/// Persist one completed REST window; partial pages must never call this.
pub(super) async fn save_completed_snapshot(
    _pool: &sqlx::SqlitePool, _leader_id: i64, _rows: &[(NormalizedTrade,String)],
) -> Result<(),String> { Err("complete Activity snapshot installation not implemented".into()) }

#[cfg(feature = "execute")]
pub async fn confirm(_pool:&sqlx::SqlitePool, _proof:&crate::venue::signal_evidence::SignalGroupProof) -> Result<usize,String> {
    Err("group member installation not implemented".into())
}
