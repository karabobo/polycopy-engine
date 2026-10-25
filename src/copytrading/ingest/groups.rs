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
         AND COALESCE(NULLIF(ltrim(trim(token_id),'0'),''),'0')=? AND side=? ORDER BY id LIMIT 1")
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
            "SELECT id FROM leader_events WHERE canonical_event_key=? OR (leader_id=? AND instr(lower(canonical_event_key),?)=1 AND COALESCE(NULLIF(ltrim(trim(token_id),'0'),''),'0')=? AND side=?) ORDER BY id")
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

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, str::FromStr};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct SnapshotRow {
    size: String,
    cash: String,
    price: String,
    condition: String,
    outcome: i64,
}
fn decimal(s: &str) -> Result<Decimal, String> {
    Decimal::from_str(s).map_err(|_| "invalid Activity decimal".into())
}
fn canonical(s: &str) -> Result<String, String> {
    Ok(decimal(s)?.normalize().to_string())
}

/// Only the completed bounded REST fetch calls this. Each snapshot stands on
/// its own: repeated/incomplete views cannot accumulate into a larger count.
pub(super) async fn save_completed_snapshot(
    pool: &sqlx::SqlitePool,
    leader_id: i64,
    rows: &[(NormalizedTrade, String)],
) -> Result<(), String> {
    let mut groups: BTreeMap<String, Vec<SnapshotRow>> = BTreeMap::new();
    for (t, cash) in rows {
        groups
            .entry(group_key(leader_id, t))
            .or_default()
            .push(SnapshotRow {
                size: canonical(&t.size)?,
                cash: canonical(cash)?,
                price: canonical(&t.price)?,
                condition: t.condition_id.to_ascii_lowercase(),
                outcome: t.outcome_index,
            });
    }
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    for (key, mut rows) in groups {
        rows.sort();
        let json = serde_json::to_string(&rows).map_err(|e| e.to_string())?;
        sqlx::query("INSERT OR IGNORE INTO signal_group_snapshots(group_id,rows_json) SELECT id,? FROM signal_groups WHERE group_key=? AND state='open'")
            .bind(json).bind(key).execute(&mut *tx).await.map_err(|e|e.to_string())?;
    }
    tx.commit().await.map_err(|e| e.to_string())
}

#[cfg(feature = "execute")]
fn matches_snapshot(
    rows: &[SnapshotRow],
    proof: &crate::venue::signal_evidence::SignalGroupProof,
) -> Result<bool, String> {
    let mut observed = BTreeMap::new();
    for row in rows {
        *observed
            .entry((canonical(&row.size)?, canonical(&row.cash)?))
            .or_insert(0usize) += 1;
    }
    let mut proven = BTreeMap::new();
    for m in proof.members() {
        let principal = decimal(&m.principal)?;
        let fee = decimal(&m.fee)?;
        let cash = if proof.side() == "BUY" {
            principal.checked_add(fee)
        } else {
            principal.checked_sub(fee)
        }
        .ok_or("cash overflow")?;
        if cash < Decimal::ZERO
            || fee < Decimal::ZERO
            || principal <= Decimal::ZERO
            || decimal(&m.shares)? <= Decimal::ZERO
        {
            return Err("invalid member amounts".into());
        }
        *proven
            .entry((canonical(&m.shares)?, cash.normalize().to_string()))
            .or_insert(0usize) += 1;
    }
    Ok(observed == proven)
}

/// Atomically install the verified unordered member set and only its remaining
/// Activity execution credits. There is deliberately no direct order submission
/// or financial ledger write here; the normal planner/lanes own all policy.
#[cfg(feature = "execute")]
pub async fn confirm(
    pool: &sqlx::SqlitePool,
    proof: &crate::venue::signal_evidence::SignalGroupProof,
) -> Result<usize, String> {
    if proof.members().is_empty() {
        return Err("empty member proof".into());
    }
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| e.to_string())?;
    let group:Option<(i64,String,Option<String>)>=sqlx::query_as("SELECT id,state,proof_block_hash FROM signal_groups WHERE wallet=? AND tx_hash=? AND COALESCE(NULLIF(ltrim(trim(token_id),'0'),''),'0')=? AND side=?")
        .bind(proof.wallet()).bind(proof.tx_hash()).bind(proof.token()).bind(proof.side()).fetch_optional(&mut *tx).await.map_err(|e|e.to_string())?;
    let (group, state, block) = group.ok_or("no existing Activity group")?;
    let mut members = proof.members().to_vec();
    members.sort();
    if members
        .windows(2)
        .any(|w| w[0].exchange == w[1].exchange && w[0].log_index == w[1].log_index)
    {
        return Err("duplicate member identity".into());
    }
    if state == "confirmed" {
        let stored:Vec<(String,i64,String,String,String,String)>=sqlx::query_as("SELECT exchange,log_index,order_hash,shares,principal,fee FROM signal_group_members WHERE group_id=? ORDER BY exchange,log_index")
            .bind(group).fetch_all(&mut *tx).await.map_err(|e|e.to_string())?;
        let expected: Vec<_> = members
            .iter()
            .map(|m| {
                (
                    m.exchange.clone(),
                    m.log_index,
                    m.order_hash.clone(),
                    m.shares.clone(),
                    m.principal.clone(),
                    m.fee.clone(),
                )
            })
            .collect();
        if block.as_deref() != Some(proof.block_hash()) || stored != expected {
            return Err("confirmed member set conflicts with receipt".into());
        }
        return Ok(0);
    }
    #[derive(sqlx::FromRow)]
    struct Credit {
        id: i64,
        canonical_event_key: String,
        leader_id: i64,
        condition_id: String,
        token_id: String,
        outcome_index: i64,
        side: String,
        size: String,
        price: String,
        tx_hash: String,
        occurred_at: String,
        observed_at: String,
    }
    let credits:Vec<Credit>=sqlx::query_as("SELECT e.id,e.canonical_event_key,e.leader_id,e.condition_id,e.token_id,e.outcome_index,e.side,e.size,e.price,e.tx_hash,e.occurred_at,e.observed_at FROM signal_group_slots s JOIN leader_events e ON e.id=s.event_id WHERE s.group_id=? ORDER BY s.slot")
        .bind(group).fetch_all(&mut *tx).await.map_err(|e|e.to_string())?;
    let first = credits.first().ok_or("Activity group has no credit")?;
    let snapshots: Vec<String> = sqlx::query_scalar(
        "SELECT rows_json FROM signal_group_snapshots WHERE group_id=? ORDER BY id DESC",
    )
    .bind(group)
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    let mut matched = None;
    for json in snapshots {
        let rows: Vec<SnapshotRow> = serde_json::from_str(&json).map_err(|e| e.to_string())?;
        if rows.iter().all(|r| {
            r.condition == first.condition_id.to_ascii_lowercase()
                && r.outcome == first.outcome_index
                && matches!(r.outcome, 0 | 1)
        }) && matches_snapshot(&rows, proof)?
        {
            matched = Some(rows);
            break;
        }
    }
    let rows = matched.ok_or("no complete Activity snapshot matches receipt members")?;
    // A prior aggregated credit cannot be guessed onto an individual member.
    // All legacy credits must be covered; never reset or discard old claims.
    let mut remaining: BTreeMap<String, usize> = BTreeMap::new();
    for m in &members {
        *remaining.entry(canonical(&m.shares)?).or_default() += 1;
    }
    for c in &credits {
        let n = remaining
            .get_mut(&canonical(&c.size)?)
            .ok_or("existing credit has no individual member")?;
        if *n == 0 {
            return Err("existing credits exceed proven multiplicity".into());
        }
        *n -= 1;
    }
    // All prices are constraints, never identity. Extra rights use the stricter
    // of the original and complete-snapshot prices; no leader-price cap rises.
    let mut price = decimal(&first.price)?;
    for credit in &credits {
        let p = decimal(&credit.price)?;
        price = if proof.side() == "BUY" {
            price.min(p)
        } else {
            price.max(p)
        };
    }
    for r in &rows {
        let p = decimal(&r.price)?;
        if p <= Decimal::ZERO || p >= Decimal::ONE {
            return Err("invalid Activity price".into());
        }
        price = if proof.side() == "BUY" {
            price.min(p)
        } else {
            price.max(p)
        };
    }
    let price_text = if price == decimal(&first.price)? {
        first.price.clone()
    } else {
        price.normalize().to_string()
    };
    let mut observed_at = first.observed_at.as_str();
    let mut occurred_at = first.occurred_at.as_str();
    let time = |value: &str| {
        chrono::DateTime::parse_from_rfc3339(value).map_err(|_| "invalid legacy Activity time")
    };
    for c in &credits {
        if time(&c.observed_at)? < time(observed_at)? {
            observed_at = &c.observed_at;
        }
        if time(&c.occurred_at)? < time(occurred_at)? {
            occurred_at = &c.occurred_at;
        }
    }
    let mut slot = credits.len() as i64;
    let mut added = 0;
    for (size, n) in remaining {
        for _ in 0..n {
            let key = format!("{}:group-slot:{slot}", first.canonical_event_key);
            let event=sqlx::query("INSERT INTO leader_events(canonical_event_key,leader_id,condition_id,token_id,outcome_index,side,size,price,tx_hash,occurred_at,observed_at,onchain_confirmed) VALUES(?,?,?,?,?,?,?,?,?,?,?,1)")
                .bind(key).bind(first.leader_id).bind(&first.condition_id).bind(&first.token_id).bind(first.outcome_index).bind(&first.side).bind(&size).bind(&price_text).bind(&first.tx_hash).bind(occurred_at).bind(observed_at)
                .execute(&mut *tx).await.map_err(|e|e.to_string())?.last_insert_rowid();
            sqlx::query("INSERT INTO signal_group_slots(group_id,slot,event_id) VALUES(?,?,?)")
                .bind(group)
                .bind(slot)
                .bind(event)
                .execute(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
            sqlx::query("INSERT INTO leader_event_execution_queue(account_id,event_id) SELECT id,? FROM accounts").bind(event).execute(&mut *tx).await.map_err(|e|e.to_string())?;
            slot += 1;
            added += 1;
        }
    }
    for m in members {
        sqlx::query("INSERT INTO signal_group_members(group_id,exchange,tx_hash,log_index,order_hash,shares,principal,fee) VALUES(?,?,?,?,?,?,?,?)")
            .bind(group).bind(m.exchange).bind(proof.tx_hash()).bind(m.log_index).bind(m.order_hash).bind(m.shares).bind(m.principal).bind(m.fee).execute(&mut *tx).await.map_err(|e|e.to_string())?;
    }
    for c in &credits {
        sqlx::query("INSERT OR IGNORE INTO leader_event_execution_queue(account_id,event_id) \
            SELECT a.id,? FROM accounts a WHERE NOT EXISTS(SELECT 1 FROM copy_intents ci WHERE ci.account_id=a.id AND ci.event_id=?)")
            .bind(c.id).bind(c.id).execute(&mut *tx).await.map_err(|e|e.to_string())?;
        sqlx::query("UPDATE leader_events SET onchain_confirmed=1 WHERE id=?")
            .bind(c.id)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
    }
    sqlx::query(
        "UPDATE signal_groups SET state='confirmed',proof_block_hash=?,last_error=NULL WHERE id=?",
    )
    .bind(proof.block_hash())
    .bind(group)
    .execute(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    tx.commit().await.map_err(|e| e.to_string())?;
    Ok(added)
}
