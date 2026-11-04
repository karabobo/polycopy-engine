//! BUY entry slots, independent of immutable signal claims and SELL exits.
//!
//! Callers own the write transaction. A slot is recyclable only after every
//! non-repeat BUY it protects has a terminal, provably unused ledger state.
//! No historical signal is made runnable by releasing its slot.

use rust_decimal::Decimal;
use sqlx::{FromRow, SqliteConnection};

#[derive(FromRow)]
struct Slot {
    account_id: i64,
    condition_id: String,
    token_id: String,
    intent_id: i64,
}

/// Release a terminal unused entry slot in the caller's transaction. Unknown
/// or inconsistent evidence retains the slot; database failures abort the caller.
#[cfg(any(feature = "execute", test))]
pub(crate) async fn release_if_unused(
    conn: &mut SqliteConnection,
    intent_id: i64,
) -> Result<bool, String> {
    let slot: Option<Slot> = sqlx::query_as(
        "SELECT account_id, condition_id, token_id, intent_id \
         FROM market_direction_order_locks WHERE intent_id=?",
    )
    .bind(intent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    match slot {
        Some(slot) => reclaim(conn, &slot, None).await,
        None => Ok(false),
    }
}

/// The planner has already persisted the new intent in this transaction. Its
/// new pending state must not prevent reclaiming a safe historical slot.
pub(crate) async fn claim_buy(
    conn: &mut SqliteConnection,
    account_id: i64,
    condition_id: &str,
    token_id: &str,
    intent_id: i64,
) -> Result<bool, String> {
    let earlier: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM market_entry_waits w JOIN copy_intents i ON i.id=w.intent_id JOIN leader_events e ON e.id=i.event_id WHERE i.account_id=? AND e.condition_id=? AND i.token_id=? AND i.id<? AND i.status='pending' AND i.decision_deadline_at>strftime('%Y-%m-%dT%H:%M:%fZ','now'))")
        .bind(account_id).bind(condition_id).bind(token_id).bind(intent_id).fetch_one(&mut *conn).await.map_err(db_err)?;
    if earlier {
        return Ok(false);
    }
    let slot: Option<Slot> = sqlx::query_as(
        "SELECT account_id, condition_id, token_id, intent_id \
         FROM market_direction_order_locks \
         WHERE account_id=? AND condition_id=? AND token_id=?",
    )
    .bind(account_id)
    .bind(condition_id)
    .bind(token_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if let Some(slot) = slot {
        reclaim(conn, &slot, Some(intent_id)).await?;
    } else {
        // A late receipt or operator correction can add a fill after a prior
        // zero-fill slot was released. Check durable history even without a lock.
        let key = Slot {
            account_id,
            condition_id: condition_id.into(),
            token_id: token_id.into(),
            intent_id,
        };
        if !history_unused(conn, &key, Some(intent_id)).await? {
            return Ok(false);
        }
    }
    Ok(sqlx::query(
        "INSERT OR IGNORE INTO market_direction_order_locks \
         (account_id, condition_id, token_id, intent_id) VALUES (?, ?, ?, ?)",
    )
    .bind(account_id)
    .bind(condition_id)
    .bind(token_id)
    .bind(intent_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?
    .rows_affected()
        == 1)
}

/// Distinguish confirmed entry from an unresolved predecessor. Decimal values
/// stay exact; a missing/corrupt quantity never becomes zero-fill evidence.
pub(crate) async fn has_confirmed_entry(
    conn: &mut SqliteConnection,
    account: i64,
    condition: &str,
    token: &str,
) -> Result<bool, String> {
    let rows:Vec<(String,Option<String>)>=sqlx::query_as("SELECT a.accounted_filled_qty,a.receipt_json FROM copy_intents i JOIN leader_events e ON e.id=i.event_id JOIN order_attempts a ON a.intent_id=i.id WHERE i.account_id=? AND e.condition_id=? AND i.token_id=? AND i.side='BUY' AND CASE WHEN json_valid(i.config_snapshot_json) THEN COALESCE(json_extract(i.config_snapshot_json,'$.allow_repeated_market_direction'),0) ELSE 0 END!=1")
        .bind(account).bind(condition).bind(token).fetch_all(conn).await.map_err(db_err)?;
    Ok(rows.into_iter().any(|(qty, receipt)| {
        qty.parse::<Decimal>().is_ok_and(|n| n > Decimal::ZERO)
            || receipt
                .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
                .and_then(|v| v.get("filled").and_then(|x| x.as_str()).map(str::to_owned))
                .and_then(|q| q.parse::<Decimal>().ok())
                .is_some_and(|n| n > Decimal::ZERO)
    }))
}

/// Pending waiters own no money or signed order. Original deadlines and FIFO
/// order survive restart. Only the first eligible waiter acquires the slot.
#[cfg(feature = "execute")]
pub(crate) async fn refresh_waiters(pool: &sqlx::SqlitePool, account: i64) -> Result<(), String> {
    // Empty fast path takes no writer lock. A bounded, rotating batch prevents
    // unresolved markets at the head from starving unrelated waiters.
    let ids:Vec<i64>=sqlx::query_scalar("SELECT i.id FROM market_entry_waits w JOIN copy_intents i ON i.id=w.intent_id WHERE i.account_id=? AND i.status='pending' ORDER BY w.checks,i.id LIMIT 32")
        .bind(account).fetch_all(pool).await.map_err(db_err)?;
    if ids.is_empty() {
        return Ok(());
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    for id in ids {
        let row:Option<(String,String,Option<String>)>=sqlx::query_as("SELECT e.condition_id,i.token_id,i.decision_deadline_at FROM market_entry_waits w JOIN copy_intents i ON i.id=w.intent_id JOIN leader_events e ON e.id=i.event_id WHERE i.id=? AND i.account_id=? AND i.status='pending'")
            .bind(id).bind(account).fetch_optional(&mut *tx).await.map_err(db_err)?;
        let Some((condition, token, deadline)) = row else {
            continue;
        };
        sqlx::query("UPDATE market_entry_waits SET checks=checks+1 WHERE intent_id=?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        let unsent:bool=sqlx::query_scalar("SELECT reserved_qty='0' AND NOT EXISTS(SELECT 1 FROM order_attempts WHERE intent_id=?) FROM copy_intents WHERE id=?")
            .bind(id).bind(id).fetch_one(&mut *tx).await.map_err(db_err)?;
        if !unsent {
            return Err("market waiter unexpectedly owns an execution obligation".into());
        }
        let expired = !deadline
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(&s).ok())
            .is_some_and(|d| d > chrono::Utc::now());
        let filled = has_confirmed_entry(&mut tx, account, &condition, &token).await?;
        if expired || filled {
            sqlx::query("UPDATE copy_intents SET status=?,rejection_reason=?,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=? AND status='pending'")
                .bind(if expired {"cancelled"} else {"rejected"})
                .bind(if expired {"market entry wait expired"} else {"market direction already has a confirmed fill for this account"})
                .bind(id).execute(&mut *tx).await.map_err(db_err)?;
        } else if !claim_buy(&mut tx, account, &condition, &token, id).await? {
            continue;
        } else {
            sqlx::query("UPDATE copy_intents SET rejection_reason=NULL WHERE id=?")
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }
        sqlx::query("DELETE FROM market_entry_waits WHERE intent_id=?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
    }
    tx.commit().await.map_err(db_err)
}

#[derive(FromRow)]
struct Entry {
    id: i64,
    side: String,
    event_side: String,
    token_id: String,
    event_token: String,
    status: String,
    reserved_qty: String,
    config_snapshot_json: String,
}

async fn reclaim(
    conn: &mut SqliteConnection,
    slot: &Slot,
    incoming_intent: Option<i64>,
) -> Result<bool, String> {
    if !history_unused(conn, slot, incoming_intent).await? {
        return Ok(false);
    }
    Ok(sqlx::query(
        "DELETE FROM market_direction_order_locks \
         WHERE account_id=? AND condition_id=? AND token_id=? AND intent_id=?",
    )
    .bind(slot.account_id)
    .bind(&slot.condition_id)
    .bind(&slot.token_id)
    .bind(slot.intent_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?
    .rows_affected()
        == 1)
}
async fn history_unused(
    conn: &mut SqliteConnection,
    slot: &Slot,
    incoming_intent: Option<i64>,
) -> Result<bool, String> {
    // Migration 0016 could attach a slot to an old SELL or to the earliest of
    // several historical BUYs. Inspect all original non-repeat BUYs, never just
    // the owner. Explicit repeat opt-outs remain governed by their snapshot.
    let entries: Vec<Entry> = sqlx::query_as(
        "SELECT ci.id, ci.side, e.side AS event_side, ci.token_id, e.token_id AS event_token, \
         ci.status, ci.reserved_qty, ci.config_snapshot_json \
         FROM copy_intents ci JOIN leader_events e ON e.id=ci.event_id \
         WHERE ci.account_id=? AND e.condition_id=? AND (ci.token_id=? OR e.token_id=?) \
         ORDER BY ci.id",
    )
    .bind(slot.account_id)
    .bind(&slot.condition_id)
    .bind(&slot.token_id)
    .bind(&slot.token_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    if incoming_intent != Some(slot.intent_id)
        && !entries.iter().any(|entry| entry.id == slot.intent_id)
    {
        return Ok(false);
    }
    let open_cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE account_id=? AND token_id=? AND resolved_at IS NULL",
    )
    .bind(slot.account_id)
    .bind(&slot.token_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if open_cases != 0 {
        return Ok(false);
    }
    for entry in entries {
        if Some(entry.id) == incoming_intent {
            continue;
        }
        let waiting: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM market_entry_waits WHERE intent_id=?)")
                .bind(entry.id)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
        if waiting && entry.status == "pending" && exact_zero(&entry.reserved_qty) {
            let unsent: bool = sqlx::query_scalar(
                "SELECT NOT EXISTS(SELECT 1 FROM order_attempts WHERE intent_id=?)",
            )
            .bind(entry.id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
            if unsent {
                continue;
            }
        }

        if entry.token_id != slot.token_id
            || entry.event_token != slot.token_id
            || entry.side != entry.event_side
        {
            return Ok(false);
        }
        if entry.side == "SELL" {
            continue;
        }
        if entry.side != "BUY" {
            return Ok(false);
        }
        let Ok(snapshot) = serde_json::from_str::<serde_json::Value>(&entry.config_snapshot_json)
        else {
            return Ok(false);
        };
        if !snapshot.is_object() {
            return Ok(false);
        }
        match snapshot.get("allow_repeated_market_direction") {
            Some(serde_json::Value::Bool(true)) => continue,
            None | Some(serde_json::Value::Bool(false)) => {}
            _ => return Ok(false),
        }
        if !matches!(
            entry.status.as_str(),
            "completed" | "rejected" | "cancelled"
        ) || !exact_zero(&entry.reserved_qty)
            || !entry_unused(conn, entry.id, &entry.status).await?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(FromRow)]
struct Attempt {
    #[cfg_attr(not(feature = "execute"), allow(dead_code))]
    id: i64,
    status: String,
    filled_qty: Option<String>,
    accounted_filled_qty: String,
    receipt_json: Option<String>,
}

async fn entry_unused(
    conn: &mut SqliteConnection,
    intent_id: i64,
    intent_status: &str,
) -> Result<bool, String> {
    let attempts: Vec<Attempt> = sqlx::query_as(
        "SELECT id, status, filled_qty, accounted_filled_qty, receipt_json \
         FROM order_attempts WHERE intent_id=?",
    )
    .bind(intent_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    if attempts.is_empty() && intent_status == "completed" {
        return Ok(false);
    }
    for attempt in attempts {
        #[cfg(feature = "execute")]
        if !super::user_feedback::verify_settled_quantity(conn, attempt.id, Decimal::ZERO, true)
            .await?
        {
            return Ok(false);
        }

        if !matches!(attempt.status.as_str(), "rejected" | "finalized")
            || !exact_zero(&attempt.accounted_filled_qty)
            || attempt
                .filled_qty
                .as_deref()
                .is_some_and(|qty| !exact_zero(qty))
        {
            return Ok(false);
        }
        // Finalization persists an exact receipt even on older paths that did
        // not populate filled_qty. Rejection itself is the authoritative
        // no-submission/no-fill transition; NULL is normal on that path.
        let receipt_zero = if let Some(json) = &attempt.receipt_json {
            let Ok(receipt) = serde_json::from_str::<serde_json::Value>(json) else {
                return Ok(false);
            };
            if !receipt
                .get("filled")
                .and_then(|v| v.as_str())
                .is_some_and(exact_zero)
            {
                return Ok(false);
            }
            true
        } else {
            false
        };
        if attempt.status == "finalized" && attempt.filled_qty.is_none() && !receipt_zero {
            return Ok(false);
        }
    }
    // Only evidence attributable to this intent is relevant. position_lots
    // aggregates multiple intents (including explicit repeat opt-outs), so it
    // cannot identify an entry slot's fill. Accounted attempts and durable
    // receipt/spend history preserve fills even after a lot is sold to zero.
    let amounts: Vec<(String, bool)> = sqlx::query_as(
        "WITH candidate AS (SELECT ? AS id), attempts AS (\
           SELECT a.id FROM order_attempts a JOIN candidate c ON a.intent_id=c.id\
         ) \
         SELECT p.amount_usdc, p.state='reserved' FROM persistent_budget_reservations p \
           JOIN attempts a ON a.id=p.order_attempt_id \
         UNION ALL SELECT h.amount, h.phase NOT IN ('released','retired') \
           FROM shared_funding_holds h JOIN candidate c ON c.id=h.intent_id \
         UNION ALL SELECT h.amount, h.retired=0 FROM post_only_cancel_holds h \
           JOIN candidate c ON c.id=h.intent_id \
         UNION ALL SELECT r.filled_qty, 1 FROM shared_funding_receipts r JOIN candidate c ON c.id=r.intent_id \
         UNION ALL SELECT r.debit, 1 FROM shared_funding_receipts r JOIN candidate c ON c.id=r.intent_id \
         UNION ALL SELECT r.pending_credit, 1 FROM shared_funding_receipts r JOIN candidate c ON c.id=r.intent_id \
         UNION ALL SELECT s.amount_usdc, 1 FROM unproven_collateral_spends s JOIN candidate c ON c.id=s.intent_id \
         UNION ALL SELECT s.retired_usdc, 1 FROM unproven_collateral_spends s JOIN candidate c ON c.id=s.intent_id \
         UNION ALL SELECT s.principal_usdc, 1 FROM venue_cash_pending_spends s JOIN candidate c ON c.id=s.intent_id \
         UNION ALL SELECT s.fee_usdc, 1 FROM venue_cash_pending_spends s JOIN candidate c ON c.id=s.intent_id \
         UNION ALL SELECT s.confirmed_usdc, 1 FROM venue_cash_pending_spends s JOIN candidate c ON c.id=s.intent_id \
         UNION ALL SELECT s.covered_usdc, 1 FROM venue_cash_pending_spends s JOIN candidate c ON c.id=s.intent_id \
         UNION ALL SELECT w.principal, 1 FROM venue_cash_receipt_watermarks w JOIN attempts a ON a.id=w.attempt_id \
         UNION ALL SELECT w.fee, 1 FROM venue_cash_receipt_watermarks w JOIN attempts a ON a.id=w.attempt_id",
    )
    .bind(intent_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for (amount, must_be_zero) in amounts {
        let Ok(amount) = Decimal::from_str_exact(&amount) else {
            return Ok(false);
        };
        if amount < Decimal::ZERO || (must_be_zero && !amount.is_zero()) {
            return Ok(false);
        }
    }
    let blockers: i64 = sqlx::query_scalar(
        "SELECT \
           (SELECT COUNT(*) FROM post_only_repricing WHERE intent_id=? AND phase IN ('cancel_pending','ready')) + \
           (SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id=? AND resolved_at IS NULL)",
    )
    .bind(intent_id)
    .bind(intent_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if blockers != 0 {
        return Ok(false);
    }
    cash_members_unused(conn, intent_id).await
}

#[derive(FromRow)]
struct CashMember {
    retained: String,
    covered_qty: String,
    covered_principal: String,
    observed_qty: String,
    observed_principal: String,
    dirty: bool,
}

async fn cash_members_unused(conn: &mut SqliteConnection, intent_id: i64) -> Result<bool, String> {
    // Cash cutover retires the legacy holds, but their obligations and receipt
    // watermarks move to members and the designated owner; they do not vanish.
    let members: Vec<CashMember> = sqlx::query_as(
        "WITH attempts AS (SELECT id FROM order_attempts WHERE intent_id=?), related AS (
           SELECT * FROM funding_cash_members WHERE attempt_id IN (SELECT id FROM attempts)
             OR owner_attempt_id IN (SELECT id FROM attempts))
         SELECT m.retained,m.covered_qty,m.covered_principal,m.observed_qty,m.observed_principal,
           (m.dirty OR NOT EXISTS(SELECT 1 FROM funding_cash_members owner
             WHERE owner.attempt_id=m.owner_attempt_id AND owner.owner_attempt_id=owner.attempt_id
               AND owner.account_id=m.account_id)) AS dirty
         FROM funding_cash_members m WHERE m.attempt_id IN (SELECT attempt_id FROM related)
           OR m.attempt_id IN (SELECT owner_attempt_id FROM related)",
    )
    .bind(intent_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(members.iter().all(|m| {
        !m.dirty
            && [
                &m.retained,
                &m.covered_qty,
                &m.covered_principal,
                &m.observed_qty,
                &m.observed_principal,
            ]
            .into_iter()
            .all(|s| exact_zero(s))
    }))
}

fn exact_zero(value: &str) -> bool {
    Decimal::from_str_exact(value).is_ok_and(|amount| amount.is_zero())
}

fn db_err(error: sqlx::Error) -> String {
    error.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::{sqlite::SqlitePoolOptions, SqlitePool};

    async fn fixture() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        sqlx::query("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'test','0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','eoa')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO leader_config(id,label,enabled) VALUES(1,'one',1),(2,'two',1)")
            .execute(&pool)
            .await
            .unwrap();
        add_entry(&pool, 1, "BUY", "rejected", "{}").await;
        sqlx::query("INSERT INTO market_direction_order_locks(account_id,condition_id,token_id,intent_id) VALUES(1,'condition-test','123',1)")
            .execute(&pool).await.unwrap();
        pool
    }

    async fn add_entry(pool: &SqlitePool, id: i64, side: &str, status: &str, snapshot: &str) {
        sqlx::query("INSERT INTO leader_events(id,canonical_event_key,leader_id,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) VALUES(?,?,1,'condition-test','123',0,?,'5','0.5','2026-01-01','2026-01-01')")
            .bind(id).bind(format!("test-{id}")).bind(side).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status) VALUES(?,?,1,1,'123',?,?,'test',1,1,0,?)")
            .bind(id).bind(id).bind(side).bind(snapshot).bind(status).execute(pool).await.unwrap();
    }

    async fn add_attempt(pool: &SqlitePool, id: i64, intent: i64, status: &str) {
        sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,status,requested_qty) VALUES(?,?,?,'{}',?,'5')")
            .bind(id).bind(intent).bind(id).bind(status).execute(pool).await.unwrap();
    }

    #[tokio::test]
    async fn market_slot_cutover_obligations_survive_legacy_hold_retirement() {
        let pool = fixture().await;
        add_attempt(&pool, 1, 1, "finalized").await;
        sqlx::query("UPDATE order_attempts SET filled_qty='0' WHERE id=1")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json,cash_cutover) VALUES(1,'maintenance','test','{}',1)").execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO shared_funding_holds(intent_id,account_id,epoch,amount,phase) VALUES(1,1,1,'0','retired')").execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO funding_cash_members(attempt_id,owner_attempt_id,account_id,epoch,included,retained,covered_qty,covered_principal,observed_qty,observed_principal) VALUES(1,1,1,1,1,'0','0','0','0','0')").execute(&pool).await.unwrap();
        for column in [
            "retained",
            "covered_qty",
            "covered_principal",
            "observed_qty",
            "observed_principal",
            "dirty",
        ] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query(&format!(
                "UPDATE funding_cash_members SET {column}='1' WHERE attempt_id=1"
            ))
            .execute(&mut *tx)
            .await
            .unwrap();
            assert!(!release_if_unused(&mut tx, 1).await.unwrap(), "{column}");
            tx.rollback().await.unwrap();
        }
        let mut tx = pool.begin().await.unwrap();
        assert!(release_if_unused(&mut tx, 1).await.unwrap());
    }

    #[tokio::test]
    async fn market_slot_cutover_owner_obligation_and_missing_owner_are_retained() {
        let pool = fixture().await;
        add_attempt(&pool, 1, 1, "rejected").await;
        add_entry(
            &pool,
            2,
            "BUY",
            "rejected",
            r#"{"allow_repeated_market_direction":true}"#,
        )
        .await;
        add_attempt(&pool, 2, 2, "rejected").await;
        sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json,cash_cutover) VALUES(1,'maintenance','test','{}',1)").execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO funding_cash_members(attempt_id,owner_attempt_id,account_id,epoch,included,retained,covered_qty,covered_principal,observed_qty,observed_principal) VALUES(1,2,1,1,0,'0','0','0','0','0')").execute(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            !release_if_unused(&mut tx, 1).await.unwrap(),
            "missing owner"
        );
        tx.rollback().await.unwrap();
        sqlx::query("INSERT INTO funding_cash_members(attempt_id,owner_attempt_id,account_id,epoch,included,retained,covered_qty,covered_principal,observed_qty,observed_principal) VALUES(2,2,1,1,0,'2','0','0','0','0')").execute(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            !release_if_unused(&mut tx, 1).await.unwrap(),
            "owner retained cash"
        );
        sqlx::query("UPDATE funding_cash_members SET retained='0' WHERE attempt_id=2")
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(release_if_unused(&mut tx, 1).await.unwrap());
    }

    #[tokio::test]
    async fn market_slot_new_claim_checks_late_fill_after_prior_release() {
        let pool = fixture().await;
        add_attempt(&pool, 1, 1, "finalized").await;
        sqlx::query("UPDATE order_attempts SET filled_qty='0' WHERE id=1")
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(release_if_unused(&mut tx, 1).await.unwrap());
        tx.commit().await.unwrap();
        // A later operator correction records a positive fill after the old
        // no-fill slot was released. The absence of a lock is not no history.
        sqlx::query("UPDATE order_attempts SET filled_qty='1',accounted_filled_qty='1' WHERE id=1")
            .execute(&pool)
            .await
            .unwrap();
        add_entry(&pool, 2, "BUY", "pending", "{}").await;
        let mut tx = pool.begin().await.unwrap();
        assert!(!claim_buy(&mut tx, 1, "condition-test", "123", 2)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn market_slot_release_is_idempotent_and_transactional() {
        let pool = fixture().await;
        let mut tx = pool.begin().await.unwrap();
        assert!(release_if_unused(&mut tx, 1).await.unwrap());
        assert!(!release_if_unused(&mut tx, 1).await.unwrap());
        tx.rollback().await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(release_if_unused(&mut tx, 1).await.unwrap());
        tx.commit().await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1, "release preserves the consumed signal's intent");
    }

    #[tokio::test]
    async fn market_slot_requires_safe_terminal_intent_and_all_attempts() {
        let pool = fixture().await;
        for status in [
            "pending",
            "in_progress",
            "partially_filled",
            "needs_reconcile",
            "dead_letter",
            "completed",
        ] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query("UPDATE copy_intents SET status=? WHERE id=1")
                .bind(status)
                .execute(&mut *tx)
                .await
                .unwrap();
            assert!(!release_if_unused(&mut tx, 1).await.unwrap(), "{status}");
            tx.rollback().await.unwrap();
        }
        add_attempt(&pool, 1, 1, "rejected").await;
        add_attempt(&pool, 2, 1, "finalized").await;
        sqlx::query("UPDATE order_attempts SET filled_qty='0' WHERE id=2")
            .execute(&pool)
            .await
            .unwrap();
        for status in ["prepared", "submitting", "uncertain", "accepted", "error"] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query("UPDATE order_attempts SET status=? WHERE id=1")
                .bind(status)
                .execute(&mut *tx)
                .await
                .unwrap();
            assert!(
                !release_if_unused(&mut tx, 1).await.unwrap(),
                "older {status} attempt must block"
            );
            tx.rollback().await.unwrap();
        }
        let mut tx = pool.begin().await.unwrap();
        assert!(release_if_unused(&mut tx, 1).await.unwrap());
    }

    #[tokio::test]
    async fn market_slot_fill_and_unknown_decimal_evidence_never_release() {
        let pool = fixture().await;
        add_attempt(&pool, 1, 1, "finalized").await;
        for (filled, accounted, receipt, expected) in [
            (None, "0", None, false),
            (Some("0"), "0", None, true),
            (None, "0", Some(r#"{"filled":"0"}"#), true),
            (Some("0"), "0", Some(r#"{"filled":"1"}"#), false),
            (Some("1"), "0", None, false),
            (Some("0"), "1", None, false),
            (Some("0"), "invalid", None, false),
            (Some("invalid"), "0", None, false),
            (Some("0.00000000000000000000000000001"), "0", None, false),
            (Some("0"), "0.00000000000000000000000000001", None, false),
            (Some("-1"), "0", None, false),
            (Some("0"), "0", Some("not-json"), false),
            (Some("0"), "0", Some(r#"{"filled":0}"#), false),
        ] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query("UPDATE order_attempts SET filled_qty=?,accounted_filled_qty=?,receipt_json=? WHERE id=1")
                .bind(filled).bind(accounted).bind(receipt).execute(&mut *tx).await.unwrap();
            assert_eq!(
                release_if_unused(&mut tx, 1).await.unwrap(),
                expected,
                "{filled:?} / {accounted} / {receipt:?}"
            );
            tx.rollback().await.unwrap();
        }
        for reserved in ["1", "corrupt", "0.00000000000000000000000000001"] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query("UPDATE copy_intents SET reserved_qty=? WHERE id=1")
                .bind(reserved)
                .execute(&mut *tx)
                .await
                .unwrap();
            assert!(!release_if_unused(&mut tx, 1).await.unwrap());
            tx.rollback().await.unwrap();
        }
    }

    #[tokio::test]
    async fn market_slot_attributable_cash_and_open_cases_retain_slot() {
        let pool = fixture().await;
        add_attempt(&pool, 1, 1, "rejected").await;
        sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json) VALUES(1,'maintenance','test','{}')")
            .execute(&pool).await.unwrap();
        for statement in [
            "INSERT INTO reconciliation_cases(account_id,token_id,intent_id,case_type) VALUES(1,'123',1,'unknown_submission')",
            "INSERT INTO reconciliation_cases(account_id,token_id,case_type) VALUES(1,'123','balance_drift')",
            "INSERT INTO persistent_budget_reservations(order_attempt_id,account_id,amount_usdc,reserved_at) VALUES(1,1,'1','2026-01-01')",
            "INSERT INTO persistent_budget_reservations(order_attempt_id,account_id,amount_usdc,reserved_at,state) VALUES(1,1,'corrupt','2026-01-01','released_pre_boundary')",
            "INSERT INTO shared_funding_holds(intent_id,account_id,epoch,amount,phase) VALUES(1,1,0,'1','submitting')",
            "INSERT INTO shared_funding_receipts(attempt_id,intent_id,account_id,epoch,filled_qty,debit,pending_credit,retired) VALUES(1,1,1,0,'1','0','0',1)",
            "INSERT INTO post_only_cancel_holds(attempt_id,intent_id,account_id,amount) VALUES(1,1,1,'1')",
            "INSERT INTO unproven_collateral_spends(account_id,intent_id,order_attempt_id,amount_usdc,retired_usdc,funds_epoch) VALUES(1,1,1,'1','1',0)",
            "INSERT INTO venue_cash_pending_spends(account_id,attempt_id,intent_id,order_identity,principal_usdc,covered_usdc) VALUES(1,1,1,'order-test','1','1')",
            "INSERT INTO venue_cash_receipt_watermarks(attempt_id,principal,fee) VALUES(1,'1','0')",
            "INSERT INTO post_only_repricing(intent_id,original_qty,original_limit,original_budget,original_expiry,last_action_ms,phase) VALUES(1,'5','0.5','2.5','2026-01-01',0,'ready')",
        ] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query(statement).execute(&mut *tx).await.unwrap();
            assert!(!release_if_unused(&mut tx, 1).await.unwrap(), "{statement}");
            tx.rollback().await.unwrap();
        }
        for statement in [
            "INSERT INTO persistent_budget_reservations(order_attempt_id,account_id,amount_usdc,reserved_at) VALUES(1,1,'0','2026-01-01')",
            "INSERT INTO persistent_budget_reservations(order_attempt_id,account_id,amount_usdc,reserved_at,state) VALUES(1,1,'1','2026-01-01','released_operator_no_fill')",
            "INSERT INTO shared_funding_holds(intent_id,account_id,epoch,amount,phase) VALUES(1,1,0,'1','released')",
            "INSERT INTO post_only_cancel_holds(attempt_id,intent_id,account_id,amount,retired) VALUES(1,1,1,'1',1)",
        ] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query(statement).execute(&mut *tx).await.unwrap();
            assert!(release_if_unused(&mut tx, 1).await.unwrap(), "{statement}");
            tx.rollback().await.unwrap();
        }
    }

    #[tokio::test]
    async fn market_slot_legacy_sell_cannot_hide_a_historical_buy_fill() {
        let pool = fixture().await;
        sqlx::query("UPDATE copy_intents SET side='SELL' WHERE id=1")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE leader_events SET side='SELL' WHERE id=1")
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            release_if_unused(&mut tx, 1).await.unwrap(),
            "SELL alone owns no BUY entry"
        );
        tx.rollback().await.unwrap();
        add_entry(&pool, 2, "BUY", "completed", "{}").await;
        add_attempt(&pool, 2, 2, "finalized").await;
        sqlx::query("UPDATE order_attempts SET filled_qty='1',accounted_filled_qty='1' WHERE id=2")
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            !release_if_unused(&mut tx, 1).await.unwrap(),
            "BUY fill survives sold-flat positions and legacy SELL ownership"
        );
        tx.rollback().await.unwrap();
        sqlx::query("UPDATE copy_intents SET config_snapshot_json='{\"allow_repeated_market_direction\":true}' WHERE id=2")
            .execute(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO position_lots(account_id,leader_id,token_id,qty) VALUES(1,1,'123','1')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            release_if_unused(&mut tx, 1).await.unwrap(),
            "explicit repeat entry must not acquire another Leader's slot retroactively"
        );
    }

    #[tokio::test]
    async fn market_slot_unknown_snapshot_preserves_historical_entry() {
        let pool = fixture().await;
        for snapshot in [
            "corrupt",
            "null",
            "[]",
            r#"{"allow_repeated_market_direction":"false"}"#,
        ] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query("UPDATE copy_intents SET config_snapshot_json=? WHERE id=1")
                .bind(snapshot)
                .execute(&mut *tx)
                .await
                .unwrap();
            assert!(!release_if_unused(&mut tx, 1).await.unwrap(), "{snapshot}");
            tx.rollback().await.unwrap();
        }
    }

    #[tokio::test]
    async fn market_slot_new_claim_rolls_back_with_its_intent_and_remains_exclusive() {
        let pool = fixture().await;
        add_entry(&pool, 2, "BUY", "pending", "{}").await;
        let mut tx = pool.begin().await.unwrap();
        assert!(claim_buy(&mut tx, 1, "condition-test", "123", 2)
            .await
            .unwrap());
        tx.rollback().await.unwrap();
        let owner: i64 = sqlx::query_scalar("SELECT intent_id FROM market_direction_order_locks")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(owner, 1);
        let mut tx = pool.begin().await.unwrap();
        assert!(claim_buy(&mut tx, 1, "condition-test", "123", 2)
            .await
            .unwrap());
        tx.commit().await.unwrap();
        add_entry(&pool, 3, "BUY", "pending", "{}").await;
        let mut tx = pool.begin().await.unwrap();
        assert!(!claim_buy(&mut tx, 1, "condition-test", "123", 3)
            .await
            .unwrap());
    }
}
