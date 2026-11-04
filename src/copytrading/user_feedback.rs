//! Durable authenticated feedback; WS facts trigger strict REST settlement.
//! Inbox processing never changes balances, lots, market slots or attempt status.
use super::registry::ExecutionRegistry;
use crate::venue::{
    execution_contract::{CopyExecution, PreparedOrderEnvelope},
    user_stream::{EventKind, EventSink, TradeState, UserEvent},
};
use rust_decimal::Decimal;
use sqlx::{SqliteConnection, SqlitePool};
use std::{sync::Arc, time::Duration};

fn db_err(e: sqlx::Error) -> String {
    e.to_string()
}

async fn queue(conn: &mut SqliteConnection, attempt: i64) -> Result<(), String> {
    sqlx::query("INSERT INTO user_feedback_rechecks(attempt_id) VALUES(?) ON CONFLICT(attempt_id) DO UPDATE SET generation=generation+1,next_check_ms=0")
        .bind(attempt).execute(conn).await.map_err(db_err)?;
    Ok(())
}

/// Commit normalized facts before acknowledging receipt. Unknown/manual orders
/// are ignored; exact order identity cannot be redirected to another account.
pub async fn enqueue(pool: &SqlitePool, account: i64, events: &[UserEvent]) -> Result<u64, String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let mut count = 0;
    for event in events {
        let rows: Vec<(i64,String,String)> = sqlx::query_as("SELECT a.id,a.envelope_json,e.condition_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id JOIN leader_events e ON e.id=i.event_id WHERE i.account_id=? AND json_extract(a.envelope_json,'$.expected_taker_order_id')=?")
            .bind(account).bind(&event.order_id).fetch_all(&mut *tx).await.map_err(db_err)?;
        if rows.is_empty() {
            continue;
        }
        if rows.len() != 1 {
            return Err("ambiguous persisted order identity".into());
        }
        let (attempt, raw, market) = &rows[0];
        let envelope: PreparedOrderEnvelope =
            serde_json::from_str(raw).map_err(|_| "invalid persisted envelope")?;
        let limit = envelope
            .price
            .parse::<Decimal>()
            .map_err(|_| "invalid persisted price")?;
        let valid = event.market.eq_ignore_ascii_case(market)
            && event.token == envelope.token_id
            && event.side == envelope.side
            && event.price > Decimal::ZERO
            && event.price < Decimal::ONE
            && match &event.event {
                EventKind::Order {
                    matched, original, ..
                } => {
                    event.price == limit
                        && !matched.is_some_and(|n| n < Decimal::ZERO)
                        && !original.is_some_and(|n| n < Decimal::ZERO)
                        && !matched.zip(*original).is_some_and(|(a, b)| a > b)
                }
                EventKind::Trade {
                    trade_id, quantity, ..
                } => {
                    !trade_id.is_empty()
                        && *quantity > Decimal::ZERO
                        && if event.side == "BUY" {
                            event.price <= limit
                        } else {
                            event.price >= limit
                        }
                }
            };
        if !valid {
            return Err("user feedback conflicts with signed order identity".into());
        }
        let payload = serde_json::to_string(event).map_err(|_| "event encoding failed")?;
        count+=sqlx::query("INSERT INTO user_feedback_inbox(account_id,attempt_id,event_key,payload_json) VALUES(?,?,?,?) ON CONFLICT(attempt_id,event_key) DO NOTHING")
            .bind(account).bind(attempt).bind(&payload).bind(&payload).execute(&mut *tx).await.map_err(db_err)?.rows_affected();
    }
    tx.commit().await.map_err(db_err)?;
    Ok(count)
}

/// Apply one bounded batch. Each trade member keeps independent lifecycle facts;
/// a late MATCHED cannot resurrect FAILED, nor erase CONFIRMED.
pub async fn apply_pending(pool: &SqlitePool, account: i64) -> Result<u64, String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let rows:Vec<(i64,i64,String)>=sqlx::query_as("SELECT id,attempt_id,payload_json FROM user_feedback_inbox WHERE account_id=? AND applied_at IS NULL ORDER BY id LIMIT 64")
        .bind(account).fetch_all(&mut *tx).await.map_err(db_err)?;
    for (id, attempt, payload) in &rows {
        let event: UserEvent =
            serde_json::from_str(payload).map_err(|_| "invalid durable feedback")?;
        let mut conflict = false;
        if let EventKind::Trade {
            trade_id,
            state,
            quantity,
        } = event.event
        {
            let identity = serde_json::to_string(&(
                event.order_id,
                event.market,
                event.token,
                event.side,
                event.price.normalize(),
                quantity.normalize(),
            ))
            .map_err(|_| "trade identity encoding failed")?;
            let old:Option<(String,bool,bool)>=sqlx::query_as("SELECT identity_json,confirmed,failed FROM user_trade_members WHERE attempt_id=? AND trade_id=?")
                .bind(attempt).bind(&trade_id).fetch_optional(&mut *tx).await.map_err(db_err)?;
            conflict = old.as_ref().is_some_and(|(original, confirmed, failed)| {
                original != &identity
                    || (*confirmed && state == TradeState::Failed)
                    || (*failed && state == TradeState::Confirmed)
            });
            let flags = [
                matches!(
                    state,
                    TradeState::Matched | TradeState::MatchedNotBroadcasted
                ),
                state == TradeState::Mined,
                state == TradeState::Retrying,
                state == TradeState::Confirmed,
                state == TradeState::Failed,
            ];
            sqlx::query("INSERT INTO user_trade_members(attempt_id,trade_id,identity_json,matched,mined,retrying,confirmed,failed,conflict) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(attempt_id,trade_id) DO UPDATE SET matched=MAX(matched,excluded.matched),mined=MAX(mined,excluded.mined),retrying=MAX(retrying,excluded.retrying),confirmed=MAX(confirmed,excluded.confirmed),failed=MAX(failed,excluded.failed),conflict=MAX(conflict,excluded.conflict)")
                .bind(attempt).bind(trade_id).bind(identity).bind(flags[0]).bind(flags[1]).bind(flags[2]).bind(flags[3]).bind(flags[4]).bind(conflict).execute(&mut *tx).await.map_err(db_err)?;
        }
        queue(&mut tx, *attempt).await?;
        sqlx::query("UPDATE user_feedback_inbox SET applied_at=strftime('%Y-%m-%dT%H:%M:%fZ','now'),conflict=? WHERE id=?")
            .bind(conflict).bind(id).execute(&mut *tx).await.map_err(db_err)?;
    }
    tx.commit().await.map_err(db_err)?;
    Ok(rows.len() as u64)
}

/// Missing messages have no replay cursor in this protocol. Every reconnect,
/// parse failure, and process startup schedules all persisted submitted orders.
/// The periodic sweep also covers an unobserved connection gap.
pub async fn schedule_repair(pool: &SqlitePool, account: i64) -> Result<(), String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let attempts:Vec<i64>=sqlx::query_scalar("SELECT a.id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE i.account_id=? AND a.submission_started_at IS NOT NULL AND (a.status IN ('submitting','accepted','uncertain') OR a.updated_at >= strftime('%Y-%m-%dT%H:%M:%fZ','now','-1 day'))")
        .bind(account).fetch_all(&mut *tx).await.map_err(db_err)?;
    for a in attempts {
        queue(&mut tx, a).await?;
    }
    tx.commit().await.map_err(db_err)
}

pub struct DurableSink {
    pub pool: SqlitePool,
    pub account: i64,
    pub notify: Arc<tokio::sync::Notify>,
}
impl EventSink for DurableSink {
    async fn connected(&self, connected: bool) -> Result<(), String> {
        sqlx::query("INSERT INTO user_stream_health(account_id,connected,gaps,updated_at) VALUES(?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now')) ON CONFLICT(account_id) DO UPDATE SET connected=excluded.connected,gaps=gaps+excluded.gaps,updated_at=excluded.updated_at")
            .bind(self.account).bind(connected).bind(!connected).execute(&self.pool).await.map_err(db_err)?;
        schedule_repair(&self.pool, self.account).await?;
        self.notify.notify_one();
        Ok(())
    }
    async fn events(&self, events: Vec<UserEvent>) -> Result<(), String> {
        let result = enqueue(&self.pool, self.account, &events).await;
        sqlx::query("UPDATE user_stream_health SET received_events=received_events+?,rejected_events=rejected_events+?,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE account_id=?")
            .bind(result.as_ref().copied().unwrap_or(0) as i64).bind(i64::from(result.is_err())).bind(self.account).execute(&self.pool).await.map_err(db_err)?;
        result?;
        self.notify.notify_one();
        Ok(())
    }
}

/// Generation acknowledgement cannot erase an event arriving during a fetch.
async fn acknowledge(
    pool: &SqlitePool,
    attempt: i64,
    generation: i64,
    complete: bool,
) -> Result<(), String> {
    sqlx::query("UPDATE user_feedback_rechecks SET checked_generation=CASE WHEN ? THEN MAX(checked_generation,?) ELSE checked_generation END,next_check_ms=? WHERE attempt_id=?")
        .bind(complete).bind(generation).bind(chrono::Utc::now().timestamp_millis()+2000).bind(attempt).execute(pool).await.map_err(db_err)?;
    Ok(())
}

/// Bounded, read-only fetch before taking token/market guards. Uses the same
/// registry as the runner, including ownership while HTTP submission is active.
type RepairRow = (i64, i64, i64, i64, String, String, String, String, String);

pub async fn repair_one<E: CopyExecution + Send + Sync>(
    pool: &SqlitePool,
    account: i64,
    registry: &Arc<ExecutionRegistry>,
    venue: &E,
) -> Result<bool, String> {
    let Some(_query) = registry.try_claim_query() else {
        return Ok(false);
    };
    let row:Option<RepairRow>=sqlx::query_as("SELECT a.id,r.generation,i.id,i.leader_id,i.token_id,e.condition_id,a.status,a.envelope_json,i.status FROM user_feedback_rechecks r JOIN order_attempts a ON a.id=r.attempt_id JOIN copy_intents i ON i.id=a.intent_id JOIN leader_events e ON e.id=i.event_id WHERE i.account_id=? AND r.generation>r.checked_generation AND r.next_check_ms<=? ORDER BY r.next_check_ms,a.id LIMIT 1")
        .bind(account).bind(chrono::Utc::now().timestamp_millis()).fetch_optional(pool).await.map_err(db_err)?;
    let Some((attempt, generation, intent, leader, token, condition, status, raw, intent_status)) =
        row
    else {
        return Ok(false);
    };
    super::timing::instrument(pool, intent, async {
        let Some(mut owner) = registry.try_claim_intent(intent) else {
            acknowledge(pool, attempt, generation, false).await?;
            return Ok(true);
        };
        let envelope: PreparedOrderEnvelope =
            serde_json::from_str(&raw).map_err(|_| "invalid repair envelope")?;
        if status != "accepted" || intent_status != "in_progress" {
            // Existing recovery owns uncertain submissions. Compare late feedback
            // against terminal accounting so a contradiction remains actionable.
            if matches!(status.as_str(), "finalized" | "rejected" | "error") {
                // Also compare REST when the socket missed every message. None
                // and query errors are not zero-fill evidence; periodic repair
                // revisits these terminal attempts within the lookback window.
                crate::venue::telemetry::checkpoint("user_feedback_query_start");
                let remote = tokio::time::timeout(
                    Duration::from_secs(5),
                    venue.query_prepared_envelope(&envelope),
                )
                .await;
                crate::venue::telemetry::checkpoint("user_feedback_query_return");
                let token_guard = registry.token_guard(account, &token);
                let _token = token_guard.lock().await;
                let market_guard = registry.market_guard(account, leader, &condition);
                let _market = market_guard.lock().await;
                let mut tx = pool.begin().await.map_err(db_err)?;
                let accounted: String = sqlx::query_scalar(
                    "SELECT accounted_filled_qty FROM order_attempts WHERE id=?",
                )
                .bind(attempt)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
                let accounted: Decimal = accounted
                    .parse()
                    .map_err(|_| "invalid accounted quantity")?;
                let remote_conflict =
                    matches!(remote, Ok(Ok(Some(ref receipt))) if receipt.filled_qty() > accounted);
                let check = verify_settled_quantity(&mut tx, attempt, accounted, true).await;
                tx.rollback().await.map_err(db_err)?;
                if remote_conflict || !matches!(check, Ok(true)) {
                    super::reconcile::open_reconciliation_case(
                        pool,
                        intent,
                        Some(attempt),
                        "unknown_submission",
                        "user feedback or REST repair conflicts with terminal accounting",
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                    owner.committed();
                }
            }
            acknowledge(pool, attempt, generation, true).await?;
            return Ok(true);
        }
        let latest: i64 = sqlx::query_scalar(
            "SELECT id FROM order_attempts WHERE intent_id=? ORDER BY attempt_number DESC LIMIT 1",
        )
        .bind(intent)
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
        if latest != attempt {
            acknowledge(pool, attempt, generation, true).await?;
            return Ok(true);
        }
        enum Observation {
            Fak(Option<crate::venue::OrderReceipt>),
            Gtd(super::orchestrate::GtdStatusFetch),
        }
        let read = async {
            if envelope.order_type == "FAK" {
                venue
                    .query_delayed_fak(&envelope)
                    .await
                    .map(Observation::Fak)
            } else {
                super::orchestrate::fetch_accepted_gtd_status(pool, venue, intent)
                    .await
                    .map_err(|e| e.to_string())?
                    .map(Observation::Gtd)
                    .ok_or_else(|| "attempt no longer accepted".into())
            }
        };
        crate::venue::telemetry::checkpoint("user_feedback_query_start");
        let observation = tokio::time::timeout(Duration::from_secs(5), read).await;
        crate::venue::telemetry::checkpoint("user_feedback_query_return");
        let observation = match observation {
            Ok(Ok(o)) => o,
            _ => {
                acknowledge(pool, attempt, generation, false).await?;
                return Ok(true);
            }
        };
        let token_guard = registry.token_guard(account, &token);
        let _token = token_guard.lock().await;
        let market_guard = registry.market_guard(account, leader, &condition);
        let _market = market_guard.lock().await;
        let result = match observation {
            Observation::Fak(None) => {
                acknowledge(pool, attempt, generation, false).await?;
                return Ok(true);
            }
            Observation::Fak(Some(receipt)) => {
                super::orchestrate::delayed_fak::apply(
                    pool,
                    super::orchestrate::delayed_fak::FakFetch {
                        intent_id: intent,
                        attempt_id: attempt,
                        observation: Ok(Some(receipt)),
                    },
                    chrono::Utc::now(),
                )
                .await
            }
            Observation::Gtd(fetched) => {
                super::orchestrate::apply_gtd_status(pool, fetched, chrono::Utc::now()).await
            }
        };
        let complete = matches!(
            result,
            Ok(super::orchestrate::OrchestrateOutcome::Filled { .. }
                | super::orchestrate::OrchestrateOutcome::Expired
                | super::orchestrate::OrchestrateOutcome::Rejected
                | super::orchestrate::OrchestrateOutcome::NotClaimed)
        );
        let outcome = result.map_err(|e| e.to_string())?;
        if !matches!(outcome, super::orchestrate::OrchestrateOutcome::NotClaimed) {
            owner.committed();
        }
        acknowledge(pool, attempt, generation, complete).await?;
        Ok(true)
    })
    .await
}

pub struct ServiceGuard(Vec<tokio::task::JoinHandle<()>>);
impl Drop for ServiceGuard {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

pub fn start(
    pool: SqlitePool,
    account: i64,
    registry: Arc<ExecutionRegistry>,
    adapter: crate::venue::intl_clob_exec::IntlClobCopyAdapter,
    max_queries: usize,
) -> ServiceGuard {
    let notify = Arc::new(tokio::sync::Notify::new());
    let sink = DurableSink {
        pool: pool.clone(),
        account,
        notify: notify.clone(),
    };
    let credentials = adapter.client().credentials().clone();
    let collector = tokio::spawn(async move {
        loop {
            // A failed durable write retries before opening another socket.
            if sink.connected(false).await.is_err() {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
            let reason = crate::venue::user_stream::session(
                crate::venue::user_stream::ENDPOINT,
                &credentials,
                &sink,
            )
            .await
            .err()
            .unwrap_or("stream ended");
            eprintln!("user_feedback: reconnect reason={reason}");
            let _ = sink.connected(false).await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
    let worker = tokio::spawn(async move {
        let mut last_sweep = tokio::time::Instant::now() - Duration::from_secs(60);
        let mut repairs = tokio::task::JoinSet::new();
        loop {
            while let Some(result) = repairs.try_join_next() {
                if !matches!(result, Ok(Ok(_))) {
                    eprintln!("user_feedback: repair deferred");
                }
            }
            let run = async {
                if last_sweep.elapsed() >= Duration::from_secs(60) {
                    schedule_repair(&pool, account).await?;
                    last_sweep = tokio::time::Instant::now();
                }
                if apply_pending(&pool, account).await? > 0 {
                    registry.notify_committed();
                }
                while repairs.len() < max_queries.max(1) {
                    let pool = pool.clone();
                    let registry = registry.clone();
                    let adapter = adapter.clone();
                    repairs.spawn(
                        async move { repair_one(&pool, account, &registry, &adapter).await },
                    );
                }
                Ok::<(), String>(())
            };
            if run.await.is_err() {
                eprintln!("user_feedback: durable repair deferred");
            }
            tokio::select! {_=notify.notified()=>{},_=tokio::time::sleep(Duration::from_millis(250))=>{}}
        }
    });
    ServiceGuard(vec![collector, worker])
}

#[cfg(test)]
mod tests;

/// Check *all* committed inbox facts, including not-yet-projected messages, in
/// the accounting transaction. REST lag cannot erase a known trade obligation.
pub(crate) async fn verify_settled_quantity(
    conn: &mut SqliteConnection,
    attempt: i64,
    filled: Decimal,
    terminal: bool,
) -> Result<bool, String> {
    use std::collections::BTreeMap;
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT payload_json FROM user_feedback_inbox WHERE attempt_id=? ORDER BY id",
    )
    .bind(attempt)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    let mut members: BTreeMap<String, (String, Decimal, bool, bool)> = BTreeMap::new();
    let mut order_matched = Decimal::ZERO;
    for payload in rows {
        let event: UserEvent =
            serde_json::from_str(&payload).map_err(|_| "invalid durable user feedback")?;
        if let EventKind::Order {
            matched: Some(quantity),
            ..
        } = &event.event
        {
            order_matched = order_matched.max(*quantity);
        }
        if let EventKind::Trade {
            trade_id,
            state,
            quantity,
        } = event.event
        {
            let identity = serde_json::to_string(&(
                event.order_id,
                event.market,
                event.token,
                event.side,
                event.price.normalize(),
                quantity.normalize(),
            ))
            .map_err(|_| "trade identity encoding failed")?;
            let entry =
                members
                    .entry(trade_id)
                    .or_insert((identity.clone(), quantity, false, false));
            if entry.0 != identity {
                return Err("conflicting user trade identity; reconcile required".into());
            }
            entry.2 |= state == TradeState::Confirmed;
            entry.3 |= state == TradeState::Failed;
            if entry.2 && entry.3 {
                return Err("conflicting user trade terminal states; reconcile required".into());
            }
        }
    }
    let mut required = Decimal::ZERO;
    for (_, quantity, confirmed, failed) in members.values() {
        if *confirmed || (terminal && !failed) {
            required = required
                .checked_add(*quantity)
                .ok_or("user fill total overflow")?;
        }
    }
    if terminal {
        required = required.max(order_matched);
    }
    Ok(filled >= required)
}
