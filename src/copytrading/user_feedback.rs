//! Durable authenticated feedback with direct confirmed-member accounting.
//! REST repairs gaps and proves whole-order completion independently.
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
    sqlx::query("INSERT INTO user_feedback_rechecks(attempt_id,next_check_ms) VALUES(?,?) ON CONFLICT(attempt_id) DO UPDATE SET generation=generation+1,next_check_ms=MIN(next_check_ms,excluded.next_check_ms)")
        .bind(attempt).bind(chrono::Utc::now().timestamp_millis()).execute(conn).await.map_err(db_err)?;
    Ok(())
}

/// The venue derives a maker fill's reported price from the fill amounts, so a
/// fill at a 0.64 limit can arrive as 0.6400000496551656 (EXEC-11), and a
/// 0.273914-share member at a 0.54 limit as 0.5400016063435969 (EXEC-12). The
/// amount is rounded to one USDC micro-unit, so the price residue grows as the
/// member shrinks: a member whose price differs from the signed limit by less
/// than one micro-unit of notional (`|price - limit| * quantity`) is the signed
/// limit. Any larger difference is kept and validated as reported.
const TRADE_NOTIONAL_RESIDUE: Decimal = Decimal::from_parts(1, 0, 0, false, 6);

fn snap_price_residue(event: &UserEvent, limit: Decimal) -> UserEvent {
    let mut event = event.clone();
    if let EventKind::Trade { quantity, .. } = &event.event {
        if *quantity > Decimal::ZERO
            && (event.price - limit).abs() * *quantity < TRADE_NOTIONAL_RESIDUE
        {
            event.price = limit;
        }
    }
    event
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
        let event = &snap_price_residue(event, limit);
        let valid = event.market.eq_ignore_ascii_case(market)
            && event.token == envelope.token_id
            && event.side == envelope.side
            && event.price > Decimal::ZERO
            && event.price < Decimal::ONE
            && match &event.event {
                EventKind::Order {
                    matched, original, ..
                } => {
                    // A FAK envelope keeps the strategy limit (e.g. 0.755); the
                    // venue reports the tick-aligned signed price (0.75). The
                    // exact order hash pins identity, so bound the price as
                    // trades are bounded. A FAK BUY original_size is rounded and
                    // is not a cap on received shares (as in delayed_fak).
                    let fak = envelope.order_type == "FAK";
                    let price_ok = if !fak {
                        event.price == limit
                    } else if event.side == "BUY" {
                        event.price <= limit
                    } else {
                        event.price >= limit
                    };
                    price_ok
                        && !matched.is_some_and(|n| n < Decimal::ZERO)
                        && !original.is_some_and(|n| n < Decimal::ZERO)
                        && (fak && event.side == "BUY"
                            || !matched.zip(*original).is_some_and(|(a, b)| a > b))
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
        let conflict = match &event.event {
            EventKind::Trade {
                trade_id, quantity, ..
            } => {
                let prior: Vec<String> = sqlx::query_scalar(
                    "SELECT payload_json FROM user_feedback_inbox WHERE attempt_id=? \
                     AND json_extract(payload_json,'$.event.trade_id')=?",
                )
                .bind(attempt)
                .bind(trade_id)
                .fetch_all(&mut *tx)
                .await
                .map_err(db_err)?;
                let mut conflict = false;
                for payload in prior {
                    let earlier: UserEvent = serde_json::from_str(&payload)
                        .map_err(|_| "invalid durable user feedback")?;
                    if let EventKind::Trade { quantity: old, .. } = earlier.event {
                        conflict |= earlier.price != event.price || old != *quantity;
                    }
                }
                conflict
            }
            EventKind::Order { .. } => false,
        };
        let payload = serde_json::to_string(event).map_err(|_| "event encoding failed")?;
        count += sqlx::query(
            "INSERT INTO user_feedback_inbox(account_id,attempt_id,event_key,payload_json,conflict) \
             VALUES(?,?,?,?,?) ON CONFLICT(attempt_id,event_key) DO NOTHING",
        )
        .bind(account).bind(attempt).bind(&payload).bind(&payload).bind(conflict)
        .execute(&mut *tx).await.map_err(db_err)?.rows_affected();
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
        project_execution(&mut tx, *attempt).await?;
        queue(&mut tx, *attempt).await?;
        sqlx::query("UPDATE user_feedback_inbox SET applied_at=strftime('%Y-%m-%dT%H:%M:%fZ','now'),conflict=? WHERE id=?")
            .bind(conflict).bind(id).execute(&mut *tx).await.map_err(db_err)?;
    }
    tx.commit().await.map_err(db_err)?;
    Ok(rows.len() as u64)
}

/// Execution evidence only: trade members retain quantities; this projection
/// never writes confirmed inventory or releases the existing reservation.
async fn project_execution(conn: &mut SqliteConnection, attempt: i64) -> Result<(), String> {
    let row: Option<(i64, String)> =
        sqlx::query_as("SELECT intent_id,status FROM order_attempts WHERE id=?")
            .bind(attempt)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    let Some((intent, status)) = row else {
        return Ok(());
    };
    if !matches!(status.as_str(), "accepted" | "submitting" | "uncertain") {
        return Ok(());
    }
    let (known, conflict): (bool, bool) = sqlx::query_as("SELECT EXISTS(SELECT 1 FROM user_trade_members WHERE attempt_id=? AND (matched=1 OR mined=1 OR confirmed=1)),EXISTS(SELECT 1 FROM user_trade_members WHERE attempt_id=? AND (failed=1 OR conflict=1))")
        .bind(attempt).bind(attempt).fetch_one(&mut *conn).await.map_err(db_err)?;
    if conflict {
        sqlx::query("UPDATE order_execution_state SET execution_state='unknown',source='user_ws',updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE attempt_id=? AND settlement_state!='confirmed'")
            .bind(attempt).execute(conn).await.map_err(db_err)?;
    } else if known {
        // Preserve per-member quantities rather than turn a provisional total
        // into an irreversible confirmed-fill lower bound.
        super::feedback::record_with_conn(
            conn,
            intent,
            attempt,
            "user_ws",
            super::feedback::Feedback::state(super::feedback::ExecutionState::Matched),
        )
        .await?;
    }
    Ok(())
}

/// Cooldown `acknowledge` adds after every check, so a served row's
/// `next_check_ms - RECHECK_COOLDOWN_MS` is the time it was last checked.
pub(crate) const RECHECK_COOLDOWN_MS: i64 = 2000;

const SWEEP_WINDOW: &str = "SELECT a.id,a.status IN ('submitting','accepted','uncertain'),\
     CAST((julianday('now')-julianday(a.updated_at))*86400000 AS INTEGER),\
     r.generation>r.checked_generation,r.next_check_ms \
     FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id \
     LEFT JOIN user_feedback_rechecks r ON r.attempt_id=a.id \
     WHERE i.account_id=? AND a.submission_started_at IS NOT NULL \
     AND (a.status IN ('submitting','accepted','uncertain') \
     OR a.updated_at >= strftime('%Y-%m-%dT%H:%M:%fZ','now','-1 day'))";

type SweepRow = (i64, bool, i64, Option<bool>, Option<i64>);

/// Recheck interval for a terminal attempt by time since it was last updated
/// (EXEC-21): every sweep for 5 minutes, then every 5 minutes until 1 hour,
/// every 15 minutes until 6 hours and hourly until the 24-hour window ends.
fn terminal_recheck_interval_ms(age_ms: i64) -> i64 {
    const MINUTE: i64 = 60_000;
    match age_ms {
        a if a < 5 * MINUTE => 0,
        a if a < 60 * MINUTE => 5 * MINUTE,
        a if a < 6 * 60 * MINUTE => 15 * MINUTE,
        _ => 60 * MINUTE,
    }
}

async fn sweep_queue(conn: &mut SqliteConnection, attempt: i64, now: i64) -> Result<(), String> {
    // A sweep must not promote already-served rows ahead of older work.
    // Pending generations retain their queue position, including retries.
    sqlx::query("INSERT INTO user_feedback_rechecks(attempt_id,next_check_ms) VALUES(?,?) ON CONFLICT(attempt_id) DO UPDATE SET generation=generation+1,next_check_ms=CASE WHEN generation>checked_generation THEN next_check_ms ELSE excluded.next_check_ms END")
        .bind(attempt).bind(now).execute(conn).await.map_err(db_err)?;
    Ok(())
}

/// Missing messages have no replay cursor in this protocol. Every reconnect,
/// parse failure, and process startup schedules all persisted submitted orders
/// and every terminal attempt updated in the last 24 hours.
pub async fn schedule_repair(pool: &SqlitePool, account: i64) -> Result<(), String> {
    schedule(pool, account, false).await
}

/// The 60-second sweep covers an unobserved connection gap. Open attempts are
/// queued every sweep; a terminal attempt only when its decaying interval has
/// elapsed since its last check (EXEC-21).
pub async fn schedule_periodic_repair(pool: &SqlitePool, account: i64) -> Result<(), String> {
    schedule(pool, account, true).await
}

async fn schedule(pool: &SqlitePool, account: i64, periodic: bool) -> Result<(), String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let rows: Vec<SweepRow> = sqlx::query_as(SWEEP_WINDOW)
        .bind(account)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
    let now = chrono::Utc::now().timestamp_millis();
    for (attempt, open, age_ms, pending, next_check_ms) in rows {
        if periodic && !open {
            let due = match (pending, next_check_ms) {
                (None, _) | (_, None) => true,
                (Some(true), _) => false,
                (Some(false), Some(next)) => {
                    now - (next - RECHECK_COOLDOWN_MS) >= terminal_recheck_interval_ms(age_ms)
                }
            };
            if !due {
                continue;
            }
        }
        sweep_queue(&mut tx, attempt, now).await?;
    }
    tx.commit().await.map_err(db_err)
}

pub struct DurableSink {
    pub pool: SqlitePool,
    pub account: i64,
    pub notify: Arc<tokio::sync::Notify>,
}
impl EventSink for DurableSink {
    async fn cancellation(&self, order_id: &str, raw: &str) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO user_order_cancellations(attempt_id,raw_json)
             SELECT a.id, ? FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id
             WHERE i.account_id=? AND json_extract(a.envelope_json,'$.expected_taker_order_id')=?
             ON CONFLICT(attempt_id,raw_json) DO NOTHING",
        )
        .bind(raw)
        .bind(self.account)
        .bind(order_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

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
        .bind(complete).bind(generation).bind(chrono::Utc::now().timestamp_millis()+RECHECK_COOLDOWN_MS).bind(attempt).execute(pool).await.map_err(db_err)?;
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
    // Reserve the retry cooldown before touching the venue so one failing
    // entry cannot remain the oldest due entry after an error.
    acknowledge(pool, attempt, generation, false).await?;
    super::timing::instrument(pool, intent, async {
        let envelope: PreparedOrderEnvelope =
            serde_json::from_str(&raw).map_err(|_| "invalid repair envelope")?;
        if matches!(status.as_str(), "finalized" | "rejected" | "error") {
            // Existing recovery owns uncertain submissions. Compare late feedback
            // against terminal accounting so a contradiction remains actionable.
            // Do not hold IntentOwner across the network lookup: a superseded
            // terminal FAK recheck must not block polling or repricing of a
            // newer live attempt on the same intent.
            crate::venue::telemetry::checkpoint("user_feedback_query_start");
            let lookup = async {
                if envelope.order_type == "GTD" {
                    venue
                        .order_for_receipt(&crate::venue::types::OrderId(
                            envelope.expected_taker_order_id.clone(),
                        ))
                        .await
                        .map(|state| (Some(state.size_matched), Some(state)))
                } else {
                    venue.query_prepared_envelope(&envelope).await.map(|receipt| {
                        (receipt.map(|receipt| receipt.filled_qty()), None)
                    })
                }
            };
            let remote = tokio::time::timeout(Duration::from_secs(5), lookup).await;
            crate::venue::telemetry::checkpoint("user_feedback_query_return");
            let check_terminal_conflict = || async {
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
                let mut remote_conflict = false;
                let mut exact_gtd = None;
                if let Ok(Ok((matched, order))) = &remote {
                    remote_conflict = matched.is_some_and(|qty| qty > accounted);
                    if let Some(state) = order {
                        use crate::venue::types::GtdSettlement;
                        remote_conflict |= state.order_id.0 != envelope.expected_taker_order_id
                            || state.gtd_settlement == GtdSettlement::Failed;
                        if state.gtd_settlement.is_confirmed() {
                            exact_gtd = Some(&state.gtd_settlement);
                        }
                    }
                }
                let check = if let Some(settlement) = exact_gtd {
                    verify_gtd_members(&mut tx, attempt, accounted, settlement).await
                } else {
                    verify_settled_quantity(&mut tx, attempt, accounted, true).await
                };
                tx.rollback().await.map_err(db_err)?;
                Ok::<bool, String>(remote_conflict || !matches!(check, Ok(true)))
            };
            if check_terminal_conflict().await? {
                // Acquire locks in total order (IntentOwner -> Token -> Market)
                // only when a contradiction actually needs to be persisted.
                let Some(mut owner) = registry.try_claim_intent(intent) else {
                    acknowledge(pool, attempt, generation, false).await?;
                    return Ok(true);
                };
                let token_guard = registry.token_guard(account, &token);
                let _token = token_guard.lock().await;
                let market_guard = registry.market_guard(account, leader, &condition);
                let _market = market_guard.lock().await;
                if check_terminal_conflict().await? {
                    // A late contradiction on a superseded attempt must not
                    // strand the intent's newer live attempt (for example a
                    // GTD continuation after a zero-fill FAK): record the
                    // case against the old attempt and keep the intent
                    // in_progress so its live order stays pollable/repairable.
                    // Re-read both under the token/market guards held above.
                    let (latest, current_intent_status): (i64, String) = sqlx::query_as(
                        "SELECT a.id, i.status FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id \
                         WHERE a.intent_id=? ORDER BY a.attempt_number DESC LIMIT 1",
                    )
                    .bind(intent)
                    .fetch_one(pool)
                    .await
                    .map_err(db_err)?;
                    const DETAIL: &str =
                        "user feedback or REST repair conflicts with terminal accounting";
                    if latest != attempt && current_intent_status == "in_progress" {
                        super::reconcile::open_superseded_attempt_case(
                            pool,
                            intent,
                            attempt,
                            "unknown_submission",
                            DETAIL,
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                    } else {
                        super::reconcile::open_reconciliation_case(
                            pool,
                            intent,
                            Some(attempt),
                            "unknown_submission",
                            DETAIL,
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                    }
                    owner.committed();
                }
            }
            acknowledge(pool, attempt, generation, true).await?;
            return Ok(true);
        }
        let Some(mut owner) = registry.try_claim_intent(intent) else {
            acknowledge(pool, attempt, generation, false).await?;
            return Ok(true);
        };
        if status != "accepted" || intent_status != "in_progress" {
            // Existing recovery owns uncertain/submitting attempts; nothing to
            // repair here once the attempt is not active.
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
        account_confirmed_owned(pool, intent, registry).await?;
        if confirmed::account_fak_terminal_owned(pool, intent, registry).await? {
            acknowledge(pool, attempt, generation, true).await?;
            owner.committed();
            return Ok(true);
        }
        enum Observation {
            Fak(Option<crate::venue::OrderReceipt>),
            Gtd(super::orchestrate::GtdStatusFetch),
        }
        // Direct-maker replacement requires the runner's balance, envelope and
        // admission marker. Its existing poll owns cancel/confirm/replace as
        // one protocol; this read-only worker must never terminalize it early.
        let runner_owned: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM post_only_repricing WHERE intent_id=? AND phase!='stopped')")
            .bind(intent).fetch_one(pool).await.map_err(db_err)?;
        if envelope.order_type == "GTD" && runner_owned {
            acknowledge(pool, attempt, generation, true).await?;
            owner.committed();
            return Ok(true);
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
        let observation = tokio::select! {
            biased;
            _ = registry.feedback_changed() => return Ok(true),
            result = tokio::time::timeout(Duration::from_secs(5), read) => result,
        };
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
        acknowledge(pool, attempt, generation, complete).await?;
        let outcome = result.map_err(|e| e.to_string())?;
        if !matches!(outcome, super::orchestrate::OrchestrateOutcome::NotClaimed) {
            owner.committed();
        }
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
        let mut confirmed_error: Option<String> = None;
        let mut repairs = tokio::task::JoinSet::new();
        loop {
            while let Some(result) = repairs.try_join_next() {
                match result {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        eprintln!("user_feedback: repair deferred: {error}");
                    }
                    Err(error) => {
                        eprintln!("user_feedback: repair task failed: {error}");
                    }
                }
            }
            let run = async {
                if last_sweep.elapsed() >= Duration::from_secs(60) {
                    schedule_periodic_repair(&pool, account).await?;
                    last_sweep = tokio::time::Instant::now();
                }
                if apply_pending(&pool, account).await? > 0 {
                    registry.interrupt_feedback_queries();
                    registry.notify_committed();
                }
                // Confirmed accounting failures never skip the repairs below.
                match apply_confirmed(&pool, account, &registry).await {
                    Ok(_) => confirmed_error = None,
                    Err(error) => {
                        if confirmed_error.as_deref() != Some(error.as_str()) {
                            eprintln!("user_feedback: confirmed accounting deferred: {error}");
                        }
                        confirmed_error = Some(error);
                    }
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
            if let Err(error) = run.await {
                eprintln!("user_feedback: durable repair deferred: {error}");
            }
            tokio::select! {_=notify.notified()=>{},_=tokio::time::sleep(Duration::from_millis(250))=>{}}
        }
    });
    ServiceGuard(vec![collector, worker])
}

mod confirmed;
pub(crate) use confirmed::{
    account_confirmed_owned, apply_confirmed, fak_cancellation_zero_from, fak_history_terminal,
    fak_ws_terminal, gtd_ws_terminal,
};

#[cfg(test)]
mod tests;

/// A rejection may not discard a durably observed match.
pub(crate) async fn has_execution_evidence(
    conn: &mut SqliteConnection,
    attempt: i64,
) -> Result<bool, String> {
    let snapshot: Option<(Option<String>, String, String)> = sqlx::query_as(
        "SELECT matched_qty,confirmed_qty,execution_state FROM order_execution_state WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if let Some((matched, confirmed, state)) = snapshot {
        if state == "matched" {
            return Ok(true);
        }
        for quantity in matched.iter().chain(std::iter::once(&confirmed)) {
            if quantity
                .parse::<Decimal>()
                .map_err(|_| "invalid execution quantity")?
                > Decimal::ZERO
            {
                return Ok(true);
            }
        }
    }
    let payloads: Vec<String> =
        sqlx::query_scalar("SELECT payload_json FROM user_feedback_inbox WHERE attempt_id=?")
            .bind(attempt)
            .fetch_all(conn)
            .await
            .map_err(db_err)?;
    for payload in payloads {
        let event: UserEvent =
            serde_json::from_str(&payload).map_err(|_| "invalid durable user feedback")?;
        if match event.event {
            EventKind::Order { matched, .. } => matched.is_some_and(|q| q > Decimal::ZERO),
            EventKind::Trade { .. } => true,
        } {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Check all committed inbox facts and the HTTP quantity floor in the
/// accounting transaction, including evidence that has yet to be projected.
pub(crate) async fn verify_settled_quantity(
    conn: &mut SqliteConnection,
    attempt: i64,
    filled: Decimal,
    terminal: bool,
) -> Result<bool, String> {
    verify_settlement(conn, attempt, filled, terminal, None).await
}

/// A terminal GTD receipt must cover all known WS trade members.
pub(crate) async fn verify_gtd_members(
    conn: &mut SqliteConnection,
    attempt: i64,
    filled: Decimal,
    settlement: &crate::venue::types::GtdSettlement,
) -> Result<bool, String> {
    use crate::venue::types::GtdSettlement;
    let members: &[_] = match settlement {
        GtdSettlement::Confirmed => &[],
        GtdSettlement::ConfirmedMembers(members) => members,
        _ => return Ok(false),
    };
    verify_settlement(conn, attempt, filled, true, Some(members)).await
}

async fn verify_settlement(
    conn: &mut SqliteConnection,
    attempt: i64,
    filled: Decimal,
    terminal: bool,
    confirmed_members: Option<&[(String, Decimal)]>,
) -> Result<bool, String> {
    use std::collections::BTreeMap;
    type SettlementRow = (Option<String>, bool, Option<String>, Option<String>);
    let rows: Vec<SettlementRow> = sqlx::query_as(
        "SELECT u.payload_json, COALESCE(json_extract(a.envelope_json,'$.order_type')='GTD',0), \
         x.matched_qty, x.confirmed_qty FROM order_attempts a \
         LEFT JOIN user_feedback_inbox u ON a.id=u.attempt_id \
         LEFT JOIN order_execution_state x ON x.attempt_id=a.id WHERE a.id=? ORDER BY u.id",
    )
    .bind(attempt)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    if let Some((_, _, matched, confirmed)) = rows.first() {
        for raw in confirmed.iter().chain(matched.iter().filter(|_| terminal)) {
            if raw
                .parse::<Decimal>()
                .map_err(|_| "invalid execution quantity")?
                > filled
            {
                return Ok(false);
            }
        }
    }
    let mut members: BTreeMap<String, (String, Decimal, bool, bool)> = BTreeMap::new();
    let mut order_matched = Decimal::ZERO;
    for (payload, gtd, _, _) in rows {
        let Some(payload) = payload else {
            continue;
        };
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
            if confirmed_members.is_some_and(|members| {
                !members
                    .iter()
                    .any(|(id, qty)| *id == trade_id && *qty == quantity)
            }) {
                return Ok(false);
            }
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
            if entry.0 != identity || (gtd && state == TradeState::Failed) {
                return Ok(false);
            }
            entry.2 |= state == TradeState::Confirmed;
            entry.3 |= state == TradeState::Failed;
            if entry.2 && entry.3 {
                return Ok(false);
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
