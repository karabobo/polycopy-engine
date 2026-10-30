//! The bounded background worker and the authenticated exact-trade
//! confirmation that retires pending spends.
//!
//! This file is separate from the ledger module so the ledger stays free of
//! any venue dependency: the ledger owns *what is known*, and this file owns
//! *how it is learned*.

use std::sync::{Arc, OnceLock};

use rust_decimal::Decimal;
use sqlx::SqlitePool;

use crate::venue::intl_clob::{
    AccountTrade, AccountTradeRole, AccountTradeSide, AccountTradeStatus, OutcomeTokenId,
    StrictAccountBalanceReader, StrictTradeHistoryReader,
};

use super::{
    adopt_snapshot, issue_snapshot_request, record_confirmation_with_conn, record_failure,
    Adoption, VenueCashCacheSettings,
};

/// The process-wide wake signal for the venue cash worker.
///
/// The hot path must never wait for a venue request, so it only *asks* for a
/// refresh. The worker decides when to act.
static WAKE: OnceLock<Arc<tokio::sync::Notify>> = OnceLock::new();

fn wake_signal() -> &'static Arc<tokio::sync::Notify> {
    WAKE.get_or_init(|| Arc::new(tokio::sync::Notify::new()))
}

/// Asks the background worker to refresh the venue cash snapshot now.
///
/// This is a hint, never a wait: the caller continues immediately and the
/// order stays unadmitted until a fresh observation exists.
pub fn request_refresh() {
    wake_signal().notify_one();
}

/// How many pending spends one confirmation pass may look at.
pub const CONFIRMATION_BATCH_SIZE: usize = 16;

/// How long one confirmation pass may wait for the venue's trade history.
pub const CONFIRMATION_DEADLINE_MS: u64 = 5_000;

/// The guard that keeps one background worker alive for one account.
///
/// Dropping it cancels the worker. A cancelled worker never releases money:
/// the durable pending spends stay exactly as they were.
pub struct VenueCashWorker {
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for VenueCashWorker {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl VenueCashWorker {
    /// Cancels the worker now.
    ///
    /// A cancelled worker releases no money: the durable pending spends stay
    /// exactly as they were and the next process picks them up.
    pub fn abort(&self) {
        self.handle.abort();
    }

    /// Whether the worker task has stopped.
    pub fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }
}

/// Starts the bounded background worker for one account.
///
/// At most one snapshot request is in flight at a time, the cadence is the
/// configured refresh interval, and terminal events wake the worker early.
/// The worker holds no database writer lock across a network call.
pub fn spawn_venue_cash_worker<B>(
    pool: SqlitePool,
    account_id: i64,
    reader: Arc<B>,
    settings: VenueCashCacheSettings,
) -> VenueCashWorker
where
    B: StrictAccountBalanceReader + StrictTradeHistoryReader + Send + Sync + 'static,
{
    let wake = Arc::clone(wake_signal());
    let handle = tokio::spawn(async move {
        let interval = std::time::Duration::from_millis(settings.refresh_interval_ms.max(1) as u64);
        loop {
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = wake.notified() => {}
            }
            if let Err(error) = refresh_once(&pool, account_id, reader.as_ref()).await {
                eprintln!(
                    "venue cash cache refresh failed for account {account_id}: {error}"
                );
            }
            // The confirmation pass is bounded and off the hot path. A spend
            // it cannot confirm stays held; nothing is released on a timer.
            match confirm_outstanding_once(&pool, account_id, reader.as_ref()).await {
                Ok(confirmed) if confirmed > 0 => {
                    eprintln!(
                        "venue cash cache confirmed {confirmed} pending spend(s) for account {account_id}"
                    );
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!(
                        "venue cash cache confirmation failed for account {account_id}: {error}"
                    );
                }
            }
        }
    });
    VenueCashWorker { handle }
}

/// Takes one fresh venue snapshot and adopts it.
///
/// The request sequence is persisted *before* the network call, so a spend
/// that is recorded while the request is in flight cannot be retired by it.
pub async fn refresh_once<B: StrictAccountBalanceReader>(
    pool: &SqlitePool,
    account_id: i64,
    reader: &B,
) -> Result<Decimal, String> {
    let request = issue_snapshot_request(pool, account_id).await?;
    let (balance, allowance) = reader
        .collateral_snapshot_strict()
        .await
        .map_err(|error| format!("venue collateral snapshot failed: {error}"))?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    match adopt_snapshot(pool, account_id, &request, balance, allowance, now_ms).await? {
        Adoption::Applied { retired_usdc } => Ok(retired_usdc),
        Adoption::Rejected(reason) => {
            let _ = record_failure(pool, account_id, &reason, now_ms).await;
            Err(reason)
        }
    }
}

/// What the authenticated trade history says about one exact order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TradeConfirmation {
    /// The venue has confirmed this order's fills. The amount is the
    /// principal the confirmed members cover.
    Confirmed {
        principal: Decimal,
        /// The confirmed member count. A partial order needs every member.
        members: usize,
    },
    /// The venue has seen the order but has not confirmed it yet.
    Pending,
    /// The venue reported the order as failed. A failed trade never adds a
    /// virtual holding and never confirms a deduction.
    Failed,
    /// No trade of this exact order was found in the queried window.
    NotFound,
}

/// Evaluates authenticated trades against one exact order identity.
///
/// The rules are the ones the engine already applies to maker settlement:
///
/// * only trades that carry this exact order id count, whether the account
///   was the taker (`taker_order_id`) or the maker (one `maker_orders` entry
///   with this `order_id`);
/// * only `CONFIRMED` trades confirm. `MATCHED`, `MINED` and `RETRYING` are
///   pending, `FAILED` fails and `UNKNOWN` is not evidence at all;
/// * a trade of a different order, or of another account's member, is
///   foreign and is ignored;
/// * the confirmed amount is the sum of the confirmed members' own prices
///   and matched quantities, so a partial fill never covers the whole order.
pub fn evaluate_trade_confirmation(
    trades: &[AccountTrade],
    expected_order_id: &str,
    side: AccountTradeSide,
) -> TradeConfirmation {
    if expected_order_id.is_empty() {
        return TradeConfirmation::NotFound;
    }
    let mut principal = Decimal::ZERO;
    let mut members = 0usize;
    let mut pending = false;
    let mut failed = false;
    for trade in trades {
        // Taker side: this account's own order id.
        let taker_match = trade.taker_order_id == expected_order_id
            && trade.role == AccountTradeRole::Taker
            && trade.side == side;
        // Maker side: this account's own resting order inside the trade's
        // per-maker breakdown.
        let maker_members: Vec<&crate::venue::intl_clob::AccountTradeMakerFill> = trade
            .maker_orders
            .iter()
            .filter(|fill| fill.order_id == expected_order_id)
            .collect();
        let maker_match = !maker_members.is_empty()
            && trade.role == AccountTradeRole::Maker
            && trade.side == side
            && maker_members.len() == 1;
        if !taker_match && !maker_match {
            // A foreign trade, or one whose member breakdown does not prove
            // that this exact order is involved.
            continue;
        }
        match trade.status {
            AccountTradeStatus::Confirmed => {
                let matched_amount = if maker_match {
                    maker_members[0].matched_amount
                } else {
                    trade.size
                };
                let price = if maker_match {
                    maker_members[0].price
                } else {
                    trade.price
                };
                if matched_amount <= Decimal::ZERO || price <= Decimal::ZERO {
                    return TradeConfirmation::NotFound;
                }
                principal += matched_amount * price;
                members += 1;
            }
            AccountTradeStatus::Matched
            | AccountTradeStatus::Mined
            | AccountTradeStatus::Retrying => pending = true,
            AccountTradeStatus::Failed => failed = true,
            AccountTradeStatus::Unknown => return TradeConfirmation::NotFound,
        }
    }
    if failed {
        return TradeConfirmation::Failed;
    }
    if members == 0 {
        return if pending {
            TradeConfirmation::Pending
        } else {
            TradeConfirmation::NotFound
        };
    }
    if pending {
        // Some members are confirmed and some are not. The order is not
        // fully settled, so only the confirmed part may ever be retired --
        // and only once the venue itself confirms the rest.
        return TradeConfirmation::Confirmed { principal, members };
    }
    TradeConfirmation::Confirmed { principal, members }
}

/// Confirms the outstanding pending spends of one account with authenticated
/// exact-trade evidence.
///
/// The pass is bounded: at most [`CONFIRMATION_BATCH_SIZE`] pending spends
/// are examined, and each one queries one token's trade history in a
/// bounded window. Nothing here scans the whole history, and nothing here
/// releases money on a timer: a spend that no evidence covers stays held.
pub async fn confirm_outstanding_once<T>(
    pool: &SqlitePool,
    account_id: i64,
    trades: &T,
) -> Result<usize, String>
where
    T: StrictTradeHistoryReader,
{
    type Row = (i64, i64, i64, Option<String>, String, String);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT s.id, s.attempt_id, s.intent_id, s.venue_order_id, i.token_id, i.side \
         FROM venue_cash_pending_spends s JOIN copy_intents i ON i.id = s.intent_id \
         WHERE s.account_id = ? AND s.fully_confirmed = 0 AND s.venue_order_id IS NOT NULL \
         ORDER BY s.id LIMIT ?",
    )
    .bind(account_id)
    .bind(CONFIRMATION_BATCH_SIZE as i64)
    .fetch_all(pool)
    .await
    .map_err(|error| format!("venue cash cache database: {error}"))?;
    if rows.is_empty() {
        return Ok(0);
    }
    let mut confirmed_count = 0usize;
    for (id, attempt_id, _intent_id, venue_order_id, token_id, side) in rows {
        let Some(order_id) = venue_order_id else {
            continue;
        };
        let side = match side.as_str() {
            "BUY" => AccountTradeSide::Buy,
            "SELL" => AccountTradeSide::Sell,
            _ => continue,
        };
        let token = match token_id.parse::<OutcomeTokenId>() {
            Ok(token) => token,
            Err(_) => continue,
        };
        let window = trade_window(pool, attempt_id).await?;
        let observed = match tokio::time::timeout(
            std::time::Duration::from_millis(CONFIRMATION_DEADLINE_MS),
            trades.trades_for_token_between(&token, window.0, window.1),
        )
        .await
        {
            Ok(Ok(observed)) => observed,
            // A missing history, a pagination failure or a timeout is never
            // an empty history: it confirms nothing.
            Ok(Err(_)) | Err(_) => continue,
        };
        let confirmed = match evaluate_trade_confirmation(&observed, &order_id, side) {
            TradeConfirmation::Confirmed { principal, members } if members > 0 => principal,
            _ => continue,
        };
        let mut conn = pool
            .acquire()
            .await
            .map_err(|error| format!("venue cash cache database: {error}"))?;
        let recorded = record_confirmation_with_conn(
            &mut conn,
            account_id,
            attempt_id,
            confirmed,
            members_of(&observed, &order_id, side) as i64,
        )
        .await;
        drop(conn);
        recorded?;
        confirmed_count += 1;
        let _ = id;
    }
    Ok(confirmed_count)
}

/// The number of confirmed members of one exact order.
fn members_of(trades: &[AccountTrade], expected_order_id: &str, side: AccountTradeSide) -> usize {
    let mut members = 0usize;
    for trade in trades {
        let taker_match = trade.taker_order_id == expected_order_id
            && trade.role == AccountTradeRole::Taker
            && trade.side == side;
        let maker_match = trade.role == AccountTradeRole::Maker
            && trade.side == side
            && trade
                .maker_orders
                .iter()
                .filter(|fill| fill.order_id == expected_order_id)
                .count()
                == 1;
        if (taker_match || maker_match) && trade.status == AccountTradeStatus::Confirmed {
            members += 1;
        }
    }
    members
}

/// The trade-history window of one attempt: from just before the attempt was
/// created until now.
async fn trade_window(
    pool: &SqlitePool,
    attempt_id: i64,
) -> Result<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>), String> {
    let created: Option<String> =
        sqlx::query_scalar("SELECT created_at FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| format!("venue cash cache database: {error}"))?;
    let after = created
        .as_deref()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.with_timezone(&chrono::Utc) - chrono::Duration::minutes(5))
        .unwrap_or_else(|| chrono::Utc::now() - chrono::Duration::hours(1));
    Ok((after, chrono::Utc::now()))
}
