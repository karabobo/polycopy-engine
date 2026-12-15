//! The bounded background worker and the authenticated exact-trade
//! confirmation that retires pending spends.
//!
//! This file is separate from the ledger module so the ledger stays free of
//! any venue dependency: the ledger owns *what is known*, and this file owns
//! *how it is learned*.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use rust_decimal::Decimal;
use sqlx::SqlitePool;

use crate::venue::intl_clob::{
    AccountTrade, AccountTradeRole, AccountTradeSide, AccountTradeStatus, OutcomeTokenId,
    StrictAccountBalanceReader, StrictTradeHistoryReader,
};

use super::{
    adopt_snapshot, issue_snapshot_request, record_bounded_confirmation_with_conn, record_failure,
    Adoption, QuantityCoverage, VenueCashCacheSettings,
};

/// Per-account wake signals for the refresh and confirmation loops.
///
/// The hot path must never wait for a venue request, so it only *asks* for a
/// refresh. Each account's worker has its own signal, so one account's event
/// can never consume another account's wakeup.
type WakeMap = OnceLock<Mutex<BTreeMap<i64, Arc<tokio::sync::Notify>>>>;
static REFRESH_WAKES: WakeMap = OnceLock::new();
static CONFIRM_WAKES: WakeMap = OnceLock::new();

fn wake_for(map: &'static WakeMap, account_id: i64) -> Arc<tokio::sync::Notify> {
    let mut guard = map
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    Arc::clone(
        guard
            .entry(account_id)
            .or_insert_with(|| Arc::new(tokio::sync::Notify::new())),
    )
}

/// Asks the background worker for `account_id` to take a fresh snapshot and
/// check outstanding spends now.
///
/// This is a hint, never a wait: the caller continues immediately and the
/// order stays unadmitted until a fresh observation exists.
pub fn request_refresh(account_id: i64) {
    wake_for(&REFRESH_WAKES, account_id).notify_one();
    wake_for(&CONFIRM_WAKES, account_id).notify_one();
}

/// How many pending spends one confirmation pass may look at.
pub const CONFIRMATION_BATCH_SIZE: usize = 16;

/// How long one confirmation pass may wait for the venue's trade history.
pub const CONFIRMATION_DEADLINE_MS: u64 = 5_000;

/// How long one snapshot refresh may wait for the venue's balance/allowance.
///
/// The refresh loop owns its own task branch, so a slow confirmation pass can
/// no longer hold a snapshot back; the same bound still keeps a hung balance
/// request from stalling the next refresh.
pub const SNAPSHOT_DEADLINE_MS: u64 = CONFIRMATION_DEADLINE_MS;

/// Upper bound on the retry delay while a spend stays unconfirmed or a venue
/// request keeps failing. An admission wakeup still asks for an immediate
/// pass, so a retry delay never delays an order that needs fresh cash.
pub const MAX_RETRY_BACKOFF_MS: u64 = 30_000;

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

/// Starts the bounded on-demand background worker for one account.
///
/// The worker runs two independent loops in one task:
///
/// * the refresh loop wakes on [`request_refresh`] (process startup, a stale
///   or cold admission check, a submission reply, a confirmed receipt) and
///   coalesces snapshots to at most one per `refresh_interval_ms`;
/// * the confirmation loop runs trade-history passes while pending spends
///   remain unconfirmed, backing off while nothing is confirmed.
///
/// A slow confirmation pass therefore never holds a snapshot back, and a
/// slow snapshot never holds confirmation back. An idle account with nothing
/// to confirm makes no venue calls. Neither loop holds a database writer
/// lock across a network call.
pub fn spawn_venue_cash_worker<B>(
    pool: SqlitePool,
    account_id: i64,
    reader: Arc<B>,
    settings: VenueCashCacheSettings,
) -> VenueCashWorker
where
    B: StrictAccountBalanceReader + StrictTradeHistoryReader + Send + Sync + 'static,
{
    let refresh_wake = wake_for(&REFRESH_WAKES, account_id);
    let confirm_wake = wake_for(&CONFIRM_WAKES, account_id);
    let handle = tokio::spawn(async move {
        let min_spacing = Duration::from_millis(settings.refresh_interval_ms.max(1) as u64);
        let max_backoff = Duration::from_millis(
            MAX_RETRY_BACKOFF_MS.max(settings.refresh_interval_ms.max(1) as u64),
        );
        tokio::join!(
            refresh_loop(
                &pool,
                account_id,
                reader.as_ref(),
                min_spacing,
                max_backoff,
                refresh_wake.clone(),
            ),
            confirm_loop(
                &pool,
                account_id,
                reader.as_ref(),
                min_spacing,
                max_backoff,
                confirm_wake,
                refresh_wake,
            ),
        );
    });
    VenueCashWorker { handle }
}

/// Takes snapshots on demand, retrying with backoff while spends are
/// outstanding or a snapshot keeps failing.
async fn refresh_loop<B: StrictAccountBalanceReader>(
    pool: &SqlitePool,
    account_id: i64,
    reader: &B,
    min_spacing: Duration,
    max_backoff: Duration,
    wake: Arc<tokio::sync::Notify>,
) {
    let mut last_refresh: Option<std::time::Instant> = None;
    let mut backoff = min_spacing;
    let mut first = true;
    loop {
        if !first {
            let outstanding = match has_outstanding_spends(pool, account_id).await {
                Ok(outstanding) => outstanding,
                Err(error) => {
                    eprintln!(
                        "venue cash cache state check failed for account {account_id}: {error}"
                    );
                    // Unknown state is retried after the backoff rather than
                    // treated as idle; an event still wakes the loop at once.
                    true
                }
            };
            if outstanding {
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = wake.notified() => { backoff = min_spacing; }
                }
            } else {
                wake.notified().await;
                backoff = min_spacing;
            }
        }
        first = false;
        if let Some(last) = last_refresh {
            let elapsed = last.elapsed();
            if elapsed < min_spacing {
                tokio::time::sleep(min_spacing - elapsed).await;
            }
        }
        last_refresh = Some(std::time::Instant::now());
        match refresh_once(pool, account_id, reader).await {
            Ok(retired) => {
                backoff = if retired > Decimal::ZERO {
                    min_spacing
                } else {
                    (backoff * 2).min(max_backoff)
                };
            }
            Err(error) => {
                eprintln!("venue cash cache refresh failed for account {account_id}: {error}");
                backoff = (backoff * 2).min(max_backoff);
            }
        }
    }
}

/// Confirms pending spends from authenticated trade history. A spend this
/// pass cannot confirm stays held; nothing is released on a timer.
async fn confirm_loop<B: StrictTradeHistoryReader>(
    pool: &SqlitePool,
    account_id: i64,
    reader: &B,
    min_spacing: Duration,
    max_backoff: Duration,
    wake: Arc<tokio::sync::Notify>,
    refresh_wake: Arc<tokio::sync::Notify>,
) {
    let mut backoff = min_spacing;
    let mut first = true;
    loop {
        if !first {
            let pending = match has_unconfirmed_pending(pool, account_id).await {
                Ok(pending) => pending,
                Err(error) => {
                    eprintln!(
                        "venue cash cache state check failed for account {account_id}: {error}"
                    );
                    true
                }
            };
            if pending {
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = wake.notified() => { backoff = min_spacing; }
                }
            } else {
                wake.notified().await;
                backoff = min_spacing;
            }
        }
        first = false;
        match confirm_outstanding_once(pool, account_id, reader).await {
            Ok(confirmed) if confirmed > 0 => {
                eprintln!(
                    "venue cash cache confirmed {confirmed} pending spend(s) for account {account_id}"
                );
                backoff = min_spacing;
                // A confirmation only retires against a snapshot issued
                // strictly after it. Ask the refresh loop for one; that loop
                // still enforces its own minimum spacing between snapshots.
                refresh_wake.notify_one();
            }
            Ok(_) => {
                // A pass that confirms nothing (for example a terminal
                // failure, a price conflict or a partial fill awaiting more
                // members) backs off instead of polling every interval.
                backoff = (backoff * 2).min(max_backoff);
            }
            Err(error) => {
                eprintln!("venue cash cache confirmation failed for account {account_id}: {error}");
                backoff = (backoff * 2).min(max_backoff);
            }
        }
    }
}

/// Whether this account still has a spend awaiting trade-history confirmation.
async fn has_unconfirmed_pending(pool: &SqlitePool, account_id: i64) -> Result<bool, String> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM venue_cash_pending_spends \
         WHERE account_id = ? AND fully_confirmed = 0 AND venue_order_id IS NOT NULL",
    )
    .bind(account_id)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    Ok(count > 0)
}

/// Whether this account still has a spend that a snapshot or a confirmation
/// can still retire: either not fully confirmed, or confirmed beyond what a
/// snapshot has already covered.
async fn has_outstanding_spends(pool: &SqlitePool, account_id: i64) -> Result<bool, String> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM venue_cash_pending_spends \
         WHERE account_id = ? AND venue_order_id IS NOT NULL \
           AND (fully_confirmed = 0 OR confirmed_usdc != covered_usdc)",
    )
    .bind(account_id)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    Ok(count > 0)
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
    // A timed-out request is abandoned, never adopted: its sequence was
    // persisted above, so the next refresh issues a newer one and a late
    // answer to this one has nowhere to land.
    let observed = tokio::time::timeout(
        std::time::Duration::from_millis(SNAPSHOT_DEADLINE_MS),
        reader.collateral_snapshot_strict(),
    )
    .await;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let (balance, allowance) = match observed {
        Ok(Ok(snapshot)) => snapshot,
        Ok(Err(error)) => return Err(format!("venue collateral snapshot failed: {error}")),
        Err(_) => {
            let reason =
                format!("venue collateral snapshot timed out after {SNAPSHOT_DEADLINE_MS} ms");
            let _ = record_failure(pool, account_id, &reason, now_ms).await;
            return Err(reason);
        }
    };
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
    evaluate_bounded_confirmation(trades, expected_order_id, side, None).verdict
}

/// The confirmation verdict together with the facts needed to decide whether
/// it may retire money: the confirmed quantity, and whether any member of
/// this order traded at a price its signed limit forbids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedConfirmation {
    pub verdict: TradeConfirmation,
    /// Sum of the confirmed members' own matched quantities.
    pub confirmed_qty: Decimal,
    /// A member of this order traded outside its signed limit. Such evidence
    /// contradicts the order and must never confirm a deduction.
    pub price_conflict: bool,
}

/// [`evaluate_trade_confirmation`] with the order's signed limit applied to
/// every member of the exact order (BUY: price must not exceed the limit;
/// SELL: price must not be below it). `None` skips only the limit check.
pub fn evaluate_bounded_confirmation(
    trades: &[AccountTrade],
    expected_order_id: &str,
    side: AccountTradeSide,
    limit: Option<Decimal>,
) -> BoundedConfirmation {
    let outcome = |verdict, confirmed_qty, price_conflict| BoundedConfirmation {
        verdict,
        confirmed_qty,
        price_conflict,
    };
    if expected_order_id.is_empty() {
        return outcome(TradeConfirmation::NotFound, Decimal::ZERO, false);
    }
    let mut principal = Decimal::ZERO;
    let mut quantity = Decimal::ZERO;
    let mut members = 0usize;
    let mut pending = false;
    let mut failed = false;
    let mut price_conflict = false;
    let mut seen = std::collections::BTreeMap::new();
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
            && maker_members.len() == 1
            && maker_members[0].side == side;
        if !taker_match && !maker_match {
            // A foreign trade, or one whose member breakdown does not prove
            // that this exact order is involved.
            continue;
        }
        if trade.trade_id.is_empty() {
            return outcome(TradeConfirmation::NotFound, Decimal::ZERO, price_conflict);
        }
        // Pagination/reconnect overlap must not multiply settlement evidence.
        let evidence = (
            trade.status,
            trade.size,
            trade.price,
            maker_members
                .first()
                .map(|fill| (fill.matched_amount, fill.price)),
        );
        if let Some(previous) = seen.insert(&trade.trade_id, evidence) {
            if previous != evidence {
                return outcome(TradeConfirmation::NotFound, Decimal::ZERO, price_conflict);
            }
            continue;
        }
        let (matched_amount, price) = if maker_match {
            (maker_members[0].matched_amount, maker_members[0].price)
        } else {
            (trade.size, trade.price)
        };
        if let Some(limit) = limit {
            // Same tolerance as strict GTD recovery: the venue reports a
            // maker's effective price as executed USDC (6 dp) / shares, so a
            // one-atomic-unit rounding artifact is not a limit breach.
            let executed = (price * matched_amount)
                .round_dp_with_strategy(6, rust_decimal::RoundingStrategy::MidpointAwayFromZero);
            let at_limit = matched_amount * limit;
            let atom = Decimal::new(1, 6);
            let outside = match side {
                AccountTradeSide::Buy => executed > at_limit + atom,
                AccountTradeSide::Sell => executed + atom < at_limit,
                AccountTradeSide::Unknown => true,
            };
            price_conflict |= outside;
        }
        match trade.status {
            AccountTradeStatus::Confirmed => {
                if matched_amount <= Decimal::ZERO || price <= Decimal::ZERO {
                    return outcome(TradeConfirmation::NotFound, Decimal::ZERO, price_conflict);
                }
                principal += matched_amount * price;
                quantity += matched_amount;
                members += 1;
            }
            AccountTradeStatus::Matched
            | AccountTradeStatus::Mined
            | AccountTradeStatus::Retrying => pending = true,
            AccountTradeStatus::Failed => failed = true,
            AccountTradeStatus::Unknown => {
                return outcome(TradeConfirmation::NotFound, Decimal::ZERO, price_conflict)
            }
        }
    }
    if failed {
        return outcome(TradeConfirmation::Failed, quantity, price_conflict);
    }
    if members == 0 {
        let verdict = if pending {
            TradeConfirmation::Pending
        } else {
            TradeConfirmation::NotFound
        };
        return outcome(verdict, quantity, price_conflict);
    }
    // Some members may still be pending. Only the confirmed part may ever be
    // retired -- and only once the venue itself confirms the rest.
    outcome(
        TradeConfirmation::Confirmed { principal, members },
        quantity,
        price_conflict,
    )
}

/// Confirms the outstanding pending spends of one account with authenticated
/// exact-trade evidence.
///
/// The pass is bounded: at most [`CONFIRMATION_BATCH_SIZE`] pending spends
/// are examined, and each one queries trade history in its attempt window.
/// GTD uses unfiltered history because a maker fill can have a different
/// outer taker asset. Exact order/member token checks still apply. Nothing here
/// releases money on a timer: a spend that no evidence covers stays held.
pub async fn confirm_outstanding_once<T>(
    pool: &SqlitePool,
    account_id: i64,
    trades: &T,
) -> Result<usize, String>
where
    T: StrictTradeHistoryReader,
{
    type Row = (i64, i64, i64, Option<String>, String, String, String);
    // Claim the next cyclic batch before network I/O. Errors, timeouts and
    // cancellation therefore cannot keep the oldest rows at the queue head.
    let mut claim = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    sqlx::query("INSERT OR IGNORE INTO venue_cash_cache_state(account_id) VALUES(?)")
        .bind(account_id)
        .execute(&mut *claim)
        .await
        .map_err(db)?;
    let cursor: i64 = sqlx::query_scalar(
        "SELECT confirmation_cursor FROM venue_cash_cache_state WHERE account_id=?",
    )
    .bind(account_id)
    .fetch_one(&mut *claim)
    .await
    .map_err(db)?;
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT s.id, s.attempt_id, s.intent_id, s.venue_order_id, i.token_id, i.side, \
         COALESCE(json_extract(a.envelope_json,'$.order_type'),'') \
         FROM venue_cash_pending_spends s JOIN copy_intents i ON i.id = s.intent_id \
         JOIN order_attempts a ON a.id = s.attempt_id \
         WHERE s.account_id = ? AND s.fully_confirmed = 0 AND s.venue_order_id IS NOT NULL \
         ORDER BY CASE WHEN s.id > ? THEN 0 ELSE 1 END, s.id LIMIT ?",
    )
    .bind(account_id)
    .bind(cursor)
    .bind(CONFIRMATION_BATCH_SIZE as i64)
    .fetch_all(&mut *claim)
    .await
    .map_err(db)?;
    if let Some(last) = rows.last() {
        sqlx::query("UPDATE venue_cash_cache_state SET confirmation_cursor=? WHERE account_id=?")
            .bind(last.0)
            .bind(account_id)
            .execute(&mut *claim)
            .await
            .map_err(db)?;
    }
    claim.commit().await.map_err(db)?;
    if rows.is_empty() {
        return Ok(0);
    }
    let mut confirmed_count = 0usize;
    for (id, attempt_id, _intent_id, venue_order_id, token_id, side, order_type) in rows {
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
            async {
                if order_type == "GTD" {
                    trades
                        .trades_between_unfiltered(&token, window.0, window.1)
                        .await
                } else {
                    trades
                        .trades_for_token_between(&token, window.0, window.1)
                        .await
                }
            },
        )
        .await
        {
            Ok(Ok(observed)) => observed,
            // A missing history, a pagination failure or a timeout is never
            // an empty history: it confirms nothing.
            Ok(Err(_)) | Err(_) => continue,
        };
        // The outer asset belongs to the taker. For our maker order only its
        // exact member asset is relevant; unrelated account trades are ignored.
        if observed.iter().any(|trade| {
            (trade.role == AccountTradeRole::Taker
                && trade.taker_order_id == order_id
                && trade.token_id != token)
                || trade
                    .maker_orders
                    .iter()
                    .any(|fill| fill.order_id == order_id && fill.asset_id != token)
        }) {
            continue;
        }
        // The signed limit bounds every member of this exact order. A member
        // outside it contradicts the order: it confirms nothing, so a
        // mispriced record can never cover the order's pending principal.
        let (signed_price, filled_qty, accounted_qty): (Option<String>, Option<String>, String) =
            sqlx::query_as(
                "SELECT CAST(json_extract(envelope_json,'$.price') AS TEXT), filled_qty, \
                 accounted_filled_qty FROM order_attempts WHERE id = ?",
            )
            .bind(attempt_id)
            .fetch_one(pool)
            .await
            .map_err(db)?;
        let limit = match signed_price
            .as_deref()
            .map(super::parse_decimal)
            .transpose()
        {
            Ok(limit) => limit,
            Err(_) => continue,
        };
        let bounded = evaluate_bounded_confirmation(&observed, &order_id, side, limit);
        if bounded.price_conflict {
            continue;
        }
        let (confirmed, members) = match bounded.verdict {
            TradeConfirmation::Confirmed { principal, members } if members > 0 => {
                (principal, members)
            }
            _ => continue,
        };
        // The quantity the local spend was booked for. Unknown (zero) keeps
        // the legacy amount-only rule; a known quantity must be met exactly
        // before the spend counts as fully confirmed, and confirmed members
        // beyond it are contradictory evidence.
        let filled_qty = match filled_qty.as_deref() {
            Some(raw) => super::parse_decimal(raw)?,
            None => Decimal::ZERO,
        };
        let booked_qty = filled_qty.max(super::parse_decimal(&accounted_qty)?);
        let coverage = if booked_qty > Decimal::ZERO {
            if bounded.confirmed_qty > booked_qty {
                continue;
            }
            if bounded.confirmed_qty == booked_qty {
                QuantityCoverage::Complete
            } else {
                QuantityCoverage::Partial
            }
        } else {
            QuantityCoverage::Unknown
        };
        let mut conn = pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|error| format!("venue cash cache database: {error}"))?;
        // Fees follow the same exact confirmed trade members and the pinned
        // fee formula. A reservation ceiling or absent policy is not evidence.
        let policy: (Option<String>, Option<i64>, String, String) = sqlx::query_as(
            "SELECT i.taker_fee_rate,i.taker_fee_exponent, \
             COALESCE(json_extract(a.envelope_json,'$.order_type'),''),s.fee_usdc \
             FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id \
             JOIN venue_cash_pending_spends s ON s.attempt_id=a.id AND s.account_id=i.account_id WHERE a.id=?")
            .bind(attempt_id).fetch_one(&mut *conn).await.map_err(db)?;
        let fee = confirmed_taker_fee(&observed, &order_id, side, &policy.0, policy.1, &policy.2)
            .unwrap_or(Decimal::ZERO)
            .min(super::parse_decimal(&policy.3)?);
        let recorded = record_bounded_confirmation_with_conn(
            &mut conn,
            account_id,
            attempt_id,
            confirmed
                .checked_add(fee)
                .ok_or("confirmed cash overflow")?,
            members as i64,
            coverage,
        )
        .await;
        recorded?;
        conn.commit()
            .await
            .map_err(|error| format!("venue cash cache database: {error}"))?;
        confirmed_count += 1;
        let _ = id;
    }
    Ok(confirmed_count)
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

fn db(error: sqlx::Error) -> String {
    format!("venue cash cache database: {error}")
}

/// Only computed fees for authenticated CONFIRMED taker members qualify.
/// Missing/invalid policy retains the fee; principal confirmation can progress.
fn confirmed_taker_fee(
    trades: &[AccountTrade],
    order: &str,
    side: AccountTradeSide,
    rate: &Option<String>,
    exponent: Option<i64>,
    order_type: &str,
) -> Option<Decimal> {
    if order_type != "FAK" {
        return None;
    }
    let fees = crate::venue::fees::TakerFees {
        rate: rate.as_deref()?.parse().ok()?,
        exponent: exponent?.try_into().ok()?,
    };
    let mut seen = std::collections::BTreeSet::new();
    let mut total = Decimal::ZERO;
    for trade in trades {
        if trade.taker_order_id == order
            && trade.role == AccountTradeRole::Taker
            && trade.side == side
            && trade.status == AccountTradeStatus::Confirmed
            && seen.insert(&trade.trade_id)
        {
            total = total.checked_add(fees.fee(trade.size, trade.price).ok()?)?;
        }
    }
    Some(total)
}
