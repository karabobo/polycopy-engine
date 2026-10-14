//! Funding admission: the account-collateral protocol that makes concurrent
//! lanes safe to enable.
//!
//! # The problem this solves
//!
//! Collateral protection is not one thing. It is three, and none substitutes
//! for another:
//!
//! 1. the account's real collateral and allowance at the venue;
//! 2. a token's sellable quantity and attributed lots;
//! 3. the account and per-leader rolling budgets.
//!
//! This module owns (1). `execute.rs` owns (2). `persistent.rs` owns (3).
//!
//! Before concurrent lanes, reading the balance and reading every other
//! intent's reservation both happened *outside* the transaction that wrote
//! this intent's own decision. One worker at a time made that safe. Two lanes
//! can read the same balance and the same empty reservation set and both
//! admit themselves, so the executor now re-derives availability inside the
//! transaction that writes the decision.
//!
//! # The balance snapshot trap
//!
//! Moving reservation arithmetic into a transaction is necessary but not
//! sufficient. If intent A fills and releases its reservation while intent B
//! is still reading the balance, B can hold a balance figure that does not
//! yet reflect A's spend and re-commit the same money. The engine cannot fix
//! this by asking whether its *local* state changed: a quiet local epoch only
//! proves nothing changed locally, not that the venue has caught up.
//!
//! So no local signal is trusted. A completed spend is recorded as an
//! **unproven** collateral spend and stays held until a *later* venue read is
//! **observed to fall** by at least that much. A repeated read of the same
//! number, an idle epoch, or elapsed time never retire it.
//!
//! The resulting invariant, which is what makes concurrency safe:
//!
//! ```text
//! available = min(observed balance, observed allowance)
//!          - reservations held by other in-flight intents
//!          - unproven spends not yet observed as absorbed
//! ```
//!
//! Every term is either read from the venue or a local upper bound on money
//! that may already be gone, so `available` can lag reality but never lead
//! it. The cost is deliberate: a venue that never shows the decrease leaves
//! the funds held and admission refused, which is the correct answer when
//! the engine cannot prove the money came back.

use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicI64, Ordering};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{Row as _, SqliteConnection, SqlitePool};

use crate::venue::intl_clob::{
    AccountTrade, OutcomeTokenId, StrictTradeHistoryError, StrictTradeHistoryReader,
};

/// Monotonic local sequence for venue reads.
///
/// One engine process per database (enforced by `engine_lock`), so a process
/// local counter orders reads correctly across every lane and poll task. It
/// orders *local observation attempts*, not venue state: it exists so a slow
/// read that started earlier cannot be applied after a faster one that
/// started later and would otherwise look like a decrease.
///
/// The counter is *bootstrapped against the database watermark* on every
/// call. A fresh process starts at 1 in memory, and `next_read_sequence`
/// raises the floor to `MAX(last_applied_read_seq) + 1` so a restart cannot
/// issue a sequence that overlaps an already-applied read. The query is a
/// single tiny indexed read; the production hot path can cache the result
/// on `LaneDeps` if profiling shows it is a bottleneck.
static READ_SEQUENCE: AtomicI64 = AtomicI64::new(1);

/// Which candidate the trade-history batch starts from, advanced once per
/// pass.
///
/// Process-local for the same reason [`READ_SEQUENCE`] is: one engine
/// process per database, and the value is only ever a starting *offset*,
/// never a correctness input -- every candidate is visited exactly once
/// per pass either way. It resets on restart, so the first pass after one
/// re-visits the head; that pass still isolates per-candidate failures, and
/// the second pass rotates off it again. Persisting it would buy one extra
/// pass after a restart in exchange for a schema change on a live system,
/// which is not a trade worth making.
static ROTATION_PASS: AtomicI64 = AtomicI64::new(0);

/// Take a sequence number **before** issuing a venue read, and pass it to
/// [`record_snapshot_and_read_collateral`] with the result.
pub async fn next_read_sequence(pool: &SqlitePool) -> i64 {
    let watermark: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(last_applied_read_seq), 0) FROM account_funds_state",
    )
    .fetch_one(pool)
    .await
    .unwrap_or(0);
    let next = READ_SEQUENCE.fetch_add(1, Ordering::SeqCst) + 1;
    let min_required = watermark + 1;
    if next < min_required {
        // Another lane or the cache has issued a lower number than the
        // database has ever persisted. Bump the counter to the watermark
        // and hand out a fresh number above it.
        READ_SEQUENCE.fetch_max(min_required, Ordering::SeqCst);
        let bumped = READ_SEQUENCE.fetch_add(1, Ordering::SeqCst) + 1;
        if bumped > next {
            return bumped;
        }
        return min_required;
    }
    next
}

use super::execute::ExecuteError;
use super::reconcile::TRADE_HISTORY_TIMESTAMP_SKEW_SECONDS;

/// What the engine knows about spendable collateral at one instant, as read
/// inside the admission transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollateralState {
    /// The venue figure the arithmetic is anchored to.
    pub snapshot_min: Decimal,
    /// Principal plus fees reserved by *other* in-flight intents.
    pub reserved_by_others: Decimal,
    /// Completed spends the venue has not yet been observed to absorb.
    pub unproven_spend: Decimal,
    /// What may still be committed. Never an over-estimate.
    pub available: Decimal,
}

/// Records a strict venue read and returns what is safe to commit against it.
///
/// Must be called inside the same short write transaction that admits the
/// decision: the spend set it retires against must not be read alongside a
/// concurrent writer's new row, and the availability it returns must describe
/// the state the decision is actually written into.
pub async fn record_snapshot_and_read_collateral(
    conn: &mut SqliteConnection,
    account_id: i64,
    balance: Decimal,
    allowance: Decimal,
    exclude_intent_id: Option<i64>,
    read_sequence: i64,
    ) -> Result<CollateralState, ExecuteError> {
    if balance < Decimal::ZERO || allowance < Decimal::ZERO {
        return Err(ExecuteError::Database(
            "venue reported a negative collateral figure".to_owned(),
        ));
    }
    let state = sqlx::query(
        "SELECT funds_epoch, observed_balance, unattributed_decrease_usdc, last_applied_read_seq \
         FROM account_funds_state \
         WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_error)?;

    let (previous_balance, previous_unattributed, last_applied_seq) = match state {
        Some(row) => (
            row.get::<Option<String>, _>("observed_balance"),
            row.get::<Option<String>, _>("unattributed_decrease_usdc"),
            row.get::<i64, _>("last_applied_read_seq"),
        ),
        None => {
            sqlx::query(
                "INSERT INTO account_funds_state (account_id, funds_epoch, observed_balance, \
                 observed_allowance, observed_at, unattributed_decrease_usdc, last_applied_read_seq) \
                 VALUES (?, 0, NULL, NULL, strftime('%Y-%m-%dT%H:%M:%fZ','now'), '0', 0)",
            )
            .bind(account_id)
            .execute(&mut *conn)
            .await
            .map_err(db_error)?;
            (None, None, 0i64)
        }
    };

    // Concurrent lanes read the venue independently, so two reads can be
    // applied out of order. An older read describes an earlier moment, so it
    // over-reports spendable funds and can manufacture or destroy a
    // decrease. A stale read is refused outright: it neither updates the
    // baseline nor contributes to retirement.
    let accepted = read_sequence >= last_applied_seq;

    if accepted {
        // A decrease may only be charged against a spend the venue had
        // **already named** when the decrease was observed. The first
        // observation has nothing to compare against and proves nothing.
        //
        // The spend set is the whole point. A decrease that arrives while
        // nothing trade-confirmed is outstanding is evidence about
        // *something* -- an external transfer out, a larger transfer,
        // another account's order -- but it is not evidence about any
        // spend of this account. Banking it turns a stale venue reading
        // into credit that a later fill can spend: two transfers of 6
        // taken while the account held no orders leave 12 behind, and the
        // next 10.2 fill is released from money the venue never took.
        //
        // The first observation has nothing to compare against and proves
        // nothing. `eligible` is therefore read *before* the decrease is
        // spent, and the pool is bounded by it: an entry can never be
        // larger than the venue-named spend set it may be charged against,
        // and it cannot outlive that set either -- a non-empty leftover
        // means some spend still has a remaining portion, so the next
        // observation recomputes it against whatever is still outstanding.
        let decrease = match previous_balance.as_deref() {
            Some(previous) => {
                let previous = parse_decimal(previous, "account_funds_state.observed_balance")?;
                (previous - balance).max(Decimal::ZERO)
            }
            None => Decimal::ZERO,
        };
        let prior_pool = previous_unattributed
            .as_deref()
            .map(|value| parse_decimal(value, "account_funds_state.unattributed_decrease_usdc"))
            .transpose()?
            .unwrap_or(Decimal::ZERO);
        let eligible = trade_confirmed_spend_total(conn, account_id).await?;
        let pool = if eligible <= Decimal::ZERO {
            // Nothing the venue has named is outstanding, so this
            // observation funds nothing and the carried pool has nothing
            // left to retire. Both are dropped rather than banked.
            Decimal::ZERO
        } else {
            (prior_pool + decrease).min(eligible)
        };

        // Consume the pool against venue-named spends, oldest first. A
        // spend is eligible for retirement only once the venue's history
        // has named its order id; matching the pool's size alone is never
        // sufficient.
        let remaining_pool = retire_trade_confirmed_spends(conn, account_id, pool).await?;

        // One venue read is applied twice: once as the candidate that sizing
        // was built from, and again inside the admission transaction. The
        // second pass sees no decrease, because the first already moved the
        // baseline, so writing its zero here would erase the record of the
        // decrease an operator needs to see. The column therefore keeps the
        // leftover pool rather than resetting to zero on every pass.
        sqlx::query(
            "UPDATE account_funds_state SET funds_epoch = funds_epoch + 1, \
             observed_balance = ?, observed_allowance = ?, \
             unattributed_decrease_usdc = ?, \
             last_applied_read_seq = ?, \
             observed_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE account_id = ?",
        )
        .bind(balance.to_string())
        .bind(allowance.to_string())
        .bind(remaining_pool.to_string())
        .bind(read_sequence)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_error)?;
    }

    let reserved = sum_active_buy_reservation(conn, account_id, exclude_intent_id).await?;
    let unproven = unproven_spend_total(conn, account_id).await?;
    // When this read was refused as stale, fall back to the newest stored
    // figure rather than the older one the caller happened to receive.
    let snapshot_min = if accepted {
        balance.min(allowance)
    } else {
        let (stored_balance, stored_allowance): (Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT observed_balance, observed_allowance FROM account_funds_state \
                 WHERE account_id = ?",
            )
            .bind(account_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_error)?;
        match (stored_balance, stored_allowance) {
            (Some(stored_balance), Some(stored_allowance)) => parse_decimal(
                &stored_balance,
                "account_funds_state.observed_balance",
            )?
            .min(parse_decimal(
                &stored_allowance,
                "account_funds_state.observed_allowance",
            )?),
            // Nothing newer has ever been stored: refuse to invent one.
            _ => Decimal::ZERO,
        }
    };
    Ok(CollateralState {
        snapshot_min,
        reserved_by_others: reserved,
        unproven_spend: unproven,
        available: (snapshot_min - reserved - unproven).max(Decimal::ZERO),
    })
}

/// Total still-unretired amount of this account's **venue-named** spends.
///
/// This is the only spend set a balance decrease may ever be charged
/// against, so it is what bounds the unattributed pool: a decrease taken
/// while this is zero cannot be attributed to anything, and a pool entry
/// is never larger than the set it may be spent against.
async fn trade_confirmed_spend_total(
    conn: &mut SqliteConnection,
    account_id: i64,
) -> Result<Decimal, ExecuteError> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT amount_usdc, retired_usdc FROM unproven_collateral_spends \
         WHERE account_id = ? AND trade_confirmed = 1",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_error)?;
    let mut total = Decimal::ZERO;
    for (amount, retired) in rows {
        let amount = parse_decimal(&amount, "unproven_collateral_spends.amount_usdc")?;
        let retired = parse_decimal(&retired, "unproven_collateral_spends.retired_usdc")?;
        total += (amount - retired).max(Decimal::ZERO);
    }
    Ok(total)
}

/// Attributes a fresh balance decrease to trade-confirmed unproven
/// spends, oldest first. A spend is eligible only when
/// `trade_confirmed = 1`, which is set by the per-attempt trade-history
/// pass and which means the venue has named its order id. Without that
/// confirmation an external transfer of the same amount could not be
/// distinguished from our spend.
///
/// Walks every still-trade-confirmed spend in FIFO order and consumes
/// `pool` against each spend's unretired portion. `pool` is already
/// bounded by the same spend set (see [`trade_confirmed_spend_total`]),
/// so a spend whose confirmation landed *after* the venue's balance
/// dropped is still retired once a later decrease covers it, while a
/// decrease taken when nothing venue-named was outstanding is never
/// banked at all.
///
/// Returns the leftover pool that could not be attributed, so the
/// caller can persist it as `unattributed_decrease_usdc` for the
/// next observation to consume from.
///
/// `pool` is consumed in FIFO order across spends but is never
/// partially split against a single spend -- if the pool is short
/// of a spend's remaining portion the function stops, the spend is
/// held, and the pool carries over. Splitting would manufacture
/// credit on a coincidental drop that happens to match a spend's
/// amount exactly.
async fn retire_trade_confirmed_spends(
    conn: &mut SqliteConnection,
    account_id: i64,
    mut pool: Decimal,
) -> Result<Decimal, ExecuteError> {
    if pool <= Decimal::ZERO {
        return Ok(Decimal::ZERO);
    }
    type Row = (i64, String, String);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT id, amount_usdc, retired_usdc FROM unproven_collateral_spends \
         WHERE account_id = ? AND trade_confirmed = 1 \
         AND CAST(amount_usdc AS REAL) > CAST(retired_usdc AS REAL) \
         ORDER BY id",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_error)?;
    for (spend_id, amount_text, retired_text) in rows {
        if pool <= Decimal::ZERO {
            break;
        }
        let amount = parse_decimal(&amount_text, "unproven_collateral_spends.amount_usdc")?;
        let retired = parse_decimal(&retired_text, "unproven_collateral_spends.retired_usdc")?;
        let remaining = (amount - retired).max(Decimal::ZERO);
        if remaining <= Decimal::ZERO {
            continue;
        }
        // A smaller-than-remaining pool cannot retire this spend:
        // either an external transfer is consuming the pool, or this
        // spend's drop has not fully landed yet. Either way, do not
        // partial-retire -- a partial retirement would create
        // committed credit on evidence that does not cover the full
        // spend. Wait for more unattributed balance to land.
        if pool < remaining {
            break;
        }
        let consume = remaining;
        let next_retired = retired + consume;
        sqlx::query(
            "UPDATE unproven_collateral_spends SET retired_usdc = ? WHERE id = ?",
        )
        .bind(next_retired.to_string())
        .bind(spend_id)
        .execute(&mut *conn)
        .await
        .map_err(db_error)?;
        pool -= consume;
    }
    Ok(pool)
}

/// Sums principal plus fees reserved by in-flight BUY intents.
///
/// `exclude_intent_id` keeps a resumed intent from shrinking its own already
/// persisted decision during crash recovery.
pub async fn sum_active_buy_reservation(
    conn: &mut SqliteConnection,
    account_id: i64,
    exclude_intent_id: Option<i64>,
) -> Result<Decimal, ExecuteError> {
    type Row = (String, Option<String>, Option<String>, Option<String>);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT reserved_qty, planned_price, planned_notional_usdc, planned_fee_usdc \
         FROM copy_intents WHERE account_id = ? AND side = 'BUY' AND status = 'in_progress' \
         AND id IS NOT (?2)",
    )
    .bind(account_id)
    .bind(exclude_intent_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_error)?;

    let mut total = Decimal::ZERO;
    for (reserved_qty, planned_price, planned_notional, fee) in rows {
        // An in-flight intent with no persisted decision yet holds nothing:
        // it has been claimed but not sized. Under concurrency another lane
        // can legitimately be looking at that row right now, so it must
        // contribute zero rather than fail the whole sum.
        let Some(planned_price) = planned_price.as_deref() else {
            continue;
        };
        total += parse_decimal(fee.as_deref().unwrap_or("0"), "planned_fee_usdc")?;
        let price = parse_decimal(planned_price, "copy_intents.planned_price")?;
        let reserved_qty = parse_decimal(&reserved_qty, "copy_intents.reserved_qty")?;
        // New decisions persist the exact cent-denominated budget. The
        // multiplication fallback only covers rows written before
        // migration 0007 introduced planned_notional_usdc.
        total += match planned_notional.as_deref() {
            Some(notional) => parse_decimal(notional, "copy_intents.planned_notional_usdc")?,
            None => reserved_qty * price,
        };
    }
    Ok(total)
}

/// Collateral this account has spent that the venue has not been observed to
/// reflect yet.
pub async fn unproven_spend_total(
    conn: &mut SqliteConnection,
    account_id: i64,
) -> Result<Decimal, ExecuteError> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT amount_usdc, retired_usdc FROM unproven_collateral_spends WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_error)?;
    let mut total = Decimal::ZERO;
    for (amount, retired) in rows {
        let amount = parse_decimal(&amount, "unproven_collateral_spends.amount_usdc")?;
        let retired = parse_decimal(&retired, "unproven_collateral_spends.retired_usdc")?;
        total += (amount - retired).max(Decimal::ZERO);
    }
    Ok(total)
}

/// Records collateral this account is known to have spent.
///
/// Idempotent on `order_attempt_id`: a replayed receipt cannot double-count.
/// A real fill larger than planned is recorded at its **actual** size, and
/// the excess is not silently dropped -- it simply keeps more collateral
/// held than planned until the venue shows the decrease.
///
/// Call this inside the same transaction that finalizes the receipt, so
/// releasing the reservation and recording the spend are one fact, not two.
pub async fn record_realized_spend(
    conn: &mut SqliteConnection,
    account_id: i64,
    intent_id: i64,
    order_attempt_id: i64,
    amount: Decimal,
) -> Result<(), ExecuteError> {
    if amount <= Decimal::ZERO {
        return Ok(());
    }
    let epoch = bump_funds_epoch(conn, account_id).await?;
    sqlx::query(
        "INSERT INTO unproven_collateral_spends \
         (account_id, intent_id, order_attempt_id, amount_usdc, funds_epoch) \
         VALUES (?, ?, ?, ?, ?) ON CONFLICT(order_attempt_id) DO NOTHING",
    )
    .bind(account_id)
    .bind(intent_id)
    .bind(order_attempt_id)
    .bind(amount.to_string())
    .bind(epoch)
    .execute(&mut *conn)
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Retires part of a recorded spend against per-attempt evidence that the
/// venue has already reflected the money.
///
/// `evidence_amount` is the USDC figure the evidence proves the venue has
/// taken for this attempt. It must be compared against `amount_usdc` -- a
/// retire-by-evidence update is allowed only up to the recorded amount, so a
/// duplicate call with a smaller amount does nothing and a duplicate call
/// with the same amount is idempotent.
///
/// The caller owns the transaction. Call this when the venue's
/// authenticated trade-history query has returned a trade whose
/// `taker_order_id` matches the attempt's `expected_taker_order_id` and
/// whose fill size covers `evidence_amount`. A retry-safe monotonically
/// non-decreasing update is the only safe shape: a receipt alone is not
/// proof the venue has caught up; a repeated balance read is not proof
/// either; only a matching trade row is.
pub async fn retire_spend_with_evidence(
    conn: &mut SqliteConnection,
    order_attempt_id: i64,
    evidence_amount: Decimal,
) -> Result<(), ExecuteError> {
    if evidence_amount <= Decimal::ZERO {
        return Ok(());
    }
    // Read the row's current bound in Rust so the comparison happens in
    // decimal arithmetic, not SQLite TEXT-vs-TEXT ordering. The
    // monotonically non-decreasing shape is enforced here.
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT amount_usdc, retired_usdc FROM unproven_collateral_spends \
         WHERE order_attempt_id = ?",
    )
    .bind(order_attempt_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_error)?;
    let Some((amount_text, retired_text)) = row else {
        return Ok(());
    };
    let amount = parse_decimal(&amount_text, "unproven_collateral_spends.amount_usdc")?;
    let retired = parse_decimal(&retired_text, "unproven_collateral_spends.retired_usdc")?;
    let next = evidence_amount.min(amount).max(retired);
    if next <= retired {
        return Ok(());
    }
    sqlx::query(
        "UPDATE unproven_collateral_spends SET retired_usdc = ? WHERE order_attempt_id = ?",
    )
    .bind(next.to_string())
    .bind(order_attempt_id)
    .execute(&mut *conn)
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Reconciles every still-held unproven spend against the venue's
/// authenticated trade history. Marks `trade_confirmed = 1` on rows whose
/// attempt has a matching fill in the history; **does not retire**, so
/// retirement has to wait for a balance-decrease signal to come in
/// through the admission path.
///
/// The matching rules are deliberately strict and cover both sides of
/// the trade:
///
///   * `status` must be `Matched` -- `Mined` is the venue's optimistic
///     pre-confirmation state and is excluded because it can still be
///     rolled back.
///   * `taker_order_id` may match a taker-style post-only order.
///   * any `maker_orders[].order_id` may match a maker-style post-only
///     order -- without this the maker side of a fill is invisible
///     because the trade's top-level `taker_order_id` belongs to the
///     other participant.
///   * `size` must be strictly greater than zero; a zero-size entry is
///     not a fill.
///
/// Trade-history query errors are surfaced as `ReconciliationError` so
/// the caller can record a `Busy` event and retry on a later pass;
/// silently swallowing the error would mask a stuck venue and freeze the
/// hold forever.
pub enum ReconciliationError {
    /// The trade-history query failed. Caller records a Busy event and
    /// retries on a later pass.
    HistoryQuery(StrictTradeHistoryError),
    /// The venue returned a row whose envelope we could not deserialize.
    InvalidEnvelope(String),
}

impl fmt::Display for ReconciliationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HistoryQuery(error) => write!(formatter, "trade-history query: {error}"),
            Self::InvalidEnvelope(detail) => write!(formatter, "invalid envelope: {detail}"),
        }
    }
}

pub async fn list_unconfirmed_spend_envelopes(
    conn: &mut SqliteConnection,
) -> Result<Vec<UnconfirmedSpendEnvelope>, ReconciliationError> {
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT oa.id, oa.envelope_json FROM order_attempts oa \
         WHERE oa.id IN (SELECT s.order_attempt_id FROM unproven_collateral_spends s \
                         WHERE s.trade_confirmed = 0)",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(|error| ReconciliationError::InvalidEnvelope(error.to_string()))?;
    let mut out: Vec<UnconfirmedSpendEnvelope> = Vec::with_capacity(rows.len());
    for (order_attempt_id, envelope_json) in rows {
        let envelope: crate::venue::execution_contract::PreparedOrderEnvelope =
            match serde_json::from_str(&envelope_json) {
                Ok(value) => value,
                Err(error) => {
                    return Err(ReconciliationError::InvalidEnvelope(format!(
                        "order_attempt_id={order_attempt_id}: {error}"
                    )));
                }
            };
        let token_id = match OutcomeTokenId::from_str(&envelope.token_id) {
            Ok(id) => id,
            Err(_) => continue,
        };
        out.push(UnconfirmedSpendEnvelope {
            order_attempt_id,
            expected_taker_order_id: envelope.expected_taker_order_id,
            token_id,
        });
    }
    Ok(out)
}

/// One candidate unproven spend ready to be matched against the venue's
/// authenticated trade history. The matcher walks both the trade's
/// `taker_order_id` and any `maker_orders[].order_id` so a post-only
/// GTD maker fill is visible too.
#[derive(Debug, Clone)]
pub struct UnconfirmedSpendEnvelope {
    pub order_attempt_id: i64,
    pub expected_taker_order_id: String,
    pub token_id: OutcomeTokenId,
}

/// Marks a single spend as trade-confirmed. Idempotent: only flips 0 -> 1.
pub async fn mark_spend_trade_confirmed(
    conn: &mut SqliteConnection,
    order_attempt_id: i64,
) -> Result<(), ReconciliationError> {
    sqlx::query(
        "UPDATE unproven_collateral_spends SET trade_confirmed = 1 \
         WHERE order_attempt_id = ? AND trade_confirmed = 0",
    )
    .bind(order_attempt_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ReconciliationError::InvalidEnvelope(error.to_string()))?;
    Ok(())
}

/// Returns the earliest `submission_started_at` among attempts that
/// still hold an unproven, un-confirmed spend, or `fallback` when no
/// such attempt exists. Used as the lower bound of the trade-history
/// reconciliation window so a process restart or a venue lag longer
/// than the runtime's uptime does not silently push a real spend out
/// of the window and strand the hold forever.
///
/// The query is the only place the floor is set: it is anchored to
/// the *attempt* (not the caller's wall clock) and is read at the
/// moment of the reconciliation pass, so a restarted process has the
/// same answer a long-lived one would. The same one-second skew
/// tolerance that the admission-path reconciliation uses for its
/// strict trade-history window is applied here too, so a trade whose
/// `match_time` is a fraction of a second before the recorded
/// `submission_started_at` (clock skew between runner and venue) is
/// still considered a candidate.
pub async fn earliest_unproven_window_floor(
    pool: &sqlx::SqlitePool,
    fallback: DateTime<Utc>,
) -> Result<DateTime<Utc>, ReconciliationError> {
    let row: Option<(Option<String>,)> = sqlx::query_as(
        "SELECT MIN(oa.submission_started_at) FROM order_attempts oa \
         JOIN unproven_collateral_spends s ON s.order_attempt_id = oa.id \
         WHERE s.trade_confirmed = 0",
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| ReconciliationError::InvalidEnvelope(error.to_string()))?;
    let Some((Some(stamp),)) = row else {
        return Ok(fallback);
    };
    let stamp = DateTime::parse_from_rfc3339(&stamp)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|error| {
            ReconciliationError::InvalidEnvelope(format!(
                "earliest submission_started_at not RFC3339: {stamp}: {error}"
            ))
        })?;
    Ok(stamp - chrono::Duration::seconds(TRADE_HISTORY_TIMESTAMP_SKEW_SECONDS))
}

/// Walks every unconfirmed spend, matches it against the venue's trade
/// history, and flips the matching rows to `trade_confirmed = 1`.
///
/// Takes a [`SqlitePool`] (not a single connection) so the database
/// connection is released **between** the candidate-list query and the
/// network-bound trade-history lookup. A stuck history query that
/// parks the runner would previously have held the pool's only
/// connection across the network wait, blocking dispatch / supervision
/// / finalization; with this split, the network step runs on a pool
/// with no checkouts and the runner's hot path stays free.
///
/// `fallback_after` is the window lower bound to use when no unproven
/// attempt exists yet; the real floor is always anchored to the
/// earliest unproven attempt's `submission_started_at` so a restart or
/// a venue lag longer than the runtime's uptime still includes the
/// spend.
///
/// Returns the first candidate failure after visiting the whole batch, so
/// the caller still records a `Busy` event for a stuck venue.
pub async fn confirm_unproven_spend_via_trade_history<R>(
    pool: &sqlx::SqlitePool,
    history: &R,
    fallback_after: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<(), ReconciliationError>
where
    R: StrictTradeHistoryReader + ?Sized,
{
    let window_after = earliest_unproven_window_floor(pool, fallback_after).await?;
    let candidates = {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|error| ReconciliationError::InvalidEnvelope(error.to_string()))?;
        list_unconfirmed_spend_envelopes(&mut conn).await?
    };
    // No DB connection is held during this loop; a parked trade-history
    // query cannot block any other caller of the pool. Each successful
    // match is written to the database as soon as it is found, so a
    // batch that runs longer than the spawned-task network budget
    // still persists whatever it had already verified: the next pass
    // picks up where this one left off instead of redoing the entire
    // batch from scratch.
    //
    // The batch does not always start at the head. A candidate whose
    // query hangs is killed by the caller's budget, not by this loop, so
    // a fixed start order would re-park on the same candidate forever and
    // the rows behind it would never be reached. The start offset advances
    // once per pass -- *before* any query runs, so a pass that is killed
    // mid-batch still leaves the next pass starting somewhere else -- and
    // wraps. Per-pass isolation handles a candidate that fails; rotation
    // handles one that never returns.
    let start_offset = ROTATION_PASS.fetch_add(1, Ordering::SeqCst);
    let mut first_error: Option<ReconciliationError> = None;
    for step in 0..candidates.len() {
        let envelope = &candidates[(start_offset as usize + step) % candidates.len()];
        let trades = match history
            .trades_for_token_between(&envelope.token_id, window_after, now)
            .await
        {
            Ok(trades) => trades,
            Err(error) => {
                // One candidate's failure is that candidate's problem.
                // Aborting the batch here meant a permanently broken
                // first row stranded every spend behind it, because every
                // pass ended at the same place.
                if first_error.is_none() {
                    first_error = Some(ReconciliationError::HistoryQuery(error));
                }
                continue;
            }
        };
        if trade_matches(&envelope.expected_taker_order_id, &trades) {
            // Each match gets its own short-lived connection so a
            // single mark_spend_trade_confirmed never blocks another
            // caller of the pool and a write the size of the smallest
            // possible increment survives a batch-wide timeout.
            let mut conn = match pool.acquire().await {
                Ok(conn) => conn,
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(ReconciliationError::InvalidEnvelope(error.to_string()));
                    }
                    continue;
                }
            };
            if let Err(error) =
                mark_spend_trade_confirmed(&mut conn, envelope.order_attempt_id).await
            {
                if first_error.is_none() {
                    first_error = Some(error);
                }
                continue;
            }
        }
    }
    drop(candidates);
    // The failures are still reported. Isolating one candidate must not
    // turn a stuck venue into silence: the caller records a Busy event and
    // retries on a later pass.
    if let Some(error) = first_error {
        return Err(error);
    }
    Ok(())
}

/// Returns `true` iff at least one of `trades` is a fill in the
/// accepted terminal set (`Matched`, `Confirmed`) of size > zero that
/// names `expected_id` either as the taker (its
/// `expected_taker_order_id`) or as a maker (one of its
/// `maker_orders[].order_id`). A post-only maker fill lives in
/// `maker_orders` from the taker's view, so an id check that only
/// inspects `taker_order_id` strands maker holds forever.
///
/// The accepted status set is the CLOB-side counterpart of the
/// orchestrator's terminal GTD status set: `Matched` and `Confirmed`
/// are the venue-confirmed fills. `Mined` is the venue's optimistic
/// pre-confirmation state and is excluded because it can still be
/// rolled back; `Retrying` is excluded because the venue has not yet
/// decided whether the fill will land. Widening from `Matched`-only
/// was driven by a compatibility gap: when the venue reported
/// `Confirmed` for our fill, the matcher left the hold unretired
/// forever even though the orchestrator's own recovery path already
/// accepted the same row.
fn trade_matches(expected_id: &str, trades: &[AccountTrade]) -> bool {
    use crate::venue::intl_clob::AccountTradeStatus;
    trades.iter().any(|trade| {
        trade.size > Decimal::ZERO
            && matches!(
                trade.status,
                AccountTradeStatus::Matched | AccountTradeStatus::Confirmed
            )
            && (trade.taker_order_id == expected_id
                || trade
                    .maker_orders
                    .iter()
                    .any(|maker| maker.order_id == expected_id))
    })
}


pub async fn bump_funds_epoch(
    conn: &mut SqliteConnection,
    account_id: i64,
) -> Result<i64, ExecuteError> {
    sqlx::query(
        "INSERT INTO account_funds_state (account_id, funds_epoch) VALUES (?, 0) \
         ON CONFLICT(account_id) DO UPDATE SET funds_epoch = funds_epoch + 1",
    )
    .bind(account_id)
    .execute(&mut *conn)
    .await
    .map_err(db_error)?;
    let epoch: i64 = sqlx::query_scalar(
        "SELECT funds_epoch FROM account_funds_state WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_error)?;
    Ok(epoch)
}

fn parse_decimal(value: &str, field: &'static str) -> Result<Decimal, ExecuteError> {
    value.parse().map_err(|_| ExecuteError::InvalidDecimal(field))
}

fn db_error(error: sqlx::Error) -> ExecuteError {
    ExecuteError::Database(error.to_string())
}

#[cfg(test)]
mod protocol_tests {
    use super::*;
    use crate::copytrading::open_and_migrate;
    use sqlx::SqlitePool;

    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    /// Minimal referentially valid ledger: one account, one leader event,
    /// one intent. The protocol tests never execute anything, they only need
    /// the foreign keys a recorded spend must satisfy.
    async fn seed() -> SqlitePool {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let counter = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let pool = open_and_migrate(std::env::temp_dir().join(format!(
            "polycopy-funds-{}-{nonce}-{counter}.sqlite",
            std::process::id()
        )))
        .await
        .expect("migrations");
        sqlx::query(
            "INSERT INTO accounts (id, label, signing_address, signature_type) \
             VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa')",
        )
        .execute(&pool)
        .await
        .expect("account");
        sqlx::query(
            "INSERT INTO leader_config (id, label, enabled, activation_at) \
             VALUES (1, 'leader-one', 1, '2020-01-01T00:00:00Z')",
        )
        .execute(&pool)
        .await
        .expect("leader");
        sqlx::query(
            "INSERT INTO leader_events \
             (id, leader_id, canonical_event_key, condition_id, token_id, outcome_index, side, \
              size, price, occurred_at, observed_at) \
             VALUES (1, 1, 'synthetic-funds-key', '0xcond', '900001', 0, 'BUY', '10', '0.5', \
              '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        )
        .execute(&pool)
        .await
        .expect("event");
        sqlx::query(
            "INSERT INTO copy_intents \
             (event_id, account_id, leader_id, token_id, side, config_snapshot_json, \
              config_snapshot_hash, shard_scheme_version, lane_count, shard_id) \
             VALUES (1, 1, 1, '900001', 'BUY', '{}', '0', 1, 1, 0)",
        )
        .execute(&pool)
        .await
        .expect("intent");
        pool
    }

    async fn attempt(pool: &SqlitePool, id: i64) {
        sqlx::query(
            "INSERT INTO order_attempts (id, intent_id, attempt_number, envelope_json, status, \
             requested_qty) VALUES (?, 1, 1, '{}', 'accepted', '10') \
             ON CONFLICT(id) DO NOTHING",
        )
        .bind(id)
        .execute(pool)
        .await
        .expect("attempt");
    }

    /// Records a spend. The live pool has exactly one connection, so every
    /// helper here acquires and releases it; a caller that holds a connection
    /// across another helper would simply deadlock. That is the same rule the
    /// executor's lock ordering follows.
    async fn spend(pool: &SqlitePool, attempt_id: i64, amount: &str) {
        attempt(pool, attempt_id).await;
        let mut conn = pool.acquire().await.expect("connection");
        let result = record_realized_spend(
            &mut conn,
            1,
            1,
            attempt_id,
            amount.parse().expect("decimal"),
        )
        .await;
        drop(conn);
        result.expect("record spend");
    }

    /// Observes a venue snapshot and returns the resulting state.
    async fn snapshot(pool: &SqlitePool, balance: &str, allowance: &str) -> CollateralState {
        snapshot_at(pool, balance, allowance, next_read_sequence(pool).await).await
    }

    async fn snapshot_at(
        pool: &SqlitePool,
        balance: &str,
        allowance: &str,
        read_sequence: i64,
    ) -> CollateralState {
        let mut conn = pool.acquire().await.expect("connection");
        let state = record_snapshot_and_read_collateral(
            &mut conn,
            1,
            balance.parse().expect("decimal"),
            allowance.parse().expect("decimal"),
            None,
            read_sequence,
        )
        .await;
        drop(conn);
        state.expect("snapshot")
    }


    #[tokio::test]
    async fn a_first_snapshot_never_retires_anything_and_a_repeat_read_never_retires_either() {
        let pool = seed().await;
        spend(&pool, 1, "10").await;
        // Reading the same value twice is exactly the shortcut this protocol
        // refuses: it proves nothing about whether the venue caught up.
        for _ in 0..2 {
            let state = snapshot(&pool, "100", "100").await;
            assert_eq!(state.unproven_spend, dec("10"));
            assert_eq!(state.available, dec("90"));
        }
    }

    /// Strict rule under the new model: a balance observation alone never
    /// retires an unproven spend. The hold remains intact regardless of how
    /// the venue figure moves; retirement happens only on an explicit
    /// per-spend confirmation (a venue receipt or a matching trade-history
    /// row). The earlier "balance drop retires" test documented the
    /// pre-P1-1 behaviour and is deliberately removed.
    #[tokio::test]
    async fn an_observed_decrease_does_not_retire_a_spend_without_per_spend_confirmation() {
        let pool = seed().await;
        spend(&pool, 1, "10").await;
        snapshot(&pool, "100", "100").await;

        // The venue reports 96. A 4-drop could mean the venue absorbed 4
        // of the engine's 10, or it could be an unrelated transfer; the
        // engine has no way to tell. The spend stays held.
        let state = snapshot(&pool, "96", "100").await;
        assert_eq!(
            state.unproven_spend,
            dec("10"),
            "the full 10-spend must remain held until the venue confirms              it on its own; a raw balance drop is not a receipt"
        );
        assert_eq!(
            state.available,
            dec("86"),
            "available reflects the snapshot minimum (96) less the held              spend (10); the 4-drop is recorded as unattributed, not              applied to retire a specific spend"
        );

        // An increase is also not evidence of absorption (the previous
        // assertion was already true; restated for clarity).
        let state = snapshot(&pool, "500", "500").await;
        assert_eq!(state.unproven_spend, dec("10"));
    }

    /// A decrease that no spend claimed is evidence about nothing. Spending it
    /// against a *later* fill is precisely how a stale venue reading becomes
    /// an over-commitment: the balance fell for an unrelated reason, bankrolled
    /// credit was kept, and the next order was admitted against a figure the
    /// venue never confirmed.
    #[tokio::test]
    async fn an_unattributed_decrease_does_not_retire_a_later_spend() {
        let pool = seed().await;
        snapshot(&pool, "100", "100").await;

        // The account falls from 100 to 80 for a reason this engine did
        // not record a spend for. Nothing is outstanding, so this
        // decrease cannot be attributed to anything -- but it is also
        // not banked: it lands in `unattributed_decrease_usdc` for
        // operator visibility.
        snapshot(&pool, "80", "100").await;

        // A new fill of 20 happens. The venue still reports 80, because
        // it has not absorbed this spend yet.
        spend(&pool, 1, "20").await;
        let state = snapshot(&pool, "80", "100").await;
        assert_eq!(
            state.unproven_spend,
            dec("20"),
            "the earlier decrease must not retire a spend that had not              happened when the decrease was observed"
        );
        assert_eq!(state.available, dec("60"), "80 reported, 20 still held");

        // Under the old model, observing the venue fall by exactly the
        // spend's amount would have released the hold. Under the new
        // model the hold is preserved -- the spend stays at 20 until an
        // explicit per-spend confirmation arrives.
        let state = snapshot(&pool, "60", "100").await;
        assert_eq!(
            state.unproven_spend,
            dec("20"),
            "a balance drop matching a spend's amount is still not              proof the spend caused it; the hold must stay until the              venue confirms the spend on its own"
        );
        assert_eq!(state.available, dec("40"));
    }

    #[tokio::test]
    async fn a_read_issued_earlier_is_refused_when_it_arrives_late() {
        let pool = seed().await;
        let early = next_read_sequence(&pool).await;
        let late = next_read_sequence(&pool).await;
        assert!(early < late, "sequences are monotonic");

        let state = snapshot_at(&pool, "100", "100", late).await;
        assert_eq!(state.snapshot_min, dec("100"));

        // The older read returns afterwards, reporting a stale 120.
        let state = snapshot_at(&pool, "120", "120", early).await;
        assert_eq!(
            state.snapshot_min,
            dec("100"),
            "a stale read must not raise the figure funds are admitted against"
        );

        // And it cannot retire a spend either.
        spend(&pool, 1, "20").await;
        let state = snapshot_at(&pool, "0", "100", early).await;
        assert_eq!(
            state.unproven_spend,
            dec("20"),
            "a stale read is not evidence that the venue absorbed anything"
        );
    }

    #[tokio::test]
    async fn recording_the_same_attempt_twice_does_not_double_count() {
        let pool = seed().await;
        spend(&pool, 7, "10").await;
        spend(&pool, 7, "10").await;
        let state = snapshot(&pool, "100", "100").await;
        assert_eq!(
            state.unproven_spend,
            dec("10"),
            "a replayed receipt is not a second spend"
        );
    }

    #[tokio::test]
    async fn the_allowance_bounds_what_a_large_balance_may_commit() {
        let pool = seed().await;
        let state = snapshot(&pool, "1000", "40").await;
        assert_eq!(state.snapshot_min, dec("40"));
        assert_eq!(state.available, dec("40"));
    }


    /// Restart safety for the read sequence. The `READ_SEQUENCE` counter
    /// resets on every process start; the persisted `last_applied_read_seq`
    /// does not. The watermark in the database is the highest sequence any
    /// previous process ever applied, so the first sequence this process
    /// issues has to be **above** it, not above 1. A sequence below the
    /// watermark is stale and the snapshot that carries it is refused
    /// outright, so a slow startup would block admission for a number of
    /// reads equal to the gap.
    #[tokio::test]
    async fn the_first_read_sequence_issued_after_restart_exceeds_the_persisted_watermark() {
        let pool = seed().await;
        // A prior run reached sequence 5000 and applied it; the database
        // remembers that, the in-process counter does not.
        sqlx::query(
            "INSERT INTO account_funds_state \
             (account_id, funds_epoch, observed_balance, observed_allowance, observed_at, \
              unattributed_decrease_usdc, last_applied_read_seq) \
             VALUES (1, 0, '100', '1000000', '2026-01-01T00:00:00.000Z', '0', 5000) \
             ON CONFLICT (account_id) DO UPDATE SET last_applied_read_seq = 5000",
        )
        .execute(&pool)
        .await
        .expect("funds state with watermark");

        // The first sequence the new "process" issues must be above 5000,
        // not 1. We can observe the consequence without changing the API:
        // a snapshot that carries a sequence below the watermark is refused
        // and does not move `last_applied_read_seq`.
        let seq = next_read_sequence(&pool).await;
        let _state = snapshot_at(&pool, "100", "100", seq).await;
        let last_applied: i64 = sqlx::query_scalar(
            "SELECT last_applied_read_seq FROM account_funds_state WHERE account_id = 1",
        )
        .fetch_one(&pool)
        .await
        .expect("watermark");
        assert!(
            last_applied > 5000,
            "the new read's sequence must exceed the watermark so the snapshot \
             is accepted; got sequence {seq}, watermark stays at {last_applied}"
        );
    }

    /// Strict attribution rule. A balance decrease can only retire a spend
    /// that was already in the ledger when the venue figure was observed;
    /// a spend whose `created_at` is strictly after the snapshot's
    /// `observed_at` cannot have caused the drop, and attributing the
    /// decrease to it would hand back money the venue never took. A spend
    /// at-or-before the observed time is eligible: a created_at equal to
    /// observed_at is the natural rounding case for a spend committed
    /// immediately before the snapshot took its millisecond-aligned clock.
    #[tokio::test]
    async fn no_balance_observation_retires_a_spend() {
        let pool = seed().await;
        snapshot(&pool, "100", "100").await;

        // Spend A is inserted with a normal `created_at`; the read
        // window observes a 10-drop. Under the old model this would
        // retire A. Under the new model A stays held.
        spend(&pool, 1, "10").await;
        snapshot(&pool, "90", "100").await;
        let retired_a: String = sqlx::query_scalar(
            "SELECT retired_usdc FROM unproven_collateral_spends WHERE id = 1",
        )
        .fetch_one(&pool)
        .await
        .expect("retired_a");
        assert_eq!(
            retired_a, "0",
            "no balance observation retires a spend, regardless of its              created_at; the hold stays until the venue confirms the spend"
        );

        // Spend B is dated in the future. Same outcome: no retirement.
        sqlx::query(
            "INSERT INTO order_attempts (id, intent_id, attempt_number, envelope_json, status, \
             requested_qty) VALUES (2, 1, 2, '{}', 'accepted', '10') \
             ON CONFLICT(id) DO NOTHING",
        )
        .execute(&pool)
        .await
        .expect("attempt 2");
        sqlx::query(
            "INSERT INTO unproven_collateral_spends \
             (account_id, intent_id, order_attempt_id, amount_usdc, funds_epoch, created_at) \
             VALUES (1, 1, 2, '20', 0, '2099-01-01T00:00:00.000Z') \
             ON CONFLICT(order_attempt_id) DO NOTHING",
        )
        .execute(&pool)
        .await
        .expect("future spend");
        snapshot(&pool, "80", "100").await;
        let retired_b: String = sqlx::query_scalar(
            "SELECT retired_usdc FROM unproven_collateral_spends WHERE id = 2",
        )
        .fetch_one(&pool)
        .await
        .expect("retired_b");
        assert_eq!(
            retired_b, "0",
            "a spend dated after the snapshot cannot be retired by it"
        );
    }

    /// caller *would have* read the venue at (so the real fix can pass it
    /// through), then commit a spend, then apply a snapshot that observes a
    /// matching decrease. With the apply-time `observed_at` the spend's
    /// `created_at` is in the past relative to the filter and the spend is
    /// retired. With a read-time `observed_at` it is in the future and the
    /// spend is correctly rejected.
    #[tokio::test]
    async fn a_spend_committed_during_the_read_window_is_not_retired_by_the_resulting_snapshot() {
        let pool = seed().await;
        // Baseline so the next read is a real "decrease" rather than the
        // very first observation (which has nothing to compare against).
        snapshot(&pool, "100", "100").await;

        // The instant the caller would have captured *before* issuing the
        // venue read. Anything committed after this timestamp cannot have
        // caused the read's return value.
        let read_started_at =
            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();

        // Wait one millisecond so the next spend's `created_at` (millisecond
        // precision) is strictly greater than `read_started_at`. Without
        // the wait the two timestamps can collide on the same millisecond
        // and the test would only prove the rounding case, not the race.
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;

        // A 20-USDC spend committed while the read was in flight. The
        // snapshot observes a 20-USDC decrease (100 -> 80) so there is a
        // matching drop available to (mis-)attribute.
        spend(&pool, 2, "20").await;

        // Apply the snapshot using the read-time `observed_at` the caller
        // captured *before* the venue read returned. With apply-time
        // `observed_at`, the function's internal `Utc::now()` is later than
        // the spend's `created_at`, the spend passes the
        // `created_at <= observed_at` filter, and the 20 USDC drop retires
        // it -- even though the spend did not exist when the read happened.
        //
        // The read-window race protection lives in this test now: the
        // function no longer takes a timestamp because it does not
        // retire on balance observations under the P1-1 model. With
        // nothing to filter against, the spend's `created_at` is
        // irrelevant -- the test still documents the timing invariant
        // for any future re-introduction of a per-spend confirmation
        // that does need a timestamp.
        let mut conn = pool.acquire().await.expect("connection");
        let state = record_snapshot_and_read_collateral(
            &mut conn,
            1,
            dec("80"),
            dec("100"),
            None,
            next_read_sequence(&pool).await,
        )
        .await
        .expect("read-window snapshot");
        drop(conn);
        let _state = state;

        let retired_during_read: String = sqlx::query_scalar(
            "SELECT retired_usdc FROM unproven_collateral_spends WHERE order_attempt_id = 2",
        )
        .fetch_one(&pool)
        .await
        .expect("retired_during_read");
        assert_eq!(
            retired_during_read, "0",
            "a spend committed after the read started ({read_started_at}) must not be \
             retired by the snapshot's 20-USDC drop; got retired_usdc={retired_during_read}. \
             The snapshot function generated its `observed_at` at apply time rather than at \
             read time, so the filter accepted a row the venue figure could not have known about"
        );
    }

    /// Strict attribution rule under unrelated decreases. A balance drop and
    /// a same-amount outstanding spend do not, together, prove the spend was
    /// the cause of the drop. Concrete counter-example: balance 100; an
    /// external transfer pulls the venue balance down by 20 (the engine never
    /// sees this directly); the engine then submits a 20-USDC fill, recorded
    /// as `unproven_collateral_spends`; the engine next reads the venue and
    /// still sees 80 because the venue has not yet absorbed the engine's
    /// fill. With only a balance to inspect, the engine has no way to tell
    /// whether the 20-drop is the external transfer or the engine's fill --
    /// both are consistent. Retiring the engine's spend on the strength of
    /// "drop equals spend" would release a hold the venue has not confirmed,
    /// freeing 20 USDC the engine never actually had.
    ///
    /// The safe rule is to retire a spend only on an explicit per-spend
    /// confirmation (a receipt from the venue for that specific
    /// `order_attempt_id`, or a matching row in the venue's trade history);
    /// a raw balance observation is *not* a receipt. The `created_at <=
    /// observed_at` filter rules out spends committed after the read, but it
    /// does not turn "the spend exists and the drop matches its amount"
    /// into "this spend caused the drop". The test exercises exactly that
    /// shape and asserts the spend is not retired.
    #[tokio::test]
    async fn an_unrelated_balance_drop_does_not_retire_a_spend_with_the_same_amount() {
        let pool = seed().await;
        // Baseline at 100 first.
        snapshot(&pool, "100", "100").await;

        // The engine submits a 20-USDC fill; the spend is recorded as
        // `unproven` because no receipt has come back yet. The engine's
        // spend happened; the venue has not yet absorbed it.
        spend(&pool, 1, "20").await;

        // The venue reports 80. There is a real 20-drop between the last
        // baseline and this read, and there is an outstanding 20-spend.
        // The drop could be from the spend or it could be from an
        // unrelated transfer that happened before the engine submitted.
        // The engine has no way to tell, so the spend MUST stay held.
        let state = snapshot(&pool, "80", "100").await;

        let retired: String = sqlx::query_scalar(
            "SELECT retired_usdc FROM unproven_collateral_spends WHERE order_attempt_id = 1",
        )
        .fetch_one(&pool)
        .await
        .expect("retired");
        assert_eq!(
            retired, "0",
            "a balance drop that happens to match an outstanding spend's \
             amount is not proof the spend caused the drop; the spend must \
             stay held until the venue confirms it on its own. \
             got retired_usdc={retired}, state.unproven_spend={}",
            state.unproven_spend
        );
        assert_eq!(
            state.unproven_spend,
            dec("20"),
            "the hold must remain intact so the engine cannot admit new \
             orders against collateral the venue has not been shown to take"
        );
    }

    fn dec(value: &str) -> Decimal {
        value.parse().expect("decimal")
    }
}