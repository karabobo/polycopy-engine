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

use std::sync::atomic::{AtomicI64, Ordering};

use rust_decimal::Decimal;
use sqlx::{Row as _, SqliteConnection, SqlitePool};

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
    observed_at: &str,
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

    let (previous_balance, last_applied_seq) = match state {
        Some(row) => (
            row.get::<Option<String>, _>("observed_balance"),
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
            (None, 0i64)
        }
    };

    // Concurrent lanes read the venue independently, so two reads can be
    // applied out of order. An older read describes an earlier moment, so it
    // over-reports spendable funds and can manufacture or destroy a
    // decrease. A stale read is refused outright: it neither updates the
    // baseline nor contributes to retirement.
    let accepted = read_sequence >= last_applied_seq;

    if accepted {
        // Only a decrease can retire a spend, and only against spends that
        // were *already outstanding when the decrease was observed*. The
        // first observation has nothing to compare against and proves
        // nothing. Whatever cannot be attributed right now is dropped, never
        // banked: an unattributed decrease says nothing about a fill that has
        // not happened yet.
        let decrease = match previous_balance.as_deref() {
            Some(previous) => {
                let previous = parse_decimal(previous, "account_funds_state.observed_balance")?;
                (previous - balance).max(Decimal::ZERO)
            }
            None => Decimal::ZERO,
        };
        // The "observed at" time the venue figure is anchored to. A spend
        // whose `created_at` is later than this could not have caused the
        // decrease and is not eligible for attribution. The caller captures
        // this timestamp *before* issuing the venue read (the actual
        // network round-trip happens in `collateral_balance_strict`), so a
        // spend committed by another writer during the read window has
        // `created_at > observed_at` and is correctly rejected. Capturing
        // it inside this function would mean `observed_at` is generated
        // *after* the read returned -- still past any spend committed
        // during the window, so the filter would admit it. The format is
        // the SQLite `strftime('%Y-%m-%dT%H:%M:%fZ', 'now')` literal `Z`
        // (which sorts lexicographically after `+00:00`); the caller uses
        // the exact same format so the `<=` comparison is well-defined.
        let unattributed = retire_unproven_with_decrease(
            conn,
            account_id,
            decrease,
            observed_at,
        )
        .await?;

        // One venue read is applied twice: once as the candidate that sizing
        // was built from, and again inside the admission transaction. The
        // second pass sees no decrease, because the first already moved the
        // baseline, so writing its zero here would erase the record of the
        // decrease an operator needs to see. The column therefore keeps the
        // most recent non-zero value rather than the most recent pass.
        sqlx::query(
            "UPDATE account_funds_state SET funds_epoch = funds_epoch + 1, \
             observed_balance = ?, observed_allowance = ?, \
             unattributed_decrease_usdc = CASE WHEN ? = 1 THEN ? \
             ELSE unattributed_decrease_usdc END, \
             last_applied_read_seq = ?, \
             observed_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE account_id = ?",
        )
        .bind(balance.to_string())
        .bind(allowance.to_string())
        .bind(i64::from(!unattributed.is_zero()))
        .bind(unattributed.to_string())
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

/// Releases unproven spends oldest-first, but only up to the observed
/// decrease. Partial retirement is deliberate: a decrease that covers half a
/// spend retires half of it, because retiring the whole row would hand back
/// money the venue was never shown to take.
///
/// A spend whose `created_at` is strictly after `observed_at` cannot have
/// caused this snapshot's drop and is not eligible. The filter rejects rows
/// that were not in the table when the venue figure was observed, even if the
/// SQL transaction happens to see them. Equality is allowed: a `created_at`
/// equal to `observed_at` is the natural rounding case for a spend committed
/// immediately before the snapshot's millisecond-aligned clock.
async fn retire_unproven_with_decrease(
    conn: &mut SqliteConnection,
    account_id: i64,
    mut decrease: Decimal,
    observed_at: &str,
) -> Result<Decimal, ExecuteError> {
    if decrease <= Decimal::ZERO {
        return Ok(Decimal::ZERO);
    }
    let rows: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT id, amount_usdc, retired_usdc FROM unproven_collateral_spends \
         WHERE account_id = ? AND created_at <= ? \
         ORDER BY created_at, id",
    )
    .bind(account_id)
    .bind(observed_at)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_error)?;

    for (id, amount, retired) in rows {
        if decrease <= Decimal::ZERO {
            break;
        }
        let amount = parse_decimal(&amount, "unproven_collateral_spends.amount_usdc")?;
        let retired = parse_decimal(&retired, "unproven_collateral_spends.retired_usdc")?;
        let outstanding = amount - retired;
        if outstanding <= Decimal::ZERO {
            continue;
        }
        let applied = outstanding.min(decrease);
        let new_retired = retired + applied;
        decrease -= applied;
        sqlx::query("UPDATE unproven_collateral_spends SET retired_usdc = ? WHERE id = ?")
            .bind(new_retired.to_string())
            .bind(id)
            .execute(&mut *conn)
            .await
            .map_err(db_error)?;
    }
    // Whatever decrease could not be matched to a spend outstanding *now* is
    // reported and dropped. It is not banked for later: a decrease nobody
    // claimed is evidence about nothing, and spending it against a future
    // fill is exactly the over-commitment this protocol exists to prevent.
    Ok(decrease)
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
        // Existing tests are not about the read-window race; capturing
        // `observed_at` at call time is the equivalent of the old
        // apply-time semantics. Tests that need to control it (the
        // P2-5 read-window test) call `record_snapshot_and_read_collateral`
        // directly.
        let observed_at = now_observed_at();
        snapshot_at_with_observed_at(pool, balance, allowance, read_sequence, &observed_at).await
    }

    async fn snapshot_at_with_observed_at(
        pool: &SqlitePool,
        balance: &str,
        allowance: &str,
        read_sequence: i64,
        observed_at: &str,
    ) -> CollateralState {
        let mut conn = pool.acquire().await.expect("connection");
        let state = record_snapshot_and_read_collateral(
            &mut conn,
            1,
            balance.parse().expect("decimal"),
            allowance.parse().expect("decimal"),
            None,
            read_sequence,
            observed_at,
        )
        .await;
        drop(conn);
        state.expect("snapshot")
    }

    fn now_observed_at() -> String {
        chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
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

    #[tokio::test]
    async fn only_an_observed_decrease_retires_a_spend_and_only_the_observed_part() {
        let pool = seed().await;
        spend(&pool, 1, "10").await;
        snapshot(&pool, "100", "100").await;

        // The venue has absorbed 4 of the 10: exactly 4 comes back.
        let state = snapshot(&pool, "96", "100").await;
        assert_eq!(state.unproven_spend, dec("6"));
        assert_eq!(state.available, dec("90"));

        // An increase is never evidence of absorption.
        let state = snapshot(&pool, "500", "500").await;
        assert_eq!(state.unproven_spend, dec("6"));
    }

    /// A decrease that no spend claimed is evidence about nothing. Spending it
    /// against a *later* fill is precisely how a stale venue reading becomes
    /// an over-commitment: the balance fell for an unrelated reason, bankrolled
    /// credit was kept, and the next order was admitted against a figure the
    /// venue never confirmed.
    #[tokio::test]
    async fn an_unattributed_decrease_is_never_spent_against_a_later_fill() {
        let pool = seed().await;
        snapshot(&pool, "100", "100").await;

        // The account falls from 100 to 80 for a reason this engine did not
        // record a spend for. Nothing is outstanding, so this decrease cannot
        // be attributed to anything.
        snapshot(&pool, "80", "100").await;

        // A new fill of 20 happens. The venue still reports 80, because it has
        // not absorbed this spend yet.
        spend(&pool, 1, "20").await;
        let state = snapshot(&pool, "80", "100").await;
        assert_eq!(
            state.unproven_spend,
            dec("20"),
            "the earlier decrease must not retire a spend that had not happened \
             when the decrease was observed"
        );
        assert_eq!(state.available, dec("60"), "80 reported, 20 still held");

        // Only once the venue is observed to fall by this spend's own amount
        // does the hold come back.
        let state = snapshot(&pool, "60", "100").await;
        assert_eq!(state.unproven_spend, dec("0"));
        assert_eq!(state.available, dec("60"));
    }

    /// Two lanes read the venue independently. A read issued earlier can return
    /// later, and applying it would both over-report funds and invent a
    /// decrease.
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
    async fn a_spend_created_after_the_snapshot_observation_is_never_retired_by_it() {
        let pool = seed().await;
        // Establish a baseline at 100 first, otherwise the 100 -> 90 read
        // below is a "first observation" with decrease 0 and nothing to
        // retire.
        snapshot(&pool, "100", "100").await;

        // Spend A pre-exists the next snapshot. A 10-decrease at the venue
        // retires it: A is the only spend, and its `created_at` is in the
        // past.
        spend(&pool, 1, "10").await;
snapshot(&pool, "90", "100").await;
        let retired: String =
            sqlx::query_scalar("SELECT retired_usdc FROM unproven_collateral_spends WHERE id = 1")
                .fetch_one(&pool)
                .await
                .expect("retired");
        assert_eq!(
            retired, "10",
            "a pre-existing spend is retired by a matching decrease"
        );

        // Spend B is dated in the future, i.e. it cannot have existed when
        // the upcoming snapshot was taken. The current snapshot observes
        // a 20-decrease (100 -> 80). Without a strict `created_at <
        // observed_at` filter, the code retires B and reports a 20-unproven
        // floor it has not earned.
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
        let retired_b: String =
            sqlx::query_scalar("SELECT retired_usdc FROM unproven_collateral_spends WHERE id = 2")
                .fetch_one(&pool)
                .await
                .expect("retired_b");
        assert_eq!(
            retired_b, "0",
            "a spend dated after the snapshot cannot be retired by it"
        );
    }

    /// Real read-window race. The 2099-dated test above proves the comparator
    /// excludes rows dated far in the future; it does not prove the comparator
    /// excludes rows dated **during the read**. The read and the apply do not
    /// happen at the same instant: the snapshot function takes the venue
    /// figure as an argument, but in the live path that argument is filled by
    /// a network call (`collateral_balance_strict().await`), and another
    /// writer can commit a spend between the call returning and the snapshot
    /// transaction committing. The bug is that the snapshot function uses a
    /// freshly-generated `Utc::now()` for its `observed_at` filter; that
    /// timestamp is at apply time, not at read time, so any spend committed
    /// during the read window has `created_at` earlier than `observed_at`
    /// and is incorrectly retired by a balance drop it had nothing to do with.
    ///
    /// This test reproduces the race in unit form: capture the moment the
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
        snapshot_at_with_observed_at(
            &pool,
            "80",
            "100",
            next_read_sequence(&pool).await,
            &read_started_at,
        )
        .await;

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