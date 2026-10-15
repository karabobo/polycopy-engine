//! Account funding admission using the venue's strict collateral snapshot.
//! Active BUY reservations are re-read inside the decision transaction.
//! Completed fills are not deducted a second time from later venue balances.
//! This trusts venue balance/allowance and admission checks; it does not prove
//! settlement visibility or protect against an unseen external transfer.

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
    /// Venue-reported collateral less other active reservations.
    pub available: Decimal,
}

/// Records a strict venue read and returns what is safe to commit against it.
///
/// Called inside a short write transaction. Admission re-reads every other
/// active BUY reservation inside the transaction that persists its decision.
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
    // baseline nor changes the diagnostic decrease.
    let accepted = read_sequence >= last_applied_seq;

    if accepted {
        let decrease = match previous_balance.as_deref() {
            Some(previous) => {
                let previous = parse_decimal(previous, "account_funds_state.observed_balance")?;
                (previous - balance).max(Decimal::ZERO)
            }
            None => Decimal::ZERO,
        };
        // The first observation has nothing to compare against, so it
        // proves nothing and records nothing.
        let previous_decrease = previous_unattributed
            .as_deref()
            .map(|value| parse_decimal(value, "account_funds_state.unattributed_decrease_usdc"))
            .transpose()?
            .unwrap_or(Decimal::ZERO);
        // One venue read is applied twice: once as the candidate that
        // sizing was built from, and again inside the admission
        // transaction. The second pass sees no decrease, because the
        // first already moved the baseline, so recording that zero would
        // erase the only record an operator has that the balance moved.
        // The column therefore holds the most recent decrease *observed*,
        // replaced by the next one, and never spent.
        let recorded_decrease = if decrease > Decimal::ZERO {
            decrease
        } else {
            previous_decrease
        };

        sqlx::query(
            "UPDATE account_funds_state SET funds_epoch = funds_epoch + 1, \
             observed_balance = ?, observed_allowance = ?, \
             unattributed_decrease_usdc = ?, \
             last_applied_read_seq = ?, \
             observed_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE account_id = ?",
        )
        .bind(balance.to_string())
        .bind(allowance.to_string())
        .bind(recorded_decrease.to_string())
        .bind(read_sequence)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_error)?;
    }

    let reserved = sum_active_buy_reservation(conn, account_id, exclude_intent_id).await?;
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
        available: (snapshot_min - reserved).max(Decimal::ZERO),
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
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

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

    fn dec(value: &str) -> Decimal {
        value.parse().expect("decimal")
    }

    #[tokio::test]
    async fn the_allowance_bounds_what_a_large_balance_may_commit() {
        let pool = seed().await;
        let state = snapshot(&pool, "1000", "40").await;
        assert_eq!(state.snapshot_min, dec("40"));
        assert_eq!(state.available, dec("40"));
    }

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

    #[tokio::test]
    async fn a_late_old_read_cannot_replace_a_newer_snapshot() {
        let pool = seed().await;
        let early = next_read_sequence(&pool).await;
        let late = next_read_sequence(&pool).await;
        snapshot_at(&pool, "100", "100", late).await;
        let state = snapshot_at(&pool, "120", "120", early).await;
        assert_eq!(state.snapshot_min, dec("100"));
        assert_eq!(state.available, dec("100"));
    }
}
