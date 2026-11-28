//! FUND-10: venue-authoritative cash snapshots for BUY admission.
//!
//! This module owns the *second* funding authority that the engine may use
//! for an account, and it is deliberately a different kind of authority from
//! the shared (chain-funded) ledger:
//!
//! * The shared ledger proves a cash baseline from chain evidence and debits
//!   it with confirmed receipts. It needs RPC endpoints.
//! * This module trusts the venue's own collateral balance/allowance. A BUY
//!   sizes itself against an *account-wide durable snapshot* that a bounded
//!   background worker keeps fresh, minus the spends that snapshot has not
//!   yet been shown to contain.
//!
//! The two authorities are mutually exclusive for one account (see
//! [`crate::copytrading::setup`], which refuses to enable this mode for an
//! enrolled account). No account is migrated between them automatically.
//!
//! ## The trust boundary
//!
//! ADR 0003 accepts the venue's balance/allowance freshness and its final
//! funds check as authoritative. This module implements exactly that and
//! nothing stronger:
//!
//! * A pending spend is retired only when **authenticated exact-trade
//!   confirmation** covers it *and* a venue snapshot was **issued strictly
//!   after** that confirmation.
//! * A snapshot issued *before* a spend was recorded can never retire it,
//!   even if the response arrives afterwards. That is why the *issued*
//!   sequence is persisted before the network call and is not merely the
//!   *applied* one.
//! * Nothing here proves that two venue endpoints are linearizable, and
//!   nothing here claims that a later scalar balance response proves
//!   per-trade visibility. The local sequence orders *this client's*
//!   requests only.
//! * A failed snapshot is never a zero balance and never new authority.
//!   A cold, stale or errored cache produces a *recoverable* not-admitted
//!   outcome, never a synchronous venue fallback and never a database-error
//!   fuse.
//!
//! ## Durability
//!
//! Every amount is a decimal string computed in Rust; SQLite REAL arithmetic
//! is never used for money. A spend record, a receipt accounting transition
//! and a confirmation all happen inside the caller's write transaction, and a
//! snapshot adoption advances the covered watermarks in the same single
//! writer transaction that stores the observation. A failed transaction
//! changes neither.

use std::sync::atomic::{AtomicI64, Ordering};

use rust_decimal::Decimal;
use sqlx::{SqliteConnection, SqlitePool};

/// Compatibility path for process startup and paused-fuse cache warmup.
#[cfg(feature = "execute")]
pub use super::persistent::cash_startup as startup;

/// The bounded background worker and the authenticated exact-trade
/// confirmation.
#[cfg(feature = "execute")]
#[path = "venue_cash_cache/worker.rs"]
pub mod worker;

#[cfg(feature = "execute")]
pub use worker::request_refresh;

/// Default background refresh cadence when the mode is enabled without an
/// explicit cadence.
pub const DEFAULT_REFRESH_INTERVAL_MS: i64 = 2_000;

/// Default maximum age of an adopted snapshot when the mode is enabled
/// without an explicit bound.
pub const DEFAULT_MAX_AGE_MS: i64 = 10_000;

/// Longest accepted refresh cadence (one hour).
pub const MAX_REFRESH_INTERVAL_MS: i64 = 3_600_000;

/// Longest accepted maximum snapshot age (one day).
pub const MAX_MAX_AGE_MS: i64 = 86_400_000;

/// The two freshness settings of the venue cash cache.
///
/// They are *freshness* settings, not financial limits: the per-order cap,
/// the rolling budgets and the fuse are unchanged by this mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VenueCashCacheSettings {
    /// How often the background worker asks the venue for a fresh snapshot.
    pub refresh_interval_ms: i64,
    /// How long an adopted snapshot may still be used for admission.
    pub max_age_ms: i64,
}

/// Resolves the effective settings, applying the documented defaults.
///
/// Returns the reason as text so the operator panel can show it in the same
/// shape as its other messages.
pub fn resolve_settings(
    refresh_interval_ms: Option<i64>,
    max_age_ms: Option<i64>,
) -> Result<VenueCashCacheSettings, String> {
    let refresh_interval_ms = refresh_interval_ms.unwrap_or(DEFAULT_REFRESH_INTERVAL_MS);
    let max_age_ms = max_age_ms.unwrap_or(DEFAULT_MAX_AGE_MS);
    if refresh_interval_ms <= 0 || refresh_interval_ms > MAX_REFRESH_INTERVAL_MS {
        return Err(format!(
            "venue_cash_cache refresh_interval_seconds must be between 1 and {}",
            MAX_REFRESH_INTERVAL_MS / 1000
        ));
    }
    if max_age_ms <= 0 || max_age_ms > MAX_MAX_AGE_MS {
        return Err(format!(
            "venue_cash_cache max_snapshot_age_seconds must be between 1 and {}",
            MAX_MAX_AGE_MS / 1000
        ));
    }
    // A cadence that cannot refresh before the maximum age would let the
    // cache expire between two refreshes and stall admission by design.
    if max_age_ms <= refresh_interval_ms {
        return Err(
            "venue_cash_cache max_snapshot_age_seconds must be greater than refresh_interval_seconds"
                .to_owned(),
        );
    }
    Ok(VenueCashCacheSettings {
        refresh_interval_ms,
        max_age_ms,
    })
}

/// The settings of one account, or `None` when the mode is not enabled for
/// it. An absent column and an explicit `false` both mean "off"; the mode is
/// opt-in and its absence preserves the previous behaviour exactly.
pub async fn load_settings(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<Option<VenueCashCacheSettings>, String> {
    let row: Option<(Option<i64>, Option<i64>, Option<i64>)> = sqlx::query_as(
        "SELECT venue_cash_cache_enabled, venue_cash_cache_refresh_interval_ms, \
         venue_cash_cache_max_age_ms FROM accounts WHERE id = ?",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    let Some((enabled, refresh, max_age)) = row else {
        return Ok(None);
    };
    if enabled.unwrap_or(0) == 0 {
        return Ok(None);
    }
    resolve_settings(refresh, max_age).map(Some)
}

/// The current process's cash-cache session identity.
///
/// The ledger records it, so a restart or a second engine cannot keep using
/// another process's observation however recent its timestamp is. It is
/// synthetic (pid plus a start timestamp), never a credential.
pub fn process_session() -> &'static str {
    static SESSION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    SESSION.get_or_init(|| {
        format!(
            "{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        )
    })
}

/// Monotonic local sequence for venue cash snapshots.
///
/// It orders *this client's requests*. It is not a server ordering and it is
/// not a settlement proof.
static SEQUENCE: AtomicI64 = AtomicI64::new(1);

fn next_sequence(floor: i64) -> i64 {
    let next = SEQUENCE.fetch_add(1, Ordering::SeqCst) + 1;
    if next > floor {
        return next;
    }
    // A previous process (or another lane) already used this range. Raise
    // the counter above the persisted floor and hand out a fresh number.
    SEQUENCE.fetch_max(floor + 1, Ordering::SeqCst);
    let bumped = SEQUENCE.fetch_add(1, Ordering::SeqCst) + 1;
    if bumped > next {
        bumped
    } else {
        floor + 1
    }
}

/// A snapshot request that has been *issued* but not yet observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotRequest {
    /// The local sequence of this request.
    pub seq: i64,
    /// When the request was issued, in milliseconds since the epoch.
    ///
    /// Freshness is bounded from this instant, so a slow response cannot
    /// gain a fresh lifetime by arriving late.
    pub issued_at_ms: i64,
}

/// What a snapshot adoption did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Adoption {
    /// The observation was adopted and the given amount of pending spend was
    /// retired by it.
    Applied { retired_usdc: Decimal },
    /// The observation was refused. The stored state is unchanged.
    Rejected(String),
}

/// The account-wide cash the cache believes is available right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheAvailability {
    /// `min(balance, allowance)` of the adopted observation.
    pub snapshot_min: Decimal,
    /// Outstanding responsibilities subtracted from the snapshot.
    pub held: Decimal,
    /// What a BUY may still commit.
    pub available: Decimal,
    /// The sequence of the adopted observation.
    pub last_applied_seq: i64,
}

/// Why the cache cannot admit an order right now.
///
/// Every variant is *recoverable*: the background worker refreshes, and the
/// caller must not fall back to a synchronous venue read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheNotReady {
    /// No observation has been adopted yet.
    Cold,
    /// The adopted observation is older than the configured maximum age.
    Stale,
    /// The adopted observation belongs to a previous process generation.
    ProcessChanged,
}

impl CacheNotReady {
    pub fn as_str(self) -> &'static str {
        match self {
            CacheNotReady::Cold => "venue cash cache has no observation yet",
            CacheNotReady::Stale => "venue cash cache observation is stale",
            CacheNotReady::ProcessChanged => {
                "venue cash cache observation belongs to another process"
            }
        }
    }
}

/// The outcome of asking the cache for admission funds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheAdmission {
    Ready(CacheAvailability),
    NotReady(CacheNotReady),
}

/// Issues a snapshot request and persists its sequence **before** any network
/// call happens.
///
/// The persisted `last_issued_seq` is what stops an in-flight request from
/// retiring a spend that was recorded after the request went out.
pub async fn issue_snapshot_request(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<SnapshotRequest, String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let row: Option<(i64, i64)> = sqlx::query_as(
        "SELECT last_issued_seq, last_applied_seq FROM venue_cash_cache_state WHERE account_id=?",
    )
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db)?;
    let (last_issued, last_applied) = row.unwrap_or((0, 0));
    let seq = next_sequence(last_issued.max(last_applied));
    let issued_at_ms = chrono::Utc::now().timestamp_millis();
    sqlx::query(
        "INSERT INTO venue_cash_cache_state (account_id, process_session, last_issued_seq, last_applied_seq) \
         VALUES (?, ?, ?, 0) \
         ON CONFLICT (account_id) DO UPDATE SET process_session = excluded.process_session, \
         observed_balance = CASE WHEN venue_cash_cache_state.process_session = excluded.process_session THEN observed_balance ELSE NULL END, \
         observed_allowance = CASE WHEN venue_cash_cache_state.process_session = excluded.process_session THEN observed_allowance ELSE NULL END, \
         last_issued_seq = excluded.last_issued_seq",
    )
    .bind(account_id)
    .bind(process_session())
    .bind(seq)
    .execute(&mut *tx)
    .await
    .map_err(db)?;
    tx.commit().await.map_err(db)?;
    Ok(SnapshotRequest { seq, issued_at_ms })
}

/// Adopts one observed venue snapshot.
///
/// The observation and every eligible covered watermark advance in the same
/// writer transaction: a failure changes neither. Older responses, a
/// response from another process generation, and a response that is already
/// older than the configured maximum age are refused outright.
pub async fn adopt_snapshot(
    pool: &SqlitePool,
    account_id: i64,
    request: &SnapshotRequest,
    balance: Decimal,
    allowance: Decimal,
    now_ms: i64,
) -> Result<Adoption, String> {
    if balance < Decimal::ZERO || allowance < Decimal::ZERO {
        return Err("venue reported a negative collateral figure".into());
    }
    let settings = load_settings(pool, account_id)
        .await?
        .ok_or_else(|| "venue cash cache is not enabled for this account".to_owned())?;
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let row: Option<(String, i64, i64, i64)> = sqlx::query_as(
        "SELECT process_session, last_issued_seq, last_applied_seq, observed_issued_at_ms \
         FROM venue_cash_cache_state WHERE account_id=?",
    )
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db)?;
    let Some((session, last_issued, last_applied, _observed_at)) = row else {
        tx.rollback().await.map_err(db)?;
        return Ok(Adoption::Rejected(
            "no venue cash cache state for this account".to_owned(),
        ));
    };
    if session != process_session() {
        tx.rollback().await.map_err(db)?;
        return Ok(Adoption::Rejected(
            "venue cash snapshot belongs to another process generation".to_owned(),
        ));
    }
    if request.seq > last_issued {
        tx.rollback().await.map_err(db)?;
        return Ok(Adoption::Rejected(
            "venue cash snapshot was never issued by this process".to_owned(),
        ));
    }
    if request.seq <= last_applied {
        tx.rollback().await.map_err(db)?;
        return Ok(Adoption::Rejected(
            "venue cash snapshot is older than the adopted observation".to_owned(),
        ));
    }
    // Freshness is bounded from the request's start. A slow response that
    // arrives after the maximum age is stale at the moment it lands.
    if request.issued_at_ms + settings.max_age_ms <= now_ms {
        tx.rollback().await.map_err(db)?;
        return Ok(Adoption::Rejected(
            "venue cash snapshot is older than the maximum snapshot age".to_owned(),
        ));
    }

    sqlx::query(
        "UPDATE venue_cash_cache_state SET observed_balance = ?, observed_allowance = ?, \
         observed_issued_at_ms = ?, last_applied_seq = ? WHERE account_id = ?",
    )
    .bind(balance.to_string())
    .bind(allowance.to_string())
    .bind(request.issued_at_ms)
    .bind(request.seq)
    .bind(account_id)
    .execute(&mut *tx)
    .await
    .map_err(db)?;

    // Retire only the confirmed amount of a spend whose confirmation floor
    // is strictly below this snapshot's sequence. A request that was already
    // in flight when the fact was recorded cannot retire it, and a newer
    // partial fill or a late fee increase keeps its own floor.
    let mut retired = Decimal::ZERO;
    let rows: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT id, confirmed_usdc, covered_usdc FROM venue_cash_pending_spends \
         WHERE account_id = ? AND confirmed_usdc != covered_usdc AND retire_seq_floor < ?",
    )
    .bind(account_id)
    .bind(request.seq)
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    for (id, confirmed, covered) in rows {
        let confirmed = parse_decimal(&confirmed)?;
        let covered = parse_decimal(&covered)?;
        if confirmed <= covered {
            continue;
        }
        let delta = confirmed - covered;
        sqlx::query(
            "UPDATE venue_cash_pending_spends SET covered_usdc = ?, covered_seq = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
        )
        .bind(confirmed.to_string())
        .bind(request.seq)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        retired += delta;
    }
    tx.commit().await.map_err(db)?;
    Ok(Adoption::Applied {
        retired_usdc: retired,
    })
}

/// Records that the background worker failed to refresh or confirm.
///
/// A failure is diagnostic only: it never writes a balance, never clears a
/// held spend and never grants authority.
pub async fn record_failure(
    pool: &SqlitePool,
    account_id: i64,
    reason: &str,
    now_ms: i64,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO venue_cash_cache_state (account_id, last_failure_reason, last_failure_at_ms) \
         VALUES (?, ?, ?) ON CONFLICT (account_id) DO UPDATE SET \
         last_failure_reason = excluded.last_failure_reason, last_failure_at_ms = excluded.last_failure_at_ms",
    )
    .bind(account_id)
    .bind(reason)
    .bind(now_ms)
    .execute(pool)
    .await
    .map_err(db)?;
    Ok(())
}

/// The cash the cache would admit against, or `None` when the mode is off
/// for this account.
///
/// The caller must call this **inside** its admission transaction: the
/// availability is derived from the reservations and pending spends of the
/// same write lock that persists the decision, and the freshness check is
/// re-evaluated after the lock was acquired. A lock wait that crosses the
/// freshness deadline therefore refuses the order instead of admitting it
/// against an expired observation.
pub async fn admission_with_conn(
    conn: &mut SqliteConnection,
    account_id: i64,
    exclude_intent_id: Option<i64>,
    now_ms: i64,
) -> Result<Option<CacheAdmission>, String> {
    let settings: Option<(Option<i64>, Option<i64>, Option<i64>)> = sqlx::query_as(
        "SELECT venue_cash_cache_enabled, venue_cash_cache_refresh_interval_ms, \
         venue_cash_cache_max_age_ms FROM accounts WHERE id = ?",
    )
    .bind(account_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    let Some((enabled, refresh, max_age)) = settings else {
        return Ok(None);
    };
    if enabled.unwrap_or(0) == 0 {
        return Ok(None);
    }
    let settings = resolve_settings(refresh, max_age)?;

    type ObservationRow = (String, i64, Option<String>, Option<String>, i64);
    let row: Option<ObservationRow> = sqlx::query_as(
        "SELECT process_session, last_applied_seq, observed_balance, observed_allowance, \
         observed_issued_at_ms FROM venue_cash_cache_state WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    let Some((session, last_applied_seq, balance, allowance, observed_issued_at_ms)) = row else {
        return Ok(Some(CacheAdmission::NotReady(CacheNotReady::Cold)));
    };
    if session != process_session() {
        return Ok(Some(CacheAdmission::NotReady(
            CacheNotReady::ProcessChanged,
        )));
    }
    let (Some(balance), Some(allowance)) = (balance, allowance) else {
        return Ok(Some(CacheAdmission::NotReady(CacheNotReady::Cold)));
    };
    if observed_issued_at_ms + settings.max_age_ms <= now_ms {
        return Ok(Some(CacheAdmission::NotReady(CacheNotReady::Stale)));
    }
    let snapshot_min = parse_decimal(&balance)?.min(parse_decimal(&allowance)?);
    let held = held_amount_with_conn(conn, account_id, exclude_intent_id).await?;
    Ok(Some(CacheAdmission::Ready(CacheAvailability {
        snapshot_min,
        held,
        available: (snapshot_min - held).max(Decimal::ZERO),
        last_applied_seq,
    })))
}

/// Recheck a prepared BUY inside the submit-marker transaction. Existing
/// accepted/uncertain orders keep their query-only recovery paths.
#[cfg(feature = "execute")]
pub async fn ensure_submit_with_conn(
    conn: &mut SqliteConnection,
    intent_id: i64,
) -> Result<(), String> {
    let (account, side): (i64, String) =
        sqlx::query_as("SELECT account_id,side FROM copy_intents WHERE id=?")
            .bind(intent_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db)?;
    if side != "BUY" {
        return Ok(());
    }
    match admission_with_conn(conn, account, None, chrono::Utc::now().timestamp_millis()).await? {
        None => Ok(()),
        Some(CacheAdmission::Ready(view)) if view.snapshot_min >= view.held => Ok(()),
        _ => Err(super::shared_funding::ADMISSION_CLOSED.to_owned()),
    }
}

/// The outstanding responsibilities of one account.
///
/// For every BUY intent the contribution is, while the intent is still
/// active, the **larger** of its fee-inclusive reservation and the spend it
/// has already accumulated. Taking the larger avoids charging the same money
/// twice (a reservation already contains the spend it will produce), and
/// taking the reservation while the order is in flight keeps a late receipt
/// from being spent twice. Once the intent is terminal the contribution is
/// the uncovered spend only.
async fn held_amount_with_conn(
    conn: &mut SqliteConnection,
    account_id: i64,
    exclude_intent_id: Option<i64>,
) -> Result<Decimal, String> {
    type ReservationRow = (i64, String, Option<String>, Option<String>, Option<String>);
    let reservations: Vec<ReservationRow> = sqlx::query_as(
        "SELECT id, reserved_qty, planned_price, planned_notional_usdc, planned_fee_usdc \
         FROM copy_intents WHERE account_id = ? AND side = 'BUY' \
         AND (status IN ('in_progress','needs_reconcile') OR EXISTS (SELECT 1 FROM order_attempts a \
         WHERE a.intent_id=copy_intents.id AND a.status IN ('prepared','submitting','uncertain','accepted'))) \
         AND id IS NOT (?2)",
    )
    .bind(account_id)
    .bind(exclude_intent_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db)?;

    type SpendRow = (i64, String, String, String, String);
    let spends: Vec<SpendRow> = sqlx::query_as(
        "SELECT intent_id, principal_usdc, fee_usdc, confirmed_usdc, covered_usdc \
         FROM venue_cash_pending_spends WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db)?;

    let mut spend_by_intent: std::collections::BTreeMap<i64, Decimal> =
        std::collections::BTreeMap::new();
    for (intent_id, principal, fee, confirmed, covered) in spends {
        let principal = parse_decimal(&principal)?;
        let fee = parse_decimal(&fee)?;
        let confirmed = parse_decimal(&confirmed)?;
        let covered = parse_decimal(&covered)?;
        let held = principal
            .checked_add(fee)
            .ok_or("venue cash pending spend overflow")?;
        let held = held.max(confirmed);
        let held = (held - covered).max(Decimal::ZERO);
        *spend_by_intent.entry(intent_id).or_insert(Decimal::ZERO) += held;
    }

    let mut total = Decimal::ZERO;
    let mut active_intents: std::collections::BTreeSet<i64> = std::collections::BTreeSet::new();
    for (intent_id, reserved_qty, planned_price, planned_notional, planned_fee) in &reservations {
        // An in-flight intent with no persisted decision yet holds nothing:
        // it has been claimed but not sized.
        let Some(planned_price) = planned_price.as_deref() else {
            continue;
        };
        let price = parse_decimal(planned_price)?;
        let reserved_qty = parse_decimal(reserved_qty)?;
        let notional = match planned_notional.as_deref() {
            Some(notional) => parse_decimal(notional)?,
            None => reserved_qty * price,
        };
        let fee = parse_decimal(planned_fee.as_deref().unwrap_or("0"))?;
        let reservation = notional
            .checked_add(fee)
            .ok_or("venue cash reservation overflow")?;
        let spend = spend_by_intent
            .get(intent_id)
            .copied()
            .unwrap_or(Decimal::ZERO);
        total += reservation.max(spend);
        active_intents.insert(*intent_id);
    }
    // Terminal intents no longer hold a reservation; their uncovered spend
    // still does.
    for (intent_id, spend) in spend_by_intent {
        if !active_intents.contains(&intent_id) {
            total += spend;
        }
    }
    Ok(total)
}

/// The money this account's cache still holds, when it is non-zero.
///
/// Turning the cache off hands BUY admission back to the synchronous venue
/// read, which knows nothing about pending spends or in-flight
/// reservations. Closing is therefore only allowed when nothing is held;
/// the caller refuses the change otherwise. A hold clears when its order is
/// terminal and a snapshot issued after its confirmation has covered it --
/// never on a timer and never by a manual number.
pub async fn held_before_close_with_conn(
    conn: &mut SqliteConnection,
    account_id: i64,
) -> Result<Option<Decimal>, String> {
    let held = held_amount_with_conn(conn, account_id, None).await?;
    Ok(if held > Decimal::ZERO {
        Some(held)
    } else {
        None
    })
}

/// Records a new confirmed spending fact for one attempt.
///
/// `principal_delta` and `fee_delta` are the *new* money this fact adds.
/// A repeated receipt adds nothing, so it never creates a second debit. The
/// highest issued snapshot sequence at this instant becomes the row's
/// retirement floor: a request that is already in flight cannot retire it.
pub async fn record_spend_with_conn(
    conn: &mut SqliteConnection,
    account_id: i64,
    attempt_id: i64,
    intent_id: i64,
    venue_order_id: Option<&str>,
    principal_delta: Decimal,
    fee_delta: Decimal,
) -> Result<(), String> {
    if principal_delta < Decimal::ZERO || fee_delta < Decimal::ZERO {
        return Err("venue cash spend delta must not be negative".into());
    }
    if principal_delta == Decimal::ZERO && fee_delta == Decimal::ZERO {
        // Nothing new happened: a replayed receipt creates no new debit.
        return Ok(());
    }
    let identity = format!("attempt:{}", attempt_id);
    let floor: i64 =
        sqlx::query_scalar("SELECT last_issued_seq FROM venue_cash_cache_state WHERE account_id=?")
            .bind(account_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db)?
            .unwrap_or(0);
    let existing: Option<(i64, String, String, i64)> = sqlx::query_as(
        "SELECT id, principal_usdc, fee_usdc, retire_seq_floor FROM venue_cash_pending_spends \
         WHERE account_id = ? AND order_identity = ?",
    )
    .bind(account_id)
    .bind(&identity)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    match existing {
        Some((id, principal, fee, existing_floor)) => {
            let principal = parse_decimal(&principal)? + principal_delta;
            let fee = parse_decimal(&fee)? + fee_delta;
            sqlx::query(
                "UPDATE venue_cash_pending_spends SET principal_usdc = ?, fee_usdc = ?, \
                 retire_seq_floor = ?, venue_order_id = COALESCE(venue_order_id, ?), \
                 fully_confirmed = 0, \
                 updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
            )
            .bind(principal.to_string())
            .bind(fee.to_string())
            .bind(existing_floor.max(floor))
            .bind(venue_order_id)
            .bind(id)
            .execute(&mut *conn)
            .await
            .map_err(db)?;
        }
        None => {
            sqlx::query(
                "INSERT INTO venue_cash_pending_spends \
                 (account_id, attempt_id, intent_id, order_identity, venue_order_id, \
                  principal_usdc, fee_usdc, retire_seq_floor) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(account_id)
            .bind(attempt_id)
            .bind(intent_id)
            .bind(&identity)
            .bind(venue_order_id)
            .bind(principal_delta.to_string())
            .bind(fee_delta.to_string())
            .bind(floor)
            .execute(&mut *conn)
            .await
            .map_err(db)?;
        }
    }
    Ok(())
}

/// Records an authenticated exact-trade confirmation for one attempt.
///
/// `confirmed_cumulative` is the cumulative confirmed amount (principal plus
/// fees) the evidence covers. An older confirmation never lowers it, so a
/// late partial fill or a late fee increase is never retired by an older
/// confirmation. The retirement floor rises with the fact, so only a
/// snapshot issued strictly afterwards may retire it.
pub async fn record_confirmation_with_conn(
    conn: &mut SqliteConnection,
    account_id: i64,
    attempt_id: i64,
    confirmed_cumulative: Decimal,
    version: i64,
) -> Result<(), String> {
    record_bounded_confirmation_with_conn(
        conn,
        account_id,
        attempt_id,
        confirmed_cumulative,
        version,
        QuantityCoverage::Unknown,
    )
    .await
}

/// Whether authenticated confirmed members cover the quantity a spend was
/// booked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuantityCoverage {
    /// The booked quantity is not known (legacy rows): the amount-only rule
    /// applies, exactly as before.
    Unknown,
    /// Confirmed members cover less than the booked quantity. The spend can
    /// never be fully confirmed, whatever the amount.
    Partial,
    /// Confirmed members cover exactly the booked quantity. The spend is
    /// fully confirmed, and a booked amount above the confirmed amount (for
    /// example a maker order booked at its signed limit that executed at a
    /// better price) is released down to the confirmed amount.
    Complete,
}

/// [`record_confirmation_with_conn`] with an explicit quantity verdict.
pub async fn record_bounded_confirmation_with_conn(
    conn: &mut SqliteConnection,
    account_id: i64,
    attempt_id: i64,
    confirmed_cumulative: Decimal,
    version: i64,
    coverage: QuantityCoverage,
) -> Result<(), String> {
    if confirmed_cumulative < Decimal::ZERO {
        return Err("venue cash confirmation must not be negative".into());
    }
    let identity = format!("attempt:{}", attempt_id);
    let floor: i64 =
        sqlx::query_scalar("SELECT last_issued_seq FROM venue_cash_cache_state WHERE account_id=?")
            .bind(account_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db)?
            .unwrap_or(0);
    let existing: Option<(i64, String, i64, i64)> = sqlx::query_as(
        "SELECT id, confirmed_usdc, confirmed_version, retire_seq_floor \
         FROM venue_cash_pending_spends WHERE account_id = ? AND order_identity = ?",
    )
    .bind(account_id)
    .bind(&identity)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    let Some((id, confirmed, confirmed_version, existing_floor)) = existing else {
        // A confirmation without a recorded spend has nothing to retire.
        return Ok(());
    };
    let confirmed = parse_decimal(&confirmed)?;
    let spend = sqlx::query_as::<_, (String, String, i64)>(
        "SELECT principal_usdc, fee_usdc, fully_confirmed FROM venue_cash_pending_spends WHERE id = ?",
    )
    .bind(id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    let principal = parse_decimal(&spend.0)?;
    let fee = parse_decimal(&spend.1)?;
    let recorded = principal + fee;
    // A complete-quantity confirmation below the booked amount releases the
    // over-reservation: the venue debited only the confirmed amount, so the
    // booked spend shrinks to it. This applies once, even when the confirmed
    // amount equals an earlier partial confirmation.
    let release =
        coverage == QuantityCoverage::Complete && confirmed_cumulative < recorded && spend.2 == 0;
    if confirmed_cumulative <= confirmed && !release {
        // An older or equal confirmation is a no-op: it never lowers the
        // confirmed amount and never raises the retirement floor.
        return Ok(());
    }
    // The confirmation covers the recorded spend only when it reaches the
    // whole of it -- and, when the booked quantity is known, only when the
    // confirmed members cover all of it. A partial confirmation leaves the
    // rest outstanding, and the background worker keeps looking for the
    // missing members.
    let fully_confirmed = match coverage {
        QuantityCoverage::Complete => 1i64,
        QuantityCoverage::Partial => 0i64,
        QuantityCoverage::Unknown => i64::from(confirmed_cumulative >= recorded),
    };
    let confirmed_cumulative = confirmed_cumulative.max(confirmed);
    let (principal, fee) = if release {
        // Keep the fee ceiling where it fits; the principal absorbs the rest.
        let fee = fee.min(confirmed_cumulative);
        (confirmed_cumulative - fee, fee)
    } else {
        (principal, fee)
    };
    sqlx::query(
        "UPDATE venue_cash_pending_spends SET confirmed_usdc = ?, confirmed_version = ?, \
         fully_confirmed = ?, retire_seq_floor = ?, principal_usdc = ?, fee_usdc = ?, \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
    )
    .bind(confirmed_cumulative.to_string())
    .bind(version.max(confirmed_version))
    .bind(fully_confirmed)
    .bind(existing_floor.max(floor))
    .bind(principal.to_string())
    .bind(fee.to_string())
    .bind(id)
    .execute(&mut *conn)
    .await
    .map_err(db)?;
    Ok(())
}

/// Initializes the durable cutover for an account that turns the mode on.
///
/// The cutover is a venue trust boundary, not an audit of history: it records
/// the instant from which pending spends are tracked, so a replay of a
/// pre-mode receipt creates no new deduction while a genuinely increased
/// late fact is still a new fact.
pub async fn bootstrap(pool: &SqlitePool, account_id: i64, now_ms: i64) -> Result<(), String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let row: Option<(i64, i64)> = sqlx::query_as(
        "SELECT last_issued_seq, cutover_at_ms FROM venue_cash_cache_state WHERE account_id=?",
    )
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db)?;
    match row {
        Some((last_issued, cutover_at_ms)) => {
            if cutover_at_ms == 0 {
                sqlx::query(
                    "UPDATE venue_cash_cache_state SET cutover_at_ms = ?, cutover_seq = ? WHERE account_id = ?",
                )
                .bind(now_ms)
                .bind(last_issued)
                .bind(account_id)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
            }
        }
        None => {
            sqlx::query(
                "INSERT INTO venue_cash_cache_state (account_id, cutover_at_ms, cutover_seq) \
                 VALUES (?, ?, 0)",
            )
            .bind(account_id)
            .bind(now_ms)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        }
    }
    tx.commit().await.map_err(db)?;
    Ok(())
}

/// Invalidates the cached process authority after a restart.
///
/// Every pending amount, every request sequence and every confirmation
/// watermark survives. Only the authority of the previous process's
/// observation is dropped, so the next process must take its own snapshot
/// before it may admit anything.
pub async fn invalidate_after_restart(pool: &SqlitePool, account_id: i64) -> Result<(), String> {
    sqlx::query(
        "UPDATE venue_cash_cache_state SET process_session = '', observed_balance = NULL, observed_allowance = NULL, last_applied_seq = last_issued_seq WHERE account_id = ?",
    )
    .bind(account_id)
    .execute(pool)
    .await
    .map_err(db)?;
    Ok(())
}

/// Everything an operator needs to see about the cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheDiagnostics {
    pub enabled: bool,
    pub refresh_interval_ms: i64,
    pub max_age_ms: i64,
    /// How old the adopted observation is, in milliseconds.
    pub cache_age_ms: i64,
    pub last_issued_seq: i64,
    pub last_applied_seq: i64,
    /// How many pending spends are still held.
    pub pending_count: i64,
    /// How much money the pending spends hold.
    pub pending_usdc: Decimal,
    /// The outstanding responsibility total.
    pub held_usdc: Decimal,
    /// What the cache would admit right now, if it is ready at all.
    pub available_usdc: Option<Decimal>,
    /// Why the cache cannot admit, when it cannot.
    pub freshness_reason: Option<String>,
    /// The last background failure reason, if any.
    pub failure_reason: Option<String>,
    /// The durable cutover instant, when the mode has been bootstrapped.
    pub cutover_at_ms: Option<i64>,
}

/// Reads the cache diagnostics of one account.
pub async fn diagnostics(
    pool: &SqlitePool,
    account_id: i64,
    now_ms: i64,
) -> Result<Option<CacheDiagnostics>, String> {
    let settings = load_settings(pool, account_id).await?;
    let Some(settings) = settings else {
        return Ok(None);
    };
    type DiagnosticRow = (
        String,
        i64,
        i64,
        Option<String>,
        Option<String>,
        i64,
        String,
        i64,
        i64,
    );
    let row: Option<DiagnosticRow> = sqlx::query_as(
        "SELECT process_session, last_issued_seq, last_applied_seq, observed_balance, \
             observed_allowance, observed_issued_at_ms, last_failure_reason, last_failure_at_ms, \
             cutover_at_ms FROM venue_cash_cache_state WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    let mut conn = pool.acquire().await.map_err(db)?;
    let held = held_amount_with_conn(&mut conn, account_id, None).await?;
    drop(conn);
    let pending: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT principal_usdc, fee_usdc, confirmed_usdc, covered_usdc \
         FROM venue_cash_pending_spends WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_all(pool)
    .await
    .map_err(db)?;
    let mut pending_count = 0i64;
    let mut pending_usdc = Decimal::ZERO;
    for (principal, fee, confirmed, covered) in pending {
        let principal = parse_decimal(&principal)?;
        let fee = parse_decimal(&fee)?;
        let confirmed = parse_decimal(&confirmed)?;
        let covered = parse_decimal(&covered)?;
        let held_amount = (principal + fee).max(confirmed);
        let uncovered = (held_amount - covered).max(Decimal::ZERO);
        if uncovered > Decimal::ZERO {
            pending_count += 1;
            pending_usdc += uncovered;
        }
    }
    let (
        session,
        last_issued_seq,
        last_applied_seq,
        balance,
        allowance,
        observed_issued_at_ms,
        failure,
        failure_at,
        cutover_at_ms,
    ) = row.unwrap_or_else(|| (String::new(), 0, 0, None, None, 0, String::new(), 0, 0));
    let cache_age_ms = if observed_issued_at_ms == 0 {
        -1
    } else {
        now_ms - observed_issued_at_ms
    };
    let mut freshness_reason = None;
    let mut available_usdc = None;
    if session != process_session() {
        freshness_reason = Some(CacheNotReady::ProcessChanged.as_str().to_owned());
    } else if balance.is_none() || allowance.is_none() {
        freshness_reason = Some(CacheNotReady::Cold.as_str().to_owned());
    } else if observed_issued_at_ms + settings.max_age_ms <= now_ms {
        freshness_reason = Some(CacheNotReady::Stale.as_str().to_owned());
    } else {
        let snapshot_min = parse_decimal(balance.as_deref().unwrap_or("0"))?
            .min(parse_decimal(allowance.as_deref().unwrap_or("0"))?);
        available_usdc = Some((snapshot_min - held).max(Decimal::ZERO));
    }
    Ok(Some(CacheDiagnostics {
        enabled: true,
        refresh_interval_ms: settings.refresh_interval_ms,
        max_age_ms: settings.max_age_ms,
        cache_age_ms,
        last_issued_seq,
        last_applied_seq,
        pending_count,
        pending_usdc,
        held_usdc: held,
        available_usdc,
        freshness_reason,
        failure_reason: if failure.is_empty() || failure_at == 0 {
            None
        } else {
            Some(failure)
        },
        cutover_at_ms: if cutover_at_ms == 0 {
            None
        } else {
            Some(cutover_at_ms)
        },
    }))
}

/// Records the confirmed spending fact of one receipt into the durable
/// pending-spend ledger.
///
/// The money is the receipt's confirmed principal plus its fee. When the
/// receipt carries no executed principal (a maker GTD), the attempt's
/// immutable signed maker price times the filled shares is used: a maker order
/// fills at its own limit, and for a taker order without a principal the
/// limit is a conservative ceiling. A fee that cannot be computed exactly
/// keeps the intent's recorded fee ceiling -- a missing fee is never
/// treated as zero.
///
/// Only the *new* money is recorded. A repeated receipt adds nothing, so it
/// creates no second debit, and an increased receipt adds exactly the
/// increase. This is what makes a pre-cutover replay harmless while a
/// genuinely increased late fact is still a new fact.
pub async fn record_receipt_spend_with_conn(
    conn: &mut SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    receipt: &crate::venue::OrderReceipt,
    accounted_filled_qty: Decimal,
) -> Result<(), String> {
    type IntentRow = (
        i64,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i64>,
    );
    let intent: Option<IntentRow> = sqlx::query_as(
        "SELECT account_id, side, planned_price, planned_fee_usdc, taker_fee_rate, \
         taker_fee_exponent FROM copy_intents WHERE id = ?",
    )
    .bind(intent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    let Some((account_id, side, planned_price, planned_fee_usdc, fee_rate, fee_exponent)) = intent
    else {
        return Ok(());
    };
    if side != "BUY" {
        // A SELL does not spend collateral. Its proceeds arrive through the
        // venue snapshot and never as an additional local credit.
        return Ok(());
    }
    let enabled: Option<i64> =
        sqlx::query_scalar("SELECT venue_cash_cache_enabled FROM accounts WHERE id = ?")
            .bind(account_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db)?;
    if enabled.unwrap_or(0) == 0 {
        return Ok(());
    }
    let attempt: Option<(Option<String>, String, Option<String>)> = sqlx::query_as(
        "SELECT venue_order_id, COALESCE(json_extract(envelope_json, '$.order_type'), ''), json_extract(envelope_json, '$.price') \
         FROM order_attempts WHERE id = ? AND intent_id = ?",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    let (venue_order_id, order_type, signed_price) = attempt.ok_or("receipt attempt is missing")?;

    let filled = receipt.filled_qty();
    if filled <= Decimal::ZERO {
        return Ok(());
    }
    let principal_total = match receipt.executed_principal() {
        Some(principal) => principal,
        None => {
            let price_source = if order_type == "GTD" {
                Some(
                    signed_price
                        .as_deref()
                        .ok_or("GTD receipt requires its signed attempt price")?,
                )
            } else {
                planned_price.as_deref()
            };
            let price = price_source
                .map(parse_decimal)
                .transpose()?
                .unwrap_or(Decimal::ZERO);
            price * filled
        }
    };
    let fee_total = match (fee_rate, fee_exponent) {
        (Some(rate), Some(exponent)) if order_type == "FAK" && principal_total > Decimal::ZERO => {
            let fees = crate::venue::fees::TakerFees {
                rate: rate
                    .parse()
                    .map_err(|_| "invalid taker fee rate".to_owned())?,
                exponent: u32::try_from(exponent)
                    .map_err(|_| "invalid taker fee exponent".to_owned())?,
            };
            fees.fee(filled, principal_total / filled)
                .map_err(|_| "invalid taker fee for the confirmed fill".to_owned())?
        }
        _ => planned_fee_usdc
            .as_deref()
            .map(parse_decimal)
            .transpose()?
            .unwrap_or(Decimal::ZERO),
    };
    // Persist cumulative money separately from quantities. A different average
    // execution price or a late fee cannot be allocated by the share delta.
    let prior: Option<(String, String)> = sqlx::query_as(
        "SELECT principal, fee FROM venue_cash_receipt_watermarks WHERE attempt_id=?",
    )
    .bind(attempt_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    let (previous_principal, previous_fee) = match prior {
        Some((principal, fee)) => (parse_decimal(&principal)?, parse_decimal(&fee)?),
        // An older partial replay must not establish a smaller legacy cash
        // baseline that a later identical full replay could debit again.
        None if accounted_filled_qty > filled => return Ok(()),
        None if accounted_filled_qty == filled => (principal_total, fee_total),
        // A legacy receipt lacks a cash watermark. If new shares arrive, keep
        // their entire observed cash responsibility rather than guessing the
        // old execution price. Identical legacy replay above adds no debit.
        None => (Decimal::ZERO, Decimal::ZERO),
    };
    let principal_delta = (principal_total - previous_principal).max(Decimal::ZERO);
    let fee_delta = (fee_total - previous_fee).max(Decimal::ZERO);
    sqlx::query(
        "INSERT INTO venue_cash_receipt_watermarks(attempt_id, principal, fee) VALUES(?,?,?) \
        ON CONFLICT(attempt_id) DO UPDATE SET principal=excluded.principal, fee=excluded.fee",
    )
    .bind(attempt_id)
    .bind(previous_principal.max(principal_total).to_string())
    .bind(previous_fee.max(fee_total).to_string())
    .execute(&mut *conn)
    .await
    .map_err(db)?;
    record_spend_with_conn(
        conn,
        account_id,
        attempt_id,
        intent_id,
        venue_order_id.as_deref(),
        principal_delta,
        fee_delta,
    )
    .await
}

pub(crate) fn parse_decimal(value: &str) -> Result<Decimal, String> {
    let value: Decimal = value
        .parse()
        .map_err(|_| "invalid venue cash decimal".to_owned())?;
    if value < Decimal::ZERO {
        return Err("negative venue cash amount".into());
    }
    Ok(value)
}

fn db(error: sqlx::Error) -> String {
    format!("venue cash cache database: {error}")
}
