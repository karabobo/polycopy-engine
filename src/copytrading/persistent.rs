//! Persistent live-copy safety state.
//!
//! This module is database-only. It owns the persistent-mode config row,
//! account fuse, and the account cumulative-turnover circuit-breaker
//! reservation that must be written in the same transaction that moves an
//! attempt to `submitting`.

use std::{collections::BTreeSet, env, fmt, sync::Arc, time::Duration};

use chrono::{DateTime, SecondsFormat, Utc};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

use crate::copytrading::{
    execute::finalize_receipt_with_conn,
    gate::SupervisorGate,
    orchestrate::{OrchestrateError, SubmitAttemptMarker},
};

pub const EXIT_LOCK_COLLISION: i32 = 20;
pub const EXIT_FUSE_OPEN: i32 = 21;
pub const EXIT_CONFIG: i32 = 22;
pub const EXIT_UNRESOLVED_RECOVERY: i32 = 23;
pub const EXIT_BUDGET_STATE: i32 = 24;
/// Startup could not reach the venue (transport failure, 5xx or 429) before
/// any order work began. Unlike 20-24 this is not in the unit's
/// `RestartPreventExitStatus`, so systemd retries it (OPS-04).
pub const EXIT_TRANSIENT_STARTUP: i32 = 25;

pub const EXECUTE_ENV: &str = "POLYCOPY_PERSISTENT_EXECUTE";
pub const ENGINE_EXECUTE_ENV: &str = "POLYCOPY_ENGINE_EXECUTE";
pub const ACCOUNT_ID_ENV: &str = "POLYCOPY_PERSISTENT_ACCOUNT_ID";
pub const ALLOWED_LEADERS_ENV: &str = "POLYCOPY_PERSISTENT_ALLOWED_LEADER_IDS";
pub const MAX_ORDER_NOTIONAL_ENV: &str = "POLYCOPY_PERSISTENT_MAX_ORDER_NOTIONAL";
/// Account-level cap on cumulative submitted notional inside
/// [`BUDGET_WINDOW_ENV`]. Settled fills intentionally remain counted until the
/// window rolls off, so this is a turnover circuit breaker, not an exposure or
/// available-collateral limit. Per-leader policies provide the ordinary,
/// shorter-window rate limits.
pub const ROLLING_BUDGET_ENV: &str = "POLYCOPY_PERSISTENT_ROLLING_BUDGET_USDC";
pub const BUDGET_WINDOW_ENV: &str = "POLYCOPY_PERSISTENT_BUDGET_WINDOW_SECONDS";
pub const TICK_SECONDS_ENV: &str = "POLYCOPY_PERSISTENT_TICK_SECONDS";
pub const DEFAULT_BACKFILL_SECONDS: u64 = 2;
pub const BACKFILL_SECONDS_ENV: &str = "POLYCOPY_PERSISTENT_BACKFILL_EVERY_SECONDS";

// Keep the established public paths while sharing validation bounds with
// configuration code that also builds without the execution feature.
pub use super::setup::{MAX_BUDGET_WINDOW_SECONDS, MIN_BUDGET_WINDOW_SECONDS};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistentRuntimeConfig {
    pub account_id: i64,
    pub enabled: bool,
    pub allowed_leader_ids: BTreeSet<i64>,
    pub max_order_notional: Decimal,
    pub rolling_budget: Decimal,
    pub budget_window: Duration,
    pub tick: Duration,
    pub backfill_every: Duration,
}

impl PersistentRuntimeConfig {
    pub fn from_env() -> Result<Self, PersistentError> {
        if env::var(ENGINE_EXECUTE_ENV).ok().as_deref() != Some("yes") {
            return Err(PersistentError::Config(format!(
                "{ENGINE_EXECUTE_ENV} must be set to the exact value yes"
            )));
        }
        if env::var(EXECUTE_ENV).ok().as_deref() != Some("yes") {
            return Err(PersistentError::Config(format!(
                "{EXECUTE_ENV} must be set to the exact value yes"
            )));
        }
        Self::from_values(
            parse_i64_env(ACCOUNT_ID_ENV)?,
            true,
            &required_env(ALLOWED_LEADERS_ENV)?,
            &required_env(MAX_ORDER_NOTIONAL_ENV)?,
            &required_env(ROLLING_BUDGET_ENV)?,
            parse_u64_env(BUDGET_WINDOW_ENV)?,
            parse_u64_env(TICK_SECONDS_ENV)?,
            if env::var_os(BACKFILL_SECONDS_ENV).is_none() {
                DEFAULT_BACKFILL_SECONDS
            } else {
                parse_u64_env(BACKFILL_SECONDS_ENV)?
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_values(
        account_id: i64,
        enabled: bool,
        allowed_leaders: &str,
        max_order_notional: &str,
        rolling_budget: &str,
        budget_window_seconds: u64,
        tick_seconds: u64,
        backfill_every_seconds: u64,
    ) -> Result<Self, PersistentError> {
        if account_id <= 0 {
            return Err(PersistentError::Config(
                "persistent account id must be positive".to_owned(),
            ));
        }
        let allowed_leader_ids = parse_allowed_leaders(allowed_leaders)?;
        let rolling_budget = parse_decimal(rolling_budget, ROLLING_BUDGET_ENV)?;
        if rolling_budget <= Decimal::ZERO {
            return Err(PersistentError::Config(
                "account cumulative-turnover circuit breaker must be greater than 0 USDC"
                    .to_owned(),
            ));
        }
        let max_order_notional = parse_decimal(max_order_notional, MAX_ORDER_NOTIONAL_ENV)?;
        if max_order_notional <= Decimal::ZERO {
            return Err(PersistentError::Config(format!(
                "per-order cap {} must be > 0 (account rolling budget {})",
                max_order_notional.normalize(),
                rolling_budget.normalize()
            )));
        }
        // The account's configured rolling budget is the only outer bound
        // on its per-order cap: a single order larger than the whole budget
        // window can never be admitted, whatever the per-order value says.
        if max_order_notional > rolling_budget {
            return Err(PersistentError::Config(format!(
                "per-order cap {} exceeds the account rolling budget {}",
                max_order_notional.normalize(),
                rolling_budget.normalize()
            )));
        }
        // This cap bounds cumulative turnover, not exposure: settled fills
        // retain their reservation until the window rolls off. A shorter
        // window makes it an account-level burst circuit breaker; 86,400
        // seconds makes it the account's 24-hour cumulative-turnover circuit
        // breaker. Per-leader policies normally carry the tighter rate limits.
        if !(MIN_BUDGET_WINDOW_SECONDS..=MAX_BUDGET_WINDOW_SECONDS)
            .contains(&budget_window_seconds)
        {
            return Err(PersistentError::Config(format!(
                "persistent budget window must be between {MIN_BUDGET_WINDOW_SECONDS} \
                 and {MAX_BUDGET_WINDOW_SECONDS} seconds"
            )));
        }
        if tick_seconds == 0 || backfill_every_seconds == 0 {
            return Err(PersistentError::Config(
                "persistent tick and backfill intervals must be positive".to_owned(),
            ));
        }
        Ok(Self {
            account_id,
            enabled,
            allowed_leader_ids,
            max_order_notional,
            rolling_budget,
            budget_window: Duration::from_secs(budget_window_seconds),
            tick: Duration::from_secs(tick_seconds),
            backfill_every: Duration::from_secs(backfill_every_seconds),
        })
    }

    pub fn allowed_leaders_text(&self) -> String {
        self.allowed_leader_ids
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(",")
    }
}

/// A submit marker that also honours the shared admission gate.
///
/// The gate is checked here, at the last step before the venue boundary, and
/// not only where the runner decided to dispatch. An order that has been
/// waiting on a token lock, a same-market lock or a collateral read has been
/// past the runner's decision point for an unbounded time; the only place that
/// still knows whether it may cross the boundary is here.
pub struct PersistentSubmitMarker<'a> {
    pub config: &'a PersistentRuntimeConfig,
    /// `None` only where there is no supervisor to report to (unit tests and
    /// operator tools that drive one deterministic submission).
    pub gate: Option<Arc<SupervisorGate>>,
}

/// Owned form of [`PersistentSubmitMarker`].
///
/// A lane task outlives the stack frame that started it, so the production
/// runner cannot borrow the runtime config out of `main`. Holding the same
/// validated values keeps the submit gate identical -- this is a lifetime
/// change only, never a second configuration source.
pub struct OwnedPersistentSubmitMarker {
    pub config: PersistentRuntimeConfig,
    pub gate: Option<Arc<SupervisorGate>>,
}

/// Refuses a submission whose supervisor has closed admission.
///
/// This is deliberately not an error the runner treats as a fault: nothing
/// crossed the network boundary and no budget reservation was taken, so the
/// attempt closes out and the intent stays runnable for the next cycle.
fn admission_is_closed(gate: Option<&Arc<SupervisorGate>>) -> bool {
    gate.is_some_and(|gate| !gate.admission_is_open())
}

impl SubmitAttemptMarker for OwnedPersistentSubmitMarker {
    fn allows_repricing(&self) -> bool { !admission_is_closed(self.gate.as_ref()) }

    fn mark_submitting<'a>(
        &'a self,
        pool: &'a SqlitePool,
        intent_id: i64,
        attempt_id: i64,
        now: DateTime<Utc>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), OrchestrateError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if admission_is_closed(self.gate.as_ref()) {
                return Err(OrchestrateError::Persistent(PersistentError::AdmissionClosed));
            }
            reserve_budget_and_mark_submitting(pool, &self.config, intent_id, attempt_id, now)
                .await
                .map_err(|error| match error {
                    PersistentError::BudgetExceeded { requested, .. }
                        if requested > self.config.max_order_notional =>
                    {
                        OrchestrateError::Persistent(PersistentError::OrderNotionalExceeded {
                            requested,
                            cap: self.config.max_order_notional,
                        })
                    }
                    error => OrchestrateError::Persistent(error),
                })
        })
    }
}

impl SubmitAttemptMarker for PersistentSubmitMarker<'_> {
    fn allows_repricing(&self) -> bool { !admission_is_closed(self.gate.as_ref()) }

    fn mark_submitting<'a>(
        &'a self,
        pool: &'a SqlitePool,
        intent_id: i64,
        attempt_id: i64,
        now: DateTime<Utc>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), OrchestrateError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if admission_is_closed(self.gate.as_ref()) {
                return Err(OrchestrateError::Persistent(PersistentError::AdmissionClosed));
            }
            reserve_budget_and_mark_submitting(pool, self.config, intent_id, attempt_id, now)
                .await
                .map_err(|error| match error {
                    PersistentError::BudgetExceeded { requested, .. }
                        if requested > self.config.max_order_notional =>
                    {
                        OrchestrateError::Persistent(PersistentError::OrderNotionalExceeded {
                            requested,
                            cap: self.config.max_order_notional,
                        })
                    }
                    error => OrchestrateError::Persistent(error),
                })
        })
    }
}

pub async fn init_config(
    pool: &SqlitePool,
    config: &PersistentRuntimeConfig,
) -> Result<(), PersistentError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM persistent_execution_config")
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
    if exists != 0 {
        return Err(PersistentError::AlreadyConfigured);
    }
    validate_account_and_leaders_tx(&mut tx, config).await?;
    sqlx::query(
        "INSERT INTO persistent_execution_config \
         (id, account_id, enabled, allowed_leader_ids, max_order_notional_usdc, rolling_budget_usdc, \
          budget_window_seconds, tick_seconds, backfill_every_seconds) \
         VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(config.account_id)
    .bind(if config.enabled { 1 } else { 0 })
    .bind(config.allowed_leaders_text())
    .bind(config.max_order_notional.to_string())
    .bind(config.rolling_budget.to_string())
    .bind(config.budget_window.as_secs() as i64)
    .bind(config.tick.as_secs() as i64)
    .bind(config.backfill_every.as_secs() as i64)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    tx.commit().await.map_err(db_err)
}

/// Replaces the database-owned persistent runtime configuration while no
/// execution process owns the database.  This is deliberately a code path,
/// not a manual SQLite edit: the incoming leader set must exactly equal the
/// enabled leaders, recovery must be clean, and an operator cannot lower the
/// rolling ceiling below reservations that are still inside its own window.
pub async fn reconfigure_config(
    pool: &SqlitePool,
    config: &PersistentRuntimeConfig,
) -> Result<(), PersistentError> {
    assert_startup_clear(pool, config.account_id).await?;
    validate_account_and_leaders(pool, config).await?;

    let reserved =
        rolling_reserved_total(pool, config.account_id, config.budget_window, Utc::now()).await?;
    if reserved > config.rolling_budget {
        return Err(PersistentError::BudgetExceeded {
            used: reserved,
            requested: Decimal::ZERO,
            cap: config.rolling_budget,
        });
    }

    let changed = sqlx::query(
        "UPDATE persistent_execution_config SET account_id = ?, enabled = ?, \
         allowed_leader_ids = ?, max_order_notional_usdc = ?, rolling_budget_usdc = ?, \
         budget_window_seconds = ?, tick_seconds = ?, backfill_every_seconds = ? WHERE id = 1",
    )
    .bind(config.account_id)
    .bind(if config.enabled { 1 } else { 0 })
    .bind(config.allowed_leaders_text())
    .bind(config.max_order_notional.to_string())
    .bind(config.rolling_budget.to_string())
    .bind(config.budget_window.as_secs() as i64)
    .bind(config.tick.as_secs() as i64)
    .bind(config.backfill_every.as_secs() as i64)
    .execute(pool)
    .await
    .map_err(db_err)?;
    if changed.rows_affected() != 1 {
        return Err(PersistentError::MissingConfig);
    }
    Ok(())
}

pub async fn verify_config(
    pool: &SqlitePool,
    expected: &PersistentRuntimeConfig,
) -> Result<(), PersistentError> {
    type ConfigRow = (i64, i64, String, String, String, i64, i64, i64);
    let row: Option<ConfigRow> = sqlx::query_as(
        "SELECT account_id, enabled, allowed_leader_ids, max_order_notional_usdc, \
         rolling_budget_usdc, budget_window_seconds, tick_seconds, backfill_every_seconds \
         FROM persistent_execution_config WHERE id = 1",
    )
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;
    let Some(row) = row else {
        return Err(PersistentError::MissingConfig);
    };
    let actual = PersistentRuntimeConfig::from_values(
        row.0,
        row.1 == 1,
        &row.2,
        &row.3,
        &row.4,
        row.5 as u64,
        row.6 as u64,
        row.7 as u64,
    )?;
    if actual != *expected {
        return Err(PersistentError::ConfigMismatch);
    }
    if !actual.enabled {
        return Err(PersistentError::Config(
            "persistent database config is disabled".to_owned(),
        ));
    }
    validate_account_and_leaders(pool, expected).await
}

pub async fn assert_startup_clear(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<(), PersistentError> {
    // A delayed-FAK isolation case blocks only its own token and is resolved
    // by the engine's own polling once venue terminal evidence arrives, so it
    // must not block startup. The exemption is exact: same case type and
    // detail, linked to that intent's latest attempt, which is still an
    // accepted FAK on an in-progress intent. Every other open case blocks.
    let open_cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases rc \
         WHERE rc.account_id = ? AND rc.resolved_at IS NULL \
           AND NOT ( \
               rc.case_type IS ? AND rc.order_attempt_id IS NOT NULL \
               AND EXISTS ( \
                   SELECT 1 FROM order_attempts oa \
                   JOIN copy_intents ci ON ci.id = oa.intent_id \
                   WHERE oa.id = rc.order_attempt_id AND oa.intent_id = rc.intent_id \
                     AND ci.account_id = rc.account_id AND ci.token_id = rc.token_id \
                     AND oa.status = 'accepted' AND ci.status = 'in_progress' \
                     AND ((rc.detail IS ? \
                           AND COALESCE(json_extract(oa.envelope_json, '$.order_type'), 'FAK') = 'FAK') \
                       OR (rc.detail IS ? \
                           AND json_extract(oa.envelope_json, '$.order_type') = 'GTD')) \
                     AND oa.attempt_number = ( \
                         SELECT MAX(latest.attempt_number) FROM order_attempts latest \
                         WHERE latest.intent_id = oa.intent_id) \
               ) \
           )",
    )
    .bind(account_id)
    .bind(super::orchestrate::delayed_fak::ISOLATION_CASE)
    .bind(super::orchestrate::delayed_fak::ISOLATION_DETAIL)
    .bind(super::orchestrate::GTD_ISOLATION_DETAIL)
    .fetch_one(pool)
    .await
    .map_err(db_err)?;
    let nonterminal: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE ci.account_id = ? AND oa.status IN ('submitting', 'uncertain')",
    )
    .bind(account_id)
    .fetch_one(pool)
    .await
    .map_err(db_err)?;
    if open_cases != 0 || nonterminal != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    Ok(())
}

pub async fn pause_fuse(
    pool: &SqlitePool,
    account_id: i64,
    reason: &str,
    actor_source: &str,
) -> Result<(), PersistentError> {
    let reason = non_empty(reason, "reason")?;
    let actor_source = non_empty(actor_source, "actor_source")?;
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    sqlx::query(
        "INSERT INTO persistent_execution_fuse (account_id, paused_at, reason, actor_source, updated_at) \
         VALUES (?, ?, ?, ?, ?) \
         ON CONFLICT(account_id) DO UPDATE SET \
         paused_at = excluded.paused_at, reason = excluded.reason, \
         actor_source = excluded.actor_source, updated_at = excluded.updated_at",
    )
    .bind(account_id)
    .bind(&now)
    .bind(reason)
    .bind(actor_source)
    .bind(&now)
    .execute(pool)
    .await
    .map(|_| ())
    .map_err(db_err)
}

pub async fn resume_fuse(
    pool: &SqlitePool,
    account_id: i64,
    reason: &str,
) -> Result<(), PersistentError> {
    let _ = non_empty(reason, "reason")?;
    assert_startup_clear(pool, account_id).await?;
    let result = sqlx::query("DELETE FROM persistent_execution_fuse WHERE account_id = ?")
        .bind(account_id)
        .execute(pool)
        .await
        .map_err(db_err)?;
    if result.rows_affected() == 0 {
        return Err(PersistentError::FuseNotOpen);
    }
    Ok(())
}

/// Resolves exactly one account-level reconciliation case that was opened
/// before an order attempt existed. This is deliberately narrower than a
/// general reconciliation control: it cannot resolve a case with any attempt,
/// so it can never bless an order that might have crossed the venue boundary.
/// The caller must first complete a fresh strict collateral/allowance read.
pub async fn resolve_pre_submit_balance_case(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<i64, PersistentError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    let rows: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT rc.id, rc.intent_id, ci.status \
         FROM reconciliation_cases rc \
         JOIN copy_intents ci ON ci.id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'balance_drift' \
           AND rc.detail = 'strict collateral allowance query failed'",
    )
    .bind(account_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, intent_id, status)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    if status != "needs_reconcile" {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    if attempts != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }

    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let intent_update = sqlx::query(
        "UPDATE copy_intents SET status = 'rejected', \
         rejection_reason = 'pre-submission allowance failure reconciled; signal is not replayed', \
         updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if intent_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let case_update = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, \
         resolution = 'fresh strict collateral and allowance read passed; no order attempt existed' \
         WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if case_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

pub async fn fuse_status(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<Option<(String, String, String)>, PersistentError> {
    sqlx::query_as(
        "SELECT paused_at, reason, actor_source FROM persistent_execution_fuse WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db_err)
}

pub async fn ensure_fuse_clear(pool: &SqlitePool, account_id: i64) -> Result<(), PersistentError> {
    if fuse_status(pool, account_id).await?.is_some() {
        Err(PersistentError::FuseOpen)
    } else {
        Ok(())
    }
}

pub async fn rolling_reserved_total(
    pool: &SqlitePool,
    account_id: i64,
    window: Duration,
    now: DateTime<Utc>,
) -> Result<Decimal, PersistentError> {
    let cutoff = now - chrono::Duration::seconds(window.as_secs() as i64);
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT amount_usdc FROM persistent_budget_reservations \
         WHERE account_id = ? AND state = 'reserved' AND reserved_at >= ?",
    )
    .bind(account_id)
    .bind(cutoff.to_rfc3339_opts(SecondsFormat::Millis, true))
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let mut total = Decimal::ZERO;
    for row in rows {
        let amount = row
            .parse::<Decimal>()
            .map_err(|_| PersistentError::MalformedBudgetState)?;
        // A finalized zero-fill FAK retains its audit row with zero actual spend.
        if amount < Decimal::ZERO {
            return Err(PersistentError::MalformedBudgetState);
        }
        total += amount;
    }
    Ok(total)
}

pub async fn reserve_budget_and_mark_submitting(
    pool: &SqlitePool,
    config: &PersistentRuntimeConfig,
    intent_id: i64,
    attempt_id: i64,
    now: DateTime<Utc>,
) -> Result<(), PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<(), PersistentError> = async {
        let row: (i64, Option<String>, Option<String>, String, i64, String) = sqlx::query_as(
            "SELECT account_id, decision_deadline_at, planned_notional_usdc, status, leader_id, \
             side FROM copy_intents WHERE id = ?",
        )
        .bind(intent_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if row.0 != config.account_id {
            return Err(PersistentError::ConfigMismatch);
        }
        let fuse_open: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM persistent_execution_fuse WHERE account_id = ?)",
        )
        .bind(config.account_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if fuse_open != 0 {
            return Err(PersistentError::FuseOpen);
        }
        if !super::orchestrate::continuation::deadline_open(&mut conn, intent_id, now)
            .await.map_err(PersistentError::Database)? {
            if row.1.as_deref().and_then(|v|DateTime::parse_from_rfc3339(v).ok()).is_some_and(|d|now>d) {
                sqlx::query("UPDATE copy_intents SET status='cancelled',rejection_reason='decision deadline expired',updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
                    .bind(intent_id).execute(&mut *conn).await.map_err(db_err)?;
            }
            return Err(PersistentError::DecisionExpired);
        }
        if row.3 != "in_progress" {
            return Err(PersistentError::InvalidAttemptTransition);
        }
        let fee: Option<String> = sqlx::query_scalar("SELECT planned_fee_usdc FROM copy_intents WHERE id = ?")
            .bind(intent_id).fetch_one(&mut *conn).await.map_err(db_err)?;
        let fee: Decimal = fee.as_deref().unwrap_or("0").parse().map_err(|_| PersistentError::MalformedBudgetState)?;
        let principal = row
            .2
            .ok_or(PersistentError::MalformedBudgetState)?
            .parse::<Decimal>()
            .map_err(|_| PersistentError::MalformedBudgetState)?;
        let amount = principal + fee;
        // The per-order ceiling bounds how much new exposure one signal may
        // open, so it applies to buys only. A sell closes a position that
        // already exists: it cannot lose more than is already at risk, and
        // its notional is not something configuration controls -- it is the
        // lot times whatever the outcome is now worth. Holding a sell to the
        // buy ceiling therefore fails on exactly the positions that did well.
        // It did: a 5 USDC buy of 11.36 shares at 0.50 became an 8.52 USDC
        // exit at 0.75, tripped this check, and stopped copying for all seven
        // Leaders -- the better the trade, the surer the halt. The sell stays
        // bounded where it should be, by the tracked lot and the strict venue
        // balance in execute.rs's sizing.
        let closes_a_position = row.5 == "SELL";
        if principal <= Decimal::ZERO || (!closes_a_position && principal > config.max_order_notional) {
            return Err(PersistentError::BudgetExceeded {
                used: Decimal::ZERO,
                requested: principal,
                cap: config.max_order_notional,
            });
        }

        let leader_id = row.4;
        // A Leader with no budget of its own is bound only by the account
        // ceiling, which is how every Leader behaved before this existed.
        let leader_budget: Option<(Option<String>, Option<i64>)> = sqlx::query_as(
            "SELECT rolling_budget_usdc, budget_window_seconds \
             FROM leader_policy WHERE leader_id = ?",
        )
        .bind(leader_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        if let Some((Some(budget_text), window_seconds)) = leader_budget {
            let leader_cap = budget_text
                .parse::<Decimal>()
                .map_err(|_| PersistentError::MalformedBudgetState)?;
            if leader_cap <= Decimal::ZERO {
                return Err(PersistentError::MalformedBudgetState);
            }
            let leader_window = window_seconds
                .filter(|seconds| *seconds > 0)
                .map(|seconds| seconds as u64)
                .unwrap_or_else(|| config.budget_window.as_secs());
            let leader_cutoff = now - chrono::Duration::seconds(leader_window as i64);
            let leader_rows: Vec<String> = sqlx::query_scalar(
                "SELECT amount_usdc FROM persistent_budget_reservations \
                 WHERE leader_id = ? AND state = 'reserved' AND reserved_at >= ?",
            )
            .bind(leader_id)
            .bind(leader_cutoff.to_rfc3339_opts(SecondsFormat::Millis, true))
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            let mut leader_used = Decimal::ZERO;
            for entry in leader_rows {
                let existing = entry
                    .parse::<Decimal>()
                    .map_err(|_| PersistentError::MalformedBudgetState)?;
                if existing < Decimal::ZERO {
                    return Err(PersistentError::MalformedBudgetState);
                }
                leader_used += existing;
            }
            if leader_used + amount > leader_cap {
                return Err(PersistentError::LeaderBudgetExhausted {
                    leader_id,
                    used: leader_used,
                    requested: amount,
                    cap: leader_cap,
                });
            }
        }

        let cutoff = now - chrono::Duration::seconds(config.budget_window.as_secs() as i64);
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT amount_usdc FROM persistent_budget_reservations \
             WHERE account_id = ? AND state = 'reserved' AND reserved_at >= ?",
        )
        .bind(config.account_id)
        .bind(cutoff.to_rfc3339_opts(SecondsFormat::Millis, true))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut used = Decimal::ZERO;
        for row in rows {
            let existing = row
                .parse::<Decimal>()
                .map_err(|_| PersistentError::MalformedBudgetState)?;
            if existing < Decimal::ZERO {
                return Err(PersistentError::MalformedBudgetState);
            }
            used += existing;
        }
        if used + amount > config.rolling_budget {
            // The ceiling itself stays exact: nothing past it has been
            // reserved and nothing has crossed the venue boundary. The
            // reaction (skip this signal, keep running) is the orchestrator's
            // job -- see submit_prepared's intercept arm in orchestrate/mod.rs.
            // Hitting this is the limit doing its job, not a fault.
            return Err(PersistentError::AccountBudgetExhausted {
                used,
                requested: amount,
                cap: config.rolling_budget,
            });
        }

        // Recheck the live lease after the write lock and budget reads;
        // the caller timestamp may predate a contended lock.
        super::venue_cash_cache::ensure_submit_with_conn(&mut conn,intent_id).await
            .map_err(|message| if message == super::shared_funding::ADMISSION_CLOSED { PersistentError::AdmissionClosed } else { PersistentError::Database(message) })?;
        super::shared_funding::mark_submitting_with_conn(&mut conn,intent_id,attempt_id,Utc::now().timestamp_millis())
            .await.map_err(|message|if message==super::shared_funding::ADMISSION_CLOSED {PersistentError::AdmissionClosed} else {PersistentError::Database(message)})?;
        let update = sqlx::query(
            "UPDATE order_attempts SET status = 'submitting', submission_started_at = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
             WHERE id = ? AND intent_id = ? AND status = 'prepared'",
        )
        .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
        .bind(attempt_id)
        .bind(intent_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if update.rows_affected() != 1 {
            return Err(PersistentError::InvalidAttemptTransition);
        }
        sqlx::query(
            "INSERT INTO persistent_budget_reservations \
             (order_attempt_id, account_id, leader_id, amount_usdc, reserved_at, state) \
             VALUES (?, ?, ?, ?, ?, 'reserved')",
        )
        .bind(attempt_id)
        .bind(config.account_id)
        .bind(leader_id)
        .bind(amount.to_string())
        .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }
    .await;

    match &result {
        Ok(()) => {
            let commit_result = sqlx::query("COMMIT").execute(&mut *conn).await;
            if let Err(commit_error) = commit_result {
                // P2-1: COMMIT itself failed (rare -- e.g. I/O error
                // mid-flush). Best-effort ROLLBACK so the pooled
                // connection is never handed back with an open BEGIN
                // IMMEDIATE transaction. The original commit error is
                // what the caller wants.
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Err(db_err(commit_error));
            }
        }
        Err(PersistentError::DecisionExpired) => {
            let commit_result = sqlx::query("COMMIT").execute(&mut *conn).await;
            if let Err(commit_error) = commit_result {
                // P2-1: same leak guard as the Ok arm -- the expired-
                // decision path intentionally commits (it persists the
                // expired state), but a failed commit must still unwind
                // the connection instead of leaking the transaction.
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Err(db_err(commit_error));
            }
        }
        Err(_) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        }
    }
    result
}

pub async fn release_pre_boundary_failure(
    pool: &SqlitePool,
    attempt_id: i64,
    reason: &str,
) -> Result<(), PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    release_pre_boundary_failure_with_conn(&mut conn, attempt_id, reason).await
}

/// Transaction-aware variant of [`release_pre_boundary_failure`]. Used by
/// the orchestrator's `Local` arm so the rolling-budget release and the
/// `local_submission_failure` reconciliation case open atomically in a
/// single SQLite transaction -- otherwise a crash between the two writes
/// could leave a freed reservation with no audit case (or vice versa),
/// violating AGENTS.md's "atomic" invariant for receipt accounting,
/// reservation release, and intent finalization.
pub async fn release_pre_boundary_failure_with_conn(
    conn: &mut sqlx::SqliteConnection,
    attempt_id: i64,
    reason: &str,
) -> Result<(), PersistentError> {
    let reason = non_empty(reason, "reason")?;
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    sqlx::query(
        "UPDATE persistent_budget_reservations \
         SET state = 'released_pre_boundary', release_reason = ?, released_at = ? \
         WHERE order_attempt_id = ? AND state = 'reserved'",
    )
    .bind(reason)
    .bind(now)
    .bind(attempt_id)
    .execute(&mut *conn)
    .await
    .map(|_| ())
    .map_err(db_err)
}

/// Releases a rolling-budget reservation only for an attempt with a durable,
/// definitive venue rejection. It is intentionally unavailable for uncertain
/// or merely prepared attempts, which could still require reconciliation.
pub async fn release_definitive_rejection(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
) -> Result<(), PersistentError> {
    let definitive: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ? AND oa.status = 'rejected' \
           AND oa.submission_started_at IS NOT NULL \
           AND oa.failure_detail IS NOT NULL AND trim(oa.failure_detail) <> '')",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_one(pool)
    .await
    .map_err(db_err)?;
    if definitive == 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    release_pre_boundary_failure(
        pool,
        attempt_id,
        "operator verified definitive venue rejection",
    )
    .await
}

/// Closes the legacy recovery state produced when an intent exhausted its
/// retry budget solely through explicit zero-fill FAK rejections. This is
/// deliberately an operator action: it never constructs, submits, or retries
/// an order, and it refuses every case containing an uncertain/non-rejected
/// attempt or a still-reserved budget row.
pub async fn resolve_exhausted_fak_no_match(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<i64, PersistentError> = async {
        let rows: Vec<i64> = sqlx::query_scalar(
            "SELECT rc.id FROM reconciliation_cases rc \
             JOIN copy_intents ci ON ci.id = rc.intent_id \
             WHERE rc.account_id = ? AND rc.intent_id = ? \
               AND ci.status = 'needs_reconcile' AND rc.resolved_at IS NULL \
               AND rc.case_type = 'blocked_recovery' \
               AND rc.detail = 'retry budget exhausted'",
        )
        .bind(account_id)
        .bind(intent_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let [case_id] = rows.as_slice() else {
            return Err(PersistentError::UnresolvedRecovery);
        };

        let (total, verified): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), \
                    SUM(CASE WHEN status = 'rejected' \
                              AND submission_started_at IS NOT NULL \
                              AND failure_detail LIKE '%no orders found to match with FAK order%' \
                             THEN 1 ELSE 0 END) \
             FROM order_attempts WHERE intent_id = ?",
        )
        .bind(intent_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if total < crate::copytrading::reconcile::MAX_ATTEMPTS_PER_WINDOW || total != verified {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let reserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM persistent_budget_reservations p \
             JOIN order_attempts oa ON oa.id = p.order_attempt_id \
             WHERE oa.intent_id = ? AND p.account_id = ? AND p.state = 'reserved'",
        )
        .bind(intent_id)
        .bind(account_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if reserved != 0 {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let reason = "all retry-budget attempts received explicit FAK no-match rejections; signal will not be replayed";
        let intent = sqlx::query(
            "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, reserved_qty = '0', \
             updated_at = ? WHERE id = ? AND account_id = ? AND status = 'needs_reconcile'",
        )
        .bind(reason)
        .bind(&now)
        .bind(intent_id)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if intent.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let case = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND resolved_at IS NULL",
        )
        .bind(&now)
        .bind(reason)
        .bind(case_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if case.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        super::market_slots::release_if_unused(&mut conn, intent_id)
            .await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }
    .await;

    match result {
        Ok(case_id) => {
            sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;
            Ok(case_id)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(error)
        }
    }
}

/// Atomically closes one persistent `uncertain` submission after the caller
/// has just completed a strict authenticated history lookup which found no
/// exact prepared envelope and obtained an explicit operator no-fill reason.
///
/// This is intentionally narrower than `release_definitive_rejection`: a
/// request may have crossed the venue boundary, so it requires the linked
/// `unknown_submission` case and records a distinct reservation state.  The
/// caller is responsible for the venue query; keeping this module
/// database-only makes it impossible for this function to submit an order.
/// Closes the recovery state produced when an intent exhausted its retry budget
/// solely through explicit post-only crossing rejections from the venue. This is
/// the maker-only analogue of `resolve_exhausted_fak_no_match`; the WHERE clause
/// checks for `order crosses book` instead of `FAK no-match`. The invariant is
/// identical: every attempt must be a confirmed crossing rejection -- an
/// uncertain/non-rejected row or a still-reserved budget slot means the intent
/// cannot be safely resolved without replaying the order.
pub async fn resolve_exhausted_maker_only_crossing(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<i64, PersistentError> = async {
        let rows: Vec<i64> = sqlx::query_scalar(
            "SELECT rc.id FROM reconciliation_cases rc \
             JOIN copy_intents ci ON ci.id = rc.intent_id \
             WHERE rc.account_id = ? AND rc.intent_id = ? \
               AND ci.status = 'needs_reconcile' AND rc.resolved_at IS NULL \
               AND rc.case_type = 'blocked_recovery' \
               AND rc.detail = 'retry budget exhausted'",
        )
        .bind(account_id)
        .bind(intent_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let [case_id] = rows.as_slice() else {
            return Err(PersistentError::UnresolvedRecovery);
        };

        let (total, verified): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), \
                    SUM(CASE WHEN status = 'rejected' \
                              AND submission_started_at IS NOT NULL \
                              AND failure_detail LIKE '%order crosses book%' \
                             THEN 1 ELSE 0 END) \
             FROM order_attempts WHERE intent_id = ?",
        )
        .bind(intent_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if total < crate::copytrading::reconcile::MAX_ATTEMPTS_PER_WINDOW || total != verified {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let reserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM persistent_budget_reservations p \
             JOIN order_attempts oa ON oa.id = p.order_attempt_id \
             WHERE oa.intent_id = ? AND p.account_id = ? AND p.state = 'reserved'",
        )
        .bind(intent_id)
        .bind(account_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if reserved != 0 {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let reason = "all retry-budget attempts received explicit post-only crossing rejections; signal will not be replayed";
        let intent = sqlx::query(
            "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, reserved_qty = '0', \
             updated_at = ? WHERE id = ? AND account_id = ? AND status = 'needs_reconcile'",
        )
        .bind(reason)
        .bind(&now)
        .bind(intent_id)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if intent.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let case = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND resolved_at IS NULL",
        )
        .bind(&now)
        .bind(reason)
        .bind(case_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if case.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        super::market_slots::release_if_unused(&mut conn, intent_id)
            .await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }
    .await;

    match result {
        Ok(case_id) => {
            sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;
            Ok(case_id)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(error)
        }
    }
}
/// Close only the original strict lookup failure linked to this exact attempt.
/// Call inside the same IMMEDIATE transaction that finalizes its operator
/// resolution; an inspection alone must never make the account resumable.
async fn resolve_linked_strict_query_failure(
    conn: &mut sqlx::pool::PoolConnection<sqlx::Sqlite>,
    account_id: i64,
    intent_id: i64,
    attempt_id: i64,
    now: &str,
    resolution: &str,
) -> Result<(), PersistentError> {
    let cases: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
         AND order_attempt_id = ? AND case_type = 'strict_query_failure' \
         AND resolved_at IS NULL ORDER BY id",
    )
    .bind(account_id)
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_all(&mut **conn)
    .await
    .map_err(db_err)?;
    if cases.len() > 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    if let Some(case_id) = cases.first() {
        let updated = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND account_id = ? AND intent_id = ? AND order_attempt_id = ? \
             AND case_type = 'strict_query_failure' AND resolved_at IS NULL",
        )
        .bind(now)
        .bind(resolution)
        .bind(case_id)
        .bind(account_id)
        .bind(intent_id)
        .bind(attempt_id)
        .execute(&mut **conn)
        .await
        .map_err(db_err)?;
        if updated.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
    }
    Ok(())
}

/// Finalize an independently proven GTD zero-fill in the same atomic ledger
/// transition used for operator no-fill. Evidence is checked again against the
/// persisted attempt inside the IMMEDIATE transaction; no caller can pass an
/// arbitrary hash, intent or evidence timestamp to close another attempt.
pub async fn resolve_chain_proven_gtd_no_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    expected_submission: &str,
    expected_expiry: &str,
    evidence: &crate::venue::gtd_chain_evidence::ZeroProof,
) -> Result<i64, PersistentError> {
    let evidence_detail = non_empty(evidence.detail(), "chain_evidence")?;
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.map_err(db_err)?;
    let result: Result<i64, PersistentError> = async {
        type GtdNoFillRow = (i64,String,String,String,String,String,String,String);
        let row: Option<GtdNoFillRow> = sqlx::query_as(
            "SELECT ci.id, ci.status, oa.status, oa.envelope_json, oa.venue_order_id, \
             oa.submission_started_at, ci.token_id, a.funder_address \
             FROM order_attempts oa JOIN copy_intents ci ON ci.id = oa.intent_id \
             JOIN accounts a ON a.id = ci.account_id WHERE oa.id = ? AND ci.account_id = ?")
            .bind(attempt_id).bind(account_id).fetch_optional(&mut *conn).await.map_err(db_err)?;
        let (intent_id,intent_status,attempt_status,envelope_json,hash,submission,token,funder) =
            row.ok_or(PersistentError::UnresolvedRecovery)?;
        let envelope: crate::copytrading::PreparedOrderEnvelope = serde_json::from_str(&envelope_json)
            .map_err(|_|PersistentError::UnresolvedRecovery)?;
        if intent_status != "needs_reconcile" || attempt_status != "uncertain"
            || envelope.order_type != "GTD" || envelope.token_id != token
            || hash != evidence.order_hash() || !funder.eq_ignore_ascii_case(evidence.maker())
            || token != evidence.token() || envelope.expected_taker_order_id != hash
            || submission != expected_submission || envelope.expires_at.as_deref() != Some(expected_expiry) {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let cases: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
             AND order_attempt_id = ? AND case_type = 'unknown_submission' AND resolved_at IS NULL ORDER BY id")
            .bind(account_id).bind(intent_id).bind(attempt_id)
            .fetch_all(&mut *conn).await.map_err(db_err)?;
        let [case_id] = cases.as_slice() else {
            return Err(PersistentError::Config(
                "GTD 链上关单需要恰好一个未关闭的 unknown_submission case；若仅有 strict_query_failure，请先运行 reconcile-uncertain <attempt-id> 创建该 case，然后重新执行链上证据命令".to_owned(),
            ));
        };
        let resolution = format!("chain-proven GTD no fill; authenticated CLOB exact hash absent; {evidence_detail}");
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis,true);
        let attempt = sqlx::query("UPDATE order_attempts SET status='rejected', failure_detail=?, updated_at=? \
            WHERE id=? AND status='uncertain' AND accounted_filled_qty='0'")
            .bind(&resolution).bind(&now).bind(attempt_id).execute(&mut *conn).await.map_err(db_err)?;
        let intent = sqlx::query("UPDATE copy_intents SET status='rejected', rejection_reason=?, reserved_qty='0', updated_at=? \
            WHERE id=? AND status='needs_reconcile'")
            .bind(&resolution).bind(&now).bind(intent_id).execute(&mut *conn).await.map_err(db_err)?;
        let reservation = sqlx::query("UPDATE persistent_budget_reservations SET state='released_operator_no_fill', \
            release_reason=?, released_at=? WHERE account_id=? AND order_attempt_id=? AND state='reserved'")
            .bind(&resolution).bind(&now).bind(account_id).bind(attempt_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        let case = sqlx::query("UPDATE reconciliation_cases SET resolved_at=?, resolution=? \
            WHERE id=? AND account_id=? AND intent_id=? AND order_attempt_id=? AND resolved_at IS NULL")
            .bind(&now).bind(&resolution).bind(case_id).bind(account_id).bind(intent_id).bind(attempt_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        if [attempt.rows_affected(),intent.rows_affected(),reservation.rows_affected(),case.rows_affected()] != [1,1,1,1] {
            return Err(PersistentError::UnresolvedRecovery);
        }
        resolve_linked_strict_query_failure(&mut conn,account_id,intent_id,attempt_id,&now,&resolution).await?;
        super::market_slots::release_if_unused(&mut conn,intent_id).await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }.await;
    match result {
        Ok(case_id) => {sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;Ok(case_id)}
        Err(error) => {let _=sqlx::query("ROLLBACK").execute(&mut *conn).await;Err(error)}
    }
}

/// Repairs one attempt that an operator closed as a no-fill while the chain
/// proves it actually filled. This is the inverse of
/// `resolve_chain_proven_gtd_no_fill` and mirrors its shape.
///
/// It writes only values the existing CHECK constraints already permit, so no
/// migration is needed, and it deliberately never touches `position_lots`: the
/// market has settled and redeemed, so a present-day lot would mislead later
/// SELL copies against the leader. The retracted no-fill stays on the record --
/// the original cases are left exactly as they are, and the new case keeps the
/// original text -- so the mistake and its correction are readable together.
pub async fn resolve_chain_proven_gtd_historical_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    operator_reason: &str,
    expected_submission: &str,
    expected_expiry: &str,
    evidence: &crate::venue::gtd_chain_evidence::FillProof,
) -> Result<i64, PersistentError> {
    let operator_reason = non_empty(operator_reason, "reason")?;
    let evidence_detail = non_empty(evidence.detail(), "chain_evidence")?;
    let filled_shares = evidence.shares();
    let spent_usdc = evidence.usdc();
    if filled_shares <= Decimal::ZERO || spent_usdc <= Decimal::ZERO {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.map_err(db_err)?;
    let result: Result<i64, PersistentError> = async {
        type HistoricalFillRow = (
            i64,String,String,String,String,Option<String>,String,String,String,String,Option<String>,
        );
        let row: Option<HistoricalFillRow> = sqlx::query_as(
            "SELECT ci.id, ci.status, oa.status, oa.envelope_json, oa.venue_order_id, \
                    oa.submission_started_at, ci.token_id, a.funder_address, \
                    oa.accounted_filled_qty, ci.side, oa.failure_detail \
             FROM order_attempts oa JOIN copy_intents ci ON ci.id = oa.intent_id \
             JOIN accounts a ON a.id = ci.account_id WHERE oa.id = ? AND ci.account_id = ?")
            .bind(attempt_id).bind(account_id).fetch_optional(&mut *conn).await.map_err(db_err)?;
        let (intent_id,intent_status,attempt_status,envelope_json,hash,submission,token,funder,
             accounted,side,failure_detail) = row.ok_or(PersistentError::UnresolvedRecovery)?;
        let envelope: crate::copytrading::PreparedOrderEnvelope = serde_json::from_str(&envelope_json)
            .map_err(|_|PersistentError::UnresolvedRecovery)?;
        let no_fill_text = failure_detail.unwrap_or_default();
        if intent_status != "rejected" || attempt_status != "rejected" || side != "BUY"
            || envelope.order_type != "GTD" || !envelope.post_only
            || envelope.token_id != token || envelope.expected_taker_order_id != hash
            || hash != evidence.order_hash() || !funder.eq_ignore_ascii_case(evidence.maker())
            || token != evidence.token() || submission.as_deref() != Some(expected_submission)
            || envelope.expires_at.as_deref() != Some(expected_expiry)
            || accounted.parse::<Decimal>().ok() != Some(Decimal::ZERO)
            || !no_fill_text.starts_with("operator confirmed no fill") {
            return Err(PersistentError::UnresolvedRecovery);
        }
        // Only the latest attempt may be corrected: an earlier attempt's
        // outcome is not what the intent's terminal state was decided from.
        let latest: i64 = sqlx::query_scalar(
            "SELECT MAX(attempt_number) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id).fetch_one(&mut *conn).await.map_err(db_err)?;
        let this_attempt: i64 = sqlx::query_scalar(
            "SELECT attempt_number FROM order_attempts WHERE id = ?")
            .bind(attempt_id).fetch_one(&mut *conn).await.map_err(db_err)?;
        if latest != this_attempt {
            return Err(PersistentError::UnresolvedRecovery);
        }
        // A GTD can still fill until its signed expiry; the same rule the
        // recovered-fill path enforces.
        require_gtd_expiry_settled(
            envelope.expires_at.as_deref(),
            submission.as_deref().ok_or(PersistentError::UnresolvedRecovery)?,
            Utc::now(),
        )?;
        let reservation_id: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM persistent_budget_reservations WHERE order_attempt_id = ? \
             AND account_id = ? AND state = 'released_operator_no_fill' ORDER BY id")
            .bind(attempt_id).bind(account_id).fetch_optional(&mut *conn).await.map_err(db_err)?;
        let Some(reservation_id) = reservation_id else {
            return Err(PersistentError::UnresolvedRecovery);
        };
        let requested: Decimal = envelope.size.parse()
            .map_err(|_|PersistentError::UnresolvedRecovery)?;
        if filled_shares > requested {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let receipt = crate::venue::OrderReceipt::from_expired_gtd_shares(requested, filled_shares)
            .map_err(|_|PersistentError::UnresolvedRecovery)?;
        if receipt.filled_qty() != filled_shares {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis,true);
        let tx_hashes = evidence.tx_hashes().join(",");
        let correction = format!(
            "historical correction: chain-proven exact-hash maker fills of {filled_shares} shares for {spent_usdc} USDC; transactions={tx_hashes}; prior operator no-fill retracted; operator reason: {operator_reason}; {evidence_detail}");
        let receipt_json = format!(
            "{{\"requested\":\"{}\",\"accepted\":\"{}\",\"filled\":\"{}\",\"remaining\":\"{}\",\"historical_correction\":true}}",
            receipt.requested_qty(), receipt.accepted_qty(), receipt.filled_qty(), receipt.remaining_qty());
        // Attempt: terminal and fully accounted, inside the existing CHECK.
        // No lot is written, so only the recorded history moves.
        let attempt = sqlx::query(
            "UPDATE order_attempts SET status = 'finalized', filled_qty = ?, accepted_qty = ?, \
             remaining_qty = ?, accounted_filled_qty = ?, receipt_json = ?, failure_detail = ?, \
             updated_at = ? WHERE id = ? AND status = 'rejected' AND accounted_filled_qty = '0'")
            .bind(receipt.filled_qty().to_string())
            .bind(receipt.accepted_qty().to_string())
            .bind(receipt.remaining_qty().to_string())
            .bind(receipt.filled_qty().to_string())
            .bind(&receipt_json).bind(&correction).bind(&now).bind(attempt_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        // Intent: the same terminal state normal finalization would write.
        let intent_terminal = if receipt.remaining_qty() > Decimal::ZERO
            { "partially_filled" } else { "completed" };
        let intent = sqlx::query(
            "UPDATE copy_intents SET status = ?, rejection_reason = ?, reserved_qty = '0', \
             updated_at = ? WHERE id = ? AND status = 'rejected'")
            .bind(intent_terminal).bind(&correction).bind(&now).bind(intent_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        // Reservation: the real spend returns to the counted state, so a
        // reader that sums `reserved` sees the money that actually left. Its
        // reserved_at is historical, so it sits outside every rolling window.
        let reservation = sqlx::query(
            "UPDATE persistent_budget_reservations SET amount_usdc = ?, state = 'reserved', \
             release_reason = ?, released_at = NULL WHERE id = ? AND order_attempt_id = ? \
             AND account_id = ? AND state = 'released_operator_no_fill'")
            .bind(spent_usdc.to_string()).bind(&correction)
            .bind(reservation_id).bind(attempt_id).bind(account_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        if [attempt.rows_affected(),intent.rows_affected(),reservation.rows_affected()] != [1,1,1] {
            return Err(PersistentError::UnresolvedRecovery);
        }
        // One new, already-resolved case carries the evidence summary. The
        // original cases are untouched, so the wrong no-fill and the proof
        // that retracts it are both on the record.
        let case_id: i64 = sqlx::query_scalar(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, \
             case_type, detail, opened_at, resolved_at, resolution) \
             VALUES (?, ?, ?, ?, 'unknown_submission', ?, ?, ?, ?) RETURNING id")
            .bind(account_id).bind(&token).bind(intent_id).bind(attempt_id)
            .bind(format!("original operator no-fill: {no_fill_text}"))
            .bind(&now).bind(&now).bind(&correction)
            .fetch_one(&mut *conn).await.map_err(db_err)?;
        Ok(case_id)
    }.await;
    match result {
        Ok(case_id) => {sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;Ok(case_id)}
        Err(error) => {let _=sqlx::query("ROLLBACK").execute(&mut *conn).await;Err(error)}
    }
}

pub async fn resolve_operator_confirmed_no_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    operator_reason: &str,
) -> Result<i64, PersistentError> {
    let operator_reason = non_empty(operator_reason, "operator_reason")?;
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<i64, PersistentError> = async {
        let row: Option<(i64, String, String, String)> = sqlx::query_as(
            "SELECT ci.id, ci.status, oa.status, json_extract(oa.envelope_json, '$.order_type') FROM order_attempts oa \
             JOIN copy_intents ci ON ci.id = oa.intent_id \
             WHERE oa.id = ? AND ci.account_id = ?",
        )
        .bind(attempt_id)
        .bind(account_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some((intent_id, intent_status, attempt_status, order_type)) = row else {
            return Err(PersistentError::UnresolvedRecovery);
        };
        // Token-filtered CLOB history has missed real maker fills. Until an
        // independent exact-order-hash proof exists, no GTD no-fill decision
        // can release its reservation or erase the chance of a confirmed lot.
        if order_type == "GTD" {
            return Err(PersistentError::UnresolvedRecovery);
        }
        if intent_status != "needs_reconcile" || attempt_status != "uncertain" {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let cases: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
             AND order_attempt_id = ? AND case_type = 'unknown_submission' \
             AND resolved_at IS NULL ORDER BY id",
        )
        .bind(account_id)
        .bind(intent_id)
        .bind(attempt_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let [case_id] = cases.as_slice() else {
            eprintln!("recovered-fill recovery failed: expected exactly one unresolved linked case");
            return Err(PersistentError::UnresolvedRecovery);
        };

        let resolution = format!(
            "operator confirmed no fill after fresh authenticated exact-envelope trade-history lookup: {operator_reason}"
        );
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let attempt = sqlx::query(
            "UPDATE order_attempts SET status = 'rejected', failure_detail = ?, \
             updated_at = ? WHERE id = ? AND status = 'uncertain'",
        )
        .bind(&resolution)
        .bind(&now)
        .bind(attempt_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if attempt.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let intent = sqlx::query(
            "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, reserved_qty = '0', \
             updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
        )
        .bind(&resolution)
        .bind(&now)
        .bind(intent_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if intent.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let reservation = sqlx::query(
            "UPDATE persistent_budget_reservations SET state = 'released_operator_no_fill', \
             release_reason = ?, released_at = ? \
             WHERE order_attempt_id = ? AND account_id = ? AND state = 'reserved'",
        )
        .bind(&resolution)
        .bind(&now)
        .bind(attempt_id)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if reservation.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let case = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND resolved_at IS NULL",
        )
        .bind(&now)
        .bind(&resolution)
        .bind(case_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if case.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        resolve_linked_strict_query_failure(
            &mut conn, account_id, intent_id, attempt_id, &now, &resolution,
        )
        .await?;
        super::market_slots::release_if_unused(&mut conn,intent_id).await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }
    .await;

    match &result {
        Ok(_) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        Err(_) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        }
    }
    result
}

/// The settlement margin a GTD must clear before any recovery path may treat
/// its history as final.
pub const GTD_SETTLEMENT_MARGIN_MINUTES: i64 = 30;

fn parse_gtd_time(raw: &str) -> Result<DateTime<Utc>, PersistentError> {
    DateTime::parse_from_rfc3339(raw)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|_| PersistentError::Config("missing or invalid persisted GTD time".to_owned()))
}

/// The one expiry rule for a settled GTD order.
///
/// The recovered-fill path and the chain no-fill command both call this so the
/// two rules cannot drift apart. A GTD can still fill until its signed expiry,
/// so before the settlement margin a fill discovered now cannot be the last
/// one: shares that arrive afterwards would never be accounted and the
/// reservation would understate the spend. Refusing here is what keeps that
/// error class out of the ledger.
pub fn require_gtd_expiry_settled(
    envelope_expires_at: Option<&str>,
    submission_started_at: &str,
    now: DateTime<Utc>,
) -> Result<(DateTime<Utc>, DateTime<Utc>), PersistentError> {
    let expires = parse_gtd_time(
        envelope_expires_at
            .ok_or_else(|| PersistentError::Config("GTD has no signed expiry".to_owned()))?,
    )?;
    let submitted = parse_gtd_time(submission_started_at)?;
    let settled = expires
        .checked_add_signed(chrono::Duration::minutes(GTD_SETTLEMENT_MARGIN_MINUTES))
        .ok_or_else(|| PersistentError::Config("invalid expiry margin".to_owned()))?;
    if submitted > expires || now < settled {
        return Err(PersistentError::Config(
            "GTD expiry plus settlement margin has not elapsed".to_owned(),
        ));
    }
    Ok((submitted, expires))
}

/// Read-only application of the same rule `recovered-fill` enforces inside its
/// transaction, so the command can refuse with a clear message before it
/// performs any authenticated history lookup. A non-GTD envelope is unaffected.
pub async fn require_recovered_fill_expiry_settled(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
) -> Result<(), PersistentError> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT oa.envelope_json, oa.submission_started_at FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ?",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;
    let Some((envelope_json, submission_started_at)) = row else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let envelope: crate::copytrading::reconcile::PreparedOrderEnvelope =
        serde_json::from_str(&envelope_json).map_err(|_| PersistentError::UnresolvedRecovery)?;
    if envelope.order_type != "GTD" {
        return Ok(());
    }
    let submitted = submission_started_at.as_deref().ok_or_else(|| {
        PersistentError::Config("GTD attempt has no recorded submission time".to_owned())
    })?;
    require_gtd_expiry_settled(envelope.expires_at.as_deref(), submitted, Utc::now()).map(|_| ())
}

/// Accounts a venue fill that was misclassified as a local pre-boundary
/// failure. The caller must have just completed a strict authenticated
/// trade-history lookup that recovered this attempt's exact envelope and
/// filled quantity. This never submits an order.
pub async fn restore_reservation_and_finalize_recovered_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    filled_qty: Decimal,
    maker_notional_usdc: Decimal,
) -> Result<i64, PersistentError> {
    restore_reservation_and_finalize_recovered_fill_with_members(
        pool,
        account_id,
        attempt_id,
        filled_qty,
        maker_notional_usdc,
        None,
    )
    .await
}

/// [`restore_reservation_and_finalize_recovered_fill`] with the exact REST
/// trade members `(trade_id, shares)` behind `filled_qty`.
///
/// Inside the same transaction that accounts the fill, the durable WS
/// feedback for the attempt is checked with the automated path's rules:
/// with members (GTD), every WS trade member must appear in REST with the
/// same identity and quantity (`verify_gtd_members`); without members, the
/// WS quantity floor and failure/conflict identity checks still apply
/// (`verify_settled_quantity`). Equal share totals with different trade IDs
/// therefore refuse rather than close the case.
pub async fn restore_reservation_and_finalize_recovered_fill_with_members(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    filled_qty: Decimal,
    maker_notional_usdc: Decimal,
    rest_members: Option<&[(String, Decimal)]>,
) -> Result<i64, PersistentError> {
    if filled_qty <= Decimal::ZERO || maker_notional_usdc <= Decimal::ZERO {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<i64, PersistentError> = async {
        let row: Option<(i64, String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT ci.id, ci.status, oa.status, oa.envelope_json, oa.submission_started_at \
             FROM order_attempts oa \
             JOIN copy_intents ci ON ci.id = oa.intent_id \
             WHERE oa.id = ? AND ci.account_id = ?",
        )
        .bind(attempt_id)
        .bind(account_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some((intent_id, intent_status, attempt_status, envelope_json, submission_started_at)) =
            row
        else {
            eprintln!("recovered-fill recovery failed: attempt/account row was not found");
            return Err(PersistentError::UnresolvedRecovery);
        };
        if intent_status != "needs_reconcile" || attempt_status != "uncertain" {
            eprintln!("recovered-fill recovery failed: intent or attempt is no longer recoverable");
            return Err(PersistentError::UnresolvedRecovery);
        }
        let envelope: crate::copytrading::reconcile::PreparedOrderEnvelope =
            serde_json::from_str(&envelope_json).map_err(|error| {
                eprintln!("recovered-fill recovery failed: persisted envelope is invalid: {error}");
                PersistentError::UnresolvedRecovery
            })?;
        // This function owns the transaction, so the expiry rule is enforced
        // here rather than only at the command's edge: a future caller cannot
        // finalize a GTD from history while it can still fill.
        if envelope.order_type == "GTD" {
            let submitted = submission_started_at.as_deref().ok_or_else(|| {
                eprintln!(
                    "recovered-fill recovery failed: GTD attempt has no recorded submission time"
                );
                PersistentError::UnresolvedRecovery
            })?;
            require_gtd_expiry_settled(envelope.expires_at.as_deref(), submitted, Utc::now())
                .map_err(|error| {
                    eprintln!("recovered-fill recovery failed: {error}");
                    PersistentError::UnresolvedRecovery
                })?;
        }
        let receipt = if envelope.order_type == "GTD" {
            let requested = envelope.size.parse().map_err(|_| PersistentError::UnresolvedRecovery)?;
            crate::venue::OrderReceipt::from_expired_gtd_shares(requested, filled_qty)
                .map_err(|_| PersistentError::UnresolvedRecovery)?
        } else {
            crate::venue::intl_clob_exec::receipt_from_submitted_envelope(
                &envelope,
                if envelope.side == "BUY" { maker_notional_usdc } else { filled_qty },
                filled_qty,
            ).map_err(|error| {
                eprintln!("recovered-fill recovery failed: recovered receipt is invalid: {error}");
                PersistentError::UnresolvedRecovery
            })?
        };
        if receipt.filled_qty() != filled_qty {
            eprintln!("recovered-fill recovery failed: recovered receipt fill disagrees with strict history");
            return Err(PersistentError::UnresolvedRecovery);
        }
        if let Some(members) = rest_members {
            let total = members
                .iter()
                .try_fold(Decimal::ZERO, |sum, (_, qty)| sum.checked_add(*qty))
                .ok_or(PersistentError::UnresolvedRecovery)?;
            if total != filled_qty || members.iter().any(|(id, qty)| id.is_empty() || *qty <= Decimal::ZERO) {
                eprintln!("recovered-fill recovery failed: REST trade members do not add up to the recovered fill");
                return Err(PersistentError::UnresolvedRecovery);
            }
        }
        let feedback = match rest_members {
            Some(members) => {
                super::user_feedback::verify_gtd_members(
                    &mut conn,
                    attempt_id,
                    filled_qty,
                    &crate::venue::types::GtdSettlement::ConfirmedMembers(members.to_vec()),
                )
                .await
            }
            None => {
                super::user_feedback::verify_settled_quantity(&mut conn, attempt_id, filled_qty, true)
                    .await
            }
        };
        match feedback {
            Ok(true) => {}
            Ok(false) => {
                eprintln!("recovered-fill recovery failed: durable WS trade feedback conflicts with the REST trade members (trade identity, quantity or failure); case left open");
                return Err(PersistentError::UnresolvedRecovery);
            }
            Err(error) => {
                eprintln!("recovered-fill recovery failed: could not verify durable WS trade feedback: {error}");
                return Err(PersistentError::UnresolvedRecovery);
            }
        }

        let cases: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, case_type FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
             AND order_attempt_id = ? AND resolved_at IS NULL \
             AND case_type IN ('local_submission_failure', 'unknown_submission', 'strict_query_failure') \
             ORDER BY id",
        )
        .bind(account_id)
        .bind(intent_id)
        .bind(attempt_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let primary: Vec<i64> = cases.iter().filter(|(_, kind)| kind != "strict_query_failure")
            .map(|(id, _)| *id).collect();
        let strict: Vec<i64> = cases.iter().filter(|(_, kind)| kind == "strict_query_failure")
            .map(|(id, _)| *id).collect();
        if primary.len() > 1 || strict.len() > 1 || (primary.is_empty() && strict.is_empty()) {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let case_id = primary.first().or_else(|| strict.first()).expect("checked nonempty");

        let restored = sqlx::query(
            "UPDATE persistent_budget_reservations \
             SET amount_usdc = ?, state = 'reserved', release_reason = NULL, released_at = NULL \
             WHERE order_attempt_id = ? AND account_id = ? \
               AND state IN ('released_pre_boundary', 'reserved')",
        )
        .bind(maker_notional_usdc.to_string())
        .bind(attempt_id)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if restored.rows_affected() != 1 {
            eprintln!("recovered-fill recovery failed: reservation was not restorable");
            return Err(PersistentError::UnresolvedRecovery);
        }
        // Keep lot accounting, the attempt terminal record, and case closure
        // inside this same IMMEDIATE transaction. A crash can therefore leave
        // either the original uncertain state or the complete recovered state,
        // never a restored budget without its matching virtual lot.
        if let Err(error) = finalize_receipt_with_conn(&mut conn, intent_id, attempt_id, &receipt).await {
            eprintln!("recovered-fill recovery failed while applying receipt: {error}");
            return Err(PersistentError::Database(error.to_string()));
        }
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let attempt = sqlx::query(
            "UPDATE order_attempts SET status = 'finalized', filled_qty = ?, \
             accepted_qty = ?, remaining_qty = ?, failure_detail = NULL, \
             updated_at = ? WHERE id = ? AND status = 'uncertain'",
        )
        .bind(receipt.filled_qty().to_string())
        .bind(receipt.accepted_qty().to_string())
        .bind(receipt.remaining_qty().to_string())
        .bind(&now)
        .bind(attempt_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if attempt.rows_affected() != 1 {
            eprintln!("recovered-fill recovery failed: uncertain attempt did not finalize");
            return Err(PersistentError::UnresolvedRecovery);
        }
        let resolution = format!(
            "operator accounted recovered venue fill: {} shares; maker USDC principal {}; exact-envelope trade-history lookup",
            receipt.filled_qty(), maker_notional_usdc
        );
        let case = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND resolved_at IS NULL",
        )
        .bind(&now)
        .bind(&resolution)
        .bind(*case_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if case.rows_affected() != 1 {
            eprintln!("recovered-fill recovery failed: reconciliation case did not close");
            return Err(PersistentError::UnresolvedRecovery);
        }
        resolve_linked_strict_query_failure(
            &mut conn, account_id, intent_id, attempt_id, &now, &resolution,
        )
        .await?;
        super::market_slots::release_if_unused(&mut conn,intent_id).await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }
    .await;

    match result {
        Ok(case_id) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
            Ok(case_id)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(error)
        }
    }
}

/// An intent stranded by a late contradiction on a superseded FAK attempt
/// before `open_superseded_attempt_case` existed: the intent was moved to
/// `needs_reconcile` while its newer GTD attempt stayed `accepted`, so the
/// GTD dropped out of polling and user-feedback repair, and no operator
/// command accepted it (they require an `uncertain` attempt).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrandedGtdIntent {
    pub intent_id: i64,
    pub gtd_attempt_id: i64,
    pub superseded_attempt_ids: Vec<i64>,
    pub case_ids: Vec<i64>,
}

/// Lists every intent of the account that has exactly the stranded shape.
/// Read-only.
pub async fn find_stranded_gtd_intents(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<Vec<StrandedGtdIntent>, PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM copy_intents WHERE account_id = ? AND status = 'needs_reconcile' ORDER BY id",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    let mut found = Vec::new();
    for intent_id in ids {
        if let Some(stranded) = stranded_gtd_shape(&mut conn, account_id, intent_id).await? {
            found.push(stranded);
        }
    }
    Ok(found)
}

/// The full safety predicate, evaluated on one connection. Every condition
/// must hold; anything else is not this failure mode and is left alone:
///
/// * the intent belongs to the account and is `needs_reconcile`;
/// * its latest attempt is a GTD that is still `accepted`;
/// * it has at least one open reconciliation case, and every open case is
///   tied to an earlier, terminal (`finalized`/`rejected`/`error`) FAK
///   attempt of the same intent -- no case on the GTD itself and no
///   attempt-less case;
/// * no attempt of the intent is `submitting` or `uncertain`.
async fn stranded_gtd_shape(
    conn: &mut sqlx::SqliteConnection,
    account_id: i64,
    intent_id: i64,
) -> Result<Option<StrandedGtdIntent>, PersistentError> {
    let status: Option<String> =
        sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ? AND account_id = ?")
            .bind(intent_id)
            .bind(account_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    if status.as_deref() != Some("needs_reconcile") {
        return Ok(None);
    }
    let latest: Option<(i64, String, Option<String>)> = sqlx::query_as(
        "SELECT id, status, json_extract(envelope_json, '$.order_type') FROM order_attempts \
         WHERE intent_id = ? ORDER BY attempt_number DESC LIMIT 1",
    )
    .bind(intent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some((gtd_attempt_id, gtd_status, gtd_type)) = latest else {
        return Ok(None);
    };
    if gtd_status != "accepted" || gtd_type.as_deref() != Some("GTD") {
        return Ok(None);
    }
    let unsettled: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM order_attempts WHERE intent_id = ? AND status IN ('submitting','uncertain')",
    )
    .bind(intent_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if unsettled != 0 {
        return Ok(None);
    }
    type CaseRow = (i64, Option<i64>, Option<String>, Option<String>);
    let cases: Vec<CaseRow> = sqlx::query_as(
        "SELECT rc.id, rc.order_attempt_id, oa.status, json_extract(oa.envelope_json, '$.order_type') \
         FROM reconciliation_cases rc \
         LEFT JOIN order_attempts oa ON oa.id = rc.order_attempt_id AND oa.intent_id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.intent_id = ? AND rc.resolved_at IS NULL ORDER BY rc.id",
    )
    .bind(account_id)
    .bind(intent_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    if cases.is_empty() {
        return Ok(None);
    }
    let mut case_ids = Vec::new();
    let mut superseded = Vec::new();
    for (case_id, attempt_id, attempt_status, order_type) in cases {
        let Some(attempt_id) = attempt_id else {
            return Ok(None);
        };
        let terminal = matches!(attempt_status.as_deref(), Some("finalized" | "rejected" | "error"));
        if attempt_id == gtd_attempt_id || !terminal || order_type.as_deref() != Some("FAK") {
            return Ok(None);
        }
        case_ids.push(case_id);
        if !superseded.contains(&attempt_id) {
            superseded.push(attempt_id);
        }
    }
    Ok(Some(StrandedGtdIntent {
        intent_id,
        gtd_attempt_id,
        superseded_attempt_ids: superseded,
        case_ids,
    }))
}

/// Puts one stranded intent back where the fixed code would have left it:
/// intent `in_progress`, GTD still `accepted`, and the superseded FAK
/// case(s) still open. The open case keeps blocking new work on the token
/// and stays visible; only the GTD's own polling and repair resume.
///
/// The predicate is re-checked under `BEGIN IMMEDIATE`. No order is signed,
/// submitted or cancelled, and no reservation, lot, receipt, attempt status
/// or fuse is changed. The reason is appended to each open case's detail.
pub async fn restore_stranded_gtd_intent(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
    reason: &str,
) -> Result<StrandedGtdIntent, PersistentError> {
    if reason.trim().is_empty() {
        return Err(PersistentError::Config("a non-empty reason is required".into()));
    }
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.map_err(db_err)?;
    let result: Result<StrandedGtdIntent, PersistentError> = async {
        let stranded = stranded_gtd_shape(&mut conn, account_id, intent_id)
            .await?
            .ok_or(PersistentError::UnresolvedRecovery)?;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let updated = sqlx::query(
            "UPDATE copy_intents SET status = 'in_progress', updated_at = ? \
             WHERE id = ? AND account_id = ? AND status = 'needs_reconcile'",
        )
        .bind(&now)
        .bind(intent_id)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if updated.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let note = format!(
            " | {now} operator restored GTD attempt {} polling; case left open: {}",
            stranded.gtd_attempt_id,
            reason.trim()
        );
        for case_id in &stranded.case_ids {
            sqlx::query(
                "UPDATE reconciliation_cases SET detail = COALESCE(detail, '') || ? \
                 WHERE id = ? AND resolved_at IS NULL",
            )
            .bind(&note)
            .bind(case_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }
        Ok(stranded)
    }
    .await;
    match result {
        Ok(stranded) => {
            sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;
            Ok(stranded)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(error)
        }
    }
}

/// Resolves a pre-submit SELL case only when the durable virtual ledger proves
/// that this leader has no lot for the token. This is the safe recovery for an
/// older runner that misclassified an ordinary leader exit as balance drift.
pub async fn resolve_no_virtual_lot_sell_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    resolve_zero_sell_case(
        pool,
        account_id,
        intent_id,
        |lot, _| lot <= Decimal::ZERO,
        "no tracked virtual lot for leader sell; signal is not replayed",
        "verified no virtual lot for leader/token; no order attempt existed",
    )
    .await
}

/// Resolves the same pre-submit SELL case when the durable virtual lot is a
/// positive dust remainder below `MIN_ORDER_QTY`: it rounds to an empty order
/// and can never be sold, so the case was not balance drift. The lot itself
/// is left unchanged; later sells on it are rejected by sizing.
pub async fn resolve_dust_lot_sell_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    resolve_zero_sell_case(
        pool,
        account_id,
        intent_id,
        |lot, _| lot > Decimal::ZERO && lot < crate::copytrading::execute::MIN_ORDER_QTY,
        "tracked lot is below the minimum order quantity; signal is not replayed",
        "verified dust virtual lot below the minimum order quantity; no order attempt existed",
    )
    .await
}

/// Reject a never-submitted repeat SELL whose rounded leader lot is already
/// reserved by an older submitted SELL. The earlier order and lot stay intact.
pub async fn resolve_reserved_sell_case(
    pool: &SqlitePool, account_id: i64, intent_id: i64,
) -> Result<i64, PersistentError> {
    resolve_zero_sell_case(pool,account_id,intent_id,
        |lot,reserved| lot >= crate::copytrading::execute::MIN_ORDER_QTY && reserved > Decimal::ZERO
            && reserved >= crate::copytrading::execute::round_order_qty_down(lot),
        "sell position is already reserved by an earlier order; signal is not replayed",
        "verified earlier submitted SELL reserves the rounded leader lot; later signal had no order attempt",
    ).await
}

/// Closes the case left by the pre-fix deadline-sweep race (2026-11-16 intent
/// 166): the sweep cancelled an owned, already-expired intent during sizing,
/// sizing reported "intent state changed during sizing" as balance drift and
/// latched the fuse. Proven only when the intent never created any order
/// attempt and its decision deadline has passed; the intent is then the
/// expiry it would have been, and nothing is replayed, signed or submitted.
pub async fn resolve_expired_sizing_race_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let rows: Vec<(i64, Option<String>)> = sqlx::query_as(
        "SELECT rc.id, ci.decision_deadline_at FROM reconciliation_cases rc \
         JOIN copy_intents ci ON ci.id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.intent_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'balance_drift' \
           AND rc.detail = 'intent state changed during sizing' \
           AND ci.status = 'needs_reconcile'",
    )
    .bind(account_id)
    .bind(intent_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, deadline)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let expired = deadline
        .as_deref()
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .is_some_and(|value| Utc::now() > value);
    if !expired {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    let other_cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL AND id <> ?",
    )
    .bind(intent_id)
    .bind(case_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(db_err)?;
    if attempts != 0 || other_cases != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let intent_update = sqlx::query(
        "UPDATE copy_intents SET status = 'cancelled', rejection_reason = 'decision deadline expired', \
         reserved_qty = '0', updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if intent_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    crate::copytrading::shared_funding::release_unsent_with_conn(&mut tx, intent_id)
        .await
        .map_err(PersistentError::Database)?;
    crate::copytrading::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(PersistentError::Database)?;
    let case_update = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
         WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind("expired during the deadline-sweep sizing race; no order attempt existed")
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if case_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

/// Returns a GTD that the pre-EVIDENCE-02 poll escalated as
/// `strict_query_failure` (order lookup 404 after expiry) to the normal
/// terminal path, only when the authenticated user channel already holds the
/// exact order's terminal (CANCELLATION whose size_matched equals the
/// confirmed members). The next poll then finalizes from that evidence in the
/// usual transaction; nothing is signed, submitted, replayed or released here.
pub async fn requeue_gtd_ws_terminal(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
) -> Result<i64, PersistentError> {
    if crate::copytrading::user_feedback::gtd_ws_terminal(pool, attempt_id, &["uncertain"])
        .await
        .map_err(PersistentError::Database)?
        .is_none()
    {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT rc.id, ci.id FROM reconciliation_cases rc \
         JOIN order_attempts a ON a.id = rc.order_attempt_id \
         JOIN copy_intents ci ON ci.id = a.intent_id \
         WHERE rc.account_id = ? AND rc.order_attempt_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'strict_query_failure' \
           AND rc.detail LIKE 'GTD live-order lookup failed after expiry margin%' \
           AND a.status = 'uncertain' AND json_extract(a.envelope_json,'$.order_type') = 'GTD' \
           AND a.failure_detail LIKE 'GTD live-order lookup failed after expiry margin%' \
           AND ci.status = 'needs_reconcile' \
           AND NOT EXISTS(SELECT 1 FROM order_attempts later WHERE later.intent_id = ci.id \
               AND later.attempt_number > a.attempt_number)",
    )
    .bind(account_id)
    .bind(attempt_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, intent_id)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let other_cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL AND id <> ?",
    )
    .bind(intent_id)
    .bind(case_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(db_err)?;
    if other_cases != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let attempt = sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', failure_detail = NULL, updated_at = ? \
         WHERE id = ? AND status = 'uncertain'",
    )
    .bind(&now)
    .bind(attempt_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    let intent = sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', updated_at = ? \
         WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    let case = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind("authenticated user-channel terminal present; returned to the normal GTD terminal path")
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if attempt.rows_affected() != 1 || intent.rows_affected() != 1 || case.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

async fn resolve_zero_sell_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
    lot_qualifies: impl Fn(Decimal, Decimal) -> bool,
    rejection_reason: &str,
    resolution: &str,
) -> Result<i64, PersistentError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    let rows: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT rc.id, ci.leader_id, ci.token_id FROM reconciliation_cases rc \
         JOIN copy_intents ci ON ci.id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.intent_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'balance_drift' \
           AND rc.detail = 'computed sell quantity is not positive' \
           AND ci.status = 'needs_reconcile' AND ci.side = 'SELL'",
    )
    .bind(account_id)
    .bind(intent_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, leader_id, token_id)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    if attempts != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let lot: Option<String> = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = ? AND leader_id = ? AND token_id = ?",
    )
    .bind(account_id)
    .bind(leader_id)
    .bind(token_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db_err)?;
    let lot = match lot {
        None => Decimal::ZERO,
        Some(value) => value
            .parse::<Decimal>()
            .map_err(|_| PersistentError::MalformedBudgetState)?,
    };
    let prior:Vec<String>=sqlx::query_scalar("SELECT i.reserved_qty FROM copy_intents i WHERE i.account_id=? AND i.leader_id=? AND i.token_id=? AND i.id<? AND i.side='SELL' AND i.status='in_progress' AND EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id=i.id AND a.status IN ('submitting','accepted','uncertain') AND a.submission_started_at IS NOT NULL)")
        .bind(account_id).bind(leader_id).bind(token_id).bind(intent_id).fetch_all(&mut *tx).await.map_err(db_err)?;
    let mut reserved=Decimal::ZERO;
    for raw in prior {
        let qty:Decimal=raw.parse().map_err(|_|PersistentError::MalformedBudgetState)?;
        if qty<Decimal::ZERO {return Err(PersistentError::MalformedBudgetState);}
        reserved=reserved.checked_add(qty).ok_or(PersistentError::MalformedBudgetState)?;
    }
    if !lot_qualifies(lot,reserved) {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let intent_update = sqlx::query(
        "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, \
         reserved_qty = '0', updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(rejection_reason)
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if intent_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let case_update = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
         WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind(resolution)
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if case_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

async fn validate_account_and_leaders(
    pool: &SqlitePool,
    config: &PersistentRuntimeConfig,
) -> Result<(), PersistentError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    let result = validate_account_and_leaders_tx(&mut tx, config).await;
    tx.commit().await.map_err(db_err)?;
    result
}

async fn validate_account_and_leaders_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    config: &PersistentRuntimeConfig,
) -> Result<(), PersistentError> {
    let account_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM accounts WHERE id = ?")
        .bind(config.account_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;
    if account_count != 1 {
        return Err(PersistentError::Config(
            "persistent account does not exist".to_owned(),
        ));
    }
    let enabled: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM leader_config WHERE enabled = 1 ORDER BY id")
            .fetch_all(&mut **tx)
            .await
            .map_err(db_err)?;
    let enabled: BTreeSet<i64> = enabled.into_iter().collect();
    if enabled != config.allowed_leader_ids {
        return Err(PersistentError::ConfigMismatch);
    }
    Ok(())
}

fn required_env(name: &'static str) -> Result<String, PersistentError> {
    env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| PersistentError::Config(format!("missing {name}")))
}

fn parse_i64_env(name: &'static str) -> Result<i64, PersistentError> {
    required_env(name)?
        .parse()
        .map_err(|_| PersistentError::Config(format!("invalid {name}")))
}

fn parse_u64_env(name: &'static str) -> Result<u64, PersistentError> {
    let value: u64 = required_env(name)?
        .parse()
        .map_err(|_| PersistentError::Config(format!("invalid {name}")))?;
    if value == 0 {
        return Err(PersistentError::Config(format!("{name} must be positive")));
    }
    Ok(value)
}

fn parse_allowed_leaders(raw: &str) -> Result<BTreeSet<i64>, PersistentError> {
    let mut ids = BTreeSet::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let id: i64 = trimmed
            .parse()
            .map_err(|_| PersistentError::Config(format!("invalid leader id: {trimmed}")))?;
        if id <= 0 {
            return Err(PersistentError::Config(
                "leader ids must be positive".to_owned(),
            ));
        }
        ids.insert(id);
    }
    if ids.is_empty() {
        return Err(PersistentError::Config(
            "at least one allowed leader is required".to_owned(),
        ));
    }
    Ok(ids)
}

fn parse_decimal(raw: &str, name: &'static str) -> Result<Decimal, PersistentError> {
    raw.parse()
        .map_err(|_| PersistentError::Config(format!("invalid {name}")))
}

fn non_empty<'a>(value: &'a str, field: &'static str) -> Result<&'a str, PersistentError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        Err(PersistentError::Config(format!(
            "{field} must not be empty"
        )))
    } else {
        Ok(trimmed)
    }
}

fn db_err(error: sqlx::Error) -> PersistentError {
    PersistentError::Database(error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersistentError {
    Database(String),
    Config(String),
    MissingConfig,
    ConfigMismatch,
    AlreadyConfigured,
    FuseOpen,
    FuseNotOpen,
    UnresolvedRecovery,
    MalformedBudgetState,
    InvalidAttemptTransition,
    DecisionExpired,
    BudgetExceeded {
        used: Decimal,
        requested: Decimal,
        cap: Decimal,
    },
    /// One intent exceeded the account's per-order ceiling before submission.
    /// The orchestrator rejects only that intent; the process and fuse remain
    /// healthy because no network boundary or budget reservation was crossed.
    OrderNotionalExceeded {
        requested: Decimal,
        cap: Decimal,
    },
    /// One Leader has spent its own budget. Deliberately not an account-level
    /// fault: the other Leaders are unaffected, and halting the process for
    /// one of them is what let a single high-frequency Leader take the whole
    /// portfolio off the market for the rest of the day.
    LeaderBudgetExhausted {
        leader_id: i64,
        used: Decimal,
        requested: Decimal,
        cap: Decimal,
    },
    /// The account rolling-window cap cannot fit the next order. The cap
    /// itself stays exact: no reservation may be written past it. Only the
    /// reaction changes from "halt the process" to "skip this signal" -- the
    /// orchestrator intercepts this variant and converts it to a
    /// pre-boundary rejection, exactly like `LeaderBudgetExhausted`. A
    /// fail-closed exit is still wired as a backstop so an unhandled site
    /// stops the runner instead of silently bypassing the ceiling.
    AccountBudgetExhausted {
        used: Decimal,
        requested: Decimal,
        cap: Decimal,
    },
    /// The shared admission gate is closed: a realtime reconnect gap, a
    /// latched circuit breaker, or a stop request. Nothing crossed the venue
    /// boundary and no reservation was taken, so the orchestrator closes the
    /// attempt out and leaves the intent runnable. It is a refusal to act
    /// now, never a failure of the order.
    AdmissionClosed,
}

impl PersistentError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::FuseOpen => EXIT_FUSE_OPEN,
            Self::Config(_)
            | Self::MissingConfig
            | Self::ConfigMismatch
            | Self::AlreadyConfigured => EXIT_CONFIG,
            Self::UnresolvedRecovery => EXIT_UNRESOLVED_RECOVERY,
            // LeaderBudgetExhausted shares the fail-closed exit as a backstop
            // only. The caller is expected to intercept it and reject the one
            // intent; reaching here means nobody did, and halting is the safe
            // reading of an unhandled budget condition. AccountBudgetExhausted
            // is the same shape: submit_prepared intercepts it long before
            // this point, and the runner's no-fuse list agrees; the exit
            // mapping is a backstop that only fires if both layers were
            // bypassed.
            Self::MalformedBudgetState
            | Self::BudgetExceeded { .. }
            | Self::OrderNotionalExceeded { .. }
            | Self::LeaderBudgetExhausted { .. }
            | Self::AccountBudgetExhausted { .. } => EXIT_BUDGET_STATE,
            // A closed admission gate is never expected to reach an exit: the
            // orchestrator turns it into a pre-boundary refusal. It shares the
            // fuse exit only as a fail-closed backstop.
            Self::Database(_)
            | Self::FuseNotOpen
            | Self::InvalidAttemptTransition
            | Self::DecisionExpired
            | Self::AdmissionClosed => EXIT_FUSE_OPEN,
        }
    }
}

impl fmt::Display for PersistentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "persistent database error: {error}"),
            Self::Config(error) => write!(formatter, "persistent config error: {error}"),
            Self::MissingConfig => write!(formatter, "persistent config is missing"),
            Self::ConfigMismatch => write!(
                formatter,
                "persistent runtime config does not match the database"
            ),
            Self::AlreadyConfigured => write!(formatter, "persistent config already exists"),
            Self::FuseOpen => write!(formatter, "persistent execution fuse is open"),
            Self::FuseNotOpen => write!(formatter, "persistent execution fuse is not open"),
            Self::UnresolvedRecovery => write!(
                formatter,
                "persistent startup found unresolved reconciliation or uncertain submission state"
            ),
            Self::MalformedBudgetState => write!(formatter, "persistent budget state is malformed"),
            Self::InvalidAttemptTransition => {
                write!(formatter, "persistent attempt transition is invalid")
            }
            Self::DecisionExpired => write!(
                formatter,
                "persistent decision deadline expired before submit"
            ),
            Self::BudgetExceeded {
                used,
                requested,
                cap,
            } => write!(
                formatter,
                "account cumulative-turnover circuit breaker exceeded: used={used} requested={requested} cap={cap}"
            ),
            Self::OrderNotionalExceeded { requested, cap } => write!(
                formatter,
                "account per-order notional exceeded: requested={requested} cap={cap}"
            ),
            Self::LeaderBudgetExhausted {
                leader_id,
                used,
                requested,
                cap,
            } => write!(
                formatter,
                "leader {leader_id} rolling budget exhausted: \
                 used={used} requested={requested} cap={cap}"
            ),
            // The "account rolling budget exhausted" prefix is the contract
            // with the notifier / ops panel; do not rephrase it.
            Self::AccountBudgetExhausted {
                used,
                requested,
                cap,
            } => write!(
                formatter,
                "account rolling budget exhausted: used={used} requested={requested} cap={cap}"
            ),
            Self::AdmissionClosed => {
                write!(formatter, "submission admission is closed")
            }
        }
    }
}

impl std::error::Error for PersistentError {}

#[cfg(test)]
mod tests;
