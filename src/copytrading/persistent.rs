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
mod tests {
    mod zero_receipt_tests;
    use super::*;
    use crate::copytrading::{
        db::open_and_migrate,
        reconcile::{load_or_prepare_attempt, PreparedOrderEnvelope},
    };

    struct TestDb {
        pool: SqlitePool,
        path: std::path::PathBuf,
    }

    impl TestDb {
        async fn new() -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static COUNTER: AtomicU64 = AtomicU64::new(0);

            let path = std::env::temp_dir().join(format!(
                "polycopy-engine-persistent-test-{}-{}.sqlite",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            let pool = open_and_migrate(&path).await.expect("migrate");
            Self { pool, path }
        }
    }

    impl std::ops::Deref for TestDb {
        type Target = SqlitePool;
        fn deref(&self) -> &SqlitePool {
            &self.pool
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
            let _ = std::fs::remove_file(format!("{}-wal", self.path.display()));
            let _ = std::fs::remove_file(format!("{}-shm", self.path.display()));
        }
    }

    fn cfg() -> PersistentRuntimeConfig {
        PersistentRuntimeConfig::from_values(1, true, "1", "1", "5", 86_400, 1, 60)
            .expect("valid config")
    }

    #[test]
    fn persistent_per_order_cap_is_bounded_only_by_the_account_rolling_budget() {
        let accepted =
            PersistentRuntimeConfig::from_values(1, true, "1", "100", "1000", 86_400, 1, 60)
                .expect("a 100 USDC cap inside a 1000 USDC rolling budget must be accepted");
        assert_eq!(accepted.max_order_notional, Decimal::new(100, 0));
        assert_eq!(accepted.rolling_budget, Decimal::new(1000, 0));

        let at_budget =
            PersistentRuntimeConfig::from_values(1, true, "1", "1000", "1000", 86_400, 1, 60)
                .expect("a per-order cap equal to the whole rolling budget must be accepted");
        assert_eq!(at_budget.max_order_notional, Decimal::new(1000, 0));

        let unchanged_at_ten =
            PersistentRuntimeConfig::from_values(1, true, "1", "10", "1000", 86_400, 1, 60)
                .expect("the existing 10 USDC configuration must remain accepted");
        assert_eq!(unchanged_at_ten.max_order_notional, Decimal::new(10, 0));

        assert_eq!(
            PersistentRuntimeConfig::from_values(1, true, "1", "1000.01", "1000", 86_400, 1, 60),
            Err(PersistentError::Config(
                "per-order cap 1000.01 exceeds the account rolling budget 1000".to_owned()
            ))
        );
        assert_eq!(
            PersistentRuntimeConfig::from_values(1, true, "1", "0", "1000", 86_400, 1, 60),
            Err(PersistentError::Config(
                "per-order cap 0 must be > 0 (account rolling budget 1000)".to_owned()
            ))
        );
    }

    async fn seed_base(db: &SqlitePool) {
        sqlx::query(
            "INSERT INTO accounts (id, label, signing_address, funder_address, signature_type) \
             VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', \
             '0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 'gnosis_safe')",
        )
        .execute(db)
        .await
        .expect("account");
        sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (1, 'leader', 1)")
            .execute(db)
            .await
            .expect("leader");
    }

    async fn seed_attempt(
        db: &SqlitePool,
        event_key: &str,
        notional: &str,
        deadline: DateTime<Utc>,
    ) -> (i64, i64) {
        let event_id: i64 = sqlx::query_scalar(
            "INSERT INTO leader_events \
             (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
             VALUES (?, 1, '0xcond', '123456', 0, 'BUY', '1', '1', ?, ?) RETURNING id",
        )
        .bind(event_key)
        .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true))
        .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true))
        .fetch_one(db)
        .await
        .expect("event");
        let intent_id: i64 = sqlx::query_scalar(
            "INSERT INTO copy_intents \
             (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
              planned_qty, planned_price, planned_notional_usdc, reserved_qty, shard_scheme_version, lane_count, shard_id, status, decision_deadline_at) \
             VALUES (?, 1, 1, '123456', 'BUY', '{}', 'hash', ?, '1', ?, ?, 1, 1, 0, 'in_progress', ?) RETURNING id",
        )
        .bind(event_id)
        .bind(notional)
        .bind(notional)
        .bind(notional)
        .bind(deadline.to_rfc3339_opts(SecondsFormat::Millis, true))
        .fetch_one(db)
        .await
        .expect("intent");
        let envelope = PreparedOrderEnvelope {
            token_id: "123456".to_owned(),
            side: "BUY".to_owned(),
            price: "1".to_owned(),
            size: notional.to_owned(),
            buy_budget_usdc: Some(notional.to_owned()),
            buy_shares_exact: false,
            salt: intent_id as u64,
            order_type: "FAK".to_owned(),
            expires_at: None,
            post_only: false,
            expected_taker_order_id: format!("0x{intent_id:x}"),
            signed_order_json: "{}".to_owned(),
        };
        load_or_prepare_attempt(db, intent_id, 1, &envelope)
            .await
            .expect("attempt");
        let attempt_id: i64 =
            sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
                .bind(intent_id)
                .fetch_one(db)
                .await
                .expect("attempt id");
        (intent_id, attempt_id)
    }

    /// Like `seed_attempt`, but for a named Leader. The per-Leader budget is
    /// only meaningful with more than one Leader in play.
    async fn seed_attempt_for_leader(
        db: &SqlitePool,
        leader_id: i64,
        event_key: &str,
        notional: &str,
        deadline: DateTime<Utc>,
    ) -> (i64, i64) {
        let event_id: i64 = sqlx::query_scalar(
            "INSERT INTO leader_events \
             (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
             VALUES (?, ?, '0xcond', '123456', 0, 'BUY', '1', '1', ?, ?) RETURNING id",
        )
        .bind(event_key)
        .bind(leader_id)
        .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true))
        .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true))
        .fetch_one(db)
        .await
        .expect("event");
        let intent_id: i64 = sqlx::query_scalar(
            "INSERT INTO copy_intents \
             (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
              planned_qty, planned_price, planned_notional_usdc, reserved_qty, shard_scheme_version, lane_count, shard_id, status, decision_deadline_at) \
             VALUES (?, 1, ?, '123456', 'BUY', '{}', 'hash', ?, '1', ?, ?, 1, 1, 0, 'in_progress', ?) RETURNING id",
        )
        .bind(event_id)
        .bind(leader_id)
        .bind(notional)
        .bind(notional)
        .bind(notional)
        .bind(deadline.to_rfc3339_opts(SecondsFormat::Millis, true))
        .fetch_one(db)
        .await
        .expect("intent");
        let envelope = PreparedOrderEnvelope {
            token_id: "123456".to_owned(),
            side: "BUY".to_owned(),
            price: "1".to_owned(),
            size: notional.to_owned(),
            buy_budget_usdc: Some(notional.to_owned()),
            buy_shares_exact: false,
            salt: intent_id as u64,
            order_type: "FAK".to_owned(),
            expires_at: None,
            post_only: false,
            expected_taker_order_id: format!("0x{intent_id:x}"),
            signed_order_json: "{}".to_owned(),
        };
        load_or_prepare_attempt(db, intent_id, 1, &envelope)
            .await
            .expect("attempt");
        let attempt_id: i64 =
            sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
                .bind(intent_id)
                .fetch_one(db)
                .await
                .expect("attempt id");
        (intent_id, attempt_id)
    }

    async fn seed_second_leader(db: &SqlitePool) {
        sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (2, 'leader-two', 1)")
            .execute(db)
            .await
            .expect("second leader");
    }

    async fn set_leader_budget(db: &SqlitePool, leader_id: i64, budget: &str, window: Option<i64>) {
        sqlx::query(
            "INSERT INTO leader_policy \
             (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
              tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, \
              rolling_budget_usdc, budget_window_seconds) \
             VALUES (?, 3, 3, 100, '0.01', '0.01', '0.99', '5', '0', ?, ?)",
        )
        .bind(leader_id)
        .bind(budget)
        .bind(window)
        .execute(db)
        .await
        .expect("leader budget");
    }

    #[tokio::test]
    async fn one_leader_exhausting_its_budget_leaves_the_others_trading() {
        // The whole point. Before per-Leader budgets a single high-frequency
        // Leader consumed the shared ceiling and took the entire portfolio off
        // the market for the rest of the day -- which meant the day's fills
        // were chosen by whichever Leader happened to fire first.
        let db = TestDb::new().await;
        seed_base(&db).await;
        seed_second_leader(&db).await;
        set_leader_budget(&db, 1, "1", None).await;
        set_leader_budget(&db, 2, "1", None).await;
        let config = PersistentRuntimeConfig::from_values(1, true, "1,2", "5", "50", 86_400, 1, 60)
            .expect("config");
        init_config(&db, &config).await.expect("config persisted");
        let now = Utc::now();
        let deadline = now + chrono::Duration::seconds(60);

        let (first_intent, first_attempt) =
            seed_attempt_for_leader(&db, 1, "one-a", "1", deadline).await;
        reserve_budget_and_mark_submitting(&db, &config, first_intent, first_attempt, now)
            .await
            .expect("leader one spends its budget");

        let (second_intent, second_attempt) =
            seed_attempt_for_leader(&db, 1, "one-b", "1", deadline).await;
        let exhausted =
            reserve_budget_and_mark_submitting(&db, &config, second_intent, second_attempt, now)
                .await;
        assert!(matches!(
            exhausted,
            Err(PersistentError::LeaderBudgetExhausted { leader_id: 1, .. })
        ));

        let (other_intent, other_attempt) =
            seed_attempt_for_leader(&db, 2, "two-a", "1", deadline).await;
        reserve_budget_and_mark_submitting(&db, &config, other_intent, other_attempt, now)
            .await
            .expect("leader two is unaffected");
    }

    #[tokio::test]
    async fn a_leader_without_a_budget_is_bound_only_by_the_account_ceiling() {
        // Applying the migration must change nothing until an operator opts in.
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "5", "50", 86_400, 1, 60)
            .expect("config");
        init_config(&db, &config).await.expect("config persisted");
        let now = Utc::now();
        let deadline = now + chrono::Duration::seconds(60);

        for key in ["none-a", "none-b", "none-c"] {
            let (intent_id, attempt_id) = seed_attempt_for_leader(&db, 1, key, "1", deadline).await;
            reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now)
                .await
                .expect("no per-leader limit applies");
        }
    }

    #[tokio::test]
    async fn the_account_ceiling_still_refuses_even_when_leader_budgets_allow_it() {
        // The account budget stays fail-closed at the seam: per-Leader limits
        // are an extra gate, never a way around the shared one. The reaction
        // to a refusal changes from "halt the process" to "skip this signal"
        // -- see orchestrate::submit_prepared's intercept arm and the runner's
        // no-fuse list -- so this test now asserts the new skippable variant
        // and proves nothing was written past the ceiling.
        let db = TestDb::new().await;
        seed_base(&db).await;
        set_leader_budget(&db, 1, "50", None).await;
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "1", "1", 86_400, 1, 60)
            .expect("config");
        init_config(&db, &config).await.expect("config persisted");
        let now = Utc::now();
        let deadline = now + chrono::Duration::seconds(60);

        let (first_intent, first_attempt) =
            seed_attempt_for_leader(&db, 1, "cap-a", "1", deadline).await;
        reserve_budget_and_mark_submitting(&db, &config, first_intent, first_attempt, now)
            .await
            .expect("first fits the account ceiling");

        let (second_intent, second_attempt) =
            seed_attempt_for_leader(&db, 1, "cap-b", "1", deadline).await;
        let refused =
            reserve_budget_and_mark_submitting(&db, &config, second_intent, second_attempt, now)
                .await;
        assert!(
            matches!(
                refused,
                Err(PersistentError::AccountBudgetExhausted { .. })
            ),
            "the rolling-window refusal must surface as AccountBudgetExhausted, not the legacy BudgetExceeded variant"
        );

        // Exactly one reservation row, belonging to the first intent. The
        // refusal path rolled back its transaction, so nothing was written
        // past the ceiling.
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT order_attempt_id, state FROM persistent_budget_reservations ORDER BY id",
        )
        .fetch_all(&db.pool)
        .await
        .expect("reservation rows");
        assert_eq!(rows.len(), 1, "exactly one reservation fits the ceiling");
        assert_eq!(rows[0].0, first_attempt);
        assert_eq!(rows[0].1, "reserved");

        // The refused intent's attempt is still `prepared` -- nothing crossed
        // the venue boundary and the mark_submitting transition did not fire.
        let attempt_status: String =
            sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
                .bind(second_attempt)
                .fetch_one(&db.pool)
                .await
                .expect("refused attempt status");
        assert_eq!(
            attempt_status, "prepared",
            "a refused reservation must not have transitioned the attempt"
        );
    }

    #[tokio::test]
    async fn the_account_cap_stays_exact_under_repeated_refusals() {
        // Per docs/account-rolling-budget-halts-engine.md: the cap must hold
        // even with repeated refusals -- nothing past the ceiling is ever
        // reserved, and the reserved total never overshoots.
        let db = TestDb::new().await;
        seed_base(&db).await;
        set_leader_budget(&db, 1, "50", None).await;
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "5", "10", 86_400, 1, 60)
            .expect("config: 10 USDC account cap, 5 USDC per-order ceiling");
        init_config(&db, &config).await.expect("config persisted");
        let now = Utc::now();
        let deadline = now + chrono::Duration::seconds(60);

        // 4 + 4 fits exactly. The third 4 must be refused and the reserved
        // total must stay at 8.
        for key in ["cap-x", "cap-y"] {
            let (intent, attempt) =
                seed_attempt_for_leader(&db, 1, key, "4", deadline).await;
            reserve_budget_and_mark_submitting(&db, &config, intent, attempt, now)
                .await
                .expect("4 + (0 or 4) fits under a 10 USDC account ceiling");
        }

        let (refused_intent, refused_attempt) =
            seed_attempt_for_leader(&db, 1, "cap-z", "4", deadline).await;
        assert!(matches!(
            reserve_budget_and_mark_submitting(&db, &config, refused_intent, refused_attempt, now)
                .await,
            Err(PersistentError::AccountBudgetExhausted { .. })
        ));

        let reserved_amounts: Vec<String> = sqlx::query_scalar(
            "SELECT amount_usdc FROM persistent_budget_reservations \
             WHERE state = 'reserved' ORDER BY id",
        )
        .fetch_all(&db.pool)
        .await
        .expect("reservation amounts");
        let reserved_total: Decimal = reserved_amounts
            .iter()
            .map(|s| s.parse::<Decimal>().expect("amount parses"))
            .sum();
        assert_eq!(
            reserved_total,
            Decimal::new(8, 0),
            "the reserved total must never exceed the cap, even after refusals"
        );
    }

    #[tokio::test]
    async fn the_account_budget_refusal_rolls_off_without_a_restart() {
        // The whole point of changing the reaction from "halt" to "skip":
        // once the filling reservations age out of the window, the same
        // process must accept the next signal -- no operator intervention
        // required.
        let db = TestDb::new().await;
        seed_base(&db).await;
        // 60-second account window so the test can advance past it.
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "5", "8", 60, 1, 60)
            .expect("config");
        init_config(&db, &config).await.expect("config persisted");
        let now = Utc::now();
        let deadline = now + chrono::Duration::seconds(120);

        let (first_intent, first_attempt) =
            seed_attempt_for_leader(&db, 1, "roll-a", "4", deadline).await;
        reserve_budget_and_mark_submitting(&db, &config, first_intent, first_attempt, now)
            .await
            .expect("first fits the ceiling");

        let (second_intent, second_attempt) =
            seed_attempt_for_leader(&db, 1, "roll-b", "4", deadline).await;
        reserve_budget_and_mark_submitting(&db, &config, second_intent, second_attempt, now)
            .await
            .expect("second fits the ceiling");

        // Third intent at the same `now` cannot fit (4 + 4 = 8 used).
        let (refused_intent, refused_attempt) =
            seed_attempt_for_leader(&db, 1, "roll-c", "4", deadline).await;
        assert!(matches!(
            reserve_budget_and_mark_submitting(&db, &config, refused_intent, refused_attempt, now)
                .await,
            Err(PersistentError::AccountBudgetExhausted { .. })
        ));

        // Advance past the 60s window. The earlier two reservations fall
        // outside it, so the next attempt fits again -- in the same process,
        // without a restart and without touching the fuse.
        let later = now + chrono::Duration::seconds(120);
        let (resumed_intent, resumed_attempt) = seed_attempt_for_leader(
            &db,
            1,
            "roll-d",
            "4",
            later + chrono::Duration::seconds(60),
        )
        .await;
        reserve_budget_and_mark_submitting(&db, &config, resumed_intent, resumed_attempt, later)
            .await
            .expect("after the window rolls off the next signal must be accepted");

        let fuse_open: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM persistent_execution_fuse WHERE account_id = ?)",
        )
        .bind(1)
        .fetch_one(&db.pool)
        .await
        .expect("fuse check");
        assert_eq!(
            fuse_open, 0,
            "a refused signal must not have latched the fuse"
        );
    }

    #[tokio::test]
    async fn account_budget_exhausted_exit_code_matches_its_backstop() {
        // Mirrors `LeaderBudgetExhausted` and `OrderNotionalExceeded`: the
        // new variant keeps the same fail-closed exit code as a backstop,
        // even though the orchestrator intercepts it before the runner ever
        // sees it. Anyone bypassing the intercept must still stop the runner.
        assert_eq!(
            PersistentError::AccountBudgetExhausted {
                used: Decimal::new(550, 0),
                requested: Decimal::new(50, 0),
                cap: Decimal::new(600, 0),
            }
            .exit_code(),
            EXIT_BUDGET_STATE
        );
        // The Display prefix is the notifier contract -- pin it.
        let rendered = PersistentError::AccountBudgetExhausted {
            used: Decimal::new(550, 0),
            requested: Decimal::new(50, 0),
            cap: Decimal::new(600, 0),
        }
        .to_string();
        assert!(
            rendered.starts_with("account rolling budget exhausted:"),
            "Display must start with the stable prefix, got: {rendered}"
        );
        assert!(rendered.contains("used=550"));
        assert!(rendered.contains("requested=50"));
        assert!(rendered.contains("cap=600"));

        // What must NOT change: MalformedBudgetState, the per-order
        // BudgetExceeded that the marker maps to OrderNotionalExceeded, and
        // the reconfigure BudgetExceeded all keep their old exit code. They
        // are still fail-closed.
        assert_eq!(PersistentError::MalformedBudgetState.exit_code(), EXIT_BUDGET_STATE);
        assert_eq!(
            PersistentError::BudgetExceeded {
                used: Decimal::ZERO,
                requested: Decimal::new(15, 0),
                cap: Decimal::new(10, 0),
            }
            .exit_code(),
            EXIT_BUDGET_STATE
        );
        assert_eq!(
            PersistentError::OrderNotionalExceeded {
                requested: Decimal::new(15, 0),
                cap: Decimal::new(10, 0),
            }
            .exit_code(),
            EXIT_BUDGET_STATE
        );
    }

    /// A live halt: leader 2 bought 11.36 shares for 5.00 USDC at 0.50, the
    /// price went to 0.75, and mirroring the exit meant an 8.52 USDC sell.
    /// Held to the buy ceiling it tripped BudgetExceeded and stopped copying
    /// for all seven Leaders -- so the better the position did, the surer the
    /// halt. Closing a position opens no new exposure and its notional is not
    /// configuration's to set, so the ceiling must not apply to it.
    #[tokio::test]
    async fn a_profitable_exit_above_the_per_order_ceiling_still_reserves() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "5", "1000", 86_400, 1, 60)
            .expect("config");
        init_config(&db, &config).await.expect("config persisted");
        let now = Utc::now();
        let deadline = now + chrono::Duration::seconds(60);

        let (buy_intent, buy_attempt) = seed_attempt(&db, "entry", "8.52", deadline).await;
        assert!(
            matches!(
                reserve_budget_and_mark_submitting(&db, &config, buy_intent, buy_attempt, now)
                    .await,
                Err(PersistentError::BudgetExceeded { .. })
            ),
            "a BUY above the ceiling must still be refused"
        );

        let (sell_intent, sell_attempt) = seed_attempt(&db, "exit", "8.52", deadline).await;
        sqlx::query("UPDATE copy_intents SET side = 'SELL' WHERE id = ?")
            .bind(sell_intent)
            .execute(&*db)
            .await
            .expect("side");
        reserve_budget_and_mark_submitting(&db, &config, sell_intent, sell_attempt, now)
            .await
            .expect("the same notional as an exit must be allowed through");
    }

    #[tokio::test]
    async fn a_leader_budget_rolls_off_with_its_own_window() {
        // A Leader may hold a window shorter than the account's -- that is the
        // point of allowing one at all, since a 24-hour window bounds turnover
        // rather than exposure on markets that settle in five minutes.
        let db = TestDb::new().await;
        seed_base(&db).await;
        set_leader_budget(&db, 1, "1", Some(60)).await;
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "5", "50", 86_400, 1, 60)
            .expect("config");
        init_config(&db, &config).await.expect("config persisted");
        let now = Utc::now();

        let (first_intent, first_attempt) =
            seed_attempt_for_leader(&db, 1, "roll-a", "1", now + chrono::Duration::seconds(60))
                .await;
        reserve_budget_and_mark_submitting(&db, &config, first_intent, first_attempt, now)
            .await
            .expect("spends the leader budget");

        let later = now + chrono::Duration::seconds(120);
        let (second_intent, second_attempt) =
            seed_attempt_for_leader(&db, 1, "roll-b", "1", later + chrono::Duration::seconds(60))
                .await;
        reserve_budget_and_mark_submitting(&db, &config, second_intent, second_attempt, later)
            .await
            .expect("the earlier reservation has rolled out of the 60s window");
    }

    #[tokio::test]
    async fn the_budget_window_accepts_a_range_instead_of_one_value() {
        // The single permitted value is what made this control unusable for
        // five-minute markets.
        assert!(PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 60, 1, 60).is_ok());
        assert!(
            PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 86_400, 1, 60).is_ok()
        );
        assert!(PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 30, 1, 60).is_err());
        assert!(
            PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 90_000, 1, 60).is_err()
        );
    }

    #[tokio::test]
    async fn init_refuses_to_overwrite_and_verify_requires_exact_config() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        init_config(&db, &config).await.expect("init");
        assert!(matches!(
            init_config(&db, &config).await,
            Err(PersistentError::AlreadyConfigured)
        ));
        verify_config(&db, &config).await.expect("verify");
        let mismatched =
            PersistentRuntimeConfig::from_values(1, true, "1", "1", "4", 86_400, 1, 60)
                .expect("valid but different");
        assert_eq!(
            verify_config(&db, &mismatched).await,
            Err(PersistentError::ConfigMismatch)
        );
    }

    #[tokio::test]
    async fn persistent_config_accepts_multiple_leaders_and_a_configured_budget() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (2, 'leader-two', 1)")
            .execute(&*db)
            .await
            .expect("second leader");

        let config = PersistentRuntimeConfig::from_values(1, true, "1,2", "1", "50", 86_400, 1, 60)
            .expect(
                "a non-empty multi-leader configuration and explicit positive budget are valid",
            );
        init_config(&db, &config)
            .await
            .expect("init multi-leader config");
        verify_config(&db, &config)
            .await
            .expect("verify multi-leader config");
    }

    #[tokio::test]
    async fn reconfigure_updates_the_leader_scope_and_budget_only_when_recovery_is_clear() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        init_config(&db, &cfg()).await.expect("initial config");
        sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (2, 'leader-two', 1)")
            .execute(&*db)
            .await
            .expect("second leader");
        let updated =
            PersistentRuntimeConfig::from_values(1, true, "1,2", "1", "50", 86_400, 1, 60)
                .expect("updated config");

        reconfigure_config(&db, &updated)
            .await
            .expect("clear recovery state permits a configuration update");
        verify_config(&db, &updated)
            .await
            .expect("updated config persisted");
    }

    #[tokio::test]
    async fn reconfigure_refuses_to_lower_the_budget_below_active_reservations() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let initial = PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 86_400, 1, 60)
            .expect("initial config");
        init_config(&db, &initial)
            .await
            .expect("initial config persisted");
        let now = Utc::now();
        let (intent_id, attempt_id) =
            seed_attempt(&db, "reserved", "1", now + chrono::Duration::seconds(60)).await;
        reserve_budget_and_mark_submitting(&db, &initial, intent_id, attempt_id, now)
            .await
            .expect("reserve budget");
        sqlx::query("UPDATE order_attempts SET status = 'rejected' WHERE id = ?")
            .bind(attempt_id)
            .execute(&*db)
            .await
            .expect("mark terminal");
        let lower = PersistentRuntimeConfig::from_values(1, true, "1", "0.5", "0.5", 86_400, 1, 60)
            .expect("lower config parses");

        assert!(matches!(
            reconfigure_config(&db, &lower).await,
            Err(PersistentError::BudgetExceeded { .. })
        ));
    }

    #[tokio::test]
    async fn definitive_rejections_release_their_budget_reservation() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        let now = Utc::now();
        for index in 0..5 {
            let (intent_id, attempt_id) = seed_attempt(
                &db,
                &format!("event-{index}"),
                "1",
                now + chrono::Duration::seconds(30),
            )
            .await;
            reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now)
                .await
                .expect("reserve");
            sqlx::query("UPDATE order_attempts SET status = 'rejected' WHERE id = ?")
                .bind(attempt_id)
                .execute(&db.pool)
                .await
                .expect("mark rejected");
            release_pre_boundary_failure(&db, attempt_id, "definitive venue rejection")
                .await
                .expect("release rejected attempt");
        }
        let (sixth_intent, sixth_attempt) = seed_attempt(
            &db,
            "event-six",
            "1",
            now + chrono::Duration::seconds(86_500),
        )
        .await;
        reserve_budget_and_mark_submitting(&db, &config, sixth_intent, sixth_attempt, now)
            .await
            .expect("released rejections must free budget immediately");
    }

    #[tokio::test]
    async fn operator_release_requires_a_definitive_submitted_rejection() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db,
            "operator-release",
            "1",
            now + chrono::Duration::seconds(60),
        )
        .await;
        reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now)
            .await
            .expect("reserve");
        assert_eq!(
            release_definitive_rejection(&db, 1, attempt_id).await,
            Err(PersistentError::UnresolvedRecovery),
            "a merely submitting attempt must never be released by the operator control"
        );
        sqlx::query(
            "UPDATE order_attempts SET status = 'rejected', failure_detail = 'HTTP 400 definitive rejection' WHERE id = ?",
        )
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .expect("reject");
        release_definitive_rejection(&db, 1, attempt_id)
            .await
            .expect("definitive rejection releases");
        let state: String = sqlx::query_scalar(
            "SELECT state FROM persistent_budget_reservations WHERE order_attempt_id = ?",
        )
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .expect("reservation");
        assert_eq!(state, "released_pre_boundary");
    }

    #[tokio::test]
    async fn exhausted_explicit_fak_no_match_retries_can_be_closed_without_replaying() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        let now = Utc::now();
        let mut intent_id = None;
        for index in 0..crate::copytrading::reconcile::MAX_ATTEMPTS_PER_WINDOW {
            let (current_intent, attempt_id) = if let Some(intent_id) = intent_id {
                let envelope = PreparedOrderEnvelope {
                    token_id: "123456".to_owned(),
                    side: "BUY".to_owned(),
                    price: "1".to_owned(),
                    size: "1".to_owned(),
                    buy_budget_usdc: Some("1".to_owned()),
                    buy_shares_exact: false,
                    salt: (100 + index) as u64,
                    order_type: "FAK".to_owned(),
                    expires_at: None,
                    post_only: false,
                    expected_taker_order_id: format!("0xretry{index}"),
                    signed_order_json: "{}".to_owned(),
                };
                load_or_prepare_attempt(&db, intent_id, index + 1, &envelope)
                    .await
                    .expect("retry attempt");
                let attempt_id: i64 = sqlx::query_scalar(
                    "SELECT id FROM order_attempts WHERE intent_id = ? AND attempt_number = ?",
                )
                .bind(intent_id)
                .bind(index + 1)
                .fetch_one(&db.pool)
                .await
                .expect("retry id");
                (intent_id, attempt_id)
            } else {
                seed_attempt(&db, "fak-exhausted", "1", now + chrono::Duration::seconds(60)).await
            };
            intent_id = Some(current_intent);
            reserve_budget_and_mark_submitting(&db, &config, current_intent, attempt_id, now)
                .await
                .expect("reserve");
            sqlx::query(
                "UPDATE order_attempts SET status = 'rejected', \
                 failure_detail = '400 no orders found to match with FAK order' WHERE id = ?",
            )
            .bind(attempt_id)
            .execute(&db.pool)
            .await
            .expect("explicit rejection");
            release_pre_boundary_failure(&db, attempt_id, "venue definitively rejected order")
                .await
                .expect("release");
        }
        let intent_id = intent_id.expect("intent");
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id)
            .execute(&db.pool)
            .await
            .expect("blocked intent");
        sqlx::query(
            "INSERT INTO reconciliation_cases \
             (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
             SELECT 1, '123456', ?, MAX(id), 'blocked_recovery', 'retry budget exhausted' \
             FROM order_attempts WHERE intent_id = ?",
        )
        .bind(intent_id)
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("blocked case");
        pause_fuse(&db, 1, "retry budget exhausted", "test")
            .await
            .expect("pause");

        let case_id = resolve_exhausted_fak_no_match(&db, 1, intent_id)
            .await
            .expect("safe terminal resolution");
        let intent: (String, String) = sqlx::query_as(
            "SELECT status, rejection_reason FROM copy_intents WHERE id = ?",
        )
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent");
        assert_eq!(intent.0, "rejected");
        assert!(intent.1.contains("will not be replayed"));
        let resolution: String = sqlx::query_scalar(
            "SELECT resolution FROM reconciliation_cases WHERE id = ? AND resolved_at IS NOT NULL",
        )
        .bind(case_id)
        .fetch_one(&db.pool)
        .await
        .expect("resolved case");
        assert!(resolution.contains("explicit FAK no-match"));
        resume_fuse(&db, 1, "all FAK no-match rejections reviewed")
            .await
            .expect("resolution must permit explicit resume");
    }

    #[tokio::test]
    async fn expired_decision_is_cancelled_without_budget_reservation() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        let now = Utc::now();
        let (intent_id, attempt_id) =
            seed_attempt(&db, "expired", "1", now - chrono::Duration::seconds(1)).await;
        assert_eq!(
            reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now).await,
            Err(PersistentError::DecisionExpired)
        );
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .expect("count");
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("status");
        assert_eq!(count, 0);
        assert_eq!(status, "cancelled");
    }

    #[tokio::test]
    async fn venue_cash_restart_cannot_submit_a_prepared_order_before_refresh() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        sqlx::query("UPDATE accounts SET venue_cash_cache_enabled=1 WHERE id=1")
            .execute(&db.pool).await.unwrap();
        let now = Utc::now();
        let (intent, attempt) = seed_attempt(&db, "cash-restart", "1", now + chrono::Duration::seconds(60)).await;
        assert_eq!(reserve_budget_and_mark_submitting(&db, &cfg(), intent, attempt, now).await,
            Err(PersistentError::AdmissionClosed));
        let status:String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=?")
            .bind(attempt).fetch_one(&db.pool).await.unwrap();
        assert_eq!(status, "prepared");
        let count:i64 = sqlx::query_scalar("SELECT COUNT(*) FROM persistent_budget_reservations")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn fuse_opened_before_the_marker_prevents_budget_reservation_and_submit_transition() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db,
            "paused-before-marker",
            "1",
            now + chrono::Duration::seconds(60),
        )
        .await;
        pause_fuse(&db, 1, "operator pause", "test")
            .await
            .expect("pause");

        assert_eq!(
            reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now).await,
            Err(PersistentError::FuseOpen)
        );
        let reservation_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM persistent_budget_reservations")
                .fetch_one(&db.pool)
                .await
                .expect("reservation count");
        let attempt_status: String =
            sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
                .bind(attempt_id)
                .fetch_one(&db.pool)
                .await
                .expect("attempt status");
        assert_eq!(reservation_count, 0);
        assert_eq!(attempt_status, "prepared");
    }

    #[tokio::test]
    async fn fuse_blocks_and_manual_resume_requires_clean_recovery_state() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        pause_fuse(&db, 1, "operator pause", "test")
            .await
            .expect("pause");
        assert_eq!(
            ensure_fuse_clear(&db, 1).await,
            Err(PersistentError::FuseOpen)
        );
        let (_intent_id, attempt_id) = seed_attempt(
            &db,
            "uncertain",
            "1",
            Utc::now() + chrono::Duration::seconds(30),
        )
        .await;
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id)
            .execute(&db.pool)
            .await
            .expect("uncertain");
        assert_eq!(
            resume_fuse(&db, 1, "resume").await,
            Err(PersistentError::UnresolvedRecovery)
        );
    }

    #[tokio::test]
    async fn chain_proven_gtd_no_fill_rolls_back_when_late_reservation_write_fails() {
        let db=TestDb::new().await;
        seed_base(&db).await;
        let now=Utc::now();
        let (intent_id,attempt_id)=seed_attempt(&db,"chain-rollback","1",now+chrono::Duration::minutes(1)).await;
        reserve_budget_and_mark_submitting(&db,&cfg(),intent_id,attempt_id,now).await.unwrap();
        let submitted: String=sqlx::query_scalar("SELECT submission_started_at FROM order_attempts WHERE id=?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        let expiry=(now-chrono::Duration::hours(1)).to_rfc3339();
        let hash=format!("0x{}","a".repeat(64));
        let raw:String=sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE id=?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        let mut envelope:PreparedOrderEnvelope=serde_json::from_str(&raw).unwrap();
        envelope.order_type="GTD".into();envelope.post_only=true;
        envelope.expires_at=Some(expiry.clone());envelope.expected_taker_order_id=hash.clone();
        sqlx::query("UPDATE order_attempts SET status='uncertain', envelope_json=?,venue_order_id=? WHERE id=?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(&hash).bind(attempt_id)
            .execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status='needs_reconcile' WHERE id=?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        sqlx::query("INSERT INTO reconciliation_cases (account_id,token_id,intent_id,order_attempt_id,case_type) \
            VALUES (1,'123456',?,?,'unknown_submission')")
            .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("INSERT INTO reconciliation_cases (account_id,token_id,intent_id,order_attempt_id,case_type) \
            VALUES (1,'123456',?,?,'strict_query_failure')")
            .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
        let proof=crate::venue::gtd_chain_evidence::ZeroProof::fixture(&hash,
            "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","123456");
        // Simulate the reservation disappearing between read-only evidence and
        // the guarded write. Earlier updates MUST roll back together.
        sqlx::query("DELETE FROM persistent_budget_reservations WHERE order_attempt_id=?")
            .bind(attempt_id).execute(&db.pool).await.unwrap();
        assert_eq!(resolve_chain_proven_gtd_no_fill(&db,1,attempt_id,&submitted,&expiry,&proof).await,
            Err(PersistentError::UnresolvedRecovery));
        let statuses:(String,String)=sqlx::query_as("SELECT oa.status,ci.status FROM order_attempts oa \
            JOIN copy_intents ci ON ci.id=oa.intent_id WHERE oa.id=?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(statuses,("uncertain".into(),"needs_reconcile".into()));
        let unresolved:i64=sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE order_attempt_id=? AND resolved_at IS NULL")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(unresolved,2);

        // Inject a SQLite failure after the attempt, intent and reservation
        // updates, at the case update. The IMMEDIATE transaction must undo all
        // three earlier writes, not merely leave the case open.
        sqlx::query("INSERT INTO persistent_budget_reservations (account_id, leader_id, order_attempt_id, amount_usdc, reserved_at, state) VALUES (1, 1, ?, '1', ?, 'reserved')")
            .bind(attempt_id).bind(&submitted).execute(&db.pool).await.unwrap();
        sqlx::query("CREATE TRIGGER fail_chain_case_update BEFORE UPDATE ON reconciliation_cases BEGIN SELECT RAISE(ABORT, 'injected case failure'); END")
            .execute(&db.pool).await.unwrap();
        assert!(matches!(resolve_chain_proven_gtd_no_fill(&db,1,attempt_id,&submitted,&expiry,&proof).await,
            Err(PersistentError::Database(_))));
        let statuses:(String,String)=sqlx::query_as("SELECT oa.status,ci.status FROM order_attempts oa JOIN copy_intents ci ON ci.id=oa.intent_id WHERE oa.id=?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(statuses,("uncertain".into(),"needs_reconcile".into()));
        let reserved:String=sqlx::query_scalar("SELECT state FROM persistent_budget_reservations WHERE order_attempt_id=?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(reserved,"reserved");
        sqlx::query("DROP TRIGGER fail_chain_case_update").execute(&db.pool).await.unwrap();
        let case_id=resolve_chain_proven_gtd_no_fill(&db,1,attempt_id,&submitted,&expiry,&proof).await.unwrap();
        let resolved:i64=sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE order_attempt_id=? AND resolved_at IS NOT NULL")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(resolved,2);
        assert!(case_id>0);
        let state:String=sqlx::query_scalar("SELECT state FROM persistent_budget_reservations WHERE order_attempt_id=?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(state,"released_operator_no_fill");
        assert_eq!(resolve_chain_proven_gtd_no_fill(&db,1,attempt_id,&submitted,&expiry,&proof).await,
            Err(PersistentError::UnresolvedRecovery));
    }

    #[tokio::test]
    async fn operator_confirmed_no_fill_closes_linked_cases_but_not_unrelated_cases() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db,
            "operator-no-fill",
            "1",
            now + chrono::Duration::seconds(60),
        )
        .await;
        reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now)
            .await
            .expect("reserve before a possibly-sent request");
        sqlx::query(
            "UPDATE order_attempts SET status = 'uncertain', failure_detail = 'transport response lost' WHERE id = ?",
        )
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .expect("uncertain");
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id)
            .execute(&db.pool)
            .await
            .expect("reconcile intent");
        sqlx::query(
            "INSERT INTO reconciliation_cases \
             (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
             VALUES (1, '123456', ?, ?, 'unknown_submission', 'no exact trade after strict lookup')",
        )
        .bind(intent_id)
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .expect("case");
        sqlx::query(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
             VALUES (1, '123456', ?, ?, 'strict_query_failure', 'order lookup failed')",
        )
        .bind(intent_id)
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .expect("original strict query failure case");
        sqlx::query(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
             VALUES (1, '123456', ?, NULL, 'strict_query_failure', 'unrelated account-level problem')",
        )
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("unrelated case remains blocked");
        pause_fuse(&db, 1, "operator pause", "test")
            .await
            .expect("pause");
        assert_eq!(resume_fuse(&db, 1, "too early").await, Err(PersistentError::UnresolvedRecovery));

        let case_id = resolve_operator_confirmed_no_fill(
            &db,
            1,
            attempt_id,
            "reviewed authenticated history at 2026-09-12T00:00:00Z",
        )
        .await
        .expect("explicit no-fill resolution");

        let attempt: (String, String) =
            sqlx::query_as("SELECT status, failure_detail FROM order_attempts WHERE id = ?")
                .bind(attempt_id)
                .fetch_one(&db.pool)
                .await
                .expect("attempt");
        assert_eq!(attempt.0, "rejected");
        assert!(attempt.1.contains("operator confirmed no fill"));
        let intent: (String, String) =
            sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .expect("intent");
        assert_eq!(intent.0, "rejected");
        assert!(intent.1.contains("reviewed authenticated history"));
        let reservation: (String, String) = sqlx::query_as(
            "SELECT state, release_reason FROM persistent_budget_reservations WHERE order_attempt_id = ?",
        )
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .expect("reservation");
        assert_eq!(reservation.0, "released_operator_no_fill");
        assert!(reservation.1.contains("operator confirmed no fill"));
        let resolution: String = sqlx::query_scalar(
            "SELECT resolution FROM reconciliation_cases WHERE id = ? AND resolved_at IS NOT NULL",
        )
        .bind(case_id)
        .fetch_one(&db.pool)
        .await
        .expect("resolved case");
        assert!(resolution.contains("reviewed authenticated history"));
        let open_cases: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
        )
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("only unrelated case remains open");
        assert_eq!(open_cases, 1);
        let linked_resolutions: Vec<(String, String)> = sqlx::query_as(
            "SELECT case_type, resolution FROM reconciliation_cases \
             WHERE order_attempt_id = ? AND resolved_at IS NOT NULL ORDER BY case_type",
        )
        .bind(attempt_id)
        .fetch_all(&db.pool)
        .await
        .expect("linked case resolutions");
        assert_eq!(linked_resolutions.len(), 2);
        assert_eq!(linked_resolutions[0].0, "strict_query_failure");
        assert!(linked_resolutions.iter().all(|(_, resolution)| resolution.contains("operator confirmed no fill")));
        assert_eq!(
            resume_fuse(&db, 1, "recovery evidence reviewed").await,
            Err(PersistentError::UnresolvedRecovery),
            "unrelated account-level cases must still block resume"
        );
        let linked_open: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reconciliation_cases WHERE order_attempt_id = ? AND resolved_at IS NULL",
        )
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .expect("attempt cases");
        assert_eq!(linked_open, 0);
    }

    #[tokio::test]
    async fn operator_no_fill_refuses_to_free_a_reservation_without_the_linked_case() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db,
            "operator-no-case",
            "1",
            now + chrono::Duration::seconds(60),
        )
        .await;
        reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now)
            .await
            .expect("reserve");
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id)
            .execute(&db.pool)
            .await
            .expect("uncertain");
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id)
            .execute(&db.pool)
            .await
            .expect("reconcile intent");

        assert_eq!(
            resolve_operator_confirmed_no_fill(&db, 1, attempt_id, "no linked case").await,
            Err(PersistentError::UnresolvedRecovery)
        );
        let attempt_status: String =
            sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
                .bind(attempt_id)
                .fetch_one(&db.pool)
                .await
                .expect("attempt unchanged");
        let reservation_state: String = sqlx::query_scalar(
            "SELECT state FROM persistent_budget_reservations WHERE order_attempt_id = ?",
        )
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .expect("reservation unchanged");
        assert_eq!(attempt_status, "uncertain");
        assert_eq!(reservation_state, "reserved");
    }

    async fn seed_zero_sell_case(db: &TestDb, key: &str, lot: &str) -> i64 {
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let event_id: i64 = sqlx::query_scalar(
            "INSERT INTO leader_events \
             (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
             VALUES (?, 1, '0xcond', '123456', 0, 'SELL', '578.21', '0.61', ?, ?) RETURNING id",
        )
        .bind(key)
        .bind(&now)
        .bind(&now)
        .fetch_one(&db.pool)
        .await
        .expect("event");
        let intent_id: i64 = sqlx::query_scalar(
            "INSERT INTO copy_intents \
             (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
              shard_scheme_version, lane_count, shard_id, status) \
             VALUES (?, 1, 1, '123456', 'SELL', '{}', 'hash', 1, 1, 0, 'needs_reconcile') RETURNING id",
        )
        .bind(event_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent");
        sqlx::query(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, case_type, detail) \
             VALUES (1, '123456', ?, 'balance_drift', 'computed sell quantity is not positive')",
        )
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("case");
        sqlx::query(
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) \
             VALUES (1, 1, '123456', ?, ?) \
             ON CONFLICT(account_id, leader_id, token_id) DO UPDATE SET qty = excluded.qty",
        )
        .bind(lot)
        .bind(&now)
        .execute(&db.pool)
        .await
        .expect("lot");
        intent_id
    }

    #[tokio::test]
    async fn dust_lot_sell_case_closes_without_touching_the_lot() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let intent_id = seed_zero_sell_case(&db, "dust-sell", "0.004705").await;
        resolve_dust_lot_sell_case(&db, 1, intent_id)
            .await
            .expect("a dust-lot pre-submit sell case can close");
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("status");
        let open: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
                .fetch_one(&db.pool)
                .await
                .expect("cases");
        let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE token_id = '123456'")
            .fetch_one(&db.pool)
            .await
            .expect("lot");
        assert_eq!((status.as_str(), open, lot.as_str()), ("rejected", 0, "0.004705"));
    }

    #[tokio::test]
    async fn expired_sizing_race_case_closes_only_a_never_attempted_expired_intent() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let intent_id = seed_zero_sell_case(&db, "sizing-race", "5.434775").await;
        sqlx::query("UPDATE reconciliation_cases SET detail='intent state changed during sizing' WHERE intent_id=?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        // Deadline not yet passed: refuse.
        sqlx::query(
            "UPDATE copy_intents SET decision_deadline_at='2999-01-01T00:00:00.000Z' WHERE id=?",
        )
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
        assert!(matches!(
            resolve_expired_sizing_race_case(&db, 1, intent_id).await,
            Err(PersistentError::UnresolvedRecovery)
        ));
        sqlx::query(
            "UPDATE copy_intents SET decision_deadline_at='2020-01-01T00:00:00.000Z' WHERE id=?",
        )
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
        resolve_expired_sizing_race_case(&db, 1, intent_id)
            .await
            .expect("closes");
        let row: (String, String, i64, String) = sqlx::query_as(
            "SELECT i.status, i.rejection_reason, (SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL), \
             (SELECT qty FROM position_lots WHERE token_id='123456') FROM copy_intents i WHERE i.id=?",
        )
        .bind(intent_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(
            (row.0.as_str(), row.1.as_str(), row.2, row.3.as_str()),
            ("cancelled", "decision deadline expired", 0, "5.434775")
        );
        assert!(
            matches!(
                resolve_expired_sizing_race_case(&db, 1, intent_id).await,
                Err(PersistentError::UnresolvedRecovery)
            ),
            "idempotent refusal once closed"
        );
    }

    #[tokio::test]
    async fn dust_lot_resolution_refuses_a_sellable_or_missing_lot() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let sellable = seed_zero_sell_case(&db, "sellable-lot", "0.01").await;
        assert!(matches!(
            resolve_dust_lot_sell_case(&db, 1, sellable).await,
            Err(PersistentError::UnresolvedRecovery)
        ));
        let db = TestDb::new().await;
        seed_base(&db).await;
        let none = seed_zero_sell_case(&db, "no-lot", "0").await;
        assert!(matches!(
            resolve_dust_lot_sell_case(&db, 1, none).await,
            Err(PersistentError::UnresolvedRecovery)
        ));
        let open: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
                .fetch_one(&db.pool)
                .await
                .expect("cases");
        assert_eq!(open, 1);
    }

    #[tokio::test]
    async fn pre_submit_balance_case_can_close_only_when_no_order_attempt_exists() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let event_id: i64 = sqlx::query_scalar(
            "INSERT INTO leader_events \
             (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
             VALUES ('pre-submit-case', 1, '0xcond', '123456', 0, 'BUY', '1', '1', ?, ?) RETURNING id",
        )
        .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true))
        .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true))
        .fetch_one(&db.pool)
        .await
        .expect("event");
        let intent_id: i64 = sqlx::query_scalar(
            "INSERT INTO copy_intents \
             (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
              shard_scheme_version, lane_count, shard_id, status) \
             VALUES (?, 1, 1, '123456', 'BUY', '{}', 'hash', 1, 1, 0, 'needs_reconcile') RETURNING id",
        )
        .bind(event_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent");
        sqlx::query(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, case_type, detail) \
             VALUES (1, '123456', ?, 'balance_drift', 'strict collateral allowance query failed')",
        )
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("case");

        resolve_pre_submit_balance_case(&db, 1)
            .await
            .expect("a no-attempt pre-submit case can close");
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("status");
        let open_cases: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
        )
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("case status");
        assert_eq!(status, "rejected");
        assert_eq!(open_cases, 0);
    }

    #[tokio::test]
    async fn recovered_overfill_is_accounted_instead_of_left_as_local_failure() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = cfg();
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db,
            "recovered-overfill",
            "1",
            now + chrono::Duration::seconds(60),
        )
        .await;
        sqlx::query(
            "UPDATE copy_intents SET planned_qty = '5', planned_price = '0.20', \
             planned_notional_usdc = '1', reserved_qty = '5' WHERE id = ?",
        )
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("intent qty");
        sqlx::query(
            "UPDATE order_attempts SET envelope_json = ? WHERE id = ?",
        )
        .bind(
            serde_json::to_string(&PreparedOrderEnvelope {
                token_id: "123456".to_owned(),
                side: "BUY".to_owned(),
                price: "0.20".to_owned(),
                size: "5".to_owned(),
                buy_budget_usdc: Some("1".to_owned()),
                buy_shares_exact: true,
                salt: 1,
                order_type: "FAK".to_owned(),
                expires_at: None,
                post_only: false,
                expected_taker_order_id: "0xdead".to_owned(),
                signed_order_json: "{}".to_owned(),
            })
            .unwrap(),
        )
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .expect("envelope");
        reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now)
            .await
            .expect("reserve");
        crate::copytrading::reconcile::open_local_submission_failure_case(
            &db,
            intent_id,
            attempt_id,
            "filled_qty (5.4) must not exceed requested_qty (5)",
        )
        .await
        .expect("misclassified local failure");
        sqlx::query(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) \
             VALUES (1, '123456', ?, ?, 'strict_query_failure', 'later lookup failed')",
        )
        .bind(intent_id)
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .expect("additional strict query failure case");

        restore_reservation_and_finalize_recovered_fill(
            &db,
            1,
            attempt_id,
            Decimal::new(54, 1),
            Decimal::new(270, 2),
        )
        .await
        .expect("recovered fill must be accounted");

        let lot: String = sqlx::query_scalar(
            "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
        )
        .fetch_one(&db.pool)
        .await
        .expect("lot");
        assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::new(54, 1));
        let intent: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("intent");
        assert_eq!(intent, "completed");
        let attempt: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .expect("attempt");
        assert_eq!(attempt, "finalized");
        let reservation: (String, String) = sqlx::query_as(
            "SELECT state, amount_usdc FROM persistent_budget_reservations WHERE order_attempt_id = ?",
        )
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .expect("reservation");
        assert_eq!(reservation.0, "reserved");
        assert_eq!(reservation.1, "2.70");
        let resolution: String = sqlx::query_scalar(
            "SELECT resolution FROM reconciliation_cases WHERE intent_id = ?",
        )
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("resolution");
        assert!(resolution.contains("5.4 shares"));
        assert!(resolution.contains("2.70"));
        let open_cases: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
        )
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("cases");
        assert_eq!(open_cases, 0);
        let closed_cases: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NOT NULL",
        )
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("both cases closed");
        assert_eq!(closed_cases, 2);
        assert_startup_clear(&db, 1)
            .await
            .expect("startup must be clear after accounting the fill");
    }

    #[tokio::test]
    async fn delayed_fak_isolation_case_does_not_block_startup_but_any_variant_does() {
        use crate::copytrading::orchestrate::delayed_fak::{ISOLATION_CASE, ISOLATION_DETAIL};
        let db = TestDb::new().await;
        seed_base(&db).await;
        let (intent_id, attempt_id) = seed_attempt(
            &db, "isolated-fak", "2", Utc::now() + chrono::Duration::seconds(60),
        ).await;
        sqlx::query("UPDATE order_attempts SET status = 'accepted' WHERE id = ?")
            .bind(attempt_id).execute(&*db).await.unwrap();
        crate::copytrading::reconcile::open_superseded_attempt_case(
            &db, intent_id, attempt_id, ISOLATION_CASE, ISOLATION_DETAIL,
        ).await.unwrap();
        assert_startup_clear(&db, 1).await.expect("isolation case alone must not block startup");
        pause_fuse(&db, 1, "test", "test").await.unwrap();
        resume_fuse(&db, 1, "test").await.expect("resume ignores the isolation case");

        // Each variant must block again: the exemption is exact.
        async fn blocked(db: &SqlitePool) -> bool {
            assert_startup_clear(db, 1).await == Err(PersistentError::UnresolvedRecovery)
        }
        sqlx::query("UPDATE reconciliation_cases SET detail = 'other' WHERE order_attempt_id = ?")
            .bind(attempt_id).execute(&*db).await.unwrap();
        assert!(blocked(&db).await, "different detail");
        sqlx::query("UPDATE reconciliation_cases SET detail = ? WHERE order_attempt_id = ?")
            .bind(ISOLATION_DETAIL).bind(attempt_id).execute(&*db).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&*db).await.unwrap();
        assert!(blocked(&db).await, "intent not in progress");
        sqlx::query("UPDATE copy_intents SET status = 'in_progress' WHERE id = ?")
            .bind(intent_id).execute(&*db).await.unwrap();
        sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.order_type', 'GTD') WHERE id = ?")
            .bind(attempt_id).execute(&*db).await.unwrap();
        assert!(blocked(&db).await, "not a FAK");
        // The GTD isolation detail is exempt only on a GTD attempt.
        sqlx::query("UPDATE reconciliation_cases SET detail = ? WHERE order_attempt_id = ?")
            .bind(crate::copytrading::orchestrate::GTD_ISOLATION_DETAIL).bind(attempt_id)
            .execute(&*db).await.unwrap();
        assert_startup_clear(&db, 1).await.expect("GTD isolation case on a GTD is exempt");
        sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.order_type', 'FAK') WHERE id = ?")
            .bind(attempt_id).execute(&*db).await.unwrap();
        assert!(blocked(&db).await, "GTD detail on a FAK");
        sqlx::query("UPDATE reconciliation_cases SET detail = ? WHERE order_attempt_id = ?")
            .bind(ISOLATION_DETAIL).bind(attempt_id).execute(&*db).await.unwrap();
        sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.order_type', 'GTD') WHERE id = ?")
            .bind(attempt_id).execute(&*db).await.unwrap();
        sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.order_type', 'FAK') WHERE id = ?")
            .bind(attempt_id).execute(&*db).await.unwrap();
        assert_startup_clear(&db, 1).await.expect("restored shape is exempt again");
        // A second, ordinary open case on the same token still blocks.
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
            .bind(intent_id).bind(attempt_id).execute(&*db).await.unwrap();
        assert!(blocked(&db).await, "ordinary case");
        sqlx::query("DELETE FROM reconciliation_cases WHERE detail IS NULL").execute(&*db).await.unwrap();
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id).execute(&*db).await.unwrap();
        assert!(blocked(&db).await, "attempt no longer accepted");
    }

    #[tokio::test]
    async fn gtd_no_fill_confirmation_cannot_release_an_unverified_maker_order() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db, "gtd-no-fill-unsafe", "2", now + chrono::Duration::seconds(60),
        ).await;
        let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&*db).await.unwrap(),
        ).unwrap();
        envelope.order_type = "GTD".to_owned();
        sqlx::query("UPDATE order_attempts SET envelope_json = ?, status = 'uncertain' WHERE id = ?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(attempt_id)
            .execute(&*db).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&*db).await.unwrap();
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
            .bind(intent_id).bind(attempt_id).execute(&*db).await.unwrap();
        assert_eq!(resolve_operator_confirmed_no_fill(&db, 1, attempt_id, "token query empty").await,
            Err(PersistentError::UnresolvedRecovery));
        let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id).fetch_one(&*db).await.unwrap();
        assert_eq!(status, "uncertain");
        let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL")
            .bind(intent_id).fetch_one(&*db).await.unwrap();
        assert_eq!(open, 1);
    }

    /// Builds the pre-fix stranded shape: FAK attempt 1 finalized with an
    /// open case, GTD attempt 2 accepted, intent needs_reconcile.
    async fn seed_stranded_gtd(db: &SqlitePool, key: &str) -> (i64, i64, i64) {
        let (intent_id, fak_attempt) =
            seed_attempt(db, key, "2", Utc::now() + chrono::Duration::seconds(60)).await;
        sqlx::query("UPDATE order_attempts SET status = 'finalized' WHERE id = ?")
            .bind(fak_attempt).execute(db).await.unwrap();
        let raw: String = sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE id = ?")
            .bind(fak_attempt).fetch_one(db).await.unwrap();
        let mut gtd: serde_json::Value = serde_json::from_str(&raw).unwrap();
        gtd["order_type"] = "GTD".into();
        gtd["expected_taker_order_id"] = format!("gtd-{key}").into();
        let gtd_attempt: i64 = sqlx::query_scalar(
            "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, requested_qty) \
             VALUES (?, 2, ?, 'accepted', '2') RETURNING id",
        )
        .bind(intent_id).bind(gtd.to_string()).fetch_one(db).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(db).await.unwrap();
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) VALUES (1, '123456', ?, ?, 'unknown_submission', 'late FAK report')")
            .bind(intent_id).bind(fak_attempt).execute(db).await.unwrap();
        (intent_id, fak_attempt, gtd_attempt)
    }

    #[tokio::test]
    async fn stranded_gtd_intent_is_found_and_restored_without_closing_the_case() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let (intent_id, fak_attempt, gtd_attempt) = seed_stranded_gtd(&db, "stranded-ok").await;
        let found = find_stranded_gtd_intents(&db, 1).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].intent_id, intent_id);
        assert_eq!(found[0].gtd_attempt_id, gtd_attempt);
        assert_eq!(found[0].superseded_attempt_ids, vec![fak_attempt]);
        assert_eq!(
            restore_stranded_gtd_intent(&db, 1, intent_id, " ").await,
            Err(PersistentError::Config("a non-empty reason is required".into()))
        );
        restore_stranded_gtd_intent(&db, 1, intent_id, "late FAK review").await.unwrap();
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent_id).fetch_one(&*db).await.unwrap();
        assert_eq!(status, "in_progress");
        let statuses: Vec<String> = sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number")
            .bind(intent_id).fetch_all(&*db).await.unwrap();
        assert_eq!(statuses, vec!["finalized".to_owned(), "accepted".to_owned()]);
        let (open, detail): (i64, String) = sqlx::query_as(
            "SELECT COUNT(*), MAX(detail) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL")
            .bind(intent_id).fetch_one(&*db).await.unwrap();
        assert_eq!(open, 1, "the superseded FAK case stays open");
        assert!(detail.contains("late FAK review"));
        // Idempotent: the shape is gone, so a second run refuses and changes nothing.
        assert!(find_stranded_gtd_intents(&db, 1).await.unwrap().is_empty());
        assert_eq!(
            restore_stranded_gtd_intent(&db, 1, intent_id, "again").await,
            Err(PersistentError::UnresolvedRecovery)
        );
    }

    #[tokio::test]
    async fn stranded_gtd_restore_refuses_any_other_shape() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        // A case on the GTD attempt itself is a real GTD problem.
        let (a, _, gtd_a) = seed_stranded_gtd(&db, "case-on-gtd").await;
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
            .bind(a).bind(gtd_a).execute(&*db).await.unwrap();
        // An attempt-less case is not attributable to the superseded FAK.
        let (b, _, _) = seed_stranded_gtd(&db, "case-without-attempt").await;
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, case_type) VALUES (1, '123456', ?, 'unknown_submission')")
            .bind(b).execute(&*db).await.unwrap();
        // An uncertain GTD belongs to the existing recovery commands.
        let (c, _, gtd_c) = seed_stranded_gtd(&db, "uncertain-gtd").await;
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(gtd_c).execute(&*db).await.unwrap();
        assert!(find_stranded_gtd_intents(&db, 1).await.unwrap().is_empty());
        for intent in [a, b, c] {
            assert_eq!(
                restore_stranded_gtd_intent(&db, 1, intent, "should refuse").await,
                Err(PersistentError::UnresolvedRecovery)
            );
            let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
                .bind(intent).fetch_one(&*db).await.unwrap();
            assert_eq!(status, "needs_reconcile");
        }
    }

    /// Regression: `reconcile-fill` must not close a GTD case when REST and
    /// durable WS feedback report the same share total under different trade
    /// IDs. The automated path refuses this; the operator path now does too.
    #[tokio::test]
    async fn reconcile_fill_refuses_gtd_rest_members_that_conflict_with_ws_trade_ids() {
        use crate::venue::user_stream::{EventKind, TradeState, UserEvent};
        let db = TestDb::new().await;
        seed_base(&db).await;
        let now = Utc::now();
        let submitted = now - chrono::Duration::minutes(90);
        let expires = now - chrono::Duration::minutes(60);
        let (intent_id, attempt_id) = seed_attempt(
            &db, "gtd-member-conflict", "2", now + chrono::Duration::seconds(60),
        ).await;
        let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&db.pool).await.unwrap(),
        ).unwrap();
        envelope.order_type = "GTD".to_owned();
        envelope.post_only = true;
        envelope.buy_shares_exact = true;
        envelope.price = "0.50".to_owned();
        envelope.expires_at = Some(expires.to_rfc3339_opts(SecondsFormat::Millis, true));
        sqlx::query("UPDATE copy_intents SET planned_notional_usdc = '2' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(attempt_id)
            .execute(&db.pool).await.unwrap();
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "5", "50", 86_400, 1, 60).unwrap();
        reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, submitted)
            .await.expect("reserve");
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
            .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
        let qty = Decimal::from(2);
        let principal = Decimal::ONE;
        // Durable WS feedback: one confirmed member, trade "ws-trade", 2 shares.
        let ws = UserEvent {
            order_id: envelope.expected_taker_order_id.clone(),
            market: "market".into(),
            token: envelope.token_id.clone(),
            side: envelope.side.clone(),
            price: Decimal::new(5, 1),
            event: EventKind::Trade {
                trade_id: "ws-trade".into(),
                state: TradeState::Confirmed,
                quantity: qty,
            },
        };
        sqlx::query("INSERT INTO user_feedback_inbox(account_id,attempt_id,event_key,payload_json) VALUES(1,?,'ws-trade:confirmed',?)")
            .bind(attempt_id).bind(serde_json::to_string(&ws).unwrap())
            .execute(&db.pool).await.unwrap();

        // REST reports the same total under a different trade ID.
        let rest = vec![("rest-trade".to_owned(), qty)];
        assert_eq!(
            restore_reservation_and_finalize_recovered_fill_with_members(
                &db, 1, attempt_id, qty, principal, Some(rest.as_slice()),
            ).await,
            Err(PersistentError::UnresolvedRecovery),
            "equal totals with different trade IDs must not close the case"
        );
        let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(status, "uncertain");
        let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL")
            .bind(intent_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(open, 1);
        let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(lots, 0, "a refused recovery writes no position");

        // Members that do not add up to the recovered fill are refused too.
        let short = vec![("ws-trade".to_owned(), Decimal::ONE)];
        assert_eq!(
            restore_reservation_and_finalize_recovered_fill_with_members(
                &db, 1, attempt_id, qty, principal, Some(short.as_slice()),
            ).await,
            Err(PersistentError::UnresolvedRecovery)
        );

        // The matching member set is accepted and closes the case once.
        let matching = vec![("ws-trade".to_owned(), qty)];
        restore_reservation_and_finalize_recovered_fill_with_members(
            &db, 1, attempt_id, qty, principal, Some(matching.as_slice()),
        ).await.expect("REST members agree with WS feedback");
        let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(status, "finalized");
    }

    #[tokio::test]
    async fn partial_gtd_recovery_books_only_confirmed_shares_and_closes_both_cases_once() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let now = Utc::now();
        // A settled GTD: submitted no later than its expiry, with the
        // settlement margin already elapsed.
        let submitted = now - chrono::Duration::minutes(90);
        let expires = now - chrono::Duration::minutes(60);
        let (intent_id, attempt_id) = seed_attempt(
            &db, "gtd-539-partial", "13", now + chrono::Duration::seconds(60),
        ).await;
        let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&db.pool).await.unwrap(),
        ).unwrap();
        envelope.order_type = "GTD".to_owned();
        envelope.post_only = true;
        envelope.buy_shares_exact = true;
        envelope.price = "0.15".to_owned();
        envelope.expires_at = Some(expires.to_rfc3339_opts(SecondsFormat::Millis, true));
        sqlx::query("UPDATE copy_intents SET planned_notional_usdc = '2' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(attempt_id)
            .execute(&db.pool).await.unwrap();
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "5", "50", 86_400, 1, 60).unwrap();
        reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, submitted)
            .await.expect("reserve");
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        for case_type in ["strict_query_failure", "unknown_submission"] {
            sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, ?)")
                .bind(intent_id).bind(attempt_id).bind(case_type)
                .execute(&db.pool).await.unwrap();
        }
        let qty = Decimal::new(12_993_526, 6);
        let principal = Decimal::new(1_949_029, 6);
        restore_reservation_and_finalize_recovered_fill(&db, 1, attempt_id, qty, principal)
            .await.expect("partial GTD receipt");
        let (attempt_status, filled, remaining, accounted): (String, String, String, String) =
            sqlx::query_as("SELECT status, filled_qty, remaining_qty, accounted_filled_qty FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(attempt_status, "finalized");
        assert_eq!(filled.parse::<Decimal>().unwrap(), qty);
        assert_eq!(accounted.parse::<Decimal>().unwrap(), qty);
        assert_eq!(remaining.parse::<Decimal>().unwrap(), Decimal::new(6_474, 6));
        let (status, reserved): (String, String) = sqlx::query_as(
            "SELECT status, reserved_qty FROM copy_intents WHERE id = ?",
        ).bind(intent_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(status, "partially_filled");
        assert_eq!(reserved, "0");
        let (budget, state): (String, String) = sqlx::query_as(
            "SELECT amount_usdc, state FROM persistent_budget_reservations WHERE order_attempt_id = ?",
        ).bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(budget.parse::<Decimal>().unwrap(), principal);
        assert_eq!(state, "reserved");
        let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(lot.parse::<Decimal>().unwrap(), qty);
        let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL")
            .bind(intent_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(open, 0);
        assert_eq!(restore_reservation_and_finalize_recovered_fill(&db, 1, attempt_id, qty, principal).await,
            Err(PersistentError::UnresolvedRecovery));
        let lot_after: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(lot_after, lot);
    }

    #[tokio::test]
    async fn gtd_fill_with_only_strict_query_failure_case_can_finalize() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let now = Utc::now();
        let submitted = now - chrono::Duration::minutes(90);
        let expires = now - chrono::Duration::minutes(60);
        let (intent_id, attempt_id) = seed_attempt(
            &db, "gtd-strict-query-only", "1", now + chrono::Duration::seconds(60),
        ).await;
        let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&db.pool).await.unwrap(),
        ).unwrap();
        envelope.order_type = "GTD".to_owned();
        envelope.post_only = true;
        envelope.buy_shares_exact = true;
        envelope.price = "0.50".to_owned();
        envelope.expires_at = Some(expires.to_rfc3339_opts(SecondsFormat::Millis, true));
        sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(attempt_id)
            .execute(&db.pool).await.unwrap();
        reserve_budget_and_mark_submitting(&db, &cfg(), intent_id, attempt_id, submitted)
            .await.expect("reserve");
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        sqlx::query(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) \
             VALUES (1, '123456', ?, ?, 'strict_query_failure')",
        )
        .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
        restore_reservation_and_finalize_recovered_fill(
            &db, 1, attempt_id, Decimal::ONE, Decimal::new(50, 2),
        ).await.expect("GTD fill must be accounted with only the original case");
        let open: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
        ).bind(intent_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(open, 0);
        assert_startup_clear(&db, 1).await.expect("no stale strict-query case");
    }

    // ---- historical wrong no-fill correction (Part B) ----
    //
    // All identifiers below are synthetic: this repository is public and must
    // never carry a real funder, order hash or transaction hash.

    const HIST_ORDER_HASH: &str =
        "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
    const HIST_FUNDER: &str = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn hist_proof() -> crate::venue::gtd_chain_evidence::FillProof {
        use crate::venue::gtd_chain_evidence::{ChainFill, FillProof};
        FillProof::fixture(HIST_ORDER_HASH, HIST_FUNDER, "123456", vec![
            ChainFill { tx_hash: format!("0x{}", "1".repeat(64)), log_index: 0,
                shares_atomic: 6_000_000, usdc_atomic: 3_240_000 },
            ChainFill { tx_hash: format!("0x{}", "2".repeat(64)), log_index: 1,
                shares_atomic: 200_000, usdc_atomic: 108_000 },
        ])
    }

    /// Seeds the 723 shape: a GTD BUY that an operator closed as a no-fill while
    /// the chain proves it filled, with two already-resolved cases.
    async fn seed_operator_no_fill_gtd(db: &SqlitePool, margin_passed: bool) -> (i64, i64) {
        seed_base(db).await;
        let now = Utc::now();
        let submitted = now - chrono::Duration::days(40);
        let expires = if margin_passed {
            submitted + chrono::Duration::minutes(3)
        } else {
            now + chrono::Duration::minutes(5)
        };
        let (intent_id, attempt_id) = seed_attempt(
            db, "hist-wrong-no-fill", "6.20", now + chrono::Duration::seconds(3600),
        ).await;
        let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(db).await.unwrap(),
        ).unwrap();
        envelope.order_type = "GTD".to_owned();
        envelope.post_only = true;
        envelope.price = "0.54".to_owned();
        envelope.size = "6.20".to_owned();
        envelope.expires_at = Some(expires.to_rfc3339_opts(SecondsFormat::Millis, true));
        envelope.expected_taker_order_id = HIST_ORDER_HASH.to_owned();
        sqlx::query("UPDATE order_attempts SET envelope_json = ?, venue_order_id = ? WHERE id = ?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(HIST_ORDER_HASH).bind(attempt_id)
            .execute(db).await.unwrap();
        let config =
            PersistentRuntimeConfig::from_values(1, true, "1", "10", "50", 86_400, 1, 60).unwrap();
        reserve_budget_and_mark_submitting(db, &config, intent_id, attempt_id, submitted)
            .await.expect("reserve");
        let no_fill = "operator confirmed no fill after fresh authenticated exact-envelope \
                       trade-history lookup: token-filtered history found nothing";
        sqlx::query("UPDATE order_attempts SET status = 'rejected', failure_detail = ?, \
                     accounted_filled_qty = '0' WHERE id = ?")
            .bind(no_fill).bind(attempt_id).execute(db).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'rejected', rejection_reason = ? WHERE id = ?")
            .bind(no_fill).bind(intent_id).execute(db).await.unwrap();
        sqlx::query("UPDATE persistent_budget_reservations SET state = 'released_operator_no_fill', \
                     release_reason = ?, released_at = ? WHERE order_attempt_id = ?")
            .bind(no_fill).bind(now.to_rfc3339_opts(SecondsFormat::Millis, true)).bind(attempt_id)
            .execute(db).await.unwrap();
        for case_type in ["strict_query_failure", "unknown_submission"] {
            sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, \
                         order_attempt_id, case_type, resolved_at, resolution) \
                         VALUES (1, '123456', ?, ?, ?, ?, 'operator confirmed no fill')")
                .bind(intent_id).bind(attempt_id).bind(case_type)
                .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
                .execute(db).await.unwrap();
        }
        (intent_id, attempt_id)
    }

    /// The persisted submission/expiry pair the command forwards as the
    /// evidence-binding arguments, so a row that changed between evidence
    /// collection and apply is refused.
    async fn hist_expected(db: &SqlitePool, attempt_id: i64) -> (String, String) {
        let (envelope_json, submitted): (String, String) = sqlx::query_as(
            "SELECT envelope_json, submission_started_at FROM order_attempts WHERE id = ?")
            .bind(attempt_id).fetch_one(db).await.unwrap();
        let envelope: PreparedOrderEnvelope = serde_json::from_str(&envelope_json).unwrap();
        (submitted, envelope.expires_at.expect("GTD envelope carries an expiry"))
    }

    #[tokio::test]
    async fn gtd_recovery_before_the_settlement_margin_is_refused_and_changes_nothing() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        // Not yet settled: the same shapes the old tests used would now refuse.
        let (intent_id, attempt_id) = seed_attempt(
            &db, "gtd-not-settled", "1", Utc::now() + chrono::Duration::seconds(60),
        ).await;
        let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&db.pool).await.unwrap(),
        ).unwrap();
        envelope.order_type = "GTD".to_owned();
        envelope.price = "0.50".to_owned();
        envelope.expires_at =
            Some((Utc::now() + chrono::Duration::minutes(5)).to_rfc3339_opts(SecondsFormat::Millis, true));
        sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(attempt_id)
            .execute(&db.pool).await.unwrap();
        reserve_budget_and_mark_submitting(&db, &cfg(), intent_id, attempt_id, Utc::now())
            .await.expect("reserve");
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, \
                     order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
            .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
        let before: (String,String,i64) = sqlx::query_as(
            "SELECT oa.status, r.state, (SELECT COUNT(*) FROM reconciliation_cases \
             WHERE intent_id = ? AND resolved_at IS NULL) FROM order_attempts oa \
             JOIN persistent_budget_reservations r ON r.order_attempt_id = oa.id WHERE oa.id = ?")
            .bind(intent_id).bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(
            restore_reservation_and_finalize_recovered_fill(
                &db, 1, attempt_id, Decimal::ONE, Decimal::new(50, 2)).await,
            Err(PersistentError::UnresolvedRecovery),
            "a GTD that can still fill must never be finalized from history"
        );
        let after: (String,String,i64) = sqlx::query_as(
            "SELECT oa.status, r.state, (SELECT COUNT(*) FROM reconciliation_cases \
             WHERE intent_id = ? AND resolved_at IS NULL) FROM order_attempts oa \
             JOIN persistent_budget_reservations r ON r.order_attempt_id = oa.id WHERE oa.id = ?")
            .bind(intent_id).bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(before, after, "a refused recovery must leave every row unchanged");
    }

    #[tokio::test]
    async fn gtd_recovery_refuses_a_missing_or_inconsistent_expiry() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db, "gtd-no-expiry", "1", now + chrono::Duration::seconds(60),
        ).await;
        reserve_budget_and_mark_submitting(&db, &cfg(), intent_id, attempt_id, now - chrono::Duration::minutes(90))
            .await.expect("reserve");
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        // The seeded envelope is FAK with no expiry; claim it is GTD without one.
        let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&db.pool).await.unwrap(),
        ).unwrap();
        envelope.order_type = "GTD".to_owned();
        envelope.expires_at = None;
        sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(attempt_id)
            .execute(&db.pool).await.unwrap();
        assert!(restore_reservation_and_finalize_recovered_fill(
            &db, 1, attempt_id, Decimal::ONE, Decimal::new(50, 2)).await.is_err(),
            "a GTD with no signed expiry must be refused");
        // Submission after the expiry is equally unusable.
        envelope.expires_at =
            Some((now - chrono::Duration::minutes(120)).to_rfc3339_opts(SecondsFormat::Millis, true));
        sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&envelope).unwrap()).bind(attempt_id)
            .execute(&db.pool).await.unwrap();
        assert!(restore_reservation_and_finalize_recovered_fill(
            &db, 1, attempt_id, Decimal::ONE, Decimal::new(50, 2)).await.is_err(),
            "a submission recorded after the expiry must be refused");
    }

    #[tokio::test]
    async fn fak_recovery_is_unaffected_by_the_expiry_guard() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db, "fak-unaffected", "1", now + chrono::Duration::seconds(60),
        ).await;
        reserve_budget_and_mark_submitting(&db, &cfg(), intent_id, attempt_id, now)
            .await.expect("reserve");
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, \
                     order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
            .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
        restore_reservation_and_finalize_recovered_fill(
            &db, 1, attempt_id, Decimal::ONE, Decimal::new(50, 2)).await
            .expect("a FAK envelope carries no expiry and must keep recovering");
    }

    #[tokio::test]
    async fn historical_fill_correction_records_the_fill_without_a_lot() {
        let db = TestDb::new().await;
        let (intent_id, attempt_id) = seed_operator_no_fill_gtd(&db, true).await;
        let cases_before: Vec<(i64,String,String)> = sqlx::query_as(
            "SELECT id, case_type, resolution FROM reconciliation_cases WHERE intent_id = ? ORDER BY id")
            .bind(intent_id).fetch_all(&db.pool).await.unwrap();
        let (submitted, expires) = hist_expected(&db, attempt_id).await;
        let case_id = resolve_chain_proven_gtd_historical_fill(
            &db, 1, attempt_id, "chain evidence reviewed", &submitted, &expires, &hist_proof())
            .await.expect("a chain-proven fill must correct the wrong no-fill");
        let (attempt_status, filled, accounted, remaining): (String,String,String,String) =
            sqlx::query_as("SELECT status, filled_qty, accounted_filled_qty, remaining_qty \
                            FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(attempt_status, "finalized");
        assert_eq!(filled.parse::<Decimal>().unwrap(), Decimal::new(62, 1));
        assert_eq!(accounted.parse::<Decimal>().unwrap(), Decimal::new(62, 1));
        assert_eq!(remaining.parse::<Decimal>().unwrap(), Decimal::ZERO);
        let detail: String = sqlx::query_scalar("SELECT failure_detail FROM order_attempts WHERE id = ?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert!(detail.contains("historical correction"), "{detail}");
        assert!(
            detail.contains(&format!("0x{}", "1".repeat(64))),
            "every fill transaction must be recorded in the correction: {detail}"
        );
        let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(intent_status, "completed");
        let (amount, state): (String,String) = sqlx::query_as(
            "SELECT amount_usdc, state FROM persistent_budget_reservations WHERE order_attempt_id = ?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(amount.parse::<Decimal>().unwrap(), Decimal::new(3348, 3));
        assert_eq!(state, "reserved");
        // The market settled and redeemed: no present-day lot may appear.
        let lots: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM position_lots WHERE account_id = 1 AND token_id = '123456'")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(lots, 0, "a settled market must never gain a tradable lot");
        // One new resolved case; the original two stay exactly as they were.
        let cases_after: Vec<(i64,String,String)> = sqlx::query_as(
            "SELECT id, case_type, resolution FROM reconciliation_cases WHERE intent_id = ? AND id != ? ORDER BY id")
            .bind(intent_id).bind(case_id).fetch_all(&db.pool).await.unwrap();
        assert_eq!(cases_after, cases_before, "the original cases must be left untouched");
        let new_case: (String, Option<String>, String) = sqlx::query_as(
            "SELECT case_type, resolved_at, resolution FROM reconciliation_cases WHERE id = ?")
            .bind(case_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(new_case.0, "unknown_submission");
        assert!(new_case.1.is_some(), "the correction case is recorded already resolved");
        assert!(new_case.2.contains("historical correction"), "{}", new_case.2);
        assert_startup_clear(&db, 1).await.expect("startup checks stay clear");
        // The spend is real, but this row is far outside the current window.
        let within = rolling_reserved_total(&db, 1, Duration::from_secs(86_400), Utc::now())
            .await.unwrap();
        assert_eq!(within, Decimal::ZERO, "old spend must not fill today's window");
        let long = rolling_reserved_total(
            &db, 1, Duration::from_secs(60 * 60 * 24 * 60), Utc::now()).await.unwrap();
        assert_eq!(long, Decimal::new(3348, 3), "the spend is still on the record");
    }

    #[tokio::test]
    async fn historical_fill_correction_is_idempotent_and_refuses_each_precondition() {
        let db = TestDb::new().await;
        let (intent_id, attempt_id) = seed_operator_no_fill_gtd(&db, true).await;
        let (submitted, expires) = hist_expected(&db, attempt_id).await;
        resolve_chain_proven_gtd_historical_fill(
            &db, 1, attempt_id, "first", &submitted, &expires, &hist_proof()).await.expect("first correction");
        let snapshot = |db: SqlitePool| async move {
            let attempt: (String, Option<String>) = sqlx::query_as(
                "SELECT status, accounted_filled_qty FROM order_attempts WHERE id = ?")
                .bind(attempt_id).fetch_one(&db).await.unwrap();
            let cases: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ?")
                .bind(intent_id).fetch_one(&db).await.unwrap();
            (attempt, cases)
        };
        let before = snapshot(db.pool.clone()).await;
        assert!(resolve_chain_proven_gtd_historical_fill(
            &db, 1, attempt_id, "again", &submitted, &expires, &hist_proof()).await.is_err(),
            "a corrected attempt must refuse a second correction");
        assert_eq!(snapshot(db.pool.clone()).await, before, "a refused repeat changes nothing");

        // The expiry margin alone gates the correction.
        let db2 = TestDb::new().await;
        let (_, attempt2) = seed_operator_no_fill_gtd(&db2, false).await;
        let (submitted2, expires2) = hist_expected(&db2, attempt2).await;
        assert!(resolve_chain_proven_gtd_historical_fill(
            &db2, 1, attempt2, "too early", &submitted2, &expires2, &hist_proof()).await.is_err(),
            "a GTD that can still fill must not be corrected");
        let cases2: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reconciliation_cases").fetch_one(&db2.pool).await.unwrap();
        assert_eq!(cases2, 2, "a refused correction must add no case");

        // A reservation that is not an operator no-fill cannot be corrected.
        let db3 = TestDb::new().await;
        let (_, attempt3) = seed_operator_no_fill_gtd(&db3, true).await;
        let (submitted3, expires3) = hist_expected(&db3, attempt3).await;
        sqlx::query("UPDATE persistent_budget_reservations SET state = 'reserved' \
                     WHERE order_attempt_id = ?")
            .bind(attempt3).execute(&db3.pool).await.unwrap();
        assert!(resolve_chain_proven_gtd_historical_fill(
            &db3, 1, attempt3, "wrong state", &submitted3, &expires3, &hist_proof()).await.is_err());

        // A non-latest attempt is not what the intent's state was decided from.
        let db4 = TestDb::new().await;
        let (intent4, attempt4) = seed_operator_no_fill_gtd(&db4, true).await;
        let (submitted4, expires4) = hist_expected(&db4, attempt4).await;
        sqlx::query("UPDATE order_attempts SET attempt_number = 1 WHERE id = ?")
            .bind(attempt4).execute(&db4.pool).await.unwrap();
        sqlx::query("INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, \
                     requested_qty, accounted_filled_qty) SELECT intent_id, 2, envelope_json, \
                     'rejected', requested_qty, '0' FROM order_attempts WHERE id = ?")
            .bind(attempt4).execute(&db4.pool).await.unwrap();
        assert!(resolve_chain_proven_gtd_historical_fill(
            &db4, 1, attempt4, "not latest", &submitted4, &expires4, &hist_proof()).await.is_err());
        let _ = intent4;
    }

    #[tokio::test]
    async fn restore_reservation_and_finalize_recovered_fill_buy_fee_bearing_succeeds() {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let config = PersistentRuntimeConfig::from_values(1, true, "1", "10", "100", 86400, 1, 60)
            .expect("config");
        let now = Utc::now();
        let (intent_id, attempt_id) = seed_attempt(
            &db, "fee-recovery", "1", now + chrono::Duration::seconds(60),
        ).await;
        reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now)
            .await.unwrap();
        sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
            .bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
            .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE copy_intents SET taker_fee_rate = '0.07', taker_fee_exponent = 1 WHERE id = (SELECT intent_id FROM order_attempts WHERE id = ?)")
            .bind(attempt_id).execute(&db.pool).await.unwrap();

        // Recover: 100 shares filled, 1.00 USDC actual spend
        let result = restore_reservation_and_finalize_recovered_fill(&db, 1, attempt_id, Decimal::new(100, 0), Decimal::new(1, 0)).await;
        assert!(result.is_ok(), "recovery failed: {result:?}");
        result.unwrap();

        // Check reservation finalised at principal + fee
        // fee = 100 * 0.07 * 0.01 * 0.99 = 0.0693
        // total = 1.00 + 0.0693 = 1.0693
        let amount: String = sqlx::query_scalar("SELECT amount_usdc FROM persistent_budget_reservations WHERE order_attempt_id = ?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
        let reserved: Decimal = amount.parse().unwrap();
        assert_eq!(reserved, Decimal::new(10693, 4));

        // Check lot credited with 100 shares
        let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::new(100, 0));

        // Check case closed
        let case_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NOT NULL")
            .bind(intent_id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(case_count, 1);
    }

    #[test]
    fn fixed_exit_code_mapping_is_stable() {
        assert_eq!(PersistentError::FuseOpen.exit_code(), EXIT_FUSE_OPEN);
        assert_eq!(PersistentError::MissingConfig.exit_code(), EXIT_CONFIG);
        assert_eq!(
            PersistentError::UnresolvedRecovery.exit_code(),
            EXIT_UNRESOLVED_RECOVERY
        );
        assert_eq!(
            PersistentError::MalformedBudgetState.exit_code(),
            EXIT_BUDGET_STATE
        );
    }
    #[tokio::test]
    async fn reserved_sell_recovery_preserves_prior_order_and_lot_and_refuses_missing_coverage() {
        for coverage in ["9","10.20"] {
            let db=TestDb::new().await;seed_base(&db).await;
            let prior=seed_zero_sell_case(&db,"prior-sell","10.204041").await;
            sqlx::query("UPDATE copy_intents SET status='in_progress',reserved_qty=? WHERE id=?").bind(coverage).bind(prior).execute(&db.pool).await.unwrap();
            sqlx::query("UPDATE reconciliation_cases SET resolved_at='2026-01-01T00:00:00Z' WHERE intent_id=?").bind(prior).execute(&db.pool).await.unwrap();
            sqlx::query("INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,submission_started_at) VALUES(?,1,'{}','accepted','10.20','2026-01-01T00:00:00Z')").bind(prior).execute(&db.pool).await.unwrap();
            let next=seed_zero_sell_case(&db,"repeat-sell","10.204041").await;
            let result=resolve_reserved_sell_case(&db,1,next).await;
            if coverage=="9" {assert_eq!(result,Err(PersistentError::UnresolvedRecovery));}
            else {result.unwrap();assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM copy_intents WHERE id=?").bind(next).fetch_one(&db.pool).await.unwrap(),"rejected");}
            assert_eq!(sqlx::query_scalar::<_,String>("SELECT qty FROM position_lots WHERE leader_id=1 AND token_id='123456'").fetch_one(&db.pool).await.unwrap(),"10.204041");
            assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM order_attempts WHERE intent_id=?").bind(prior).fetch_one(&db.pool).await.unwrap(),"accepted");
            assert_eq!(sqlx::query_scalar::<_,String>("SELECT reserved_qty FROM copy_intents WHERE id=?").bind(prior).fetch_one(&db.pool).await.unwrap(),coverage);
        }
    }

}
