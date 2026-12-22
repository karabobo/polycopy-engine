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

pub mod cash_startup;
mod external_exit;
mod fuse;
mod operator_cases;
mod recovered_fill;
mod submit_budget;
pub use external_exit::*;
pub use fuse::*;
pub use operator_cases::*;
pub use recovered_fill::*;
pub use submit_budget::*;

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
        if !(MIN_BUDGET_WINDOW_SECONDS..=MAX_BUDGET_WINDOW_SECONDS).contains(&budget_window_seconds)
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
    /// Durable evidence from an earlier order stops this submission. The
    /// orchestrator turns it into a wait or a reconciliation case.
    PredecessorBlocked(crate::copytrading::execution_dependencies::PredecessorBlock),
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
            | Self::AdmissionClosed
            | Self::PredecessorBlocked(_) => EXIT_FUSE_OPEN,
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
            Self::PredecessorBlocked(block) => write!(formatter, "{block}"),
        }
    }
}

impl std::error::Error for PersistentError {}

#[cfg(test)]
mod tests;
