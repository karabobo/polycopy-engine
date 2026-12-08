//! Reconciles a database's account/leader/policy configuration against one
//! JSON description of the intended trading configuration.
//!
//! Two operations, not one: creating configuration that does not exist yet
//! (what this module used to call one-shot setup), and adjusting
//! configuration that already exists. Both go through the same function --
//! [`apply_trading_config`] -- so there is one code path, not two that can
//! quietly drift apart. The intended workflow is stop the engine, edit the
//! JSON, reapply, restart; this module does not need to handle a
//! concurrently running engine because [`crate::engine_lock::EngineLock`]
//! (acquired by the caller, e.g. `copy_config_apply`, before opening the
//! database) already refuses to run alongside one.
//!
//! The Trading Config a caller supplies is declarative, not a patch (see
//! `docs/adr/0001-trading-config-apply-is-declarative.md`): applying it
//! makes the database's set of leaders match it exactly. A leader
//! currently in the database but missing from this config is disabled --
//! never deleted, so its `position_lots`/history are never orphaned --
//! exactly like an address missing from a leader's own
//! `leader_wallet_aliases` list is disabled rather than left alone. This
//! applies with no extra warning even when the disabled leader still
//! holds open lots or an unresolved reconciliation case; that trade-off
//! is deliberate, not an oversight -- see the ADR.
//!
//! `leader_config.enabled`, a leader's address book, and every
//! `leader_policy` field may all change freely, at any time, regardless
//! of how much has already happened. A leader's `label` is the immutable
//! key this module matches leaders by (renaming means adding a new
//! leader, not editing one), so it has no lock of its own to worry about.
//!
//! What is locked once the account has any real activity
//! (`copy_intents`, `reconciliation_cases`, or `position_lots`): the
//! account's own wallet identity (`funder_address`, `signature_type`).
//! Changing it after that would silently re-describe already-recorded
//! history as belonging to a different wallet. Before any of that exists,
//! the account is still just a draft and its identity may be corrected
//! freely. There is deliberately no equivalent guard against a *label*
//! mismatch creating an unintended second account: this project runs
//! exactly one account, so a mismatched label can only be an operator
//! typo, and the operator owns catching it.
//!
//! `max_order_notional` additionally has a caller-supplied ceiling
//! ([`ConfigApplyOptions::max_notional_ceiling`], default 1 USDC): raising
//! it is an explicit choice the operator makes when invoking this tool, not
//! a number that can silently grow just by editing the JSON. This governs
//! only what may be *configured* -- the persistent runtime per-order cap
//! (`POLYCOPY_PERSISTENT_MAX_ORDER_NOTIONAL`) on what may actually be
//! *submitted* is a separate gate this module has no part in and does not affect.
//!
//! This module writes configuration rows only. It has no venue client and
//! no order-submission surface.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use chrono::{SecondsFormat, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{Sqlite, SqlitePool, Transaction};

/// Shortest budget window an operator may set. Below a minute the window
/// stops bounding anything useful: a burst inside one tick would clear it.
pub const MIN_BUDGET_WINDOW_SECONDS: u64 = 60;

/// Longest budget window. A day is the coarsest ceiling that still resets
/// often enough for an operator to reason about, and was the only value this
/// field previously accepted.
pub const MAX_BUDGET_WINDOW_SECONDS: u64 = 86_400;

pub const CONFIG_APPLIED_PREFIX: &str = "CONFIG_APPLIED: ";

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TradingConfig {
    pub account: AccountConfigInput,
    pub leaders: Vec<LeaderConfigInput>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AccountConfigInput {
    #[serde(default)]
    pub execution_strategy: Option<super::strategy::ExecutionStrategy>,
    pub label: String,
    pub signature_type: String,
    #[serde(default)]
    pub funder_address: Option<String>,
    /// Optional hot-operation capacity for the engine process.
    ///
    /// `None` (the default, and the value every config file written before
    /// this field existed keeps) means the legacy lane scheduling: one hot
    /// operation per persisted shard at a time. A positive integer is the
    /// number of hot operations that may be in flight at once.
    ///
    /// It is a scheduling capacity, not a financial limit: it bounds how much
    /// work runs concurrently, never how much money may be spent. The
    /// per-order cap, the rolling budgets and the fuse remain the financial
    /// limits, and they are unchanged by this field.
    ///
    /// Zero is refused: "no hot operation may run" is a stop, not a
    /// capacity. Negative, fractional and overflowing values never reach
    /// this type -- the JSON parser refuses them first.
    #[serde(default)]
    pub max_inflight_orders: Option<u32>,
    /// Optional venue-authoritative cash cache (FUND-10).
    ///
    /// Absent means the mode is off, and off preserves the current behaviour
    /// exactly: BUY sizing still reads the venue's collateral balance and
    /// allowance synchronously.
    ///
    /// When present, `enabled` turns the mode on for this account. The two
    /// freshness settings are optional and default to the documented values;
    /// they are *freshness* settings, not financial limits, and they never
    /// change the per-order cap, the rolling budgets or the fuse.
    ///
    /// The mode is mutually exclusive with the shared (chain-funded) ledger:
    /// enabling it for an account that is already enrolled in shared funding
    /// is refused without writing anything, and an enrolled account is never
    /// silently migrated.
    #[serde(default)]
    pub venue_cash_cache: Option<VenueCashCacheConfig>,
}

/// The venue cash cache's own configuration block.
///
/// The two cadences are expressed in whole seconds because that is the unit
/// an operator reasons about; they are persisted in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VenueCashCacheConfig {
    /// Whether the mode is on for this account.
    #[serde(default)]
    pub enabled: bool,
    /// How often the background worker asks the venue for a fresh snapshot.
    #[serde(default)]
    pub refresh_interval_seconds: Option<i64>,
    /// How long an adopted snapshot may still be used for admission.
    #[serde(default)]
    pub max_snapshot_age_seconds: Option<i64>,
}

impl VenueCashCacheConfig {
    /// Resolves the persisted millisecond settings, applying the documented
    /// defaults for the fields the operator left out.
    pub fn resolve(&self) -> Result<(i64, i64), String> {
        let settings = super::venue_cash_cache::resolve_settings(
            self.refresh_interval_seconds
                .map(|value| value.saturating_mul(1000)),
            self.max_snapshot_age_seconds
                .map(|value| value.saturating_mul(1000)),
        )?;
        Ok((settings.refresh_interval_ms, settings.max_age_ms))
    }
}

/// The hot-operation capacity must be a positive integer when it is set.
///
/// Returns the reason as text so the operator panel can show it in the same
/// shape as its other messages.
pub fn validate_max_inflight_orders(value: Option<u32>) -> Result<(), String> {
    if value == Some(0) {
        return Err("max_inflight_orders must be a positive integer (at least 1)".to_owned());
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct LeaderConfigInput {
    pub label: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// CONFIG-02: removed from the active roster, history kept. Must be
    /// disabled; archiving is refused while the leader still has open
    /// intents or unresolved reconciliation cases.
    #[serde(default)]
    pub archived: bool,
    pub addresses: Vec<String>,
    pub policy: LeaderPolicyInput,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct LeaderPolicyInput {
    /// Override the account strategy for new signals; None inherits it.
    #[serde(default)]
    pub execution_strategy: Option<super::strategy::ExecutionStrategy>,
    /// Optional BUY filter in USDC: copy only the Leader's first BUY on a
    /// token, and only when that BUY's size x price reaches this amount.
    /// Absent/null disables it. SELL is unaffected.
    #[serde(default)]
    pub min_first_buy_notional_usdc: Option<String>,
    #[serde(default)]
    pub gtd_expiry_mode: Option<String>,
    #[serde(default)]
    pub gtd_duration_seconds: Option<i64>,
    #[serde(default)]
    pub buy_notional_tiers: Option<Vec<super::notional_tiers::BuyNotionalTier>>,
    pub max_signal_age_seconds: i64,
    pub decision_window_seconds: i64,
    pub price_tolerance_bps: i64,
    pub tick_size: String,
    pub min_price: String,
    pub max_price: String,
    pub max_order_notional: String,
    pub min_leader_trade_size: String,
    /// Optional per-Leader rolling budget. Absent means this Leader is bound
    /// only by the account ceiling -- the behaviour every Leader had before
    /// this field existed, so omitting it changes nothing.
    #[serde(default)]
    pub rolling_budget_usdc: Option<String>,
    /// Window for that budget. Absent falls back to the account window.
    #[serde(default)]
    pub budget_window_seconds: Option<i64>,
    /// Optional fixed-shares BUY sizing. Absent means this Leader keeps
    /// sizing from `max_order_notional` exactly as before; execute.rs
    /// decides which field actually governs a given order.
    #[serde(default)]
    pub max_order_shares: Option<String>,
    /// When true, a BUY into a market where this account already holds the
    /// other outcome (for this same Leader) is sized to match that held
    /// quantity instead of `max_order_shares`/`max_order_notional`. Default
    /// false leaves every existing Leader unaffected.
    #[serde(default)]
    pub balance_within_market: bool,
    /// Optional absolute price tolerance, in the market's own price units:
    /// 0.02 is two ticks on a 0.01 book, at every price.
    ///
    /// `price_tolerance_bps` scales with the price, which is the wrong shape
    /// for a book quoted in fixed ticks. On a 0.01 tick a 2% tolerance is
    /// 0.006 at a price of 0.29 -- too small to move the limit by even one
    /// tick, so the order behaves exactly like a zero-tolerance one -- and
    /// 0.013 at 0.66. It does the least where the copied leaders trade most.
    ///
    /// The effective tolerance is the larger of the two, so a config that
    /// sets only bps keeps the behaviour it had before this field existed.
    #[serde(default)]
    pub price_tolerance_abs: Option<String>,
    /// Optional proportional-sizing mode for a leader's BUY. Stored as a
    /// decimal string ("0.2" = 1/5). NULL/absent keeps the existing
    /// max_order_shares / max_order_notional sizing behaviour exactly as
    /// before. When present, target_qty = leader_event_size * ratio, with
    /// the same downstream collateral check fixed-shares already gets.
    /// Validated at apply time as positive and <= 1; the upper bound rules
    /// out a "size up" mode that this feature was never asked for, and is
    /// enforced by a dedicated parser rather than the unbounded
    /// `parse_positive_decimal` helper.
    ///
    /// Precedence if both `size_ratio` and `max_order_shares` are set on one
    /// leader: `size_ratio` wins. Spelled out at execute.rs's BUY branch
    /// (with the same comment block) so the choice is explicit at both the
    /// apply-time and the sizing-time read sites.
    #[serde(default)]
    pub size_ratio: Option<String>,
    /// Opt-out for the account-wide market_direction_order_locks safety
    /// backstop, scoped per leader. Default false leaves every existing
    /// leader on the original behaviour; setting this on a leader removes
    /// a real safety net (see migrations/0018 for the audit note).
    #[serde(default)]
    pub allow_repeated_market_direction: bool,
    /// Skip the FAK-first execution path; go straight to a post-only GTD
    /// BUY with a real-time best-ask price cap. Default false leaves every
    /// existing leader on the FAK-first path exactly as before.
    #[serde(default)]
    pub maker_only: bool,
    #[serde(default)]
    pub maker_floor_below_leader: Option<String>,
    #[serde(default)]
    pub maker_floor_mode: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ConfigApplyOptions {
    pub max_notional_ceiling: Decimal,
}

impl Default for ConfigApplyOptions {
    fn default() -> Self {
        Self {
            max_notional_ceiling: Decimal::ONE,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    Created,
    Updated,
    Unchanged,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ConfigApplySummary {
    pub account_id: i64,
    pub account_change: ChangeKind,
    pub leaders: Vec<LeaderApplySummary>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LeaderApplySummary {
    pub leader_id: i64,
    pub label: String,
    pub change: ChangeKind,
    /// Counts a brand-new alias row and a previously-disabled alias being
    /// re-enabled the same way: both mean this address is now considered
    /// an active copying source when it was not a moment ago.
    pub aliases_added: usize,
    pub aliases_disabled: usize,
    pub policy_changed: bool,
}

/// Creates or reconciles `config` against `pool`. `signing_address` must
/// already be freshly derived from the live credential (the caller's job,
/// e.g. via a derive-only authentication) -- this function only ever
/// reads it, never derives it itself, so it has no venue client.
///
/// Every leader is validated up front; if any one of them fails
/// validation (including the notional ceiling), nothing is written at
/// all, not even the leaders that would have been fine on their own.
pub async fn apply_trading_config(
    pool: &SqlitePool,
    config: &TradingConfig,
    signing_address: &str,
    options: &ConfigApplyOptions,
) -> Result<ConfigApplySummary, ConfigError> {
    let account_label = non_empty(&config.account.label, "account label")?;
    let signing_address = normalize_address(signing_address, "signing address")?;
    if !matches!(
        config.account.signature_type.as_str(),
        "eoa" | "proxy" | "gnosis_safe" | "poly1271"
    ) {
        return Err(ConfigError::UnsupportedSignatureType);
    }
    let funder_address = normalize_funder_address(
        config.account.funder_address.as_deref(),
        &config.account.signature_type,
    )?;
    // `fak_only_v1` is a per-leader choice; the account column keeps its
    // original two-version contract.
    if config.account.execution_strategy == Some(super::strategy::ExecutionStrategy::FakOnlyV1) {
        return Err(ConfigError::InvalidPolicyField(
            "account execution_strategy (fak_only_v1 is set per leader)",
        ));
    }
    // Refused before the transaction opens, so an invalid capacity writes
    // nothing at all -- not the account, not a leader, not a policy.
    validate_max_inflight_orders(config.account.max_inflight_orders).map_err(|_| {
        ConfigError::InvalidMaxInflightOrders(
            config.account.max_inflight_orders.unwrap_or_default(),
        )
    })?;
    // The venue cash cache's freshness bounds are refused before the
    // transaction opens, so an invalid value writes nothing at all.
    let venue_cash_cache = match &config.account.venue_cash_cache {
        None => None,
        Some(block) => {
            let (refresh_ms, max_age_ms) = block
                .resolve()
                .map_err(ConfigError::InvalidVenueCashCache)?;
            Some((block.enabled, refresh_ms, max_age_ms))
        }
    };
    if config.leaders.is_empty() {
        return Err(ConfigError::NoLeaders);
    }
    let mut seen_labels = BTreeSet::new();
    for leader in &config.leaders {
        if !seen_labels.insert(leader.label.trim()) {
            return Err(ConfigError::DuplicateLeaderLabel(leader.label.clone()));
        }
    }
    let mut normalized_leaders = Vec::with_capacity(config.leaders.len());
    for leader in &config.leaders {
        let label = non_empty(&leader.label, "leader label")?;
        if leader.addresses.is_empty() {
            return Err(ConfigError::EmptyField("leader addresses"));
        }
        let mut addresses = Vec::with_capacity(leader.addresses.len());
        for address in &leader.addresses {
            addresses.push(normalize_address(address, "leader address")?);
        }
        if leader.archived && leader.enabled {
            return Err(ConfigError::ArchivedLeaderEnabled(label));
        }
        let policy = normalize_policy(&leader.policy, &label, options)?;
        normalized_leaders.push((label, leader.enabled, leader.archived, addresses, policy));
    }
    // One address may be an active copying source for one leader only.
    let mut address_owner: BTreeMap<&str, &str> = BTreeMap::new();
    for (label, _, _, addresses, _) in &normalized_leaders {
        for address in addresses {
            if let Some(other) = address_owner.insert(address.as_str(), label.as_str()) {
                if other != label.as_str() {
                    return Err(ConfigError::AddressInUse {
                        address: address.clone(),
                        leader_label: label.clone(),
                        other_label: other.to_owned(),
                    });
                }
            }
        }
    }

    let mut tx = pool.begin().await.map_err(ConfigError::Database)?;

    let existing_account: Option<(i64, String, Option<String>, String)> = sqlx::query_as(
        "SELECT id, signing_address, funder_address, signature_type FROM accounts WHERE label = ?",
    )
    .bind(&account_label)
    .fetch_optional(&mut *tx)
    .await
    .map_err(ConfigError::Database)?;

    let (account_id, mut account_change) = match existing_account {
        None => {
            let inserted = sqlx::query(
                "INSERT INTO accounts (label, signing_address, funder_address, signature_type) \
                 VALUES (?, ?, ?, ?)",
            )
            .bind(&account_label)
            .bind(&signing_address)
            .bind(&funder_address)
            .bind(&config.account.signature_type)
            .execute(&mut *tx)
            .await
            .map_err(ConfigError::Database)?;
            (inserted.last_insert_rowid(), ChangeKind::Created)
        }
        Some((id, stored_signing, stored_funder, stored_signature_type)) => {
            let identity_matches = stored_signing == signing_address
                && stored_funder == funder_address
                && stored_signature_type == config.account.signature_type;
            if identity_matches {
                (id, ChangeKind::Unchanged)
            } else {
                let work_count: i64 = sqlx::query_scalar(
                    "SELECT (SELECT COUNT(*) FROM copy_intents WHERE account_id = ?) \
                     + (SELECT COUNT(*) FROM reconciliation_cases WHERE account_id = ?) \
                     + (SELECT COUNT(*) FROM position_lots WHERE account_id = ?)
                     + (SELECT COUNT(*) FROM shared_funding_accounts WHERE account_id = ?)",
                )
                .bind(id)
                .bind(id)
                .bind(id)
                .bind(id)
                .fetch_one(&mut *tx)
                .await
                .map_err(ConfigError::Database)?;
                if work_count > 0 {
                    return Err(ConfigError::AccountIdentityLocked);
                }
                sqlx::query(
                    "UPDATE accounts SET signing_address = ?, funder_address = ?, \
                     signature_type = ? WHERE id = ?",
                )
                .bind(&signing_address)
                .bind(&funder_address)
                .bind(&config.account.signature_type)
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(ConfigError::Database)?;
                (id, ChangeKind::Updated)
            }
        }
    };

    let strategy = config.account.execution_strategy.map(|v| v.as_str());
    let changed = sqlx::query(
        "UPDATE accounts SET execution_strategy=? WHERE id=? AND execution_strategy IS NOT ?",
    )
    .bind(strategy)
    .bind(account_id)
    .bind(strategy)
    .execute(&mut *tx)
    .await
    .map_err(ConfigError::Database)?
    .rows_affected();
    if changed > 0 && account_change == ChangeKind::Unchanged {
        account_change = ChangeKind::Updated;
    }

    // The venue cash cache is a second funding authority, so it may not be
    // enabled for an account that already holds the shared (chain-funded)
    // one. The check happens here, inside the transaction that would write
    // it, and refuses before anything is committed: an enrolled account is
    // never silently migrated or deregistered.
    if let Some((enabled, _, _)) = venue_cash_cache {
        if enabled {
            let enrolled: i64 = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM shared_funding_accounts WHERE account_id=?)",
            )
            .bind(account_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(ConfigError::Database)?;
            if enrolled != 0 {
                return Err(ConfigError::VenueCashCacheConflictsWithSharedFunding);
            }
        }
    }
    // Closing the cache is checked by the program, not left to the runbook:
    // the synchronous path it hands control back to ignores pending spends.
    let currently_enabled: Option<i64> =
        sqlx::query_scalar("SELECT venue_cash_cache_enabled FROM accounts WHERE id=?")
            .bind(account_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(ConfigError::Database)?;
    let will_be_enabled = matches!(venue_cash_cache, Some((true, _, _)));
    if currently_enabled == Some(1) && !will_be_enabled {
        if let Some(held) =
            super::venue_cash_cache::held_before_close_with_conn(&mut tx, account_id)
                .await
                .map_err(|reason| ConfigError::Database(sqlx::Error::Protocol(reason)))?
        {
            return Err(ConfigError::VenueCashCacheCloseBlocked(
                held.normalize().to_string(),
            ));
        }
    }
    // The opt-in switch and its two freshness settings are account-level
    // runtime policy, applied and exported again with the rest of the
    // account. An absent block clears them, which keeps the declarative
    // contract of ADR 0001: the file describes the intended state exactly.
    let (cache_enabled, cache_refresh_ms, cache_max_age_ms) = match venue_cash_cache {
        Some((enabled, refresh_ms, max_age_ms)) => (
            Some(if enabled { 1i64 } else { 0i64 }),
            Some(refresh_ms),
            Some(max_age_ms),
        ),
        None => (None, None, None),
    };
    let changed=sqlx::query("UPDATE accounts SET venue_cash_cache_enabled=?, \
         venue_cash_cache_refresh_interval_ms=?, venue_cash_cache_max_age_ms=? \
         WHERE id=? AND (venue_cash_cache_enabled IS NOT ? OR venue_cash_cache_refresh_interval_ms IS NOT ? \
         OR venue_cash_cache_max_age_ms IS NOT ?)")
        .bind(cache_enabled).bind(cache_refresh_ms).bind(cache_max_age_ms)
        .bind(account_id)
        .bind(cache_enabled).bind(cache_refresh_ms).bind(cache_max_age_ms)
        .execute(&mut *tx).await.map_err(ConfigError::Database)?.rows_affected();
    if changed > 0 && account_change == ChangeKind::Unchanged {
        account_change = ChangeKind::Updated;
    }

    // The hot-operation capacity is account-level runtime policy, like the
    // execution strategy above: it is applied, persisted and exported again
    // with the rest of the account, and it never touches the shard schedule.
    let capacity = config.account.max_inflight_orders.map(|value| value as i64);
    let changed = sqlx::query(
        "UPDATE accounts SET max_inflight_orders=? WHERE id=? AND max_inflight_orders IS NOT ?",
    )
    .bind(capacity)
    .bind(account_id)
    .bind(capacity)
    .execute(&mut *tx)
    .await
    .map_err(ConfigError::Database)?
    .rows_affected();
    if changed > 0 && account_change == ChangeKind::Unchanged {
        account_change = ChangeKind::Updated;
    }

    sqlx::query(
        "INSERT OR IGNORE INTO execution_schedule \
         (id, shard_scheme_version, shard_algorithm, lane_count) \
         VALUES (1, 1, 'hash_mod_lane_count', 1)",
    )
    .execute(&mut *tx)
    .await
    .map_err(ConfigError::Database)?;

    let mut leader_summaries = Vec::with_capacity(normalized_leaders.len());
    for (label, enabled, archived, addresses, policy) in &normalized_leaders {
        ensure_addresses_free(&mut tx, label, addresses, &seen_labels).await?;
        leader_summaries
            .push(apply_one_leader(&mut tx, label, *enabled, *archived, addresses, policy).await?);
    }

    // A Trading Config is declarative (docs/adr/0001-trading-config-apply-is-declarative.md):
    // any leader already in the database but not named in this config is
    // disabled, not left alone -- matching how its own wallet-alias list
    // already behaved. Never deleted, and its position_lots/history are
    // untouched either way; disabling carries no warning even if it
    // still holds open lots, by deliberate choice.
    let existing_leaders: Vec<(i64, String, bool)> =
        sqlx::query_as("SELECT id, label, enabled FROM leader_config")
            .fetch_all(&mut *tx)
            .await
            .map_err(ConfigError::Database)?;
    for (leader_id, label, enabled) in existing_leaders {
        if seen_labels.contains(label.as_str()) {
            continue;
        }
        if enabled {
            sqlx::query(
                "UPDATE leader_config SET enabled = 0, \
                 updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
            )
            .bind(leader_id)
            .execute(&mut *tx)
            .await
            .map_err(ConfigError::Database)?;
        }
        leader_summaries.push(LeaderApplySummary {
            leader_id,
            label,
            change: if enabled {
                ChangeKind::Updated
            } else {
                ChangeKind::Unchanged
            },
            aliases_added: 0,
            aliases_disabled: 0,
            policy_changed: false,
        });
    }

    tx.commit().await.map_err(ConfigError::Database)?;

    Ok(ConfigApplySummary {
        account_id,
        account_change,
        leaders: leader_summaries,
    })
}

/// Refuses an address that is still an active (enabled alias) copying
/// source of a leader this config does not name: that leader keeps its
/// aliases while disabled, so the address cannot move silently.
async fn ensure_addresses_free(
    tx: &mut Transaction<'_, Sqlite>,
    label: &str,
    addresses: &[String],
    named: &BTreeSet<&str>,
) -> Result<(), ConfigError> {
    for address in addresses {
        let owners: Vec<String> = sqlx::query_scalar(
            "SELECT lc.label FROM leader_wallet_aliases lwa \
             JOIN leader_config lc ON lc.id = lwa.leader_id \
             WHERE lwa.address = ? AND lwa.enabled = 1 AND lc.label <> ?",
        )
        .bind(address)
        .bind(label)
        .fetch_all(&mut **tx)
        .await
        .map_err(ConfigError::Database)?;
        if let Some(other) = owners.into_iter().find(|o| !named.contains(o.as_str())) {
            return Err(ConfigError::AddressInUse {
                address: address.clone(),
                leader_label: label.to_owned(),
                other_label: other,
            });
        }
    }
    Ok(())
}

/// Open work that must finish before a leader may be archived.
async fn open_leader_work(
    tx: &mut Transaction<'_, Sqlite>,
    leader_id: i64,
) -> Result<(i64, i64), ConfigError> {
    sqlx::query_as(
        "SELECT \
         (SELECT COUNT(*) FROM copy_intents WHERE leader_id = ?1 \
            AND status IN ('pending', 'in_progress', 'needs_reconcile')), \
         (SELECT COUNT(*) FROM reconciliation_cases rc JOIN copy_intents ci ON ci.id = rc.intent_id \
            WHERE ci.leader_id = ?1 AND rc.resolved_at IS NULL)",
    )
    .bind(leader_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(ConfigError::Database)
}

async fn apply_one_leader(
    tx: &mut Transaction<'_, Sqlite>,
    label: &str,
    enabled: bool,
    archived: bool,
    addresses: &[String],
    policy: &NormalizedPolicy,
) -> Result<LeaderApplySummary, ConfigError> {
    let existing: Option<(i64, bool)> =
        sqlx::query_as("SELECT id, enabled FROM leader_config WHERE label = ?")
            .bind(label)
            .fetch_optional(&mut **tx)
            .await
            .map_err(ConfigError::Database)?;

    let (leader_id, created, enabled_changed) = match existing {
        None => {
            let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
            let inserted = sqlx::query(
                "INSERT INTO leader_config (label, enabled, activation_at) VALUES (?, ?, ?)",
            )
            .bind(label)
            .bind(enabled)
            .bind(&now)
            .execute(&mut **tx)
            .await
            .map_err(ConfigError::Database)?;
            let leader_id = inserted.last_insert_rowid();
            for address in addresses {
                sqlx::query(
                    "INSERT INTO leader_wallet_aliases (leader_id, address, enabled) \
                     VALUES (?, ?, 1)",
                )
                .bind(leader_id)
                .bind(address)
                .execute(&mut **tx)
                .await
                .map_err(ConfigError::Database)?;
            }
            insert_policy(tx, leader_id, policy).await?;
            (leader_id, true, false)
        }
        Some((leader_id, stored_enabled)) => {
            let enabled_changed = stored_enabled != enabled;
            if enabled_changed && enabled {
                // Re-enabling starts following from now: trades made while
                // the leader was disabled are not backfilled or copied (the
                // REST backfill never starts before activation_at).
                let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
                sqlx::query(
                    "UPDATE leader_config SET enabled = 1, activation_at = ?, \
                     updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
                )
                .bind(&now)
                .bind(leader_id)
                .execute(&mut **tx)
                .await
                .map_err(ConfigError::Database)?;
            } else if enabled_changed {
                sqlx::query(
                    "UPDATE leader_config SET enabled = 0, \
                     updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
                )
                .bind(leader_id)
                .execute(&mut **tx)
                .await
                .map_err(ConfigError::Database)?;
            }
            (leader_id, false, enabled_changed)
        }
    };

    let stored_archived: bool =
        sqlx::query_scalar("SELECT archived_at IS NOT NULL FROM leader_config WHERE id = ?")
            .bind(leader_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(ConfigError::Database)?;
    let archive_changed = stored_archived != archived;
    if archive_changed {
        if archived {
            let (open_intents, open_cases) = open_leader_work(tx, leader_id).await?;
            if open_intents > 0 || open_cases > 0 {
                return Err(ConfigError::ArchiveBlocked {
                    leader_label: label.to_owned(),
                    open_intents,
                    open_cases,
                });
            }
        }
        sqlx::query(
            "UPDATE leader_config SET archived_at = CASE WHEN ? THEN \
             strftime('%Y-%m-%dT%H:%M:%fZ', 'now') ELSE NULL END, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
        )
        .bind(archived)
        .bind(leader_id)
        .execute(&mut **tx)
        .await
        .map_err(ConfigError::Database)?;
    }

    let (aliases_added, aliases_disabled) = if created {
        (addresses.len(), 0)
    } else {
        reconcile_aliases(tx, leader_id, addresses).await?
    };

    let policy_changed = if created {
        true
    } else {
        update_policy_if_changed(tx, leader_id, policy).await?
    };

    let change = if created {
        ChangeKind::Created
    } else if enabled_changed
        || archive_changed
        || aliases_added > 0
        || aliases_disabled > 0
        || policy_changed
    {
        ChangeKind::Updated
    } else {
        ChangeKind::Unchanged
    };

    Ok(LeaderApplySummary {
        leader_id,
        label: label.to_owned(),
        change,
        aliases_added,
        aliases_disabled,
        policy_changed,
    })
}

async fn reconcile_aliases(
    tx: &mut Transaction<'_, Sqlite>,
    leader_id: i64,
    addresses: &[String],
) -> Result<(usize, usize), ConfigError> {
    let existing: Vec<(String, bool)> =
        sqlx::query_as("SELECT address, enabled FROM leader_wallet_aliases WHERE leader_id = ?")
            .bind(leader_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(ConfigError::Database)?;

    let mut added = 0usize;
    for address in addresses {
        match existing
            .iter()
            .find(|(existing_address, _)| existing_address == address)
        {
            None => {
                sqlx::query(
                    "INSERT INTO leader_wallet_aliases (leader_id, address, enabled) \
                     VALUES (?, ?, 1)",
                )
                .bind(leader_id)
                .bind(address)
                .execute(&mut **tx)
                .await
                .map_err(ConfigError::Database)?;
                added += 1;
            }
            Some((_, true)) => {}
            Some((_, false)) => {
                sqlx::query(
                    "UPDATE leader_wallet_aliases SET enabled = 1 \
                     WHERE leader_id = ? AND address = ?",
                )
                .bind(leader_id)
                .bind(address)
                .execute(&mut **tx)
                .await
                .map_err(ConfigError::Database)?;
                added += 1;
            }
        }
    }

    let mut disabled = 0usize;
    for (existing_address, existing_enabled) in &existing {
        if *existing_enabled && !addresses.contains(existing_address) {
            sqlx::query(
                "UPDATE leader_wallet_aliases SET enabled = 0 \
                 WHERE leader_id = ? AND address = ?",
            )
            .bind(leader_id)
            .bind(existing_address)
            .execute(&mut **tx)
            .await
            .map_err(ConfigError::Database)?;
            disabled += 1;
        }
    }

    Ok((added, disabled))
}

async fn insert_policy(
    tx: &mut Transaction<'_, Sqlite>,
    leader_id: i64,
    policy: &NormalizedPolicy,
) -> Result<(), ConfigError> {
    sqlx::query(
        "INSERT INTO leader_policy \
         (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
          tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, \
          rolling_budget_usdc, budget_window_seconds, max_order_shares, balance_within_market, \
          price_tolerance_abs, size_ratio, allow_repeated_market_direction, maker_only, maker_floor_below_leader, maker_floor_mode, buy_notional_tiers_json, gtd_expiry_mode, gtd_duration_seconds, execution_strategy, min_first_buy_notional_usdc) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(leader_id)
    .bind(policy.max_signal_age_seconds)
    .bind(policy.decision_window_seconds)
    .bind(policy.price_tolerance_bps)
    .bind(&policy.tick_size)
    .bind(&policy.min_price)
    .bind(&policy.max_price)
    .bind(&policy.max_order_notional)
    .bind(&policy.min_leader_trade_size)
    .bind(&policy.rolling_budget_usdc)
    .bind(policy.budget_window_seconds)
    .bind(&policy.max_order_shares)
    .bind(policy.balance_within_market)
    .bind(&policy.price_tolerance_abs)
    .bind(&policy.size_ratio)
    .bind(policy.allow_repeated_market_direction)
    .bind(policy.maker_only)
    .bind(&policy.maker_floor_below_leader)
    .bind(&policy.maker_floor_mode)
    .bind(&policy.buy_notional_tiers_json)
    .bind(&policy.gtd_expiry_mode)
    .bind(policy.gtd_duration_seconds)
    .bind(&policy.execution_strategy)
    .bind(&policy.min_first_buy_notional_usdc)
    .execute(&mut **tx)
    .await
    .map_err(ConfigError::Database)?;
    Ok(())
}

/// The policy exactly as stored, for comparing against what a config asks
/// for. A named struct rather than the tuple this used to be: the column
/// list outgrew the twelve elements Rust implements `PartialEq` for, and a
/// field name at each site is worth more than the brevity was.
#[derive(Debug, PartialEq, sqlx::FromRow)]
struct StoredPolicy {
    execution_strategy: Option<String>,
    min_first_buy_notional_usdc: Option<String>,
    gtd_expiry_mode: Option<String>,
    gtd_duration_seconds: Option<i64>,
    buy_notional_tiers_json: Option<String>,
    max_signal_age_seconds: i64,
    decision_window_seconds: i64,
    price_tolerance_bps: i64,
    tick_size: String,
    min_price: String,
    max_price: String,
    max_order_notional: String,
    min_leader_trade_size: String,
    rolling_budget_usdc: Option<String>,
    budget_window_seconds: Option<i64>,
    max_order_shares: Option<String>,
    balance_within_market: bool,
    price_tolerance_abs: String,
    size_ratio: Option<String>,
    allow_repeated_market_direction: bool,
    maker_only: bool,
    maker_floor_below_leader: Option<String>,
    maker_floor_mode: Option<String>,
}

async fn update_policy_if_changed(
    tx: &mut Transaction<'_, Sqlite>,
    leader_id: i64,
    policy: &NormalizedPolicy,
) -> Result<bool, ConfigError> {
    let current: Option<StoredPolicy> = sqlx::query_as(
        "SELECT max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
         tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, \
         rolling_budget_usdc, budget_window_seconds, max_order_shares, balance_within_market, \
         price_tolerance_abs, size_ratio, allow_repeated_market_direction, maker_only, maker_floor_below_leader, maker_floor_mode, buy_notional_tiers_json, gtd_expiry_mode, gtd_duration_seconds, execution_strategy, min_first_buy_notional_usdc \
         FROM leader_policy WHERE leader_id = ?",
    )
    .bind(leader_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(ConfigError::Database)?;

    let desired = StoredPolicy {
        execution_strategy: policy.execution_strategy.clone(),
        min_first_buy_notional_usdc: policy.min_first_buy_notional_usdc.clone(),
        gtd_expiry_mode: policy.gtd_expiry_mode.clone(),
        gtd_duration_seconds: policy.gtd_duration_seconds,
        buy_notional_tiers_json: policy.buy_notional_tiers_json.clone(),
        max_signal_age_seconds: policy.max_signal_age_seconds,
        decision_window_seconds: policy.decision_window_seconds,
        price_tolerance_bps: policy.price_tolerance_bps,
        tick_size: policy.tick_size.clone(),
        min_price: policy.min_price.clone(),
        max_price: policy.max_price.clone(),
        max_order_notional: policy.max_order_notional.clone(),
        min_leader_trade_size: policy.min_leader_trade_size.clone(),
        rolling_budget_usdc: policy.rolling_budget_usdc.clone(),
        budget_window_seconds: policy.budget_window_seconds,
        max_order_shares: policy.max_order_shares.clone(),
        balance_within_market: policy.balance_within_market,
        price_tolerance_abs: policy.price_tolerance_abs.clone(),
        size_ratio: policy.size_ratio.clone(),
        allow_repeated_market_direction: policy.allow_repeated_market_direction,
        maker_only: policy.maker_only,
        maker_floor_below_leader: policy.maker_floor_below_leader.clone(),
        maker_floor_mode: policy.maker_floor_mode.clone(),
    };
    if current.as_ref() == Some(&desired) {
        return Ok(false);
    }

    if current.is_some() {
        sqlx::query(
            "UPDATE leader_policy SET max_signal_age_seconds = ?, decision_window_seconds = ?, \
             price_tolerance_bps = ?, tick_size = ?, min_price = ?, max_price = ?, \
             max_order_notional = ?, min_leader_trade_size = ?, \
             rolling_budget_usdc = ?, budget_window_seconds = ?, max_order_shares = ?, \
             balance_within_market = ?, price_tolerance_abs = ?, \
             size_ratio = ?, allow_repeated_market_direction = ?, maker_only = ?, maker_floor_below_leader = ?, maker_floor_mode = ?, buy_notional_tiers_json = ?, gtd_expiry_mode = ?, gtd_duration_seconds = ?, execution_strategy = ?, min_first_buy_notional_usdc = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE leader_id = ?",
        )
        .bind(policy.max_signal_age_seconds)
        .bind(policy.decision_window_seconds)
        .bind(policy.price_tolerance_bps)
        .bind(&policy.tick_size)
        .bind(&policy.min_price)
        .bind(&policy.max_price)
        .bind(&policy.max_order_notional)
        .bind(&policy.min_leader_trade_size)
        .bind(&policy.rolling_budget_usdc)
        .bind(policy.budget_window_seconds)
        .bind(&policy.max_order_shares)
        .bind(policy.balance_within_market)
        .bind(&policy.price_tolerance_abs)
        .bind(&policy.size_ratio)
        .bind(policy.allow_repeated_market_direction)
        .bind(policy.maker_only)
        .bind(&policy.maker_floor_below_leader)
        .bind(&policy.maker_floor_mode)
        .bind(&policy.buy_notional_tiers_json)
        .bind(&policy.gtd_expiry_mode)
        .bind(policy.gtd_duration_seconds)
        .bind(&policy.execution_strategy)
        .bind(&policy.min_first_buy_notional_usdc)
        .bind(leader_id)
        .execute(&mut **tx)
        .await
        .map_err(ConfigError::Database)?;
    } else {
        insert_policy(tx, leader_id, policy).await?;
    }
    Ok(true)
}

struct NormalizedPolicy {
    execution_strategy: Option<String>,
    min_first_buy_notional_usdc: Option<String>,
    gtd_expiry_mode: Option<String>,
    gtd_duration_seconds: Option<i64>,
    buy_notional_tiers_json: Option<String>,
    max_signal_age_seconds: i64,
    decision_window_seconds: i64,
    price_tolerance_bps: i64,
    tick_size: String,
    min_price: String,
    max_price: String,
    max_order_notional: String,
    min_leader_trade_size: String,
    rolling_budget_usdc: Option<String>,
    budget_window_seconds: Option<i64>,
    max_order_shares: Option<String>,
    balance_within_market: bool,
    price_tolerance_abs: String,
    size_ratio: Option<String>,
    allow_repeated_market_direction: bool,
    maker_only: bool,
    maker_floor_below_leader: Option<String>,
    maker_floor_mode: Option<String>,
}

/// A flat tolerance is a licence to cross the spread, not a target price --
/// an FAK still pays the resting ask -- but it is still how far the engine
/// may chase, so it is bounded. Ten ticks on a 0.01 book is far beyond any
/// spread these markets quote, and stops a misplaced decimal from turning a
/// 0.30 buy into a 0.80 one.
const MAX_PRICE_TOLERANCE_ABS: Decimal = Decimal::from_parts(10, 0, 0, false, 2);

fn normalize_policy(
    policy: &LeaderPolicyInput,
    leader_label: &str,
    options: &ConfigApplyOptions,
) -> Result<NormalizedPolicy, ConfigError> {
    if policy.max_signal_age_seconds <= 0 {
        return Err(ConfigError::InvalidPolicyField("max_signal_age_seconds"));
    }
    if policy.decision_window_seconds <= 0 {
        return Err(ConfigError::InvalidPolicyField("decision_window_seconds"));
    }
    if policy.price_tolerance_bps < 0 {
        return Err(ConfigError::InvalidPolicyField("price_tolerance_bps"));
    }
    let tick_size = parse_positive_decimal(&policy.tick_size, "tick_size")?;
    let min_price = validate_min_price(&policy.min_price)?;
    let max_price = parse_positive_decimal(&policy.max_price, "max_price")?;
    if min_price >= max_price {
        return Err(ConfigError::InvalidPolicyField("min_price/max_price"));
    }
    let max_order_notional =
        parse_positive_decimal(&policy.max_order_notional, "max_order_notional")?;
    if max_order_notional > options.max_notional_ceiling {
        return Err(ConfigError::NotionalAboveCeiling {
            leader_label: leader_label.to_owned(),
            value: max_order_notional,
            ceiling: options.max_notional_ceiling,
        });
    }
    let min_leader_trade_size: Decimal = policy
        .min_leader_trade_size
        .parse()
        .map_err(|_| ConfigError::InvalidPolicyField("min_leader_trade_size"))?;
    if min_leader_trade_size < Decimal::ZERO {
        return Err(ConfigError::InvalidPolicyField("min_leader_trade_size"));
    }

    // A per-Leader budget must be a real allowance, and its window must be
    // one the runtime will accept -- rejecting it here means an operator finds
    // out at apply time rather than by watching a Leader silently never trade.
    let rolling_budget_usdc = match policy.rolling_budget_usdc.as_deref() {
        None => None,
        Some(raw) => Some(parse_positive_decimal(raw, "rolling_budget_usdc")?.to_string()),
    };
    if let Some(seconds) = policy.budget_window_seconds {
        let seconds = u64::try_from(seconds)
            .map_err(|_| ConfigError::InvalidPolicyField("budget_window_seconds"))?;
        if !(MIN_BUDGET_WINDOW_SECONDS..=MAX_BUDGET_WINDOW_SECONDS).contains(&seconds) {
            return Err(ConfigError::InvalidPolicyField("budget_window_seconds"));
        }
    }
    // A window without a budget silently does nothing; say so rather than
    // accept a config whose author plainly meant to limit something.
    if policy.budget_window_seconds.is_some() && rolling_budget_usdc.is_none() {
        return Err(ConfigError::InvalidPolicyField("budget_window_seconds"));
    }

    // A fixed share target must be a real, positive share count. It is not
    // compared against `max_notional_ceiling` here -- that ceiling is a
    // USDC bound, and a shares target's USDC cost varies with price; the
    // sizing branch that spends it is responsible for still respecting
    // available collateral at submission time.
    let max_order_shares = match policy.max_order_shares.as_deref() {
        None => None,
        Some(raw) => Some(parse_positive_decimal(raw, "max_order_shares")?.to_string()),
    };

    let price_tolerance_abs = match policy.price_tolerance_abs.as_deref() {
        None => Decimal::ZERO,
        Some(raw) => {
            let parsed: Decimal = raw
                .parse()
                .map_err(|_| ConfigError::InvalidPolicyField("price_tolerance_abs"))?;
            if parsed < Decimal::ZERO || parsed > MAX_PRICE_TOLERANCE_ABS {
                return Err(ConfigError::InvalidPolicyField("price_tolerance_abs"));
            }
            parsed
        }
    };

    // size_ratio is bounded above by 1: a ratio above 1 is "size up," a
    // different feature not asked for here. Validated by `parse_size_ratio`
    // (not the unbounded `parse_positive_decimal` helper) so the upper
    // bound is enforced at apply time, not only at sizing time. Absent
    // (None) means this leader sizes from max_order_shares /
    // max_order_notional exactly as before.
    let size_ratio = match policy.size_ratio.as_deref() {
        None => None,
        Some(raw) => Some(parse_size_ratio(raw, "size_ratio")?),
    };

    let gtd_expiry_mode = match policy.gtd_expiry_mode.as_deref() {
        None | Some("fixed_200s") => None,
        Some("market_close") => Some("market_close".to_owned()),
        Some(_) => return Err(ConfigError::InvalidPolicyField("gtd_expiry_mode")),
    };
    if let Some(seconds) = policy.gtd_duration_seconds {
        if gtd_expiry_mode.is_some() {
            return Err(ConfigError::InvalidPolicyField(
                "gtd_duration_seconds/gtd_expiry_mode",
            ));
        }
        super::strategy::fixed_gtd_expiration(seconds, Utc::now())
            .map_err(|_| ConfigError::InvalidPolicyField("gtd_duration_seconds"))?;
    }
    let buy_notional_tiers_json = policy
        .buy_notional_tiers
        .as_ref()
        .map(|tiers| {
            if policy.balance_within_market {
                return Err(ConfigError::InvalidPolicyField(
                    "buy_notional_tiers/balance_within_market",
                ));
            }
            let normalized = super::notional_tiers::normalize(tiers, max_order_notional)
                .map_err(ConfigError::InvalidPolicyField)?;
            serde_json::to_string(&normalized)
                .map_err(|_| ConfigError::InvalidPolicyField("buy_notional_tiers"))
        })
        .transpose()?;

    let min_first_buy_notional_usdc = policy
        .min_first_buy_notional_usdc
        .as_deref()
        .map(|raw| {
            parse_positive_decimal(raw, "min_first_buy_notional_usdc")
                .map(|value| value.normalize().to_string())
        })
        .transpose()?;

    validate_maker_floor(policy)?;
    let maker_floor_below_leader = policy.maker_floor_below_leader.as_deref().map(|raw| {
        raw.parse::<Decimal>()
            .expect("validated floor")
            .normalize()
            .to_string()
    });
    // Keep legacy rows NULL so applying an unchanged legacy config is a no-op.
    let maker_floor_mode = if maker_floor_below_leader.is_some() {
        Some(
            policy
                .maker_floor_mode
                .as_deref()
                .unwrap_or("shadow")
                .to_owned(),
        )
    } else {
        policy.maker_floor_mode.clone()
    };

    Ok(NormalizedPolicy {
        execution_strategy: policy.execution_strategy.map(|s| s.as_str().to_owned()),
        min_first_buy_notional_usdc,
        gtd_expiry_mode,
        gtd_duration_seconds: policy.gtd_duration_seconds,
        buy_notional_tiers_json,
        max_signal_age_seconds: policy.max_signal_age_seconds,
        decision_window_seconds: policy.decision_window_seconds,
        price_tolerance_bps: policy.price_tolerance_bps,
        tick_size: tick_size.to_string(),
        min_price: min_price.to_string(),
        max_price: max_price.to_string(),
        max_order_notional: max_order_notional.to_string(),
        min_leader_trade_size: min_leader_trade_size.to_string(),
        rolling_budget_usdc,
        budget_window_seconds: policy.budget_window_seconds,
        max_order_shares,
        balance_within_market: policy.balance_within_market,
        price_tolerance_abs: price_tolerance_abs.to_string(),
        size_ratio,
        allow_repeated_market_direction: policy.allow_repeated_market_direction,
        maker_only: policy.maker_only,
        maker_floor_below_leader,
        maker_floor_mode,
    })
}

pub(crate) fn validate_min_price(raw: &str) -> Result<Decimal, ConfigError> {
    let price = parse_positive_decimal(raw, "min_price")?;
    if price < Decimal::new(1, 3) {
        return Err(ConfigError::InvalidPolicyField("min_price"));
    }
    Ok(price)
}

pub(crate) fn validate_maker_floor(policy: &LeaderPolicyInput) -> Result<(), ConfigError> {
    if policy
        .maker_floor_mode
        .as_deref()
        .is_some_and(|mode| !matches!(mode, "shadow" | "enforce"))
    {
        return Err(ConfigError::InvalidPolicyField("maker_floor_mode"));
    }
    if let Some(raw) = &policy.maker_floor_below_leader {
        let value: Decimal = raw
            .parse()
            .map_err(|_| ConfigError::InvalidPolicyField("maker_floor_below_leader"))?;
        if !policy.maker_only
            || value < Decimal::ZERO
            || value > MAX_PRICE_TOLERANCE_ABS
            || value.scale() > 3
        {
            return Err(ConfigError::InvalidPolicyField("maker_floor_below_leader"));
        }
    }
    Ok(())
}

fn parse_positive_decimal(value: &str, field: &'static str) -> Result<Decimal, ConfigError> {
    let parsed: Decimal = value
        .parse()
        .map_err(|_| ConfigError::InvalidPolicyField(field))?;
    if parsed <= Decimal::ZERO {
        return Err(ConfigError::InvalidPolicyField(field));
    }
    Ok(parsed)
}

/// Parses a `size_ratio` policy field. Positive and bounded above by 1
/// (inclusive) -- a ratio above 1 is "size up," a different feature not
/// asked for here, and the limit rules it out at apply time so a future
/// typo can't silently set 2.0 or 100. The string form is preserved through
/// parse-and-emit so the on-disk decimal shape stays identical to what the
/// operator wrote (e.g. "0.2" round-trips as "0.2", not "0.20").
fn parse_size_ratio(value: &str, field: &'static str) -> Result<String, ConfigError> {
    let parsed: Decimal = value
        .parse()
        .map_err(|_| ConfigError::InvalidPolicyField(field))?;
    if parsed <= Decimal::ZERO || parsed > Decimal::ONE {
        return Err(ConfigError::InvalidPolicyField(field));
    }
    Ok(parsed.normalize().to_string())
}

fn non_empty(value: &str, field: &'static str) -> Result<String, ConfigError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        Err(ConfigError::EmptyField(field))
    } else {
        Ok(trimmed.to_owned())
    }
}

fn normalize_address(value: &str, field: &'static str) -> Result<String, ConfigError> {
    let trimmed = value.trim();
    if trimmed.len() != 42
        || !trimmed.starts_with("0x")
        || !trimmed[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(ConfigError::InvalidAddress(field));
    }
    Ok(trimmed.to_ascii_lowercase())
}

/// A funder address is required for every signature type except `eoa`
/// (where the signer funds itself, see `accounts` table's own CHECK
/// constraint comment) and must be absent for `eoa` -- supplying one
/// there would silently be ignored by the schema (the column would just
/// go unused), which is worse than rejecting the ambiguity outright.
fn normalize_funder_address(
    raw: Option<&str>,
    signature_type: &str,
) -> Result<Option<String>, ConfigError> {
    match (signature_type, raw) {
        ("eoa", None) => Ok(None),
        ("eoa", Some(_)) => Err(ConfigError::UnexpectedFunderForEoa),
        (_, Some(address)) => Ok(Some(normalize_address(address, "funder address")?)),
        (_, None) => Err(ConfigError::EmptyField("funder_address")),
    }
}

#[derive(Debug)]
pub enum ConfigError {
    Database(sqlx::Error),
    EmptyField(&'static str),
    InvalidAddress(&'static str),
    UnsupportedSignatureType,
    UnexpectedFunderForEoa,
    InvalidPolicyField(&'static str),
    NotionalAboveCeiling {
        leader_label: String,
        value: Decimal,
        ceiling: Decimal,
    },
    AccountIdentityLocked,
    NoLeaders,
    DuplicateLeaderLabel(String),
    /// The hot-operation capacity was set to zero. A capacity of zero is a
    /// stop, not a capacity, and is refused before anything is written.
    InvalidMaxInflightOrders(u32),
    /// The venue cash cache settings were rejected. The reason is shown to
    /// the operator verbatim.
    InvalidVenueCashCache(String),
    /// The venue cash cache was requested for an account that already holds
    /// shared (chain-funded) authority. Two funding authorities for one
    /// account are refused; the enrolled account is never migrated.
    VenueCashCacheConflictsWithSharedFunding,
    /// The cache still holds money, so it may not be closed yet.
    VenueCashCacheCloseBlocked(String),
    /// CONFIG-02: an archived leader must be disabled.
    ArchivedLeaderEnabled(String),
    /// CONFIG-02: archiving waits for open work to finish.
    ArchiveBlocked {
        leader_label: String,
        open_intents: i64,
        open_cases: i64,
    },
    /// The address is already an active copying source of another leader.
    AddressInUse {
        address: String,
        leader_label: String,
        other_label: String,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "database error: {error}"),
            Self::EmptyField(field) => write!(formatter, "{field} must not be empty"),
            Self::InvalidAddress(field) => write!(formatter, "invalid {field}"),
            Self::UnsupportedSignatureType => write!(
                formatter,
                "signature_type must be one of eoa, proxy, gnosis_safe, poly1271"
            ),
            Self::UnexpectedFunderForEoa => write!(
                formatter,
                "funder_address must not be set when signature_type is eoa (the signer funds itself)"
            ),
            Self::InvalidPolicyField(field) => write!(formatter, "invalid policy field: {field}"),
            Self::NotionalAboveCeiling { leader_label, value, ceiling } => write!(
                formatter,
                "leader \"{leader_label}\": max_order_notional {value} exceeds the configured \
                 ceiling {ceiling} -- raise POLYCOPY_CONFIG_MAX_NOTIONAL_CEILING explicitly if \
                 this is intended"
            ),
            Self::AccountIdentityLocked => write!(
                formatter,
                "refusing to change this account's funder_address/signature_type: it already has \
                 recorded activity (copy_intents, reconciliation_cases, or position_lots). Add a \
                 new account instead of editing this one's wallet identity"
            ),
            Self::NoLeaders => write!(formatter, "config must list at least one leader"),
            Self::DuplicateLeaderLabel(label) => {
                write!(formatter, "leader label \"{label}\" appears more than once")
            }
            Self::InvalidMaxInflightOrders(value) => write!(
                formatter,
                "max_inflight_orders must be a positive integer (at least 1), got {value}"
            ),
            Self::InvalidVenueCashCache(reason) => {
                write!(formatter, "invalid venue_cash_cache settings: {reason}")
            }
            Self::ArchivedLeaderEnabled(label) => write!(
                formatter,
                "leader \"{label}\": an archived leader must have \"enabled\": false"
            ),
            Self::ArchiveBlocked {
                leader_label,
                open_intents,
                open_cases,
            } => write!(
                formatter,
                "leader \"{leader_label}\" cannot be archived yet: {open_intents} open intent(s) \
                 and {open_cases} unresolved reconciliation case(s) must finish first \
                 (disable it now and archive later)"
            ),
            Self::AddressInUse {
                address,
                leader_label,
                other_label,
            } => write!(
                formatter,
                "leader \"{leader_label}\": address {address} is already an active copying \
                 source of leader \"{other_label}\"; remove it there first (an archived or \
                 omitted leader keeps its addresses)"
            ),
            Self::VenueCashCacheCloseBlocked(held) => write!(
                formatter,
                "venue_cash_cache cannot be turned off while it still holds {held} USDC \
                 (pending spends or in-flight BUY reservations). Drain open work and wait \
                 until a venue snapshot has covered every confirmed spend, then retry"
            ),
            Self::VenueCashCacheConflictsWithSharedFunding => write!(
                formatter,
                "venue_cash_cache cannot be enabled for an account that is enrolled in shared \
                 funding: an account has exactly one funding authority. Convert the account \
                 explicitly, or leave the venue cash cache off"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDb {
        pool: SqlitePool,
        path: std::path::PathBuf,
    }

    impl TestDb {
        async fn new() -> Self {
            use std::{
                env, process,
                sync::atomic::{AtomicU64, Ordering},
                time::{SystemTime, UNIX_EPOCH},
            };
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system time must be after the Unix epoch")
                .as_nanos();
            let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = env::temp_dir().join(format!(
                "polycopy-engine-config-test-{}-{nonce}-{counter}.sqlite",
                process::id()
            ));
            let pool = crate::copytrading::db::open_and_migrate(&path)
                .await
                .expect("migrations must apply to a fresh database");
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
            let _ = std::fs::remove_file(format!("{}-shm", self.path.display()));
            let _ = std::fs::remove_file(format!("{}-wal", self.path.display()));
        }
    }

    fn policy(max_order_notional: &str) -> LeaderPolicyInput {
        LeaderPolicyInput {
            execution_strategy: None,
            min_first_buy_notional_usdc: None,
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers: None,
            max_signal_age_seconds: 3,
            decision_window_seconds: 3,
            price_tolerance_bps: 100,
            price_tolerance_abs: None,
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            max_order_notional: max_order_notional.to_owned(),
            min_leader_trade_size: "0".to_owned(),
            rolling_budget_usdc: None,
            budget_window_seconds: None,
            max_order_shares: None,
            balance_within_market: false,
            size_ratio: None,
            allow_repeated_market_direction: false,
            maker_only: false,
            maker_floor_below_leader: None,
            maker_floor_mode: None,
        }
    }

    fn config_with_one_leader(max_order_notional: &str) -> TradingConfig {
        TradingConfig {
            account: AccountConfigInput {
                venue_cash_cache: None,
                execution_strategy: None,
                max_inflight_orders: None,
                label: "test-account".to_owned(),
                signature_type: "gnosis_safe".to_owned(),
                funder_address: Some("0x2222222222222222222222222222222222222222".to_owned()),
            },
            leaders: vec![LeaderConfigInput {
                label: "leader-a".to_owned(),
                enabled: true,
                archived: false,
                addresses: vec!["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned()],
                policy: policy(max_order_notional),
            }],
        }
    }

    const SIGNING_ADDRESS: &str = "0x1111111111111111111111111111111111111111";

    #[tokio::test]
    async fn budget_window_validation_is_available_without_execution() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0].policy.rolling_budget_usdc = Some("10".into());
        let options = ConfigApplyOptions::default();
        for seconds in [60, 86_400] {
            config.leaders[0].policy.budget_window_seconds = Some(seconds);
            apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
                .await
                .expect("inclusive budget window bounds remain valid");
        }
        for seconds in [-1, 0, 59, 86_401] {
            config.leaders[0].policy.budget_window_seconds = Some(seconds);
            assert!(
                matches!(
                    apply_trading_config(&db, &config, SIGNING_ADDRESS, &options).await,
                    Err(ConfigError::InvalidPolicyField("budget_window_seconds"))
                ),
                "unexpected validation for {seconds}"
            );
        }
        config.leaders[0].policy.budget_window_seconds = Some(86_400);
        let summary = apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        assert_eq!(
            summary.leaders[0].change,
            ChangeKind::Unchanged,
            "invalid windows must not change the previous valid configuration"
        );
    }

    #[tokio::test]
    async fn a_fresh_database_creates_the_account_and_leader() {
        let db = TestDb::new().await;
        let config = config_with_one_leader("1");

        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("fresh config must apply");

        assert_eq!(summary.account_change, ChangeKind::Created);
        assert_eq!(summary.leaders.len(), 1);
        assert_eq!(summary.leaders[0].change, ChangeKind::Created);
        assert_eq!(summary.leaders[0].aliases_added, 1);

        let stored_notional: String =
            sqlx::query_scalar("SELECT max_order_notional FROM leader_policy WHERE leader_id = ?")
                .bind(summary.leaders[0].leader_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(stored_notional, "1");
    }

    #[tokio::test]
    async fn maker_floor_config_validates_before_apply_and_preserves_defaults() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        let options = ConfigApplyOptions::default();
        apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        let unchanged = apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        assert_eq!(unchanged.leaders[0].change, ChangeKind::Unchanged);
        let old: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT maker_floor_below_leader, maker_floor_mode FROM leader_policy")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(old, (None, None));
        for raw in ["no", "-0.001", "0.101", "0.0001", "0.0150"] {
            config.leaders[0].policy.maker_only = true;
            config.leaders[0].policy.maker_floor_below_leader = Some(raw.into());
            assert!(
                apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
                    .await
                    .is_err(),
                "{raw}"
            );
            let maker: bool = sqlx::query_scalar("SELECT maker_only FROM leader_policy")
                .fetch_one(&*db)
                .await
                .unwrap();
            assert!(!maker, "invalid config must not partially apply");
        }
        config.leaders[0].policy.maker_floor_below_leader = Some("0.015".into());
        config.leaders[0].policy.maker_only = false;
        assert!(
            apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
                .await
                .is_err()
        );
        config.leaders[0].policy.maker_only = true;
        config.leaders[0].policy.maker_floor_mode = Some("typo".into());
        assert!(
            apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
                .await
                .is_err()
        );
        config.leaders[0].policy.maker_floor_mode = None;
        apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        let stored: (String, String) =
            sqlx::query_as("SELECT maker_floor_below_leader, maker_floor_mode FROM leader_policy")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(stored, ("0.015".into(), "shadow".into()));
        config.leaders[0].policy.maker_floor_mode = Some("enforce".into());
        apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        let mode: String = sqlx::query_scalar("SELECT maker_floor_mode FROM leader_policy")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(mode, "enforce");
        for raw in ["0", "0.1", "0.100"] {
            config.leaders[0].policy.maker_floor_below_leader = Some(raw.into());
            assert!(normalize_policy(&config.leaders[0].policy, "test", &options).is_ok());
        }
    }

    #[test]
    fn a_flat_price_tolerance_is_accepted_and_bounded() {
        let options = ConfigApplyOptions::default();
        let mut input = policy("1");

        input.price_tolerance_abs = Some("0.02".to_owned());
        let normalized =
            normalize_policy(&input, "leader-a", &options).expect("two ticks must be accepted");
        assert_eq!(normalized.price_tolerance_abs, "0.02");

        // Absent is what every configuration written before this field
        // existed carries, and must mean "no flat tolerance".
        input.price_tolerance_abs = None;
        let normalized =
            normalize_policy(&input, "leader-a", &options).expect("absent must be accepted");
        assert_eq!(normalized.price_tolerance_abs, "0");

        // A misplaced decimal must not be able to turn a 0.30 buy into a
        // 0.80 one.
        for rejected in ["0.5", "-0.01", "two ticks", ""] {
            input.price_tolerance_abs = Some(rejected.to_owned());
            assert!(
                matches!(
                    normalize_policy(&input, "leader-a", &options),
                    Err(ConfigError::InvalidPolicyField("price_tolerance_abs"))
                ),
                "{rejected:?} must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn a_flat_tolerance_survives_apply_and_a_reapply_sees_no_change() {
        // Covers the column end to end: written by the insert, read back by
        // the comparison select. A name wrong in either place shows up here
        // as a config that claims to change on every apply.
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0].policy.price_tolerance_abs = Some("0.02".to_owned());

        let first = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("config with a flat tolerance must apply");

        let stored: String =
            sqlx::query_scalar("SELECT price_tolerance_abs FROM leader_policy WHERE leader_id = ?")
                .bind(first.leaders[0].leader_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(stored, "0.02");

        let again = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("reapplying must succeed");
        assert_eq!(again.leaders[0].change, ChangeKind::Unchanged);
    }

    #[tokio::test]
    async fn reapplying_the_identical_config_reports_no_changes() {
        let db = TestDb::new().await;
        let config = config_with_one_leader("1");
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("reapplying an identical config must succeed");

        assert_eq!(summary.account_change, ChangeKind::Unchanged);
        assert_eq!(summary.leaders[0].change, ChangeKind::Unchanged);
        assert_eq!(summary.leaders[0].aliases_added, 0);
        assert_eq!(summary.leaders[0].aliases_disabled, 0);
        assert!(!summary.leaders[0].policy_changed);
    }

    #[tokio::test]
    async fn a_second_leader_can_be_added_to_an_existing_account_without_touching_the_first() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        config.leaders.push(LeaderConfigInput {
            label: "leader-b".to_owned(),
            enabled: true,
            archived: false,
            addresses: vec!["0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned()],
            policy: policy("1"),
        });
        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("adding a second leader must succeed");

        assert_eq!(summary.leaders[0].change, ChangeKind::Unchanged);
        assert_eq!(summary.leaders[1].change, ChangeKind::Created);
        let leader_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leader_config")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(leader_count, 2);
    }

    #[tokio::test]
    async fn a_leader_omitted_from_a_later_config_is_disabled_not_deleted() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders.push(LeaderConfigInput {
            label: "leader-b".to_owned(),
            enabled: true,
            archived: false,
            addresses: vec!["0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned()],
            policy: policy("1"),
        });
        let first = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();
        let leader_b_id = first.leaders[1].leader_id;

        // leader-b still has a real open lot -- Q1's answer was that
        // omission disables it anyway, with no extra warning.
        sqlx::query(
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty) \
             VALUES (?, ?, 'token-1', '5')",
        )
        .bind(first.account_id)
        .bind(leader_b_id)
        .execute(&*db)
        .await
        .unwrap();

        config.leaders.pop(); // drop leader-b from the config
        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("omitting a leader must still succeed, not error");

        let disabled = summary
            .leaders
            .iter()
            .find(|leader| leader.leader_id == leader_b_id)
            .expect("the omitted leader must still appear in the summary");
        assert_eq!(disabled.change, ChangeKind::Updated);

        let (enabled, leader_count): (bool, i64) = (
            sqlx::query_scalar("SELECT enabled FROM leader_config WHERE id = ?")
                .bind(leader_b_id)
                .fetch_one(&*db)
                .await
                .unwrap(),
            sqlx::query_scalar("SELECT COUNT(*) FROM leader_config")
                .fetch_one(&*db)
                .await
                .unwrap(),
        );
        assert!(!enabled, "leader-b must be disabled, not left alone");
        assert_eq!(leader_count, 2, "leader-b must still exist, not be deleted");

        let lot_qty: String =
            sqlx::query_scalar("SELECT qty FROM position_lots WHERE leader_id = ?")
                .bind(leader_b_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(lot_qty, "5", "disabling must never touch existing lots");
    }

    #[tokio::test]
    async fn an_already_disabled_omitted_leader_is_reported_unchanged() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders.push(LeaderConfigInput {
            label: "leader-b".to_owned(),
            enabled: false,
            archived: false,
            addresses: vec!["0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned()],
            policy: policy("1"),
        });
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        config.leaders.pop();
        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        let leader_b = summary
            .leaders
            .iter()
            .find(|leader| leader.label == "leader-b")
            .unwrap();
        assert_eq!(leader_b.change, ChangeKind::Unchanged);
    }

    #[tokio::test]
    async fn a_new_address_for_an_existing_leader_is_added_as_an_alias() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        config.leaders[0]
            .addresses
            .push("0xcccccccccccccccccccccccccccccccccccccccc".to_owned());
        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("adding an alias must succeed");

        assert_eq!(summary.leaders[0].aliases_added, 1);
        assert_eq!(summary.leaders[0].aliases_disabled, 0);
        let alias_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM leader_wallet_aliases WHERE leader_id = ?")
                .bind(summary.leaders[0].leader_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(alias_count, 2);
    }

    #[tokio::test]
    async fn removing_an_address_disables_the_alias_instead_of_deleting_it() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0]
            .addresses
            .push("0xcccccccccccccccccccccccccccccccccccccccc".to_owned());
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        config.leaders[0].addresses.remove(1);
        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("removing an address from the config must succeed");

        assert_eq!(summary.leaders[0].aliases_disabled, 1);
        let rows: Vec<(String, bool)> = sqlx::query_as(
            "SELECT address, enabled FROM leader_wallet_aliases WHERE leader_id = ?",
        )
        .bind(summary.leaders[0].leader_id)
        .fetch_all(&*db)
        .await
        .unwrap();
        assert_eq!(rows.len(), 2, "the disabled alias row must still exist");
        let disabled_row = rows
            .iter()
            .find(|(address, _)| address == "0xcccccccccccccccccccccccccccccccccccccccc")
            .unwrap();
        assert!(!disabled_row.1);
    }

    #[tokio::test]
    async fn a_policy_field_change_updates_leader_policy() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        config.leaders[0].policy.max_signal_age_seconds = 30;
        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("policy change must succeed");

        assert!(summary.leaders[0].policy_changed);
        let stored: i64 = sqlx::query_scalar(
            "SELECT max_signal_age_seconds FROM leader_policy WHERE leader_id = ?",
        )
        .bind(summary.leaders[0].leader_id)
        .fetch_one(&*db)
        .await
        .unwrap();
        assert_eq!(stored, 30);
    }

    #[tokio::test]
    async fn a_notional_above_the_default_ceiling_is_rejected_and_writes_nothing() {
        let db = TestDb::new().await;
        let config = config_with_one_leader("5");

        let result = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(
            result,
            Err(ConfigError::NotionalAboveCeiling { .. })
        ));
        let account_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM accounts")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(account_count, 0);
    }

    #[tokio::test]
    async fn a_notional_within_a_raised_ceiling_is_accepted() {
        let db = TestDb::new().await;
        let config = config_with_one_leader("5");

        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions {
                max_notional_ceiling: Decimal::new(10, 0),
            },
        )
        .await
        .expect("a notional within the raised ceiling must be accepted");

        assert_eq!(summary.account_change, ChangeKind::Created);
    }

    #[tokio::test]
    async fn account_identity_is_locked_once_the_account_has_recorded_activity() {
        let db = TestDb::new().await;
        let config = config_with_one_leader("1");
        let first = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty) \
             VALUES (?, ?, 'token-1', '5')",
        )
        .bind(first.account_id)
        .bind(first.leaders[0].leader_id)
        .execute(&*db)
        .await
        .unwrap();

        let mut changed = config.clone();
        changed.account.funder_address =
            Some("0x3333333333333333333333333333333333333333".to_owned());

        let result = apply_trading_config(
            &db,
            &changed,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(result, Err(ConfigError::AccountIdentityLocked)));
        let stored_funder: Option<String> =
            sqlx::query_scalar("SELECT funder_address FROM accounts WHERE id = ?")
                .bind(first.account_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(
            stored_funder.as_deref(),
            Some("0x2222222222222222222222222222222222222222")
        );
    }

    #[tokio::test]
    async fn account_identity_may_be_corrected_before_any_activity_exists() {
        let db = TestDb::new().await;
        let config = config_with_one_leader("1");
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        let mut corrected = config.clone();
        corrected.account.funder_address =
            Some("0x3333333333333333333333333333333333333333".to_owned());

        let summary = apply_trading_config(
            &db,
            &corrected,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("a typo fix before any activity must be allowed");

        assert_eq!(summary.account_change, ChangeKind::Updated);
    }

    #[tokio::test]
    async fn an_empty_leader_list_is_rejected() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders.clear();

        let result = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(result, Err(ConfigError::NoLeaders)));
    }

    #[tokio::test]
    async fn duplicate_leader_labels_in_one_config_are_rejected() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        let mut second = config.leaders[0].clone();
        second.addresses = vec!["0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned()];
        config.leaders.push(second);

        let result = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(result, Err(ConfigError::DuplicateLeaderLabel(_))));
    }

    #[tokio::test]
    async fn one_invalid_leader_blocks_the_whole_apply_including_otherwise_valid_leaders() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders.push(LeaderConfigInput {
            label: "leader-b".to_owned(),
            enabled: true,
            archived: false,
            addresses: vec!["0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned()],
            policy: policy("5"), // exceeds the default ceiling
        });

        let result = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(
            result,
            Err(ConfigError::NotionalAboveCeiling { .. })
        ));
        let leader_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leader_config")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(
            leader_count, 0,
            "leader-a must not have been written either"
        );
    }

    #[tokio::test]
    async fn an_unsupported_signature_type_with_no_funder_address_reports_the_right_error() {
        // Regression: signature_type validity must be checked before
        // funder_address is normalized, or a bogus signature_type with no
        // funder_address gets misreported as a missing funder_address
        // instead of the actually-wrong field.
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.account.signature_type = "bogus".to_owned();
        config.account.funder_address = None;

        let result = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(result, Err(ConfigError::UnsupportedSignatureType)));
    }

    #[tokio::test]
    async fn eoa_with_a_funder_address_is_rejected() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.account.signature_type = "eoa".to_owned();

        let result = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(result, Err(ConfigError::UnexpectedFunderForEoa)));
    }

    #[tokio::test]
    async fn eoa_without_a_funder_address_is_accepted() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.account.signature_type = "eoa".to_owned();
        config.account.funder_address = None;

        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("eoa without a funder address must be accepted");

        let stored_funder: Option<String> =
            sqlx::query_scalar("SELECT funder_address FROM accounts WHERE id = ?")
                .bind(summary.account_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(stored_funder, None);
    }

    #[tokio::test]
    async fn an_invalid_min_max_price_range_is_rejected() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0].policy.min_price = "0.99".to_owned();
        config.leaders[0].policy.max_price = "0.01".to_owned();

        let result = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(result, Err(ConfigError::InvalidPolicyField(_))));
    }

    #[tokio::test]
    async fn a_fixed_shares_target_is_persisted() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0].policy.max_order_shares = Some("10".to_owned());

        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .expect("a positive shares target must be accepted");

        let stored: Option<String> =
            sqlx::query_scalar("SELECT max_order_shares FROM leader_policy WHERE leader_id = ?")
                .bind(summary.leaders[0].leader_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(stored.as_deref(), Some("10"));
    }

    #[tokio::test]
    async fn omitting_max_order_shares_leaves_it_null() {
        let db = TestDb::new().await;
        let config = config_with_one_leader("1");

        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();

        let stored: Option<String> =
            sqlx::query_scalar("SELECT max_order_shares FROM leader_policy WHERE leader_id = ?")
                .bind(summary.leaders[0].leader_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(stored, None);
    }

    #[tokio::test]
    async fn a_non_positive_max_order_shares_is_rejected() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0].policy.max_order_shares = Some("0".to_owned());

        let result = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await;

        assert!(matches!(result, Err(ConfigError::InvalidPolicyField(_))));
    }

    #[tokio::test]
    async fn size_ratio_must_be_positive_and_at_most_one() {
        // The size_ratio parser is bounded above by 1 -- a ratio above 1 is
        // "size up," a different feature not asked for here. Catching
        // 0/negative/above-1 at apply time means the operator sees the
        // error before any copy attempt, and a future typo of `2.0` or
        // `100` cannot silently scale up.
        let db = TestDb::new().await;
        for bad in ["0", "-0.1", "1.0000001", "2", "abc"] {
            let mut config = config_with_one_leader("1");
            config.leaders[0].policy.size_ratio = Some(bad.to_owned());
            let result = apply_trading_config(
                &db,
                &config,
                SIGNING_ADDRESS,
                &ConfigApplyOptions::default(),
            )
            .await;
            assert!(
                matches!(result, Err(ConfigError::InvalidPolicyField(_))),
                "size_ratio={bad:?} must be rejected at apply time",
            );
        }
    }

    #[tokio::test]
    async fn ratio_fak_configuration_is_accepted_and_stored() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0].policy.size_ratio = Some("0.2".to_owned());
        config.leaders[0].policy.maker_only = false;
        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();
        let stored: (String, i64) =
            sqlx::query_as("SELECT size_ratio, maker_only FROM leader_policy WHERE leader_id = ?")
                .bind(summary.leaders[0].leader_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(stored, ("0.2".to_owned(), 0));
    }

    #[tokio::test]
    async fn size_ratio_at_one_is_accepted_and_normalized_to_one() {
        // Boundary: 1.0 is exactly the upper bound and is allowed (inclusive).
        // The parser normalizes to the canonical decimal form ("1") so a
        // round-trip read of the stored value matches the input.
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0].policy.size_ratio = Some("1".to_owned());

        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();
        let stored: Option<String> =
            sqlx::query_scalar("SELECT size_ratio FROM leader_policy WHERE leader_id = ?")
                .bind(summary.leaders[0].leader_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(stored.as_deref(), Some("1"));
    }

    #[tokio::test]
    async fn balance_within_market_defaults_to_false_and_can_be_enabled() {
        let db = TestDb::new().await;
        let config = config_with_one_leader("1");

        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();
        let stored: bool = sqlx::query_scalar(
            "SELECT balance_within_market FROM leader_policy WHERE leader_id = ?",
        )
        .bind(summary.leaders[0].leader_id)
        .fetch_one(&*db)
        .await
        .unwrap();
        assert!(!stored);

        let mut config = config;
        config.leaders[0].policy.balance_within_market = true;
        let summary = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();
        assert!(summary.leaders[0].policy_changed);
        let stored: bool = sqlx::query_scalar(
            "SELECT balance_within_market FROM leader_policy WHERE leader_id = ?",
        )
        .bind(summary.leaders[0].leader_id)
        .fetch_one(&*db)
        .await
        .unwrap();
        assert!(stored);
    }
    #[tokio::test]
    async fn notional_tiers_apply_normalize_and_clear_without_touching_other_sizing_fields() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("100");
        config.leaders[0].policy.size_ratio = Some("0.5".into());
        config.leaders[0].policy.buy_notional_tiers=Some(serde_json::from_str(r#"[{"min_leader_notional_usdc":"10.00","sizing":{"mode":"fixed_usdc","amount_usdc":"3.00"}},{"min_leader_notional_usdc":"100","sizing":{"mode":"ratio","ratio":"0.10"}}]"#).unwrap());
        let options = ConfigApplyOptions {
            max_notional_ceiling: Decimal::from(100),
        };
        let applied = apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        let raw: String = sqlx::query_scalar("SELECT buy_notional_tiers_json FROM leader_policy")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert!(raw.contains("\"amount_usdc\":\"3\""));
        let again = apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        assert_eq!(again.leaders[0].change, ChangeKind::Unchanged);
        assert_eq!(again.leaders[0].leader_id, applied.leaders[0].leader_id);
        config.leaders[0].policy.buy_notional_tiers = None;
        apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        let row: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT buy_notional_tiers_json,size_ratio FROM leader_policy")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(row, (None, Some("0.5".into())));
    }

    #[tokio::test]
    async fn invalid_notional_tiers_leave_the_configuration_transaction_unwritten() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("2");
        config.leaders[0].policy.buy_notional_tiers=Some(serde_json::from_str(r#"[{"min_leader_notional_usdc":"10","sizing":{"mode":"fixed_usdc","amount_usdc":"3"}}]"#).unwrap());
        assert!(matches!(
            apply_trading_config(
                &db,
                &config,
                SIGNING_ADDRESS,
                &ConfigApplyOptions {
                    max_notional_ceiling: Decimal::from(2)
                }
            )
            .await,
            Err(ConfigError::InvalidPolicyField(_))
        ));
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM accounts")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn market_close_policy_applies_and_clears_without_changing_sizing() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("100");
        config.leaders[0].policy.gtd_expiry_mode = Some("market_close".into());
        let options = ConfigApplyOptions {
            max_notional_ceiling: Decimal::from(100),
        };
        apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        let value: Option<String> = sqlx::query_scalar("SELECT gtd_expiry_mode FROM leader_policy")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(value.as_deref(), Some("market_close"));
        let again = apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        assert_eq!(again.leaders[0].change, ChangeKind::Unchanged);
        config.leaders[0].policy.gtd_expiry_mode = Some("unknown".into());
        assert!(
            apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
                .await
                .is_err()
        );
        config.leaders[0].policy.gtd_expiry_mode = None;
        apply_trading_config(&db, &config, SIGNING_ADDRESS, &options)
            .await
            .unwrap();
        let value: Option<String> = sqlx::query_scalar("SELECT gtd_expiry_mode FROM leader_policy")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(value, None);
    }

    #[tokio::test]
    async fn duration_policy_applies_idempotently_and_can_be_cleared() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        config.leaders[0].policy.gtd_duration_seconds = Some(3600);
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();
        let seconds: Option<i64> =
            sqlx::query_scalar("SELECT gtd_duration_seconds FROM leader_policy")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(seconds, Some(3600));
        let unchanged = apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(unchanged.leaders[0].change, ChangeKind::Unchanged);
        config.leaders[0].policy.gtd_duration_seconds = None;
        apply_trading_config(
            &db,
            &config,
            SIGNING_ADDRESS,
            &ConfigApplyOptions::default(),
        )
        .await
        .unwrap();
        let seconds: Option<i64> =
            sqlx::query_scalar("SELECT gtd_duration_seconds FROM leader_policy")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(seconds, None);
    }

    #[tokio::test]
    async fn invalid_or_conflicting_duration_writes_no_configuration() {
        for (mode, seconds) in [
            (None, -1),
            (None, 139),
            (None, i64::MAX),
            (Some("market_close"), 3600),
        ] {
            let db = TestDb::new().await;
            let mut config = config_with_one_leader("1");
            config.leaders[0].policy.gtd_duration_seconds = Some(seconds);
            config.leaders[0].policy.gtd_expiry_mode = mode.map(str::to_owned);
            assert!(apply_trading_config(
                &db,
                &config,
                SIGNING_ADDRESS,
                &ConfigApplyOptions::default()
            )
            .await
            .is_err());
            let accounts: i64 = sqlx::query_scalar("SELECT count(*) FROM accounts")
                .fetch_one(&*db)
                .await
                .unwrap();
            assert_eq!(accounts, 0);
        }
    }

    // ---- CONFIG-02: leader roster (archive, restore, address ownership) ----

    async fn apply(
        db: &SqlitePool,
        config: &TradingConfig,
    ) -> Result<ConfigApplySummary, ConfigError> {
        apply_trading_config(db, config, SIGNING_ADDRESS, &ConfigApplyOptions::default()).await
    }

    async fn leader_row(db: &SqlitePool) -> (bool, Option<String>, Option<String>) {
        sqlx::query_as("SELECT enabled, activation_at, archived_at FROM leader_config WHERE label = 'leader-a'")
            .fetch_one(db)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn re_enabling_a_leader_restarts_its_activation_at_now() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        apply(&db, &config).await.unwrap();
        sqlx::query("UPDATE leader_config SET activation_at = '2020-01-01T00:00:00.000Z'")
            .execute(&*db)
            .await
            .unwrap();
        config.leaders[0].enabled = false;
        apply(&db, &config).await.unwrap();
        assert_eq!(
            leader_row(&db).await.1.as_deref(),
            Some("2020-01-01T00:00:00.000Z"),
            "disabling keeps the old activation"
        );
        config.leaders[0].enabled = true;
        let summary = apply(&db, &config).await.unwrap();
        assert_eq!(summary.leaders[0].change, ChangeKind::Updated);
        let (enabled, activation, _) = leader_row(&db).await;
        assert!(enabled);
        assert!(
            activation.unwrap().as_str() > "2026-01-01",
            "re-enabling must not backfill trades made while disabled"
        );
    }

    #[tokio::test]
    async fn archive_and_restore_keep_the_leader_and_require_it_disabled() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        apply(&db, &config).await.unwrap();

        config.leaders[0].archived = true;
        assert!(matches!(
            apply(&db, &config).await,
            Err(ConfigError::ArchivedLeaderEnabled(_))
        ));

        config.leaders[0].enabled = false;
        let summary = apply(&db, &config).await.unwrap();
        assert_eq!(summary.leaders[0].change, ChangeKind::Updated);
        let (enabled, _, archived_at) = leader_row(&db).await;
        assert!(!enabled);
        assert!(archived_at.is_some());
        assert_eq!(
            apply(&db, &config).await.unwrap().leaders[0].change,
            ChangeKind::Unchanged,
            "re-applying an archived roster is a no-op"
        );

        config.leaders[0].archived = false;
        apply(&db, &config).await.unwrap();
        let (enabled, _, archived_at) = leader_row(&db).await;
        assert!(!enabled, "restoring does not enable");
        assert!(archived_at.is_none());
    }

    #[tokio::test]
    async fn archiving_waits_for_open_intents_and_cases() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        let summary = apply(&db, &config).await.unwrap();
        let (account_id, leader_id) = (summary.account_id, summary.leaders[0].leader_id);
        sqlx::query(
            "INSERT INTO leader_events (id, canonical_event_key, leader_id, condition_id, token_id, \
             outcome_index, side, size, price, occurred_at, observed_at) VALUES \
             (1, 'activity:t1', ?, 'c', 'tok', 0, 'BUY', '1', '0.5', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        )
        .bind(leader_id)
        .execute(&*db)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO copy_intents (id, event_id, account_id, leader_id, token_id, side, \
             config_snapshot_json, config_snapshot_hash, shard_scheme_version, lane_count, shard_id, status) \
             VALUES (1, 1, ?, ?, 'tok', 'BUY', '{}', 'h', 1, 1, 0, 'in_progress')",
        )
        .bind(account_id)
        .bind(leader_id)
        .execute(&*db)
        .await
        .unwrap();

        config.leaders[0].enabled = false;
        config.leaders[0].archived = true;
        match apply(&db, &config).await {
            Err(ConfigError::ArchiveBlocked {
                open_intents,
                open_cases,
                ..
            }) => {
                assert_eq!((open_intents, open_cases), (1, 0));
            }
            other => panic!("archiving with open work must be refused: {other:?}"),
        }
        assert!(leader_row(&db).await.0, "a refused apply writes nothing");

        config.leaders[0].archived = false;
        apply(&db, &config)
            .await
            .expect("disabling is allowed with open work");

        sqlx::query("UPDATE copy_intents SET status = 'completed'")
            .execute(&*db)
            .await
            .unwrap();
        config.leaders[0].archived = true;
        apply(&db, &config)
            .await
            .expect("archiving after the work finished");
    }

    #[tokio::test]
    async fn an_address_cannot_belong_to_two_leaders() {
        let db = TestDb::new().await;
        let mut config = config_with_one_leader("1");
        apply(&db, &config).await.unwrap();

        let mut second = config.leaders[0].clone();
        second.label = "leader-b".to_owned();
        config.leaders.push(second.clone());
        assert!(matches!(
            apply(&db, &config).await,
            Err(ConfigError::AddressInUse { .. })
        ));

        // Omitting leader-a keeps its address active: still refused.
        config.leaders = vec![second];
        match apply(&db, &config).await {
            Err(ConfigError::AddressInUse { other_label, .. }) => {
                assert_eq!(other_label, "leader-a")
            }
            other => panic!("expected AddressInUse, got {other:?}"),
        }
    }
}
