//! The configuration the engine is *actually* running with, read straight
//! from the database, plus an exporter that turns it back into the single
//! owner-edited trading-config JSON.
//!
//! The exporter's contract is exact round-tripping: feeding its output to
//! [`crate::copytrading::apply_trading_config`] must report every account and
//! leader `Unchanged`. That is what makes it safe to regenerate the JSON from
//! the database before an edit, instead of editing a stale copy on disk (a
//! stale copy on the server would have silently re-enabled a disabled leader
//! and reverted another leader's strategy). The unified file adds a `runtime`
//! section and per-leader `display_name`; `apply_trading_config`'s input types
//! ignore unknown fields, so the same file still feeds `copy_config_apply`.

use std::collections::BTreeMap;

use serde::Serialize;
use sqlx::SqlitePool;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveAccount {
    pub execution_strategy: Option<String>,
    /// The persisted hot-operation capacity. `None` is the legacy lane
    /// scheduling.
    pub max_inflight_orders: Option<u32>,
    /// The persisted venue cash cache opt-in. `None` means the operator
    /// never named it, which behaves exactly like `enabled: false`.
    pub venue_cash_cache: Option<LiveVenueCashCache>,
    pub id: i64,
    pub label: String,
    pub signing_address: String,
    pub funder_address: Option<String>,
    pub signature_type: String,
}

/// The account's venue cash cache block, exactly as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveVenueCashCache {
    pub enabled: bool,
    pub refresh_interval_seconds: Option<i64>,
    pub max_snapshot_age_seconds: Option<i64>,
}

/// Every `leader_policy` column that `apply_trading_config` owns, exactly as
/// stored (same shape as `setup`'s private `StoredPolicy`).
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct LivePolicy {
    pub execution_strategy: Option<String>,
    pub min_first_buy_notional_usdc: Option<String>,
    pub gtd_expiry_mode: Option<String>,
    pub gtd_duration_seconds: Option<i64>,
    pub buy_notional_tiers_json: Option<String>,
    pub max_signal_age_seconds: i64,
    pub decision_window_seconds: i64,
    pub price_tolerance_bps: i64,
    pub tick_size: String,
    pub min_price: String,
    pub max_price: String,
    pub max_order_notional: String,
    pub min_leader_trade_size: String,
    pub rolling_budget_usdc: Option<String>,
    pub budget_window_seconds: Option<i64>,
    pub max_order_shares: Option<String>,
    pub balance_within_market: bool,
    pub price_tolerance_abs: String,
    pub size_ratio: Option<String>,
    pub allow_repeated_market_direction: bool,
    pub maker_only: bool,
    pub maker_floor_below_leader: Option<String>,
    pub maker_floor_mode: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveLeader {
    pub id: i64,
    pub label: String,
    pub enabled: bool,
    /// CONFIG-02: removed from the active roster (always disabled).
    pub archived: bool,
    /// Addresses currently used as copying sources (enabled aliases), in
    /// insertion order.
    pub addresses: Vec<String>,
    pub disabled_address_count: usize,
    pub policy: Option<LivePolicy>,
}

/// The single `persistent_execution_config` row (`persistent_control
/// init-config` / `reconfigure`), which `copy_persistent` compares against
/// its env file at every start.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct LiveRuntime {
    pub account_id: i64,
    pub enabled: bool,
    pub allowed_leader_ids: String,
    pub max_order_notional_usdc: String,
    pub rolling_budget_usdc: String,
    pub budget_window_seconds: i64,
    pub tick_seconds: i64,
    pub backfill_every_seconds: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LiveConfig {
    pub accounts: Vec<LiveAccount>,
    pub leaders: Vec<LiveLeader>,
    pub runtime: Option<LiveRuntime>,
}

impl LiveConfig {
    /// The account the persistent runner is configured for, or the only
    /// account when no runtime row exists yet.
    pub fn account(&self) -> Option<&LiveAccount> {
        match &self.runtime {
            Some(runtime) => self.accounts.iter().find(|a| a.id == runtime.account_id),
            None if self.accounts.len() == 1 => self.accounts.first(),
            None => None,
        }
    }

    pub fn enabled_leader_ids(&self) -> Vec<i64> {
        self.leaders
            .iter()
            .filter(|l| l.enabled)
            .map(|l| l.id)
            .collect()
    }

    pub fn leader_label(&self, id: i64) -> Option<&str> {
        self.leaders
            .iter()
            .find(|l| l.id == id)
            .map(|l| l.label.as_str())
    }
}

pub async fn load_live_config(pool: &SqlitePool) -> Result<LiveConfig, sqlx::Error> {
    type AccountRow = (
        i64,
        String,
        String,
        Option<String>,
        String,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
    );
    let accounts: Vec<AccountRow> = sqlx::query_as(
        "SELECT id, label, signing_address, funder_address, signature_type,execution_strategy,max_inflight_orders, \
         venue_cash_cache_enabled, venue_cash_cache_refresh_interval_ms, venue_cash_cache_max_age_ms \
         FROM accounts ORDER BY id",
    )
    .fetch_all(pool)
    .await?;
    let accounts = accounts
        .into_iter()
        .map(
            |(
                id,
                label,
                signing_address,
                funder_address,
                signature_type,
                execution_strategy,
                max_inflight_orders,
                cache_enabled,
                cache_refresh_ms,
                cache_max_age_ms,
            )| {
                Ok(LiveAccount {
                    execution_strategy,
                    max_inflight_orders: max_inflight_orders
                        .map(|value| {
                            u32::try_from(value).ok().filter(|v| *v > 0).ok_or_else(|| {
                                sqlx::Error::Protocol(
                                    "accounts.max_inflight_orders must be in 1..=4294967295"
                                        .to_owned(),
                                )
                            })
                        })
                        .transpose()?,
                    venue_cash_cache: cache_enabled.map(|enabled| LiveVenueCashCache {
                        enabled: enabled != 0,
                        refresh_interval_seconds: cache_refresh_ms.map(|value| value / 1000),
                        max_snapshot_age_seconds: cache_max_age_ms.map(|value| value / 1000),
                    }),
                    id,
                    label,
                    signing_address,
                    funder_address,
                    signature_type,
                })
            },
        )
        .collect::<Result<Vec<_>, sqlx::Error>>()?;

    // `archived_at` arrives with migration 0049; a panel started on a new
    // release before the engine has migrated the ledger still reads the
    // roster (nothing can be archived before the column exists).
    let has_archive: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('leader_config') WHERE name = 'archived_at')",
    )
    .fetch_one(pool)
    .await?;
    let leader_rows: Vec<(i64, String, bool, bool)> = sqlx::query_as(if has_archive {
        "SELECT id, label, enabled, archived_at IS NOT NULL FROM leader_config ORDER BY id"
    } else {
        "SELECT id, label, enabled, 0 FROM leader_config ORDER BY id"
    })
    .fetch_all(pool)
    .await?;
    let mut leaders = Vec::with_capacity(leader_rows.len());
    for (id, label, enabled, archived) in leader_rows {
        let aliases: Vec<(String, bool)> = sqlx::query_as(
            "SELECT address, enabled FROM leader_wallet_aliases WHERE leader_id = ? ORDER BY id",
        )
        .bind(id)
        .fetch_all(pool)
        .await?;
        let addresses = aliases
            .iter()
            .filter(|(_, enabled)| *enabled)
            .map(|(address, _)| address.clone())
            .collect();
        let disabled_address_count = aliases.iter().filter(|(_, enabled)| !enabled).count();
        let policy: Option<LivePolicy> = sqlx::query_as(
            "SELECT max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
             tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, \
             rolling_budget_usdc, budget_window_seconds, max_order_shares, balance_within_market, \
             price_tolerance_abs, size_ratio, allow_repeated_market_direction, maker_only, maker_floor_below_leader, maker_floor_mode, buy_notional_tiers_json, gtd_expiry_mode, gtd_duration_seconds, execution_strategy, min_first_buy_notional_usdc \
             FROM leader_policy WHERE leader_id = ?",
        )
        .bind(id)
        .fetch_optional(pool)
        .await?;
        leaders.push(LiveLeader {
            id,
            label,
            enabled,
            archived,
            addresses,
            disabled_address_count,
            policy,
        });
    }

    let runtime: Option<LiveRuntime> = sqlx::query_as(
        "SELECT account_id, enabled, allowed_leader_ids, max_order_notional_usdc, \
         rolling_budget_usdc, budget_window_seconds, tick_seconds, backfill_every_seconds \
         FROM persistent_execution_config WHERE id = 1",
    )
    .fetch_optional(pool)
    .await?;

    Ok(LiveConfig {
        accounts,
        leaders,
        runtime,
    })
}

#[derive(Debug, Serialize)]
struct UnifiedConfig<'a> {
    account: AccountOut<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runtime: Option<RuntimeOut<'a>>,
    leaders: Vec<LeaderOut<'a>>,
}

#[derive(Debug, Serialize)]
struct AccountOut<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_strategy: Option<&'a str>,
    /// Written only when the operator set it, so a config file that never
    /// mentions the capacity keeps the legacy behaviour on the round trip.
    #[serde(skip_serializing_if = "Option::is_none")]
    max_inflight_orders: Option<u32>,
    /// Written only when the operator named the venue cash cache at all, so
    /// a file that never mentions it keeps the previous behaviour.
    #[serde(skip_serializing_if = "Option::is_none")]
    venue_cash_cache: Option<VenueCashCacheOut>,
    label: &'a str,
    signature_type: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    funder_address: Option<&'a str>,
}

/// The venue cash cache block of the unified config.
#[derive(Debug, Serialize)]
struct VenueCashCacheOut {
    enabled: bool,
    refresh_interval_seconds: i64,
    max_snapshot_age_seconds: i64,
}

#[derive(Debug, Serialize)]
struct RuntimeOut<'a> {
    max_order_notional_usdc: &'a str,
    rolling_budget_usdc: &'a str,
    budget_window_seconds: i64,
    tick_seconds: i64,
    backfill_every_seconds: i64,
}

#[derive(Debug, Serialize)]
struct LeaderOut<'a> {
    label: &'a str,
    display_name: &'a str,
    enabled: bool,
    /// Written only when true, so exports of an unarchived roster are
    /// unchanged by CONFIG-02.
    #[serde(skip_serializing_if = "is_false")]
    archived: bool,
    addresses: &'a [String],
    policy: PolicyOut<'a>,
}

#[derive(Debug, Serialize)]
struct PolicyOut<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_strategy: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    min_first_buy_notional_usdc: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gtd_expiry_mode: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gtd_duration_seconds: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    buy_notional_tiers: Option<Vec<crate::copytrading::notional_tiers::BuyNotionalTier>>,
    size_ratio: Option<&'a str>,
    maker_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    maker_floor_below_leader: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    maker_floor_mode: Option<&'a str>,
    allow_repeated_market_direction: bool,
    max_order_notional: &'a str,
    max_order_shares: Option<&'a str>,
    min_leader_trade_size: &'a str,
    price_tolerance_abs: &'a str,
    price_tolerance_bps: i64,
    min_price: &'a str,
    max_price: &'a str,
    tick_size: &'a str,
    max_signal_age_seconds: i64,
    decision_window_seconds: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    rolling_budget_usdc: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    budget_window_seconds: Option<i64>,
    balance_within_market: bool,
}

/// Renders the live configuration as the unified trading-config JSON.
/// `display_names` maps leader label to the owner's display name (kept only
/// in this file, never in the database); a leader without one shows its
/// label. Fails rather than emitting a file that could not round-trip.
fn is_false(value: &bool) -> bool {
    !*value
}

pub fn export_unified_json(
    live: &LiveConfig,
    display_names: &BTreeMap<String, String>,
) -> Result<String, String> {
    let account = live.account().ok_or_else(|| {
        "无法确定要导出的账户(数据库里没有账户,或有多个账户且缺少运行参数)".to_owned()
    })?;
    let mut leaders = Vec::with_capacity(live.leaders.len());
    for leader in &live.leaders {
        let policy = leader
            .policy
            .as_ref()
            .ok_or_else(|| format!("leader {} 没有交易参数(leader_policy 缺行)", leader.label))?;
        if leader.addresses.is_empty() {
            return Err(format!(
                "leader {} 没有启用中的钱包地址,导出后无法原样应用",
                leader.label
            ));
        }
        leaders.push(LeaderOut {
            label: &leader.label,
            display_name: display_names
                .get(&leader.label)
                .map(String::as_str)
                .unwrap_or(&leader.label),
            enabled: leader.enabled,
            archived: leader.archived,
            addresses: &leader.addresses,
            policy: PolicyOut {
                execution_strategy: policy.execution_strategy.as_deref(),
                min_first_buy_notional_usdc: policy.min_first_buy_notional_usdc.as_deref(),
                gtd_expiry_mode: policy.gtd_expiry_mode.as_deref(),
                gtd_duration_seconds: policy.gtd_duration_seconds,
                buy_notional_tiers: policy
                    .buy_notional_tiers_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .map_err(|e| format!("invalid buy_notional_tiers: {e}"))?,
                size_ratio: policy.size_ratio.as_deref(),
                maker_only: policy.maker_only,
                maker_floor_below_leader: policy.maker_floor_below_leader.as_deref(),
                maker_floor_mode: policy.maker_floor_mode.as_deref(),
                allow_repeated_market_direction: policy.allow_repeated_market_direction,
                max_order_notional: &policy.max_order_notional,
                max_order_shares: policy.max_order_shares.as_deref(),
                min_leader_trade_size: &policy.min_leader_trade_size,
                price_tolerance_abs: &policy.price_tolerance_abs,
                price_tolerance_bps: policy.price_tolerance_bps,
                min_price: &policy.min_price,
                max_price: &policy.max_price,
                tick_size: &policy.tick_size,
                max_signal_age_seconds: policy.max_signal_age_seconds,
                decision_window_seconds: policy.decision_window_seconds,
                rolling_budget_usdc: policy.rolling_budget_usdc.as_deref(),
                budget_window_seconds: policy.budget_window_seconds,
                balance_within_market: policy.balance_within_market,
            },
        });
    }
    let unified = UnifiedConfig {
        account: AccountOut {
            execution_strategy: account.execution_strategy.as_deref(),
            max_inflight_orders: account.max_inflight_orders,
            venue_cash_cache: account.venue_cash_cache.as_ref().map(|cache| {
                let (refresh_interval_seconds, max_snapshot_age_seconds) =
                    crate::copytrading::venue_cash_cache::resolve_settings(
                        cache
                            .refresh_interval_seconds
                            .map(|value| value.saturating_mul(1000)),
                        cache
                            .max_snapshot_age_seconds
                            .map(|value| value.saturating_mul(1000)),
                    )
                    .map(|settings| {
                        (
                            settings.refresh_interval_ms / 1000,
                            settings.max_age_ms / 1000,
                        )
                    })
                    .unwrap_or((
                        crate::copytrading::venue_cash_cache::DEFAULT_REFRESH_INTERVAL_MS / 1000,
                        crate::copytrading::venue_cash_cache::DEFAULT_MAX_AGE_MS / 1000,
                    ));
                VenueCashCacheOut {
                    enabled: cache.enabled,
                    refresh_interval_seconds,
                    max_snapshot_age_seconds,
                }
            }),
            label: &account.label,
            signature_type: &account.signature_type,
            funder_address: account.funder_address.as_deref(),
        },
        runtime: live.runtime.as_ref().map(|r| RuntimeOut {
            max_order_notional_usdc: &r.max_order_notional_usdc,
            rolling_budget_usdc: &r.rolling_budget_usdc,
            budget_window_seconds: r.budget_window_seconds,
            tick_seconds: r.tick_seconds,
            backfill_every_seconds: r.backfill_every_seconds,
        }),
        leaders,
    };
    serde_json::to_string_pretty(&unified)
        .map(|mut text| {
            text.push('\n');
            text
        })
        .map_err(|error| format!("配置序列化失败: {error}"))
}

/// Reads `display_name` per leader label from an existing unified JSON, so a
/// regeneration keeps the owner's names. Anything unparsable yields no names
/// rather than an error: display names are cosmetic.
pub fn display_names_from_json(text: &str) -> BTreeMap<String, String> {
    let mut names = BTreeMap::new();
    let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
        return names;
    };
    let Some(leaders) = value.get("leaders").and_then(|l| l.as_array()) else {
        return names;
    };
    for leader in leaders {
        if let (Some(label), Some(name)) = (
            leader.get("label").and_then(|v| v.as_str()),
            leader.get("display_name").and_then(|v| v.as_str()),
        ) {
            if !name.trim().is_empty() {
                names.insert(label.to_owned(), name.trim().to_owned());
            }
        }
    }
    names
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;

    use super::*;
    use crate::copytrading::{
        apply_trading_config, ops::test_db::TestDb, AccountConfigInput, ChangeKind,
        ConfigApplyOptions, LeaderConfigInput, LeaderPolicyInput, TradingConfig,
    };

    const SIGNER: &str = "0x00000000000000000000000000000000000000aa";

    fn base_policy() -> LeaderPolicyInput {
        LeaderPolicyInput {
            execution_strategy: None,
            min_first_buy_notional_usdc: None,
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers: None,
            max_signal_age_seconds: 30,
            decision_window_seconds: 20,
            price_tolerance_bps: 0,
            price_tolerance_abs: Some("0.02".to_owned()),
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            max_order_notional: "10".to_owned(),
            min_leader_trade_size: "0".to_owned(),
            rolling_budget_usdc: Some("30".to_owned()),
            budget_window_seconds: Some(600),
            max_order_shares: Some("10".to_owned()),
            balance_within_market: false,
            size_ratio: Some("0.2".to_owned()),
            allow_repeated_market_direction: true,
            maker_only: true,
            maker_floor_below_leader: None,
            maker_floor_mode: None,
        }
    }

    fn config() -> TradingConfig {
        let mut plain = base_policy();
        plain.price_tolerance_abs = None;
        plain.rolling_budget_usdc = None;
        plain.budget_window_seconds = None;
        plain.max_order_shares = None;
        plain.size_ratio = None;
        plain.allow_repeated_market_direction = false;
        plain.maker_only = false;
        plain.price_tolerance_bps = 300;
        TradingConfig {
            account: AccountConfigInput {
                venue_cash_cache: None,
                execution_strategy: None,
                max_inflight_orders: None,
                label: "test-account".to_owned(),
                signature_type: "proxy".to_owned(),
                funder_address: Some("0x00000000000000000000000000000000000000bb".to_owned()),
            },
            leaders: vec![
                LeaderConfigInput {
                    label: "leader-plain".to_owned(),
                    enabled: false,
                    archived: false,
                    addresses: vec!["0x00000000000000000000000000000000000000c1".to_owned()],
                    policy: plain,
                },
                LeaderConfigInput {
                    label: "leader-ratio".to_owned(),
                    enabled: true,
                    archived: false,
                    addresses: vec![
                        "0x00000000000000000000000000000000000000d1".to_owned(),
                        "0x00000000000000000000000000000000000000d2".to_owned(),
                    ],
                    policy: base_policy(),
                },
            ],
        }
    }

    fn options() -> ConfigApplyOptions {
        ConfigApplyOptions {
            max_notional_ceiling: Decimal::new(10, 0),
        }
    }

    #[tokio::test]
    async fn exported_json_applies_back_as_unchanged() {
        let db = TestDb::new().await;
        apply_trading_config(&db.pool, &config(), SIGNER, &options())
            .await
            .unwrap();

        let live = load_live_config(&db.pool).await.unwrap();
        let names = BTreeMap::from([("leader-ratio".to_owned(), "leader2-ratio-maker".to_owned())]);
        let text = export_unified_json(&live, &names).unwrap();

        let reparsed: TradingConfig = serde_json::from_str(&text).unwrap();
        let summary = apply_trading_config(&db.pool, &reparsed, SIGNER, &options())
            .await
            .unwrap();
        assert_eq!(summary.account_change, ChangeKind::Unchanged);
        for leader in &summary.leaders {
            assert_eq!(
                leader.change,
                ChangeKind::Unchanged,
                "{} changed: {text}",
                leader.label
            );
        }
        assert_eq!(load_live_config(&db.pool).await.unwrap(), live);
        // A leader without a chosen name is written out under its label, so
        // the owner sees (and can edit) a display_name for every leader.
        assert_eq!(
            display_names_from_json(&text),
            BTreeMap::from([
                ("leader-plain".to_owned(), "leader-plain".to_owned()),
                ("leader-ratio".to_owned(), "leader2-ratio-maker".to_owned()),
            ])
        );
    }

    #[tokio::test]
    async fn loads_policy_aliases_and_derived_views() {
        let db = TestDb::new().await;
        apply_trading_config(&db.pool, &config(), SIGNER, &options())
            .await
            .unwrap();
        let live = load_live_config(&db.pool).await.unwrap();

        assert_eq!(live.account().unwrap().label, "test-account");
        assert_eq!(live.leaders.len(), 2);
        let ratio = &live.leaders[1];
        assert_eq!(ratio.addresses.len(), 2);
        let policy = ratio.policy.as_ref().unwrap();
        assert_eq!(policy.size_ratio.as_deref(), Some("0.2"));
        assert!(policy.maker_only);
        assert_eq!(policy.price_tolerance_abs, "0.02");
        assert_eq!(live.enabled_leader_ids(), vec![ratio.id]);
        assert_eq!(live.leader_label(ratio.id), Some("leader-ratio"));
        assert!(live.runtime.is_none());
    }

    #[test]
    fn display_names_ignore_garbage_and_blank_names() {
        assert!(display_names_from_json("not json").is_empty());
        let names = display_names_from_json(
            r#"{"leaders":[{"label":"a","display_name":"  "},{"label":"b","display_name":"B"},{"label":"c"}]}"#,
        );
        assert_eq!(names, BTreeMap::from([("b".to_owned(), "B".to_owned())]));
    }
    #[tokio::test]
    async fn notional_tiers_survive_panel_export_and_reapply() {
        let db = TestDb::new().await;
        let mut input = config();
        input.leaders[0].policy.gtd_expiry_mode = Some("market_close".into());
        input.leaders[0].policy.buy_notional_tiers=Some(serde_json::from_str(r#"[{"min_leader_notional_usdc":"10","sizing":{"mode":"fixed_usdc","amount_usdc":"3"}},{"min_leader_notional_usdc":"100","sizing":{"mode":"ratio","ratio":"0.1"}}]"#).unwrap());
        apply_trading_config(&db.pool, &input, SIGNER, &options())
            .await
            .unwrap();
        let live = load_live_config(&db.pool).await.unwrap();
        let exported = export_unified_json(&live, &BTreeMap::new()).unwrap();
        let parsed: TradingConfig = serde_json::from_str(&exported).unwrap();
        assert!(parsed.leaders[0].policy.buy_notional_tiers.is_some());
        assert_eq!(
            parsed.leaders[0].policy.gtd_expiry_mode.as_deref(),
            Some("market_close")
        );
        let applied = apply_trading_config(&db.pool, &parsed, SIGNER, &options())
            .await
            .unwrap();
        assert!(applied
            .leaders
            .iter()
            .all(|l| l.change == ChangeKind::Unchanged));
    }

    #[tokio::test]
    async fn duration_survives_panel_export_and_reapply() {
        let db = TestDb::new().await;
        let mut input = config();
        input.leaders[0].policy.gtd_duration_seconds = Some(3600);
        apply_trading_config(&db.pool, &input, SIGNER, &options())
            .await
            .unwrap();
        let live = load_live_config(&db.pool).await.unwrap();
        let exported = export_unified_json(&live, &BTreeMap::new()).unwrap();
        let parsed: TradingConfig = serde_json::from_str(&exported).unwrap();
        assert_eq!(parsed.leaders[0].policy.gtd_duration_seconds, Some(3600));
        let applied = apply_trading_config(&db.pool, &parsed, SIGNER, &options())
            .await
            .unwrap();
        assert_eq!(applied.leaders[0].change, ChangeKind::Unchanged);
        assert!(crate::copytrading::ops::edit::parse_unified(&exported).is_ok());
    }

    #[tokio::test]
    async fn fak_only_is_a_leader_strategy_and_refused_on_the_account() {
        let db = TestDb::new().await;
        apply_trading_config(&db.pool, &config(), SIGNER, &options())
            .await
            .unwrap();
        let exported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        let mut json: serde_json::Value = serde_json::from_str(&exported).unwrap();
        json["leaders"][1]["policy"]["execution_strategy"] = serde_json::json!("fak_only_v1");
        let input: TradingConfig = serde_json::from_value(json.clone()).unwrap();
        apply_trading_config(&db.pool, &input, SIGNER, &options())
            .await
            .unwrap();
        let stored: String = sqlx::query_scalar(
            "SELECT execution_strategy FROM leader_policy WHERE execution_strategy IS NOT NULL",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(stored, "fak_only_v1");
        let reexported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        assert!(crate::copytrading::ops::edit::parse_unified(&reexported).is_ok());

        json["account"]["execution_strategy"] = serde_json::json!("fak_only_v1");
        let input: TradingConfig = serde_json::from_value(json).unwrap();
        assert!(matches!(
            apply_trading_config(&db.pool, &input, SIGNER, &options()).await,
            Err(crate::copytrading::setup::ConfigError::InvalidPolicyField(
                _
            ))
        ));
        let account: Option<String> = sqlx::query_scalar("SELECT execution_strategy FROM accounts")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(account, None, "a refused config writes nothing");
    }

    #[tokio::test]
    async fn leader_execution_strategy_survives_export_and_clear() {
        let db = TestDb::new().await;
        apply_trading_config(&db.pool, &config(), SIGNER, &options())
            .await
            .unwrap();
        let exported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        let mut json: serde_json::Value = serde_json::from_str(&exported).unwrap();
        json["account"]["execution_strategy"] = serde_json::json!("fak_first_v1");
        json["leaders"][1]["policy"]["execution_strategy"] = serde_json::json!("fak_first_v1");
        let input: TradingConfig = serde_json::from_value(json).unwrap();
        apply_trading_config(&db.pool, &input, SIGNER, &options())
            .await
            .unwrap();
        let exported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        let mut json: serde_json::Value = serde_json::from_str(&exported).unwrap();
        assert_eq!(
            json["leaders"][1]["policy"]["execution_strategy"],
            "fak_first_v1"
        );
        assert_eq!(json["account"]["execution_strategy"], "fak_first_v1");
        assert!(crate::copytrading::ops::edit::parse_unified(&exported).is_ok());
        let reapplied: TradingConfig = serde_json::from_str(&exported).unwrap();
        let applied = apply_trading_config(&db.pool, &reapplied, SIGNER, &options())
            .await
            .unwrap();
        assert!(applied
            .leaders
            .iter()
            .all(|l| l.change == ChangeKind::Unchanged));
        json["leaders"][1]["policy"]["execution_strategy"] = serde_json::Value::Null;
        let cleared: TradingConfig = serde_json::from_value(json).unwrap();
        apply_trading_config(&db.pool, &cleared, SIGNER, &options())
            .await
            .unwrap();
        let exported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        let json: serde_json::Value = serde_json::from_str(&exported).unwrap();
        assert!(json["leaders"][1]["policy"]["execution_strategy"].is_null());
    }

    #[tokio::test]
    async fn first_buy_notional_filter_round_trips_normalizes_and_rejects_bad_values() {
        let db = TestDb::new().await;
        apply_trading_config(&db.pool, &config(), SIGNER, &options())
            .await
            .unwrap();
        let exported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        let mut json: serde_json::Value = serde_json::from_str(&exported).unwrap();
        assert!(json["leaders"][1]["policy"]
            .get("min_first_buy_notional_usdc")
            .is_none());
        json["leaders"][1]["policy"]["min_first_buy_notional_usdc"] = serde_json::json!("2000.00");
        let input: TradingConfig = serde_json::from_value(json.clone()).unwrap();
        apply_trading_config(&db.pool, &input, SIGNER, &options())
            .await
            .unwrap();
        let exported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        let reexported: serde_json::Value = serde_json::from_str(&exported).unwrap();
        assert_eq!(
            reexported["leaders"][1]["policy"]["min_first_buy_notional_usdc"],
            "2000"
        );
        assert!(reexported["leaders"][0]["policy"]
            .get("min_first_buy_notional_usdc")
            .is_none());
        assert!(crate::copytrading::ops::edit::parse_unified(&exported).is_ok());
        let reapplied: TradingConfig = serde_json::from_str(&exported).unwrap();
        let applied = apply_trading_config(&db.pool, &reapplied, SIGNER, &options())
            .await
            .unwrap();
        assert!(applied
            .leaders
            .iter()
            .all(|l| l.change == ChangeKind::Unchanged));
        for bad in ["0", "-1", "abc"] {
            json["leaders"][1]["policy"]["min_first_buy_notional_usdc"] = serde_json::json!(bad);
            let input: TradingConfig = serde_json::from_value(json.clone()).unwrap();
            assert!(
                apply_trading_config(&db.pool, &input, SIGNER, &options())
                    .await
                    .is_err(),
                "{bad}"
            );
        }
        json["leaders"][1]["policy"]["min_first_buy_notional_usdc"] = serde_json::Value::Null;
        let cleared: TradingConfig = serde_json::from_value(json).unwrap();
        apply_trading_config(&db.pool, &cleared, SIGNER, &options())
            .await
            .unwrap();
        let exported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        let json: serde_json::Value = serde_json::from_str(&exported).unwrap();
        assert!(json["leaders"][1]["policy"]
            .get("min_first_buy_notional_usdc")
            .is_none());
    }

    #[tokio::test]
    async fn unsupported_leader_execution_strategy_is_rejected_by_config_parser() {
        let db = TestDb::new().await;
        apply_trading_config(&db.pool, &config(), SIGNER, &options())
            .await
            .unwrap();
        let exported =
            export_unified_json(&load_live_config(&db.pool).await.unwrap(), &BTreeMap::new())
                .unwrap();
        let mut json: serde_json::Value = serde_json::from_str(&exported).unwrap();
        json["leaders"][1]["policy"]["execution_strategy"] = serde_json::json!("unknown_strategy");
        assert!(serde_json::from_value::<TradingConfig>(json.clone()).is_err());
        assert!(crate::copytrading::ops::edit::parse_unified(&json.to_string()).is_err());
        for place in ["account", "leader"] {
            let mut retired = serde_json::from_str::<serde_json::Value>(&exported).unwrap();
            if place == "account" {
                retired["account"]["execution_strategy"] = serde_json::json!("post_only_gtd_v1");
            } else {
                retired["leaders"][1]["policy"]["execution_strategy"] =
                    serde_json::json!("post_only_gtd_v1");
            }
            assert!(serde_json::from_value::<TradingConfig>(retired.clone()).is_err());
            let error =
                crate::copytrading::ops::edit::parse_unified(&retired.to_string()).unwrap_err();
            assert!(error.contains("retired"), "{error}");
        }
    }
}
