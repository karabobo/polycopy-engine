//! FUND-10 configuration acceptance regressions
//! (`tests/venue_cash_cache_config.rs`).
//!
//! The venue cash cache is an ordinary entry of the single owner-edited
//! unified trading-config JSON: it is parsed by the panel, applied to the
//! database by `apply_trading_config`, exported again by the panel's
//! exporter and read back at engine startup. It is not a secret environment
//! switch, and its two cadences are freshness settings rather than financial
//! limits.
//!
//! The regression is written against the *public* surface -- the JSON text
//! the owner edits, the apply function, the exporter -- so it fails on
//! behaviour, not on a compiler error, while the field does not exist yet.

#![cfg(all(feature = "execute", feature = "ops_panel"))]

use std::collections::BTreeMap;

use polycopy_engine::copytrading::ops::{
    edit::parse_unified,
    live_config::{export_unified_json, load_live_config},
};
use polycopy_engine::copytrading::{
    apply_trading_config, open_and_migrate, ConfigApplyOptions, TradingConfig,
};

const SIGNING_ADDRESS: &str = "0x1111111111111111111111111111111111111111";

/// The unified JSON an owner would edit, with the venue cash cache block
/// left to the caller's raw JSON fragment.
fn unified_json(account_extra: &str) -> String {
    format!(
        r#"{{
  "account": {{
    "label": "primary",
    "signature_type": "gnosis_safe",
    "funder_address": "0x2222222222222222222222222222222222222222"
    {account_extra}
  }},
  "runtime": {{
    "max_order_notional_usdc": "10",
    "rolling_budget_usdc": "100",
    "budget_window_seconds": 3600,
    "tick_seconds": 5,
    "backfill_every_seconds": 30
  }},
  "leaders": [
    {{
      "label": "leader-a",
      "display_name": "leader-a",
      "enabled": true,
      "addresses": ["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],
      "policy": {{
        "max_signal_age_seconds": 300,
        "decision_window_seconds": 300,
        "price_tolerance_bps": 100,
        "tick_size": "0.01",
        "min_price": "0.01",
        "max_price": "0.99",
        "max_order_notional": "1",
        "min_leader_trade_size": "1"
      }}
    }}
  ]
}}"#
    )
}

/// The same configuration the owner would write, built straight from JSON so
/// the test does not depend on the panel's own key check.
fn trading_config_with_cache(
    refresh_interval_seconds: i64,
    max_snapshot_age_seconds: i64,
) -> TradingConfig {
    let value = serde_json::json!({
        "account": {
            "label": "primary",
            "signature_type": "gnosis_safe",
            "funder_address": "0x2222222222222222222222222222222222222222",
            "venue_cash_cache": {
                "enabled": true,
                "refresh_interval_seconds": refresh_interval_seconds,
                "max_snapshot_age_seconds": max_snapshot_age_seconds
            }
        },
        "leaders": [
            {
                "label": "leader-a",
                "enabled": true,
                "addresses": ["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],
                "policy": {
                    "max_signal_age_seconds": 300,
                    "decision_window_seconds": 300,
                    "price_tolerance_bps": 100,
                    "tick_size": "0.01",
                    "min_price": "0.01",
                    "max_price": "0.99",
                    "max_order_notional": "1",
                    "min_leader_trade_size": "1"
                }
            }
        ]
    });
    serde_json::from_value(value).expect("the configuration must deserialize")
}

async fn temp_pool(tag: &str) -> sqlx::SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "polycopy-venue-cash-config-{tag}-{}-{}.sqlite",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    open_and_migrate(path).await.expect("migrations must apply")
}

/// The stored opt-in and its two cadences, read straight from the account
/// row.
async fn stored_cache(pool: &sqlx::SqlitePool) -> (Option<i64>, Option<i64>, Option<i64>) {
    sqlx::query_as::<_, (Option<i64>, Option<i64>, Option<i64>)>(
        "SELECT venue_cash_cache_enabled, venue_cash_cache_refresh_interval_ms, \
         venue_cash_cache_max_age_ms FROM accounts WHERE id = 1",
    )
    .fetch_one(pool)
    .await
    .expect("account row")
}

/// A12: a valid block is accepted, applied, exported again and survives the
/// round trip.
#[tokio::test]
async fn a12_a_valid_block_is_parsed_applied_and_exported_again() {
    let pool = temp_pool("valid").await;
    let unified = parse_unified(&unified_json(
        r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 2, "max_snapshot_age_seconds": 10}"#,
    ))
    .expect("a valid venue cash cache block must be accepted");
    let summary = apply_trading_config(
        &pool,
        &unified.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .expect("apply");
    assert_eq!(summary.account_id, 1);

    assert_eq!(
        stored_cache(&pool).await,
        (Some(1), Some(2000), Some(10000)),
        "the applied opt-in and its cadences must be persisted on the account row"
    );

    let live = load_live_config(&pool).await.expect("live config");
    let exported = export_unified_json(&live, &BTreeMap::new()).expect("export");
    let value: serde_json::Value = serde_json::from_str(&exported).expect("exported json");
    assert_eq!(
        value["account"]["venue_cash_cache"]["enabled"], true,
        "exported config: {exported}"
    );
    assert_eq!(value["account"]["venue_cash_cache"]["refresh_interval_seconds"], 2);
    assert_eq!(value["account"]["venue_cash_cache"]["max_snapshot_age_seconds"], 10);

    // The exported file must apply again without changing anything.
    let reparsed = parse_unified(&exported).expect("the exported file must parse again");
    let summary = apply_trading_config(
        &pool,
        &reparsed.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .expect("re-apply");
    assert_eq!(summary.account_change, polycopy_engine::copytrading::ChangeKind::Unchanged);
}

/// A12: an absent block is the legacy behaviour. An old config file without
/// the field must keep working and must not invent an opt-in.
#[tokio::test]
async fn a12_an_absent_block_keeps_the_legacy_behaviour() {
    let pool = temp_pool("absent").await;
    let unified = parse_unified(&unified_json("")).expect("an old config file must still parse");
    apply_trading_config(
        &pool,
        &unified.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .expect("apply");

    assert_eq!(
        stored_cache(&pool).await,
        (None, None, None),
        "an absent block must not be invented"
    );

    let live = load_live_config(&pool).await.expect("live config");
    let exported = export_unified_json(&live, &BTreeMap::new()).expect("export");
    let value: serde_json::Value = serde_json::from_str(&exported).expect("exported json");
    assert!(
        value["account"].get("venue_cash_cache").is_none(),
        "an absent block must not be exported as a value: {exported}"
    );
}

/// A12: an explicit `enabled: false` is a decision, and it is exported again
/// so the round trip keeps it.
#[tokio::test]
async fn a12_an_explicitly_disabled_block_round_trips() {
    let pool = temp_pool("disabled").await;
    let unified = parse_unified(&unified_json(
        r#", "venue_cash_cache": {"enabled": false, "refresh_interval_seconds": 2, "max_snapshot_age_seconds": 10}"#,
    ))
    .expect("an explicit false must be accepted");
    apply_trading_config(
        &pool,
        &unified.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .expect("apply");
    assert_eq!(
        stored_cache(&pool).await,
        (Some(0), Some(2000), Some(10000)),
        "an explicit false must be persisted, not treated as absent"
    );
    let live = load_live_config(&pool).await.expect("live config");
    let exported = export_unified_json(&live, &BTreeMap::new()).expect("export");
    let value: serde_json::Value = serde_json::from_str(&exported).expect("exported json");
    assert_eq!(value["account"]["venue_cash_cache"]["enabled"], false);
}

/// A12: invalid bounds are refused by value, and the refusal names the field.
#[tokio::test]
async fn a12_invalid_bounds_are_refused_by_value() {
    for (label, fragment) in [
        (
            "zero cadence",
            r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 0, "max_snapshot_age_seconds": 10}"#,
        ),
        (
            "negative cadence",
            r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": -2, "max_snapshot_age_seconds": 10}"#,
        ),
        (
            "zero maximum age",
            r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 2, "max_snapshot_age_seconds": 0}"#,
        ),
        (
            "cadence not faster than the maximum age",
            r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 10, "max_snapshot_age_seconds": 10}"#,
        ),
        (
            "cadence slower than the maximum age",
            r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 30, "max_snapshot_age_seconds": 10}"#,
        ),
        (
            "overflowing cadence",
            r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 999999999, "max_snapshot_age_seconds": 10}"#,
        ),
    ] {
        let error = parse_unified(&unified_json(fragment)).expect_err(label);
        assert!(
            error.contains("venue_cash_cache"),
            "{label}: the refusal must name the field: {error}"
        );
    }
}

/// A12: a refused configuration never reaches the database.
#[tokio::test]
async fn a12_a_refused_block_writes_nothing() {
    let pool = temp_pool("refused").await;
    assert!(
        parse_unified(&unified_json(
            r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 30, "max_snapshot_age_seconds": 10}"#
        ))
        .is_err(),
        "an invalid block must be refused before anything is applied"
    );
    let accounts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM accounts")
        .fetch_one(&pool)
        .await
        .expect("accounts");
    assert_eq!(accounts, 0, "a refused configuration must write nothing");
    let leaders: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leader_config")
        .fetch_one(&pool)
        .await
        .expect("leaders");
    assert_eq!(leaders, 0, "a refused configuration must write nothing");
}

/// A12: the apply itself refuses an invalid block, whatever the caller built
/// the configuration from, and the refusal is atomic.
#[tokio::test]
async fn a12_the_apply_refuses_an_invalid_block_atomically() {
    let pool = temp_pool("apply-invalid").await;
    let config = trading_config_with_cache(30, 10);

    let outcome = apply_trading_config(
        &pool,
        &config,
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await;
    assert!(
        outcome.is_err(),
        "an invalid block must be refused by the apply itself: {outcome:?}"
    );
    let accounts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM accounts")
        .fetch_one(&pool)
        .await
        .expect("accounts");
    assert_eq!(accounts, 0, "a refused block must write nothing");
}

/// A12: an account that already holds shared (chain-funded) authority cannot
/// be given the venue cash cache as well, and the refusal mutates nothing.
#[tokio::test]
async fn a12_a_chain_enrolled_account_cannot_gain_the_venue_cash_cache() {
    let pool = temp_pool("conflict").await;
    let unified = parse_unified(&unified_json("")).expect("an old config file must still parse");
    apply_trading_config(
        &pool,
        &unified.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .expect("apply");
    sqlx::query(
        "INSERT INTO shared_funding_accounts (account_id, epoch, gate, reason, binding_json, \
         baseline, health_until_ms, process_session) \
         VALUES (1, 1, 'ready', 'synthetic enrolment', '{}', '100', 0, '')",
    )
    .execute(&pool)
    .await
    .expect("enrolment");

    let config = trading_config_with_cache(2, 10);
    let outcome = apply_trading_config(
        &pool,
        &config,
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await;
    assert!(
        outcome.is_err(),
        "an account with chain funding must not gain a second funding authority: {outcome:?}"
    );
    assert_eq!(
        stored_cache(&pool).await,
        (None, None, None),
        "a refused conflict must not enable the cache"
    );
    let gate: String = sqlx::query_scalar(
        "SELECT gate FROM shared_funding_accounts WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("enrolment");
    assert_eq!(
        gate, "ready",
        "the enrolled account must not be migrated or deregistered"
    );
}

/// A12: the cache is not a schedule change. Applying it must leave the
/// persisted shard schedule exactly as it was.
#[tokio::test]
async fn a12_the_block_does_not_mutate_the_persisted_schedule() {
    let pool = temp_pool("schedule").await;
    sqlx::query(
        "INSERT INTO execution_schedule (id, shard_scheme_version, shard_algorithm, lane_count) \
         VALUES (1, 1, 'hash_mod_lane_count', 3)",
    )
    .execute(&pool)
    .await
    .expect("schedule row");

    let unified = parse_unified(&unified_json(
        r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 2, "max_snapshot_age_seconds": 10}"#,
    ))
    .expect("a valid block must be accepted");
    apply_trading_config(
        &pool,
        &unified.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .expect("apply");

    let (version, algorithm, lanes): (i64, String, i64) = sqlx::query_as(
        "SELECT shard_scheme_version, shard_algorithm, lane_count FROM execution_schedule WHERE id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("schedule row");
    assert_eq!(version, 1);
    assert_eq!(algorithm, "hash_mod_lane_count");
    assert_eq!(lanes, 3, "the venue cash cache must not change the lane schedule");
}

/// A12: the panel preview explains the change, and it explains it as the
/// change it is: where BUY admission money comes from.
#[tokio::test]
async fn a12_the_panel_preview_explains_the_cache_change() {
    use polycopy_engine::copytrading::ops::edit::describe_changes;
    let pool = temp_pool("preview").await;
    let old = parse_unified(&unified_json("")).expect("an old config file must still parse");
    let new = parse_unified(&unified_json(
        r#", "venue_cash_cache": {"enabled": true, "refresh_interval_seconds": 2, "max_snapshot_age_seconds": 10}"#,
    ))
    .expect("a valid block must be accepted");
    apply_trading_config(
        &pool,
        &old.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .expect("apply");
    let before = load_live_config(&pool).await.expect("live config");
    apply_trading_config(
        &pool,
        &new.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .expect("apply");
    let after = load_live_config(&pool).await.expect("live config");
    let changes = describe_changes(&before, &after, &BTreeMap::new(), &BTreeMap::new(), &BTreeMap::new());
    assert!(
        changes
            .iter()
            .any(|change| change.text.contains("场地现金缓存") && change.text.contains("启用")),
        "the preview must explain the opt-in: {changes:?}"
    );
    assert!(
        !changes.iter().any(|change| change.text.contains("没有任何改动")),
        "the preview must not claim that nothing changed"
    );
}
