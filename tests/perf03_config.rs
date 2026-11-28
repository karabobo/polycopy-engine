//! PERF-03 runtime configuration acceptance regression
//! (`tests/perf03_config.rs`).
//!
//! The opt-in hot-operation capacity (`max_inflight_orders`) is an ordinary
//! entry of the single owner-edited unified trading-config JSON: it is parsed
//! by the panel, applied to the database by `apply_trading_config`, exported
//! again by the panel's exporter and read back at engine startup. It is not a
//! secret environment switch and it is not a financial limit.
//!
//! The regression is written against the *public* surface -- the JSON text
//! the owner edits, the apply function, the exporter -- so it fails on
//! behaviour, not on a compiler error, while the field does not exist yet.

#![cfg(feature = "ops_panel")]

use std::collections::BTreeMap;

use polycopy_engine::copytrading::ops::{
    edit::parse_unified,
    live_config::{export_unified_json, load_live_config},
};
use polycopy_engine::copytrading::{
    apply_trading_config, open_and_migrate, ConfigApplyOptions, ConfigError,
};

const SIGNING_ADDRESS: &str = "0x1111111111111111111111111111111111111111";

/// The unified JSON an owner would edit, with the capacity field left to the
/// caller's raw JSON fragment.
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

async fn temp_pool(tag: &str) -> sqlx::SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "polycopy-perf03-config-{tag}-{}-{}.sqlite",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    open_and_migrate(path).await.expect("migrations must apply")
}

/// The stored capacity, read straight from the account row.
///
/// Read as a nullable integer on purpose: this driver decodes a NULL column
/// into a plain `i64` as 0, which would hide "never set" behind "zero".
async fn stored_capacity(pool: &sqlx::SqlitePool) -> Option<i64> {
    sqlx::query_scalar::<_, Option<i64>>("SELECT max_inflight_orders FROM accounts WHERE id = 1")
        .fetch_one(pool)
        .await
        .expect("account row")
}

/// A12: a valid capacity is accepted, applied, exported again and survives the
/// round trip. An absent capacity keeps the legacy behaviour and leaves the
/// account row without a capacity.
#[tokio::test]
async fn a12_a_valid_capacity_is_parsed_applied_and_exported_again() {
    let pool = temp_pool("valid").await;

    let unified = parse_unified(&unified_json(r#", "max_inflight_orders": 3"#))
        .expect("a positive integer capacity must be accepted");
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
        stored_capacity(&pool).await,
        Some(3),
        "the applied capacity must be persisted on the account row"
    );

    // The exporter must round-trip the value, or a regenerated config file
    // would silently drop the operator's choice.
    let live = load_live_config(&pool).await.expect("live config");
    let exported = export_unified_json(&live, &BTreeMap::new()).expect("export");
    let value: serde_json::Value = serde_json::from_str(&exported).expect("exported json");
    assert_eq!(
        value["account"]["max_inflight_orders"], 3,
        "exported config: {exported}"
    );
}

/// A12: the absent case is the legacy behaviour. An old config file without
/// the field must keep working and must not invent a capacity.
#[tokio::test]
async fn a12_an_absent_capacity_keeps_the_legacy_behaviour() {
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
        stored_capacity(&pool).await,
        None,
        "an absent capacity must not be invented"
    );

    let live = load_live_config(&pool).await.expect("live config");
    let exported = export_unified_json(&live, &BTreeMap::new()).expect("export");
    let value: serde_json::Value = serde_json::from_str(&exported).expect("exported json");
    assert!(
        value["account"].get("max_inflight_orders").is_none(),
        "an absent capacity must not be exported as a value: {exported}"
    );
}

/// A12: zero, negative, fractional and overflowing values are refused, and the
/// refusal is about the *value*, not about a field name the engine has never
/// heard of.
#[tokio::test]
async fn a12_an_invalid_capacity_is_refused_by_value() {
    for (label, fragment) in [
        ("zero", r#", "max_inflight_orders": 0"#),
        ("negative", r#", "max_inflight_orders": -1"#),
        ("fractional", r#", "max_inflight_orders": 1.5"#),
        ("overflowing", r#", "max_inflight_orders": 4294967296"#),
    ] {
        let error = parse_unified(&unified_json(fragment)).expect_err(label);
        assert!(
            !error.contains("不认识的字段"),
            "{label}: the capacity must be a known field, not an unknown one: {error}"
        );
    }
    // Zero is the one value the JSON parser accepts, so the engine has to
    // refuse it itself -- and say which field and which rule.
    let error = parse_unified(&unified_json(r#", "max_inflight_orders": 0"#)).expect_err("zero");
    assert!(
        error.contains("max_inflight_orders"),
        "the refusal must name the field: {error}"
    );
}

/// A12: a refused configuration never reaches the database. The panel parses
/// first, so an invalid capacity means nothing is applied at all.
#[tokio::test]
async fn a12_a_refused_capacity_writes_nothing() {
    let pool = temp_pool("refused").await;
    assert!(
        parse_unified(&unified_json(r#", "max_inflight_orders": 0"#)).is_err(),
        "an invalid capacity must be refused before anything is applied"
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

/// A12: the apply itself refuses a zero capacity, whatever the caller built
/// the configuration from, and the refusal is atomic.
#[tokio::test]
async fn a12_the_apply_refuses_a_zero_capacity_atomically() {
    let pool = temp_pool("apply-zero").await;
    let unified = parse_unified(&unified_json("")).expect("an old config file must still parse");
    let mut config = unified.trading_config();
    config.account.max_inflight_orders = Some(0);

    let outcome = apply_trading_config(
        &pool,
        &config,
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await;
    assert!(
        matches!(outcome, Err(ConfigError::InvalidMaxInflightOrders(0))),
        "unexpected outcome: {outcome:?}"
    );
    let accounts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM accounts")
        .fetch_one(&pool)
        .await
        .expect("accounts");
    assert_eq!(accounts, 0, "a refused capacity must write nothing");
    let leaders: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leader_config")
        .fetch_one(&pool)
        .await
        .expect("leaders");
    assert_eq!(leaders, 0, "a refused capacity must write nothing");
}

/// A12: the capacity is not a schedule change. Applying it must leave the
/// persisted shard schedule exactly as it was.
#[tokio::test]
async fn a12_the_capacity_does_not_mutate_the_persisted_schedule() {
    let pool = temp_pool("schedule").await;
    sqlx::query(
        "INSERT INTO execution_schedule (id, shard_scheme_version, shard_algorithm, lane_count) \
         VALUES (1, 1, 'hash_mod_lane_count', 3)",
    )
    .execute(&pool)
    .await
    .expect("schedule row");

    let unified = parse_unified(&unified_json(r#", "max_inflight_orders": 2"#))
        .expect("a positive integer capacity must be accepted");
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
    assert_eq!(lanes, 3, "the capacity must not change the lane schedule");
}

#[tokio::test]
async fn stored_capacity_overflow_is_rejected_by_panel() {
    let pool = temp_pool("stored-overflow").await;
    let cfg = parse_unified(&unified_json("")).unwrap();
    apply_trading_config(
        &pool,
        &cfg.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .unwrap();
    sqlx::query("PRAGMA ignore_check_constraints = ON")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE accounts SET max_inflight_orders=4294967296")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        load_live_config(&pool).await.is_err(),
        "malformed stored capacity must never truncate into exported zero"
    );
}

#[tokio::test]
async fn capacity_preview_and_declarative_clear_are_visible() {
    use polycopy_engine::copytrading::ops::edit::describe_changes;
    let pool = temp_pool("capacity-preview").await;
    let old = parse_unified(&unified_json("")).unwrap();
    let new = parse_unified(&unified_json(r#", "max_inflight_orders": 3"#)).unwrap();
    apply_trading_config(
        &pool,
        &old.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .unwrap();
    let before = load_live_config(&pool).await.unwrap();
    apply_trading_config(
        &pool,
        &new.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .unwrap();
    let after = load_live_config(&pool).await.unwrap();
    let changes = describe_changes(
        &before,
        &after,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &BTreeMap::new(),
    );
    assert!(
        changes
            .iter()
            .any(|c| c.text.contains("3") && c.text.contains("并发")),
        "capacity-only preview must explain the change: {changes:?}"
    );
    assert!(!changes.iter().any(|c| c.text.contains("没有任何改动")));
    apply_trading_config(
        &pool,
        &old.trading_config(),
        SIGNING_ADDRESS,
        &ConfigApplyOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(stored_capacity(&pool).await, None);
    let cleared = load_live_config(&pool).await.unwrap();
    let changes = describe_changes(
        &after,
        &cleared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &BTreeMap::new(),
    );
    assert!(changes
        .iter()
        .any(|c| c.text.contains("旧车道") && c.text.contains("3")));
}
