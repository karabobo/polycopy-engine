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
    let accepted = PersistentRuntimeConfig::from_values(1, true, "1", "100", "1000", 86_400, 1, 60)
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
    let attempt_id: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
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
    let attempt_id: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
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
        reserve_budget_and_mark_submitting(&db, &config, second_intent, second_attempt, now).await;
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
        reserve_budget_and_mark_submitting(&db, &config, second_intent, second_attempt, now).await;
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
        let (intent, attempt) = seed_attempt_for_leader(&db, 1, key, "4", deadline).await;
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
    let config =
        PersistentRuntimeConfig::from_values(1, true, "1", "5", "8", 60, 1, 60).expect("config");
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
    let (resumed_intent, resumed_attempt) =
        seed_attempt_for_leader(&db, 1, "roll-d", "4", later + chrono::Duration::seconds(60)).await;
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
    assert_eq!(
        PersistentError::MalformedBudgetState.exit_code(),
        EXIT_BUDGET_STATE
    );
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
            reserve_budget_and_mark_submitting(&db, &config, buy_intent, buy_attempt, now).await,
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
        seed_attempt_for_leader(&db, 1, "roll-a", "1", now + chrono::Duration::seconds(60)).await;
    reserve_budget_and_mark_submitting(&db, &config, first_intent, first_attempt, now)
        .await
        .expect("spends the leader budget");

    let later = now + chrono::Duration::seconds(120);
    let (second_intent, second_attempt) =
        seed_attempt_for_leader(&db, 1, "roll-b", "1", later + chrono::Duration::seconds(60)).await;
    reserve_budget_and_mark_submitting(&db, &config, second_intent, second_attempt, later)
        .await
        .expect("the earlier reservation has rolled out of the 60s window");
}

#[tokio::test]
async fn the_budget_window_accepts_a_range_instead_of_one_value() {
    // The single permitted value is what made this control unusable for
    // five-minute markets.
    assert!(PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 60, 1, 60).is_ok());
    assert!(PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 86_400, 1, 60).is_ok());
    assert!(PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 30, 1, 60).is_err());
    assert!(PersistentRuntimeConfig::from_values(1, true, "1", "1", "50", 90_000, 1, 60).is_err());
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
    let mismatched = PersistentRuntimeConfig::from_values(1, true, "1", "1", "4", 86_400, 1, 60)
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
        .expect("a non-empty multi-leader configuration and explicit positive budget are valid");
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
    let updated = PersistentRuntimeConfig::from_values(1, true, "1,2", "1", "50", 86_400, 1, 60)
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

/// Seeds an intent whose whole retry budget was spent on attempts rejected
/// with `failure_detail`, leaving the open `retry budget exhausted` case and a
/// paused fuse exactly as the runtime does.
async fn seed_exhausted_rejections(db: &TestDb, failure_detail: &str) -> i64 {
    seed_base(db).await;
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
            load_or_prepare_attempt(db, intent_id, index + 1, &envelope)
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
            seed_attempt(
                db,
                "fak-exhausted",
                "1",
                now + chrono::Duration::seconds(60),
            )
            .await
        };
        intent_id = Some(current_intent);
        reserve_budget_and_mark_submitting(db, &config, current_intent, attempt_id, now)
            .await
            .expect("reserve");
        sqlx::query(
            "UPDATE order_attempts SET status = 'rejected', failure_detail = ? WHERE id = ?",
        )
        .bind(failure_detail)
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .expect("explicit rejection");
        release_pre_boundary_failure(db, attempt_id, "venue definitively rejected order")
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
    pause_fuse(db, 1, "retry budget exhausted", "test")
        .await
        .expect("pause");
    intent_id
}

#[tokio::test]
async fn exhausted_explicit_fak_no_match_retries_can_be_closed_without_replaying() {
    let db = TestDb::new().await;
    let intent_id =
        seed_exhausted_rejections(&db, "400 no orders found to match with FAK order").await;

    let case_id = resolve_exhausted_fak_no_match(&db, 1, intent_id)
        .await
        .expect("safe terminal resolution");
    let intent: (String, String) =
        sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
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
async fn exhausted_400_signature_rejections_can_be_closed_without_replaying() {
    const SIGNATURE: &str = "Status: error(400 Bad Request) making POST call to /order with \
                             {\"error\":\"invalid POLY_PROXY signature\"}";
    let db = TestDb::new().await;
    let intent_id = seed_exhausted_rejections(&db, SIGNATURE).await;

    // Each resolver accepts only its own rejection evidence.
    assert_eq!(
        resolve_exhausted_fak_no_match(&db, 1, intent_id).await,
        Err(PersistentError::UnresolvedRecovery)
    );
    let case_id = resolve_exhausted_signature_rejection(&db, 1, intent_id)
        .await
        .expect("safe terminal resolution");
    let (status, reason, reserved): (String, String, String) = sqlx::query_as(
        "SELECT status, rejection_reason, reserved_qty FROM copy_intents WHERE id = ?",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("intent");
    assert_eq!(status, "rejected");
    assert!(reason.contains("400 signature"));
    assert_eq!(reserved, "0");
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(case_id)
    .fetch_one(&db.pool)
    .await
    .expect("case");
    assert_eq!(open, 0);
    resume_fuse(&db, 1, "all 400 signature rejections reviewed")
        .await
        .expect("resolution must permit explicit resume");
    // Idempotent refusal once closed.
    assert_eq!(
        resolve_exhausted_signature_rejection(&db, 1, intent_id).await,
        Err(PersistentError::UnresolvedRecovery)
    );
}

#[tokio::test]
async fn exhausted_post_only_crossings_can_be_closed_without_replaying() {
    let db = TestDb::new().await;
    let intent_id =
        seed_exhausted_rejections(&db, "400 invalid post-only order: order crosses book").await;
    assert_eq!(
        resolve_exhausted_signature_rejection(&db, 1, intent_id).await,
        Err(PersistentError::UnresolvedRecovery)
    );
    resolve_exhausted_maker_only_crossing(&db, 1, intent_id)
        .await
        .expect("safe terminal resolution");
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent");
    assert_eq!(status, "rejected");
}

#[tokio::test]
async fn signature_resolver_refuses_non_signature_or_non_400_attempts() {
    let db = TestDb::new().await;
    let fak = seed_exhausted_rejections(&db, "400 no orders found to match with FAK order").await;
    assert_eq!(
        resolve_exhausted_signature_rejection(&db, 1, fak).await,
        Err(PersistentError::UnresolvedRecovery)
    );
    let db = TestDb::new().await;
    let not_400 = seed_exhausted_rejections(
        &db,
        "Status: error(500 Internal Server Error) {\"error\":\"invalid signature\"}",
    )
    .await;
    assert_eq!(
        resolve_exhausted_signature_rejection(&db, 1, not_400).await,
        Err(PersistentError::UnresolvedRecovery)
    );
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
        .execute(&db.pool)
        .await
        .unwrap();
    let now = Utc::now();
    let (intent, attempt) = seed_attempt(
        &db,
        "cash-restart",
        "1",
        now + chrono::Duration::seconds(60),
    )
    .await;
    assert_eq!(
        reserve_budget_and_mark_submitting(&db, &cfg(), intent, attempt, now).await,
        Err(PersistentError::AdmissionClosed)
    );
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=?")
        .bind(attempt)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "prepared");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM persistent_budget_reservations")
        .fetch_one(&db.pool)
        .await
        .unwrap();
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
    let db = TestDb::new().await;
    seed_base(&db).await;
    let now = Utc::now();
    let (intent_id, attempt_id) = seed_attempt(
        &db,
        "chain-rollback",
        "1",
        now + chrono::Duration::minutes(1),
    )
    .await;
    reserve_budget_and_mark_submitting(&db, &cfg(), intent_id, attempt_id, now)
        .await
        .unwrap();
    let submitted: String =
        sqlx::query_scalar("SELECT submission_started_at FROM order_attempts WHERE id=?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let expiry = (now - chrono::Duration::hours(1)).to_rfc3339();
    let hash = format!("0x{}", "a".repeat(64));
    let raw: String = sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE id=?")
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
    envelope.order_type = "GTD".into();
    envelope.post_only = true;
    envelope.expires_at = Some(expiry.clone());
    envelope.expected_taker_order_id = hash.clone();
    sqlx::query(
        "UPDATE order_attempts SET status='uncertain', envelope_json=?,venue_order_id=? WHERE id=?",
    )
    .bind(serde_json::to_string(&envelope).unwrap())
    .bind(&hash)
    .bind(attempt_id)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE copy_intents SET status='needs_reconcile' WHERE id=?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO reconciliation_cases (account_id,token_id,intent_id,order_attempt_id,case_type) \
        VALUES (1,'123456',?,?,'unknown_submission')")
        .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO reconciliation_cases (account_id,token_id,intent_id,order_attempt_id,case_type) \
        VALUES (1,'123456',?,?,'strict_query_failure')")
        .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
    let proof = crate::venue::gtd_chain_evidence::ZeroProof::fixture(
        &hash,
        "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "123456",
    );
    // Simulate the reservation disappearing between read-only evidence and
    // the guarded write. Earlier updates MUST roll back together.
    sqlx::query("DELETE FROM persistent_budget_reservations WHERE order_attempt_id=?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        resolve_chain_proven_gtd_no_fill(&db, 1, attempt_id, &submitted, &expiry, &proof).await,
        Err(PersistentError::UnresolvedRecovery)
    );
    let statuses: (String, String) = sqlx::query_as(
        "SELECT oa.status,ci.status FROM order_attempts oa \
        JOIN copy_intents ci ON ci.id=oa.intent_id WHERE oa.id=?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(statuses, ("uncertain".into(), "needs_reconcile".into()));
    let unresolved:i64=sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE order_attempt_id=? AND resolved_at IS NULL")
        .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(unresolved, 2);

    // Inject a SQLite failure after the attempt, intent and reservation
    // updates, at the case update. The IMMEDIATE transaction must undo all
    // three earlier writes, not merely leave the case open.
    sqlx::query("INSERT INTO persistent_budget_reservations (account_id, leader_id, order_attempt_id, amount_usdc, reserved_at, state) VALUES (1, 1, ?, '1', ?, 'reserved')")
        .bind(attempt_id).bind(&submitted).execute(&db.pool).await.unwrap();
    sqlx::query("CREATE TRIGGER fail_chain_case_update BEFORE UPDATE ON reconciliation_cases BEGIN SELECT RAISE(ABORT, 'injected case failure'); END")
        .execute(&db.pool).await.unwrap();
    assert!(matches!(
        resolve_chain_proven_gtd_no_fill(&db, 1, attempt_id, &submitted, &expiry, &proof).await,
        Err(PersistentError::Database(_))
    ));
    let statuses:(String,String)=sqlx::query_as("SELECT oa.status,ci.status FROM order_attempts oa JOIN copy_intents ci ON ci.id=oa.intent_id WHERE oa.id=?")
        .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(statuses, ("uncertain".into(), "needs_reconcile".into()));
    let reserved: String = sqlx::query_scalar(
        "SELECT state FROM persistent_budget_reservations WHERE order_attempt_id=?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(reserved, "reserved");
    sqlx::query("DROP TRIGGER fail_chain_case_update")
        .execute(&db.pool)
        .await
        .unwrap();
    let case_id = resolve_chain_proven_gtd_no_fill(&db, 1, attempt_id, &submitted, &expiry, &proof)
        .await
        .unwrap();
    let resolved:i64=sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE order_attempt_id=? AND resolved_at IS NOT NULL")
        .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(resolved, 2);
    assert!(case_id > 0);
    let state: String = sqlx::query_scalar(
        "SELECT state FROM persistent_budget_reservations WHERE order_attempt_id=?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(state, "released_operator_no_fill");
    assert_eq!(
        resolve_chain_proven_gtd_no_fill(&db, 1, attempt_id, &submitted, &expiry, &proof).await,
        Err(PersistentError::UnresolvedRecovery)
    );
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
    assert_eq!(
        resume_fuse(&db, 1, "too early").await,
        Err(PersistentError::UnresolvedRecovery)
    );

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
    assert!(linked_resolutions
        .iter()
        .all(|(_, resolution)| resolution.contains("operator confirmed no fill")));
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
    assert_eq!(
        (status.as_str(), open, lot.as_str()),
        ("rejected", 0, "0.004705")
    );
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
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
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
    let resolution: String =
        sqlx::query_scalar("SELECT resolution FROM reconciliation_cases WHERE intent_id = ?")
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
        &db,
        "isolated-fak",
        "2",
        Utc::now() + chrono::Duration::seconds(60),
    )
    .await;
    sqlx::query("UPDATE order_attempts SET status = 'accepted' WHERE id = ?")
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();
    crate::copytrading::reconcile::open_superseded_attempt_case(
        &db,
        intent_id,
        attempt_id,
        ISOLATION_CASE,
        ISOLATION_DETAIL,
    )
    .await
    .unwrap();
    assert_startup_clear(&db, 1)
        .await
        .expect("isolation case alone must not block startup");
    pause_fuse(&db, 1, "test", "test").await.unwrap();
    resume_fuse(&db, 1, "test")
        .await
        .expect("resume ignores the isolation case");

    // Each variant must block again: the exemption is exact.
    async fn blocked(db: &SqlitePool) -> bool {
        assert_startup_clear(db, 1).await == Err(PersistentError::UnresolvedRecovery)
    }
    sqlx::query("UPDATE reconciliation_cases SET detail = 'other' WHERE order_attempt_id = ?")
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();
    assert!(blocked(&db).await, "different detail");
    sqlx::query("UPDATE reconciliation_cases SET detail = ? WHERE order_attempt_id = ?")
        .bind(ISOLATION_DETAIL)
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&*db)
        .await
        .unwrap();
    assert!(blocked(&db).await, "intent not in progress");
    sqlx::query("UPDATE copy_intents SET status = 'in_progress' WHERE id = ?")
        .bind(intent_id)
        .execute(&*db)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.order_type', 'GTD') WHERE id = ?")
        .bind(attempt_id).execute(&*db).await.unwrap();
    assert!(blocked(&db).await, "not a FAK");
    // The GTD isolation detail is exempt only on a GTD attempt.
    sqlx::query("UPDATE reconciliation_cases SET detail = ? WHERE order_attempt_id = ?")
        .bind(crate::copytrading::orchestrate::GTD_ISOLATION_DETAIL)
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();
    assert_startup_clear(&db, 1)
        .await
        .expect("GTD isolation case on a GTD is exempt");
    sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.order_type', 'FAK') WHERE id = ?")
        .bind(attempt_id).execute(&*db).await.unwrap();
    assert!(blocked(&db).await, "GTD detail on a FAK");
    sqlx::query("UPDATE reconciliation_cases SET detail = ? WHERE order_attempt_id = ?")
        .bind(ISOLATION_DETAIL)
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.order_type', 'GTD') WHERE id = ?")
        .bind(attempt_id).execute(&*db).await.unwrap();
    sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.order_type', 'FAK') WHERE id = ?")
        .bind(attempt_id).execute(&*db).await.unwrap();
    assert_startup_clear(&db, 1)
        .await
        .expect("restored shape is exempt again");
    // A second, ordinary open case on the same token still blocks.
    sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
        .bind(intent_id).bind(attempt_id).execute(&*db).await.unwrap();
    assert!(blocked(&db).await, "ordinary case");
    sqlx::query("DELETE FROM reconciliation_cases WHERE detail IS NULL")
        .execute(&*db)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();
    assert!(blocked(&db).await, "attempt no longer accepted");
}

#[tokio::test]
async fn gtd_no_fill_confirmation_cannot_release_an_unverified_maker_order() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    let now = Utc::now();
    let (intent_id, attempt_id) = seed_attempt(
        &db,
        "gtd-no-fill-unsafe",
        "2",
        now + chrono::Duration::seconds(60),
    )
    .await;
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&*db)
            .await
            .unwrap(),
    )
    .unwrap();
    envelope.order_type = "GTD".to_owned();
    sqlx::query("UPDATE order_attempts SET envelope_json = ?, status = 'uncertain' WHERE id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&*db)
        .await
        .unwrap();
    sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
        .bind(intent_id).bind(attempt_id).execute(&*db).await.unwrap();
    assert_eq!(
        resolve_operator_confirmed_no_fill(&db, 1, attempt_id, "token query empty").await,
        Err(PersistentError::UnresolvedRecovery)
    );
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
        .bind(attempt_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(status, "uncertain");
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(open, 1);
}

/// Builds the pre-fix stranded shape: FAK attempt 1 finalized with an
/// open case, GTD attempt 2 accepted, intent needs_reconcile.
async fn seed_stranded_gtd(db: &SqlitePool, key: &str) -> (i64, i64, i64) {
    let (intent_id, fak_attempt) =
        seed_attempt(db, key, "2", Utc::now() + chrono::Duration::seconds(60)).await;
    sqlx::query("UPDATE order_attempts SET status = 'finalized' WHERE id = ?")
        .bind(fak_attempt)
        .execute(db)
        .await
        .unwrap();
    let raw: String = sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE id = ?")
        .bind(fak_attempt)
        .fetch_one(db)
        .await
        .unwrap();
    let mut gtd: serde_json::Value = serde_json::from_str(&raw).unwrap();
    gtd["order_type"] = "GTD".into();
    gtd["expected_taker_order_id"] = format!("gtd-{key}").into();
    let gtd_attempt: i64 = sqlx::query_scalar(
        "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, requested_qty) \
         VALUES (?, 2, ?, 'accepted', '2') RETURNING id",
    )
    .bind(intent_id).bind(gtd.to_string()).fetch_one(db).await.unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(db)
        .await
        .unwrap();
    sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type, detail) VALUES (1, '123456', ?, ?, 'unknown_submission', 'late FAK report')")
        .bind(intent_id).bind(fak_attempt).execute(db).await.unwrap();
    (intent_id, fak_attempt, gtd_attempt)
}

#[tokio::test]
async fn failed_recovery_commit_rolls_back_before_connection_reuse_and_retry() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    let (intent, _, _) = seed_stranded_gtd(&db, "commit-failure").await;
    // Make the updates succeed and only the final COMMIT fail.
    sqlx::raw_sql(
        "CREATE TABLE injected_fault (id INTEGER REFERENCES accounts(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER inject_commit_failure AFTER UPDATE OF status ON copy_intents
         BEGIN INSERT INTO injected_fault VALUES (-1); END;",
    )
    .execute(&*db)
    .await
    .unwrap();
    let error = restore_stranded_gtd_intent(&db, 1, intent, "first")
        .await
        .unwrap_err();
    assert!(matches!(error, PersistentError::Database(_)));
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
        .bind(intent)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(status, "needs_reconcile");
    sqlx::query("DROP TRIGGER inject_commit_failure")
        .execute(&*db)
        .await
        .unwrap();
    restore_stranded_gtd_intent(&db, 1, intent, "retry")
        .await
        .unwrap();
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
        Err(PersistentError::Config(
            "a non-empty reason is required".into()
        ))
    );
    restore_stranded_gtd_intent(&db, 1, intent_id, "late FAK review")
        .await
        .unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(status, "in_progress");
    let statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number",
    )
    .bind(intent_id)
    .fetch_all(&*db)
    .await
    .unwrap();
    assert_eq!(
        statuses,
        vec!["finalized".to_owned(), "accepted".to_owned()]
    );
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
        .bind(gtd_c)
        .execute(&*db)
        .await
        .unwrap();
    assert!(find_stranded_gtd_intents(&db, 1).await.unwrap().is_empty());
    for intent in [a, b, c] {
        assert_eq!(
            restore_stranded_gtd_intent(&db, 1, intent, "should refuse").await,
            Err(PersistentError::UnresolvedRecovery)
        );
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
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
        &db,
        "gtd-member-conflict",
        "2",
        now + chrono::Duration::seconds(60),
    )
    .await;
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
    )
    .unwrap();
    envelope.order_type = "GTD".to_owned();
    envelope.post_only = true;
    envelope.buy_shares_exact = true;
    envelope.price = "0.50".to_owned();
    envelope.expires_at = Some(expires.to_rfc3339_opts(SecondsFormat::Millis, true));
    sqlx::query("UPDATE copy_intents SET planned_notional_usdc = '2' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let config =
        PersistentRuntimeConfig::from_values(1, true, "1", "5", "50", 86_400, 1, 60).unwrap();
    reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, submitted)
        .await
        .expect("reserve");
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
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
            &db,
            1,
            attempt_id,
            qty,
            principal,
            Some(rest.as_slice()),
        )
        .await,
        Err(PersistentError::UnresolvedRecovery),
        "equal totals with different trade IDs must not close the case"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "uncertain");
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open, 1);
    let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lots, 0, "a refused recovery writes no position");

    // Members that do not add up to the recovered fill are refused too.
    let short = vec![("ws-trade".to_owned(), Decimal::ONE)];
    assert_eq!(
        restore_reservation_and_finalize_recovered_fill_with_members(
            &db,
            1,
            attempt_id,
            qty,
            principal,
            Some(short.as_slice()),
        )
        .await,
        Err(PersistentError::UnresolvedRecovery)
    );

    // The matching member set is accepted and closes the case once.
    let matching = vec![("ws-trade".to_owned(), qty)];
    restore_reservation_and_finalize_recovered_fill_with_members(
        &db,
        1,
        attempt_id,
        qty,
        principal,
        Some(matching.as_slice()),
    )
    .await
    .expect("REST members agree with WS feedback");
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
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
        &db,
        "gtd-539-partial",
        "13",
        now + chrono::Duration::seconds(60),
    )
    .await;
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
    )
    .unwrap();
    envelope.order_type = "GTD".to_owned();
    envelope.post_only = true;
    envelope.buy_shares_exact = true;
    envelope.price = "0.15".to_owned();
    envelope.expires_at = Some(expires.to_rfc3339_opts(SecondsFormat::Millis, true));
    sqlx::query("UPDATE copy_intents SET planned_notional_usdc = '2' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let config =
        PersistentRuntimeConfig::from_values(1, true, "1", "5", "50", 86_400, 1, 60).unwrap();
    reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, submitted)
        .await
        .expect("reserve");
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    for case_type in ["strict_query_failure", "unknown_submission"] {
        sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, ?)")
            .bind(intent_id).bind(attempt_id).bind(case_type)
            .execute(&db.pool).await.unwrap();
    }
    let qty = Decimal::new(12_993_526, 6);
    let principal = Decimal::new(1_949_029, 6);
    restore_reservation_and_finalize_recovered_fill(&db, 1, attempt_id, qty, principal)
        .await
        .expect("partial GTD receipt");
    let (attempt_status, filled, remaining, accounted): (String, String, String, String) =
        sqlx::query_as("SELECT status, filled_qty, remaining_qty, accounted_filled_qty FROM order_attempts WHERE id = ?")
            .bind(attempt_id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(attempt_status, "finalized");
    assert_eq!(filled.parse::<Decimal>().unwrap(), qty);
    assert_eq!(accounted.parse::<Decimal>().unwrap(), qty);
    assert_eq!(
        remaining.parse::<Decimal>().unwrap(),
        Decimal::new(6_474, 6)
    );
    let (status, reserved): (String, String) =
        sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "partially_filled");
    assert_eq!(reserved, "0");
    let (budget, state): (String, String) = sqlx::query_as(
        "SELECT amount_usdc, state FROM persistent_budget_reservations WHERE order_attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(budget.parse::<Decimal>().unwrap(), principal);
    assert_eq!(state, "reserved");
    let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(lot.parse::<Decimal>().unwrap(), qty);
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open, 0);
    assert_eq!(
        restore_reservation_and_finalize_recovered_fill(&db, 1, attempt_id, qty, principal).await,
        Err(PersistentError::UnresolvedRecovery)
    );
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
        &db,
        "gtd-strict-query-only",
        "1",
        now + chrono::Duration::seconds(60),
    )
    .await;
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
    )
    .unwrap();
    envelope.order_type = "GTD".to_owned();
    envelope.post_only = true;
    envelope.buy_shares_exact = true;
    envelope.price = "0.50".to_owned();
    envelope.expires_at = Some(expires.to_rfc3339_opts(SecondsFormat::Millis, true));
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    reserve_budget_and_mark_submitting(&db, &cfg(), intent_id, attempt_id, submitted)
        .await
        .expect("reserve");
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) \
         VALUES (1, '123456', ?, ?, 'strict_query_failure')",
    )
    .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
    restore_reservation_and_finalize_recovered_fill(
        &db,
        1,
        attempt_id,
        Decimal::ONE,
        Decimal::new(50, 2),
    )
    .await
    .expect("GTD fill must be accounted with only the original case");
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open, 0);
    assert_startup_clear(&db, 1)
        .await
        .expect("no stale strict-query case");
}

// ---- historical wrong no-fill correction (Part B) ----
//
// All identifiers below are synthetic: this repository is public and must
// never carry a real funder, order hash or transaction hash.

const HIST_ORDER_HASH: &str = "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const HIST_FUNDER: &str = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn hist_proof() -> crate::venue::gtd_chain_evidence::FillProof {
    use crate::venue::gtd_chain_evidence::{ChainFill, FillProof};
    FillProof::fixture(
        HIST_ORDER_HASH,
        HIST_FUNDER,
        "123456",
        vec![
            ChainFill {
                tx_hash: format!("0x{}", "1".repeat(64)),
                log_index: 0,
                shares_atomic: 6_000_000,
                usdc_atomic: 3_240_000,
            },
            ChainFill {
                tx_hash: format!("0x{}", "2".repeat(64)),
                log_index: 1,
                shares_atomic: 200_000,
                usdc_atomic: 108_000,
            },
        ],
    )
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
        db,
        "hist-wrong-no-fill",
        "6.20",
        now + chrono::Duration::seconds(3600),
    )
    .await;
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(db)
            .await
            .unwrap(),
    )
    .unwrap();
    envelope.order_type = "GTD".to_owned();
    envelope.post_only = true;
    envelope.price = "0.54".to_owned();
    envelope.size = "6.20".to_owned();
    envelope.expires_at = Some(expires.to_rfc3339_opts(SecondsFormat::Millis, true));
    envelope.expected_taker_order_id = HIST_ORDER_HASH.to_owned();
    sqlx::query("UPDATE order_attempts SET envelope_json = ?, venue_order_id = ? WHERE id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(HIST_ORDER_HASH)
        .bind(attempt_id)
        .execute(db)
        .await
        .unwrap();
    let config =
        PersistentRuntimeConfig::from_values(1, true, "1", "10", "50", 86_400, 1, 60).unwrap();
    reserve_budget_and_mark_submitting(db, &config, intent_id, attempt_id, submitted)
        .await
        .expect("reserve");
    let no_fill = "operator confirmed no fill after fresh authenticated exact-envelope \
                   trade-history lookup: token-filtered history found nothing";
    sqlx::query(
        "UPDATE order_attempts SET status = 'rejected', failure_detail = ?, \
                 accounted_filled_qty = '0' WHERE id = ?",
    )
    .bind(no_fill)
    .bind(attempt_id)
    .execute(db)
    .await
    .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'rejected', rejection_reason = ? WHERE id = ?")
        .bind(no_fill)
        .bind(intent_id)
        .execute(db)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE persistent_budget_reservations SET state = 'released_operator_no_fill', \
                 release_reason = ?, released_at = ? WHERE order_attempt_id = ?",
    )
    .bind(no_fill)
    .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
    .bind(attempt_id)
    .execute(db)
    .await
    .unwrap();
    for case_type in ["strict_query_failure", "unknown_submission"] {
        sqlx::query(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, \
                     order_attempt_id, case_type, resolved_at, resolution) \
                     VALUES (1, '123456', ?, ?, ?, ?, 'operator confirmed no fill')",
        )
        .bind(intent_id)
        .bind(attempt_id)
        .bind(case_type)
        .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
        .execute(db)
        .await
        .unwrap();
    }
    (intent_id, attempt_id)
}

/// The persisted submission/expiry pair the command forwards as the
/// evidence-binding arguments, so a row that changed between evidence
/// collection and apply is refused.
async fn hist_expected(db: &SqlitePool, attempt_id: i64) -> (String, String) {
    let (envelope_json, submitted): (String, String) = sqlx::query_as(
        "SELECT envelope_json, submission_started_at FROM order_attempts WHERE id = ?",
    )
    .bind(attempt_id)
    .fetch_one(db)
    .await
    .unwrap();
    let envelope: PreparedOrderEnvelope = serde_json::from_str(&envelope_json).unwrap();
    (
        submitted,
        envelope.expires_at.expect("GTD envelope carries an expiry"),
    )
}

#[tokio::test]
async fn gtd_recovery_before_the_settlement_margin_is_refused_and_changes_nothing() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    // Not yet settled: the same shapes the old tests used would now refuse.
    let (intent_id, attempt_id) = seed_attempt(
        &db,
        "gtd-not-settled",
        "1",
        Utc::now() + chrono::Duration::seconds(60),
    )
    .await;
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
    )
    .unwrap();
    envelope.order_type = "GTD".to_owned();
    envelope.price = "0.50".to_owned();
    envelope.expires_at = Some(
        (Utc::now() + chrono::Duration::minutes(5)).to_rfc3339_opts(SecondsFormat::Millis, true),
    );
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    reserve_budget_and_mark_submitting(&db, &cfg(), intent_id, attempt_id, Utc::now())
        .await
        .expect("reserve");
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, \
                 order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let before: (String, String, i64) = sqlx::query_as(
        "SELECT oa.status, r.state, (SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND resolved_at IS NULL) FROM order_attempts oa \
         JOIN persistent_budget_reservations r ON r.order_attempt_id = oa.id WHERE oa.id = ?",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        restore_reservation_and_finalize_recovered_fill(
            &db,
            1,
            attempt_id,
            Decimal::ONE,
            Decimal::new(50, 2)
        )
        .await,
        Err(PersistentError::UnresolvedRecovery),
        "a GTD that can still fill must never be finalized from history"
    );
    let after: (String, String, i64) = sqlx::query_as(
        "SELECT oa.status, r.state, (SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND resolved_at IS NULL) FROM order_attempts oa \
         JOIN persistent_budget_reservations r ON r.order_attempt_id = oa.id WHERE oa.id = ?",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        before, after,
        "a refused recovery must leave every row unchanged"
    );
}

#[tokio::test]
async fn gtd_recovery_refuses_a_missing_or_inconsistent_expiry() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    let now = Utc::now();
    let (intent_id, attempt_id) = seed_attempt(
        &db,
        "gtd-no-expiry",
        "1",
        now + chrono::Duration::seconds(60),
    )
    .await;
    reserve_budget_and_mark_submitting(
        &db,
        &cfg(),
        intent_id,
        attempt_id,
        now - chrono::Duration::minutes(90),
    )
    .await
    .expect("reserve");
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    // The seeded envelope is FAK with no expiry; claim it is GTD without one.
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT envelope_json FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
    )
    .unwrap();
    envelope.order_type = "GTD".to_owned();
    envelope.expires_at = None;
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        restore_reservation_and_finalize_recovered_fill(
            &db,
            1,
            attempt_id,
            Decimal::ONE,
            Decimal::new(50, 2)
        )
        .await
        .is_err(),
        "a GTD with no signed expiry must be refused"
    );
    // Submission after the expiry is equally unusable.
    envelope.expires_at =
        Some((now - chrono::Duration::minutes(120)).to_rfc3339_opts(SecondsFormat::Millis, true));
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        restore_reservation_and_finalize_recovered_fill(
            &db,
            1,
            attempt_id,
            Decimal::ONE,
            Decimal::new(50, 2)
        )
        .await
        .is_err(),
        "a submission recorded after the expiry must be refused"
    );
}

#[tokio::test]
async fn fak_recovery_is_unaffected_by_the_expiry_guard() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    let now = Utc::now();
    let (intent_id, attempt_id) = seed_attempt(
        &db,
        "fak-unaffected",
        "1",
        now + chrono::Duration::seconds(60),
    )
    .await;
    reserve_budget_and_mark_submitting(&db, &cfg(), intent_id, attempt_id, now)
        .await
        .expect("reserve");
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, \
                 order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .execute(&db.pool)
    .await
    .unwrap();
    restore_reservation_and_finalize_recovered_fill(
        &db,
        1,
        attempt_id,
        Decimal::ONE,
        Decimal::new(50, 2),
    )
    .await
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
        &db,
        1,
        attempt_id,
        "chain evidence reviewed",
        &submitted,
        &expires,
        &hist_proof(),
    )
    .await
    .expect("a chain-proven fill must correct the wrong no-fill");
    let (attempt_status, filled, accounted, remaining): (String, String, String, String) =
        sqlx::query_as(
            "SELECT status, filled_qty, accounted_filled_qty, remaining_qty \
                        FROM order_attempts WHERE id = ?",
        )
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(attempt_status, "finalized");
    assert_eq!(filled.parse::<Decimal>().unwrap(), Decimal::new(62, 1));
    assert_eq!(accounted.parse::<Decimal>().unwrap(), Decimal::new(62, 1));
    assert_eq!(remaining.parse::<Decimal>().unwrap(), Decimal::ZERO);
    let detail: String =
        sqlx::query_scalar("SELECT failure_detail FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(detail.contains("historical correction"), "{detail}");
    assert!(
        detail.contains(&format!("0x{}", "1".repeat(64))),
        "every fill transaction must be recorded in the correction: {detail}"
    );
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(intent_status, "completed");
    let (amount, state): (String, String) = sqlx::query_as(
        "SELECT amount_usdc, state FROM persistent_budget_reservations WHERE order_attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(amount.parse::<Decimal>().unwrap(), Decimal::new(3348, 3));
    assert_eq!(state, "reserved");
    // The market settled and redeemed: no present-day lot may appear.
    let lots: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM position_lots WHERE account_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(lots, 0, "a settled market must never gain a tradable lot");
    // One new resolved case; the original two stay exactly as they were.
    let cases_after: Vec<(i64,String,String)> = sqlx::query_as(
        "SELECT id, case_type, resolution FROM reconciliation_cases WHERE intent_id = ? AND id != ? ORDER BY id")
        .bind(intent_id).bind(case_id).fetch_all(&db.pool).await.unwrap();
    assert_eq!(
        cases_after, cases_before,
        "the original cases must be left untouched"
    );
    let new_case: (String, Option<String>, String) = sqlx::query_as(
        "SELECT case_type, resolved_at, resolution FROM reconciliation_cases WHERE id = ?",
    )
    .bind(case_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(new_case.0, "unknown_submission");
    assert!(
        new_case.1.is_some(),
        "the correction case is recorded already resolved"
    );
    assert!(
        new_case.2.contains("historical correction"),
        "{}",
        new_case.2
    );
    assert_startup_clear(&db, 1)
        .await
        .expect("startup checks stay clear");
    // The spend is real, but this row is far outside the current window.
    let within = rolling_reserved_total(&db, 1, Duration::from_secs(86_400), Utc::now())
        .await
        .unwrap();
    assert_eq!(
        within,
        Decimal::ZERO,
        "old spend must not fill today's window"
    );
    let long = rolling_reserved_total(&db, 1, Duration::from_secs(60 * 60 * 24 * 60), Utc::now())
        .await
        .unwrap();
    assert_eq!(
        long,
        Decimal::new(3348, 3),
        "the spend is still on the record"
    );
}

#[tokio::test]
async fn historical_fill_correction_is_idempotent_and_refuses_each_precondition() {
    let db = TestDb::new().await;
    let (intent_id, attempt_id) = seed_operator_no_fill_gtd(&db, true).await;
    let (submitted, expires) = hist_expected(&db, attempt_id).await;
    resolve_chain_proven_gtd_historical_fill(
        &db,
        1,
        attempt_id,
        "first",
        &submitted,
        &expires,
        &hist_proof(),
    )
    .await
    .expect("first correction");
    let snapshot = |db: SqlitePool| async move {
        let attempt: (String, Option<String>) =
            sqlx::query_as("SELECT status, accounted_filled_qty FROM order_attempts WHERE id = ?")
                .bind(attempt_id)
                .fetch_one(&db)
                .await
                .unwrap();
        let cases: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ?")
                .bind(intent_id)
                .fetch_one(&db)
                .await
                .unwrap();
        (attempt, cases)
    };
    let before = snapshot(db.pool.clone()).await;
    assert!(
        resolve_chain_proven_gtd_historical_fill(
            &db,
            1,
            attempt_id,
            "again",
            &submitted,
            &expires,
            &hist_proof()
        )
        .await
        .is_err(),
        "a corrected attempt must refuse a second correction"
    );
    assert_eq!(
        snapshot(db.pool.clone()).await,
        before,
        "a refused repeat changes nothing"
    );

    // The expiry margin alone gates the correction.
    let db2 = TestDb::new().await;
    let (_, attempt2) = seed_operator_no_fill_gtd(&db2, false).await;
    let (submitted2, expires2) = hist_expected(&db2, attempt2).await;
    assert!(
        resolve_chain_proven_gtd_historical_fill(
            &db2,
            1,
            attempt2,
            "too early",
            &submitted2,
            &expires2,
            &hist_proof()
        )
        .await
        .is_err(),
        "a GTD that can still fill must not be corrected"
    );
    let cases2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases")
        .fetch_one(&db2.pool)
        .await
        .unwrap();
    assert_eq!(cases2, 2, "a refused correction must add no case");

    // A reservation that is not an operator no-fill cannot be corrected.
    let db3 = TestDb::new().await;
    let (_, attempt3) = seed_operator_no_fill_gtd(&db3, true).await;
    let (submitted3, expires3) = hist_expected(&db3, attempt3).await;
    sqlx::query(
        "UPDATE persistent_budget_reservations SET state = 'reserved' \
                 WHERE order_attempt_id = ?",
    )
    .bind(attempt3)
    .execute(&db3.pool)
    .await
    .unwrap();
    assert!(resolve_chain_proven_gtd_historical_fill(
        &db3,
        1,
        attempt3,
        "wrong state",
        &submitted3,
        &expires3,
        &hist_proof()
    )
    .await
    .is_err());

    // A non-latest attempt is not what the intent's state was decided from.
    let db4 = TestDb::new().await;
    let (intent4, attempt4) = seed_operator_no_fill_gtd(&db4, true).await;
    let (submitted4, expires4) = hist_expected(&db4, attempt4).await;
    sqlx::query("UPDATE order_attempts SET attempt_number = 1 WHERE id = ?")
        .bind(attempt4)
        .execute(&db4.pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, \
                 requested_qty, accounted_filled_qty) SELECT intent_id, 2, envelope_json, \
                 'rejected', requested_qty, '0' FROM order_attempts WHERE id = ?",
    )
    .bind(attempt4)
    .execute(&db4.pool)
    .await
    .unwrap();
    assert!(resolve_chain_proven_gtd_historical_fill(
        &db4,
        1,
        attempt4,
        "not latest",
        &submitted4,
        &expires4,
        &hist_proof()
    )
    .await
    .is_err());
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
        &db,
        "fee-recovery",
        "1",
        now + chrono::Duration::seconds(60),
    )
    .await;
    reserve_budget_and_mark_submitting(&db, &config, intent_id, attempt_id, now)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'needs_reconcile' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, case_type) VALUES (1, '123456', ?, ?, 'unknown_submission')")
        .bind(intent_id).bind(attempt_id).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET taker_fee_rate = '0.07', taker_fee_exponent = 1 WHERE id = (SELECT intent_id FROM order_attempts WHERE id = ?)")
        .bind(attempt_id).execute(&db.pool).await.unwrap();

    // Recover: 100 shares filled, 1.00 USDC actual spend
    let result = restore_reservation_and_finalize_recovered_fill(
        &db,
        1,
        attempt_id,
        Decimal::new(100, 0),
        Decimal::new(1, 0),
    )
    .await;
    assert!(result.is_ok(), "recovery failed: {result:?}");
    result.unwrap();

    // Check reservation finalised at principal + fee
    // fee = 100 * 0.07 * 0.01 * 0.99 = 0.0693
    // total = 1.00 + 0.0693 = 1.0693
    let amount: String = sqlx::query_scalar(
        "SELECT amount_usdc FROM persistent_budget_reservations WHERE order_attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let reserved: Decimal = amount.parse().unwrap();
    assert_eq!(reserved, Decimal::new(10693, 4));

    // Check lot credited with 100 shares
    let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::new(100, 0));

    // Check case closed
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NOT NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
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
    for coverage in ["9", "10.20"] {
        let db = TestDb::new().await;
        seed_base(&db).await;
        let prior = seed_zero_sell_case(&db, "prior-sell", "10.204041").await;
        sqlx::query("UPDATE copy_intents SET status='in_progress',reserved_qty=? WHERE id=?")
            .bind(coverage)
            .bind(prior)
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at='2026-01-01T00:00:00Z' WHERE intent_id=?",
        )
        .bind(prior)
        .execute(&db.pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,submission_started_at) VALUES(?,1,'{}','accepted','10.20','2026-01-01T00:00:00Z')").bind(prior).execute(&db.pool).await.unwrap();
        let next = seed_zero_sell_case(&db, "repeat-sell", "10.204041").await;
        let result = resolve_reserved_sell_case(&db, 1, next).await;
        if coverage == "9" {
            assert_eq!(result, Err(PersistentError::UnresolvedRecovery));
        } else {
            result.unwrap();
            assert_eq!(
                sqlx::query_scalar::<_, String>("SELECT status FROM copy_intents WHERE id=?")
                    .bind(next)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap(),
                "rejected"
            );
        }
        assert_eq!(
            sqlx::query_scalar::<_, String>(
                "SELECT qty FROM position_lots WHERE leader_id=1 AND token_id='123456'"
            )
            .fetch_one(&db.pool)
            .await
            .unwrap(),
            "10.204041"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM order_attempts WHERE intent_id=?")
                .bind(prior)
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            "accepted"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT reserved_qty FROM copy_intents WHERE id=?")
                .bind(prior)
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            coverage
        );
    }
}

async fn lot_and_case_state(db: &TestDb, intent_id: i64) -> (String, String, i64) {
    sqlx::query_as(
        "SELECT i.status, (SELECT qty FROM position_lots WHERE token_id='123456'), \
         (SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL) \
         FROM copy_intents i WHERE i.id = ?",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("state")
}

#[tokio::test]
async fn external_exit_sell_case_zeroes_the_lot_and_rejects_the_signal() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    let intent_id = seed_zero_sell_case(&db, "external-exit", "11.36").await;
    let resolved = resolve_external_exit_sell_case(&db, 1, intent_id, Decimal::ZERO)
        .await
        .expect("a lot sold outside the engine can close");
    assert_eq!(resolved.cleared, vec![(1, "11.36".parse().unwrap())]);
    assert!(resolved.case_id.is_some());
    let (status, lot, open) = lot_and_case_state(&db, intent_id).await;
    assert_eq!((status.as_str(), lot.as_str(), open), ("rejected", "0", 0));
    let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(attempts, 0, "nothing is signed or replayed");
    assert!(matches!(
        resolve_external_exit_sell_case(&db, 1, intent_id, Decimal::ZERO).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
}

#[tokio::test]
async fn external_exit_refuses_a_held_balance_an_attempt_or_another_open_intent() {
    // Tokens still on the venue: genuine drift, not an outside exit.
    let db = TestDb::new().await;
    seed_base(&db).await;
    let intent_id = seed_zero_sell_case(&db, "still-held", "11.36").await;
    assert!(matches!(
        resolve_external_exit_sell_case(&db, 1, intent_id, "0.5".parse().unwrap()).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
    assert_eq!(
        lot_and_case_state(&db, intent_id).await,
        ("needs_reconcile".into(), "11.36".into(), 1)
    );

    // Another intent on the same token is still in flight.
    let db = TestDb::new().await;
    seed_base(&db).await;
    let intent_id = seed_zero_sell_case(&db, "busy-token", "11.36").await;
    let other_event: i64 = sqlx::query_scalar(
        "INSERT INTO leader_events (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
         VALUES ('busy-other', 1, '0xcond', '123456', 0, 'BUY', '1', '0.5', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z') RETURNING id",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO copy_intents (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
         shard_scheme_version, lane_count, shard_id, status) VALUES (?, 1, 1, '123456', 'BUY', '{}', 'hash', 1, 1, 0, 'in_progress')",
    )
    .bind(other_event)
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(matches!(
        resolve_external_exit_sell_case(&db, 1, intent_id, Decimal::ZERO).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
    assert_eq!(
        lot_and_case_state(&db, intent_id).await,
        ("needs_reconcile".into(), "11.36".into(), 1)
    );

    // A zero lot is the no-virtual-lot case, not this one.
    let db = TestDb::new().await;
    seed_base(&db).await;
    let intent_id = seed_zero_sell_case(&db, "no-lot", "0").await;
    assert!(matches!(
        resolve_external_exit_sell_case(&db, 1, intent_id, Decimal::ZERO).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
}

#[tokio::test]
async fn external_exit_lot_clears_ahead_of_a_leader_sell() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    let intent_id = seed_zero_sell_case(&db, "pre-clear", "100").await;
    // Close the seeded case's intent as if it never existed, leaving only the lot.
    sqlx::query("UPDATE copy_intents SET status='rejected' WHERE id=?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(matches!(
        clear_external_exit_lot(&db, 1, "123456", "100".parse().unwrap()).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
    let cleared = clear_external_exit_lot(&db, 1, "123456", Decimal::ZERO)
        .await
        .expect("clears");
    assert_eq!(cleared.cleared, vec![(1, "100".parse().unwrap())]);
    assert_eq!(cleared.case_id, None);
    assert!(matches!(
        clear_external_exit_lot(&db, 1, "123456", Decimal::ZERO).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
}

#[tokio::test]
async fn external_exit_keeps_an_unsellable_dust_remainder_on_the_single_lot() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    let intent_id = seed_zero_sell_case(&db, "dust-remainder", "101.851852").await;
    sqlx::query("UPDATE copy_intents SET status='rejected' WHERE id=?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    // Sellable remainder: genuine drift, refused.
    assert!(matches!(
        clear_external_exit_lot(&db, 1, "123456", "0.01".parse().unwrap()).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
    let cleared = clear_external_exit_lot(&db, 1, "123456", "0.001852".parse().unwrap())
        .await
        .expect("dust remainder clears");
    assert_eq!(cleared.cleared, vec![(1, "101.851852".parse().unwrap())]);
    assert_eq!(cleared.kept, "0.001852".parse::<Decimal>().unwrap());
    let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE token_id='123456'")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lot, "0.001852");
    // The lot is now the dust itself; nothing is left to clear.
    assert!(matches!(
        clear_external_exit_lot(&db, 1, "123456", "0.001852".parse().unwrap()).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
}

#[tokio::test]
async fn external_exit_refuses_dust_shared_by_two_leaders() {
    let db = TestDb::new().await;
    seed_base(&db).await;
    let intent_id = seed_zero_sell_case(&db, "dust-shared", "50").await;
    sqlx::query("UPDATE copy_intents SET status='rejected' WHERE id=?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO leader_config (id, label) VALUES (2, 'synthetic-second')")
        .execute(&db.pool)
        .await
        .ok();
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 2, '123456', '20')")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(matches!(
        clear_external_exit_lot(&db, 1, "123456", "0.005".parse().unwrap()).await,
        Err(PersistentError::UnresolvedRecovery)
    ));
    let lots: Vec<String> = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE token_id='123456' ORDER BY leader_id",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(lots, vec!["50".to_owned(), "20".to_owned()]);
    // Zero is still provable for both.
    let cleared = clear_external_exit_lot(&db, 1, "123456", Decimal::ZERO)
        .await
        .expect("zero clears both");
    assert_eq!(cleared.cleared.len(), 2);
}
