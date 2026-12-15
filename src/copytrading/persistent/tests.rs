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
