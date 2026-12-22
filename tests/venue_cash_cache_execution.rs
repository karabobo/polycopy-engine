//! FUND-10 hot-path acceptance regressions (`tests/venue_cash_cache_execution.rs`).
//!
//! These tests drive the *production* executor (`size_and_reserve`) with a
//! venue reader that panics if it is asked for collateral. An opted-in
//! account with a fresh venue cash snapshot must therefore never make a
//! collateral request on the signal-to-submit path.
//!
//! The file compiles against the pre-FUND-10 behaviour as well, so a run
//! against the base fails on behaviour (the panic reader fires) instead of
//! on a missing symbol.

#![cfg(feature = "execute")]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use polycopy_engine::copytrading::execute::{size_and_reserve, ClaimedIntent, SizingOutcome};
use polycopy_engine::copytrading::open_and_migrate;
use polycopy_engine::copytrading::venue_cash_cache::{
    self, CacheAdmission, VenueCashCacheSettings,
};
use polycopy_engine::venue::execution_contract::Side;
use polycopy_engine::venue::intl_clob::{
    OutcomeTokenId, StrictAccountBalanceReader, StrictCollateralError, StrictPositionError,
    StrictTokenBalanceReader,
};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

fn d(value: &str) -> Decimal {
    value.parse().expect("decimal")
}

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

async fn temp_pool(tag: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "polycopy-venue-cash-exec-{tag}-{}-{}.sqlite",
        std::process::id(),
        NEXT_DB.fetch_add(1, Ordering::Relaxed)
    ));
    open_and_migrate(path).await.expect("migrations must apply")
}

/// A venue reader that fails the test if the hot path asks it for
/// collateral. It still answers the metadata reads sizing needs.
struct NoCollateralReader {
    collateral_calls: AtomicU64,
    /// The injected per-call latency of a collateral request.
    latency: Duration,
}

impl NoCollateralReader {
    fn new(latency: Duration) -> Self {
        Self {
            collateral_calls: AtomicU64::new(0),
            latency,
        }
    }
}

#[async_trait::async_trait]
impl StrictTokenBalanceReader for NoCollateralReader {
    async fn position_for_token_strict(
        &self,
        _token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait::async_trait]
impl StrictAccountBalanceReader for NoCollateralReader {
    fn cached_market_tick(&self, _token_id: &str) -> Option<Decimal> {
        Some(d("0.01"))
    }

    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.collateral_calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.latency).await;
        panic!("the BUY hot path must not read the venue collateral balance");
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.collateral_calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.latency).await;
        panic!("the BUY hot path must not read the venue collateral allowance");
    }

    async fn taker_fees(
        &self,
        _token_id: &str,
    ) -> Result<polycopy_engine::venue::fees::TakerFees, String> {
        Ok(polycopy_engine::venue::fees::TakerFees {
            rate: d("0.07"),
            exponent: 1,
        })
    }
}

#[async_trait::async_trait]
impl polycopy_engine::venue::intl_clob::StrictTradeHistoryReader for NoCollateralReader {
    async fn trades_for_token_between(
        &self,
        _token_id: &OutcomeTokenId,
        _after: chrono::DateTime<chrono::Utc>,
        _before: chrono::DateTime<chrono::Utc>,
    ) -> Result<
        Vec<polycopy_engine::venue::intl_clob::AccountTrade>,
        polycopy_engine::venue::intl_clob::StrictTradeHistoryError,
    > {
        Ok(Vec::new())
    }
}

/// A venue reader that answers, with the injected per-call latency the
/// background worker pays off the hot path.
struct SlowVenue {
    latency: Duration,
    calls: AtomicU64,
}

impl SlowVenue {
    fn new(latency: Duration) -> Self {
        Self {
            latency,
            calls: AtomicU64::new(0),
        }
    }
}

#[async_trait::async_trait]
impl StrictTokenBalanceReader for SlowVenue {
    async fn position_for_token_strict(
        &self,
        _token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait::async_trait]
impl StrictAccountBalanceReader for SlowVenue {
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.latency).await;
        Ok(d("100"))
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.latency).await;
        Ok(d("100"))
    }
}

#[async_trait::async_trait]
impl polycopy_engine::venue::intl_clob::StrictTradeHistoryReader for SlowVenue {
    async fn trades_for_token_between(
        &self,
        _token_id: &OutcomeTokenId,
        _after: chrono::DateTime<chrono::Utc>,
        _before: chrono::DateTime<chrono::Utc>,
    ) -> Result<
        Vec<polycopy_engine::venue::intl_clob::AccountTrade>,
        polycopy_engine::venue::intl_clob::StrictTradeHistoryError,
    > {
        Ok(Vec::new())
    }
}

/// An account with the venue cash cache enabled, one leader and one pending
/// BUY intent.
async fn seed(pool: &SqlitePool, max_order_notional: &str) -> i64 {
    sqlx::query(
        "INSERT INTO accounts (id, label, signing_address, signature_type, \
         venue_cash_cache_enabled, venue_cash_cache_refresh_interval_ms, \
         venue_cash_cache_max_age_ms) \
         VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa', 1, 2000, 10000)",
    )
    .execute(pool)
    .await
    .expect("account");
    sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (1, 'leader-one', 1)")
        .execute(pool)
        .await
        .expect("leader");
    let event_id: i64 = sqlx::query_scalar(
        "INSERT INTO leader_events (leader_id, canonical_event_key, condition_id, token_id, \
         outcome_index, side, size, price, occurred_at, observed_at) \
         VALUES (1, 'synthetic-exec-key', '0xcond', '900001', 0, 'BUY', '40', '0.5', \
         '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z') RETURNING id",
    )
    .fetch_one(pool)
    .await
    .expect("event");
    let policy = serde_json::json!({
        "max_signal_age_seconds": 3600,
        "decision_window_seconds": 300,
        "price_tolerance_bps": 0,
        "tick_size": "0.01",
        "min_price": "0.01",
        "max_price": "0.99",
        "max_order_notional": max_order_notional,
        "min_leader_trade_size": "0",
    });
    sqlx::query_scalar(
        "INSERT INTO copy_intents (event_id, account_id, leader_id, token_id, side, \
         config_snapshot_json, config_snapshot_hash, shard_scheme_version, lane_count, shard_id, \
         status, decision_deadline_at) \
         VALUES (?, 1, 1, '900001', 'BUY', ?, 'hash', 1, 1, 0, 'in_progress', '2099-01-01T00:00:00Z') \
         RETURNING id",
    )
    .bind(event_id)
    .bind(policy.to_string())
    .fetch_one(pool)
    .await
    .expect("intent")
}

fn claimed(intent_id: i64) -> ClaimedIntent {
    ClaimedIntent {
        intent_id,
        account_id: 1,
        leader_id: 1,
        token_id: "900001".to_owned(),
        condition_id: "0xcond".to_owned(),
        leader_price: d("0.5"),
        side: Side::Buy,
        decision_deadline_at: Some("2099-01-01T00:00:00Z".to_owned()),
        existing_decision: None,
    }
}

/// Puts a fresh venue cash snapshot in place.
async fn warm_cache(pool: &SqlitePool, balance: &str, allowance: &str) {
    let request = venue_cash_cache::issue_snapshot_request(pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(
        pool,
        1,
        &request,
        d(balance),
        d(allowance),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .expect("adopt");
}

/// A01: an opted-in BUY sizes itself from the cached snapshot and makes no
/// collateral request at all.
#[tokio::test]
async fn a01_an_opted_in_buy_makes_no_collateral_request() {
    let pool = temp_pool("hot-path").await;
    let intent_id = seed(&pool, "1000").await;
    warm_cache(&pool, "100", "100").await;
    let reader = NoCollateralReader::new(Duration::from_millis(220));

    let outcome = size_and_reserve(&pool, &reader, &claimed(intent_id))
        .await
        .expect("sizing");
    match outcome {
        SizingOutcome::Decision(decision) => {
            assert!(decision.buy_budget.unwrap() > Decimal::ZERO);
        }
        other => panic!("the order must be admitted from the cache: {other:?}"),
    }
    assert_eq!(
        reader.collateral_calls.load(Ordering::SeqCst),
        0,
        "no collateral request may be made on the hot path"
    );
}

/// A01: an account that never enabled the mode keeps the previous behaviour:
/// the venue is asked, and its answer decides.
#[tokio::test]
async fn a01_a_disabled_account_still_reads_the_venue() {
    let pool = temp_pool("disabled").await;
    let intent_id = seed(&pool, "1000").await;
    warm_cache(&pool, "100", "100").await;
    sqlx::query("UPDATE accounts SET venue_cash_cache_enabled = 0 WHERE id = 1")
        .execute(&pool)
        .await
        .expect("disable");

    // The reader answers instead of panicking, so the disabled path still
    // produces a decision.
    struct AnsweringReader;
    #[async_trait::async_trait]
    impl StrictTokenBalanceReader for AnsweringReader {
        async fn position_for_token_strict(
            &self,
            _token_id: &OutcomeTokenId,
        ) -> Result<Decimal, StrictPositionError> {
            Ok(Decimal::ZERO)
        }
    }
    #[async_trait::async_trait]
    impl StrictAccountBalanceReader for AnsweringReader {
        async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Ok(d("100"))
        }
        async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Ok(d("100"))
        }
        async fn taker_fees(
            &self,
            _token_id: &str,
        ) -> Result<polycopy_engine::venue::fees::TakerFees, String> {
            Ok(polycopy_engine::venue::fees::TakerFees {
                rate: d("0.07"),
                exponent: 1,
            })
        }
    }

    let outcome = size_and_reserve(&pool, &AnsweringReader, &claimed(intent_id))
        .await
        .expect("sizing");
    assert!(
        matches!(outcome, SizingOutcome::Decision(_)),
        "the disabled account must keep the venue-authoritative path"
    );
    let state: (Option<String>, Option<String>, i64) = sqlx::query_as(
        "SELECT observed_balance, observed_allowance, last_applied_read_seq FROM account_funds_state \
         WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");
    assert_eq!(state.0.as_deref(), Some("100"));
    assert!(
        state.2 > 0,
        "the venue read must still be recorded for a disabled account"
    );
}

/// A10: a stale cache refuses the order. It must not fall back to a venue
/// request, and it must not become a rejection.
#[tokio::test]
async fn a10_a_stale_cache_refuses_without_a_venue_request() {
    let pool = temp_pool("stale").await;
    let intent_id = seed(&pool, "1000").await;
    // Make the stored observation old enough to be stale.
    sqlx::query(
        "UPDATE venue_cash_cache_state SET observed_issued_at_ms = observed_issued_at_ms - 60000 \
         WHERE account_id = 1",
    )
    .execute(&pool)
    .await
    .expect("age");
    warm_cache(&pool, "100", "100").await;
    sqlx::query(
        "UPDATE venue_cash_cache_state SET observed_issued_at_ms = observed_issued_at_ms - 60000 \
         WHERE account_id = 1",
    )
    .execute(&pool)
    .await
    .expect("age");
    let reader = NoCollateralReader::new(Duration::from_millis(220));

    let outcome = size_and_reserve(&pool, &reader, &claimed(intent_id))
        .await
        .expect("sizing");
    assert!(
        !matches!(outcome, SizingOutcome::Decision(_)),
        "a stale cache must not admit an order: {outcome:?}"
    );
    assert_eq!(
        reader.collateral_calls.load(Ordering::SeqCst),
        0,
        "a stale cache must never fall back to a venue request"
    );
}

/// A13: the per-order cap still applies with the cache enabled, and the
/// fee-inclusive budget still applies.
#[tokio::test]
async fn a13_the_per_order_cap_and_the_fee_ceiling_still_apply() {
    let pool = temp_pool("cap").await;
    // The account has 100 USDC, the leader's per-order cap is 5.
    let intent_id = seed(&pool, "5").await;
    warm_cache(&pool, "100", "100").await;
    let reader = NoCollateralReader::new(Duration::from_millis(220));

    let outcome = size_and_reserve(&pool, &reader, &claimed(intent_id))
        .await
        .expect("sizing");
    match outcome {
        SizingOutcome::Decision(decision) => {
            let budget = decision.buy_budget.expect("buy budget");
            assert!(
                budget <= d("5"),
                "the per-order cap must still bound the order: {budget}"
            );
        }
        other => panic!("unexpected outcome: {other:?}"),
    }
    let planned: (String, String) = sqlx::query_as(
        "SELECT planned_notional_usdc, planned_fee_usdc FROM copy_intents WHERE id = ?",
    )
    .bind(intent_id)
    .fetch_one(&pool)
    .await
    .expect("planned");
    let notional = d(&planned.0);
    let fee = d(&planned.1);
    assert!(
        fee > Decimal::ZERO,
        "the taker fee ceiling must be persisted"
    );
    assert!(
        notional + fee <= d("100"),
        "the fee-inclusive budget must fit the snapshot"
    );
}

/// A13: the venue cash cache is not a schedule change and not a financial
/// limit. The persisted lane schedule and the hot-operation capacity stay
/// exactly as they were.
#[tokio::test]
async fn a13_the_cache_changes_neither_the_schedule_nor_the_capacity() {
    let pool = temp_pool("schedule").await;
    seed(&pool, "1000").await;
    sqlx::query(
        "INSERT INTO execution_schedule (id, shard_scheme_version, shard_algorithm, lane_count) \
         VALUES (1, 1, 'hash_mod_lane_count', 3)",
    )
    .execute(&pool)
    .await
    .expect("schedule");
    warm_cache(&pool, "100", "100").await;

    let (version, algorithm, lanes): (i64, String, i64) = sqlx::query_as(
        "SELECT shard_scheme_version, shard_algorithm, lane_count FROM execution_schedule WHERE id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("schedule");
    assert_eq!(
        (version, algorithm.as_str(), lanes),
        (1, "hash_mod_lane_count", 3)
    );

    let capacity: Option<i64> =
        sqlx::query_scalar("SELECT max_inflight_orders FROM accounts WHERE id = 1")
            .fetch_one(&pool)
            .await
            .expect("capacity");
    assert_eq!(
        capacity, None,
        "the venue cash cache must not enable the PERF-03 capacity"
    );
}

/// A14: the background worker makes the venue request the hot path no longer
/// makes, and the injected latency is paid off the hot path.
#[tokio::test]
async fn a14_the_background_worker_makes_the_request_the_hot_path_no_longer_makes() {
    let pool = temp_pool("worker").await;
    let intent_id = seed(&pool, "1000").await;
    let worker_reader = Arc::new(SlowVenue::new(Duration::from_millis(220)));
    let reader = NoCollateralReader::new(Duration::from_millis(220));
    let settings = VenueCashCacheSettings {
        refresh_interval_ms: 60_000,
        max_age_ms: 120_000,
    };

    // The worker is started before the hot path runs, so the cache is warm
    // by the time the order is sized.
    let worker = venue_cash_cache::worker::spawn_venue_cash_worker(
        pool.clone(),
        1,
        worker_reader.clone(),
        settings,
    );
    venue_cash_cache::request_refresh(1);
    let mut warmed = false;
    for _ in 0..200 {
        let mut conn = pool.acquire().await.expect("connection");
        let admission = venue_cash_cache::admission_with_conn(
            &mut conn,
            1,
            None,
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        .expect("admission");
        drop(conn);
        if matches!(admission, Some(CacheAdmission::Ready(_))) {
            warmed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(warmed, "the background worker must take a snapshot");
    assert!(
        worker_reader.calls.load(Ordering::SeqCst) >= 2,
        "the background worker must make the collateral request the hot path no longer makes"
    );

    let started = std::time::Instant::now();
    let outcome = size_and_reserve(&pool, &reader, &claimed(intent_id))
        .await
        .expect("sizing");
    let elapsed = started.elapsed();
    assert!(
        matches!(outcome, SizingOutcome::Decision(_)),
        "the order must be admitted from the cache: {outcome:?}"
    );
    assert!(
        elapsed < Duration::from_millis(220),
        "the hot path must not pay the injected venue latency: {elapsed:?}"
    );

    // The worker is cancelled on shutdown.
    worker.abort();
    for _ in 0..200 {
        if worker.is_finished() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        worker.is_finished(),
        "the worker must stop when it is cancelled"
    );
}

async fn fallback_after_locked_cash_change(stale: bool) {
    let pool = temp_pool(if stale {
        "fallback-expired"
    } else {
        "fallback-withdrawal"
    })
    .await;
    let id = seed(&pool, "1000").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.max_order_shares','40'),planned_qty='40',reserved_qty='40',planned_price='0.5',planned_notional_usdc='20',planned_fee_usdc='0' WHERE id=?")
        .bind(id).execute(&pool).await.unwrap();
    warm_cache(&pool, "100", "100").await;
    let mut c = claimed(id);
    c.existing_decision = Some((d("40"), d("0.5"), d("20")));
    let path: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let writer = open_and_migrate(path).await.unwrap();
    let mut lock = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let task_pool = pool.clone();
    let task = tokio::spawn(async move {
        polycopy_engine::copytrading::execute::reprice_fixed_share_buy_after_no_fak(
            &task_pool,
            &NoCollateralReader::new(Duration::ZERO),
            &c,
            d("0.48"),
        )
        .await
    });
    // WAL readers can finish preflight while the writer prevents reservation.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!task.is_finished(), "fallback must wait for the writer");
    if stale {
        sqlx::query("UPDATE venue_cash_cache_state SET observed_issued_at_ms=1 WHERE account_id=1")
            .execute(&mut *lock)
            .await
            .unwrap();
    } else {
        sqlx::query("UPDATE venue_cash_cache_state SET observed_balance='10' WHERE account_id=1")
            .execute(&mut *lock)
            .await
            .unwrap();
    }
    lock.commit().await.unwrap();
    let outcome = task.await.unwrap().unwrap();
    if stale {
        assert!(
            matches!(outcome, SizingOutcome::CashCacheNotReady(_)),
            "{outcome:?}"
        );
    } else {
        assert!(matches!(outcome, SizingOutcome::Rejected(_)), "{outcome:?}");
    }
    let notional: String =
        sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        d(&notional),
        d("20"),
        "refused fallback must not change the reservation"
    );
}
#[tokio::test]
async fn fix_fallback_rechecks_cash_after_writer_lock() {
    fallback_after_locked_cash_change(false).await;
}
#[tokio::test]
async fn fix_fallback_rechecks_cache_age_after_writer_lock() {
    fallback_after_locked_cash_change(true).await;
}

/// Cash that shrinks between sizing and the decision's own transaction is
/// refused there, before anything is reserved.
#[tokio::test]
async fn new_order_rechecks_cash_after_writer_lock() {
    let pool = temp_pool("admission-withdrawal").await;
    let id = seed(&pool, "1000").await;
    warm_cache(&pool, "100", "100").await;
    let path: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let writer = open_and_migrate(path).await.unwrap();
    let mut lock = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let task_pool = pool.clone();
    let task = tokio::spawn(async move {
        size_and_reserve(
            &task_pool,
            &NoCollateralReader::new(Duration::ZERO),
            &claimed(id),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!task.is_finished(), "admission must wait for the writer");
    sqlx::query("UPDATE venue_cash_cache_state SET observed_balance='0.5' WHERE account_id=1")
        .execute(&mut *lock)
        .await
        .unwrap();
    lock.commit().await.unwrap();
    let outcome = task.await.unwrap().unwrap();
    assert!(
        matches!(
            outcome,
            SizingOutcome::InsufficientCollateral(
                "concurrent reservations consumed the available collateral"
            )
        ),
        "{outcome:?}"
    );
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(reserved, "0");
}
