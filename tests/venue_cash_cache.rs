//! FUND-10 venue cash cache acceptance regressions
//! (`tests/venue_cash_cache.rs`).
//!
//! These tests drive the durable venue cash ledger itself: the request
//! sequencing, the pending-spend ledger, the atomic snapshot adoption and
//! the restart behaviour. Every amount is a decimal string computed in Rust;
//! every identifier is synthetic; no test can reach a network.
//!
//! The acceptance identifiers (A01..A14) refer to the table in
//! `docs/VENUE_CASH_CACHE_IMPLEMENTATION.md`.

#![cfg(feature = "execute")]

use std::str::FromStr as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use polycopy_engine::copytrading::venue_cash_cache::{
    self, Adoption, CacheAdmission, CacheNotReady,
};
use polycopy_engine::copytrading::{open_and_migrate, persistent::cash_startup};
use polycopy_engine::venue::intl_clob::{
    AccountTrade, AccountTradeMakerFill, AccountTradeRole, AccountTradeSide, AccountTradeStatus,
    OutcomeTokenId, StrictAccountBalanceReader, StrictCollateralError, StrictPositionError,
    StrictTokenBalanceReader, StrictTradeHistoryError, StrictTradeHistoryReader,
};
use rust_decimal::Decimal;
use sqlx::{Row as _, SqlitePool};

#[path = "venue_cash_cache/complementary_maker.rs"]
mod complementary_maker;

fn d(value: &str) -> Decimal {
    value.parse().expect("decimal")
}

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

async fn temp_pool(tag: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "polycopy-venue-cash-{tag}-{}-{}.sqlite",
        std::process::id(),
        NEXT_DB.fetch_add(1, Ordering::Relaxed)
    ));
    open_and_migrate(path).await.expect("migrations must apply")
}

/// An account with the venue cash cache enabled, one leader, one BUY event
/// and one pending intent.
async fn seed(pool: &SqlitePool, enabled: bool) -> i64 {
    sqlx::query(
        "INSERT INTO accounts (id, label, signing_address, signature_type, \
         venue_cash_cache_enabled, venue_cash_cache_refresh_interval_ms, \
         venue_cash_cache_max_age_ms) \
         VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa', ?, 2000, 10000)",
    )
    .bind(if enabled { 1i64 } else { 0i64 })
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
         VALUES (1, 'synthetic-cash-key', '0xcond', '900001', 0, 'BUY', '40', '0.5', \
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
        "max_order_notional": "1000",
        "min_leader_trade_size": "0",
    });
    sqlx::query(
        "INSERT INTO copy_intents (event_id, account_id, leader_id, token_id, side, \
         config_snapshot_json, config_snapshot_hash, shard_scheme_version, lane_count, shard_id, \
         status, decision_deadline_at) \
         VALUES (?, 1, 1, '900001', 'BUY', ?, 'hash', 1, 1, 0, 'pending', '2099-01-01T00:00:00Z') \
         RETURNING id",
    )
    .bind(event_id)
    .bind(policy.to_string())
    .fetch_one(pool)
    .await
    .expect("intent")
    .get("id")
}

/// An attempt for the seeded intent, already terminal so it holds no
/// reservation.
async fn seed_attempt(pool: &SqlitePool, intent_id: i64, venue_order_id: &str) -> i64 {
    let attempt_id: i64 = sqlx::query_scalar(
        "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, \
         requested_qty, venue_order_id, created_at) \
         VALUES (?, 1, ?, 'finalized', '40', ?, '2026-01-01T00:00:00.000Z') RETURNING id",
    )
    .bind(intent_id)
    .bind(
        serde_json::json!({"order_type": "FAK", "size": "40", "buy_budget_usdc": "20"}).to_string(),
    )
    .bind(venue_order_id)
    .fetch_one(pool)
    .await
    .expect("attempt");
    sqlx::query("UPDATE copy_intents SET status = 'completed' WHERE id = ?")
        .bind(intent_id)
        .execute(pool)
        .await
        .expect("intent status");
    attempt_id
}

async fn admission(
    pool: &SqlitePool,
    account_id: i64,
    exclude_intent: Option<i64>,
    now_ms: i64,
) -> Option<CacheAdmission> {
    let mut conn = pool.acquire().await.expect("connection");
    let outcome =
        venue_cash_cache::admission_with_conn(&mut conn, account_id, exclude_intent, now_ms)
            .await
            .expect("admission");
    drop(conn);
    outcome
}

/// A venue reader that answers with fixed figures and counts its calls.
struct FixedVenue {
    balance: Decimal,
    allowance: Decimal,
    calls: std::sync::atomic::AtomicU64,
}

impl FixedVenue {
    fn new(balance: &str, allowance: &str) -> Self {
        Self {
            balance: d(balance),
            allowance: d(allowance),
            calls: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

#[async_trait::async_trait]
impl StrictTokenBalanceReader for FixedVenue {
    async fn position_for_token_strict(
        &self,
        _token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait::async_trait]
impl StrictAccountBalanceReader for FixedVenue {
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.balance)
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.allowance)
    }
}

/// A01: the mode is opt-in, and an account that never enabled it keeps the
/// previous behaviour exactly: the cache reports nothing and the caller
/// falls back to the venue read.
#[tokio::test]
async fn a01_the_mode_is_opt_in_and_absent_means_absent() {
    let pool = temp_pool("opt-in").await;
    seed(&pool, false).await;

    assert!(
        venue_cash_cache::load_settings(&pool, 1)
            .await
            .expect("settings")
            .is_none(),
        "a disabled account must report no venue cash settings at all"
    );
    let outcome = admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await;
    assert!(
        outcome.is_none(),
        "a disabled account must leave the admission path to the venue read"
    );
}

/// A01/A12: an enabled account with a fresh observation admits from the
/// snapshot, and no venue request is needed for it.
#[tokio::test]
async fn a01_an_enabled_account_admits_from_the_cached_snapshot() {
    let pool = temp_pool("enabled").await;
    seed(&pool, true).await;
    let settings = venue_cash_cache::load_settings(&pool, 1)
        .await
        .expect("settings")
        .expect("enabled");
    assert_eq!(settings.refresh_interval_ms, 2000);
    assert_eq!(settings.max_age_ms, 10000);

    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let now = chrono::Utc::now().timestamp_millis();
    let adopted = venue_cash_cache::adopt_snapshot(&pool, 1, &request, d("100"), d("100"), now)
        .await
        .expect("adopt");
    assert!(matches!(adopted, Adoption::Applied { .. }));

    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => {
            assert_eq!(view.snapshot_min, d("100"));
            assert_eq!(view.available, d("100"));
        }
        other => panic!("unexpected admission: {other:?}"),
    }
}

/// A02: the issued sequence, not the applied one, is the floor.
///
/// A request that was issued before a spend was recorded must never retire
/// that spend, even when its response arrives afterwards.
#[tokio::test]
async fn a02_an_in_flight_request_cannot_retire_a_newer_spend() {
    let pool = temp_pool("issued-vs-applied").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-one").await;

    // Sequence 1 is issued and stays in flight.
    let first = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");

    // While it is in flight, the spend is recorded and confirmed.
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-one"),
        d("20"),
        d("0"),
    )
    .await
    .expect("spend");
    venue_cash_cache::record_confirmation_with_conn(&mut conn, 1, attempt_id, d("20"), 1)
        .await
        .expect("confirmation");
    drop(conn);

    let floor: i64 = sqlx::query_scalar(
        "SELECT retire_seq_floor FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("floor");
    assert!(
        floor >= first.seq,
        "the spend must record the highest issued sequence as its floor: {floor} vs {}",
        first.seq
    );

    // The in-flight response now arrives. It was issued before the spend was
    // recorded, so it must not retire it.
    let now = chrono::Utc::now().timestamp_millis();
    venue_cash_cache::adopt_snapshot(&pool, 1, &first, d("80"), d("80"), now)
        .await
        .expect("adopt");
    let covered: String = sqlx::query_scalar(
        "SELECT covered_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("covered");
    assert_eq!(
        covered, "0",
        "a snapshot issued before the spend cannot retire it"
    );

    // A newer request, issued after the confirmation, may retire it.
    let second = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let adopted = venue_cash_cache::adopt_snapshot(&pool, 1, &second, d("80"), d("80"), now)
        .await
        .expect("adopt");
    assert!(
        matches!(adopted, Adoption::Applied { retired_usdc } if retired_usdc == d("20")),
        "a later snapshot must retire exactly the confirmed amount"
    );
    let covered: String = sqlx::query_scalar(
        "SELECT covered_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("covered");
    assert_eq!(covered, "20");
}

/// A02: an older response must never replace a newer observation, and it must
/// never resurrect authority.
#[tokio::test]
async fn a02_an_older_response_cannot_replace_a_newer_observation() {
    let pool = temp_pool("out-of-order").await;
    seed(&pool, true).await;
    let earlier = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let later = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let now = chrono::Utc::now().timestamp_millis();
    venue_cash_cache::adopt_snapshot(&pool, 1, &later, d("90"), d("90"), now)
        .await
        .expect("adopt");

    let outcome = venue_cash_cache::adopt_snapshot(&pool, 1, &earlier, d("10"), d("10"), now)
        .await
        .expect("adopt");
    assert!(
        matches!(outcome, Adoption::Rejected(_)),
        "an older response must be refused, not applied"
    );
    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => {
            assert_eq!(
                view.snapshot_min,
                d("90"),
                "the newer observation must survive an older reply"
            );
        }
        other => panic!("unexpected admission: {other:?}"),
    }
}

/// A03: the pending amount protects the request-overlap window, and an
/// eligible post-confirmation snapshot retires exactly the confirmed 20.
#[tokio::test]
async fn a03_a_confirmed_spend_is_held_then_retired_by_an_eligible_snapshot() {
    let pool = temp_pool("a03").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-a03").await;

    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let now = chrono::Utc::now().timestamp_millis();
    venue_cash_cache::adopt_snapshot(&pool, 1, &request, d("100"), d("100"), now)
        .await
        .expect("adopt");

    // A confirmed BUY of 20 is recorded and confirmed.
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a03"),
        d("20"),
        d("0"),
    )
    .await
    .expect("spend");
    venue_cash_cache::record_confirmation_with_conn(&mut conn, 1, attempt_id, d("20"), 1)
        .await
        .expect("confirmation");
    drop(conn);

    // The snapshot that is already adopted was issued before the
    // confirmation, so the 20 stays held.
    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => {
            assert_eq!(view.available, d("80"), "the pending 20 must be held");
        }
        other => panic!("unexpected admission: {other:?}"),
    }

    // An eligible snapshot shows 80 and retires the covered 20.
    let next = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &next, d("80"), d("80"), now)
        .await
        .expect("adopt");
    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => {
            assert_eq!(
                view.available,
                d("80"),
                "the covered 20 must be retired exactly once, leaving 80 and not 100 or 60"
            );
        }
        other => panic!("unexpected admission: {other:?}"),
    }

    // Repeating the adoption and the receipt changes nothing.
    venue_cash_cache::adopt_snapshot(&pool, 1, &next, d("80"), d("80"), now)
        .await
        .expect("repeat adopt");
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a03"),
        d("0"),
        d("0"),
    )
    .await
    .expect("repeat spend");
    venue_cash_cache::record_confirmation_with_conn(&mut conn, 1, attempt_id, d("20"), 1)
        .await
        .expect("repeat confirmation");
    drop(conn);
    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => assert_eq!(view.available, d("80")),
        other => panic!("unexpected admission: {other:?}"),
    }
}

/// A04: only an authenticated, exact-order, CONFIRMED trade confirms a
/// deduction. Every other status, and every foreign or missing trade, leaves
/// the money held.
#[tokio::test]
async fn a04_only_a_confirmed_exact_order_trade_confirms_a_deduction() {
    let pool = temp_pool("a04").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-a04").await;
    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let now = chrono::Utc::now().timestamp_millis();
    venue_cash_cache::adopt_snapshot(&pool, 1, &request, d("100"), d("100"), now)
        .await
        .expect("adopt");

    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a04"),
        d("20"),
        d("0"),
    )
    .await
    .expect("spend");
    drop(conn);

    let token = OutcomeTokenId::from_str("900001").expect("token");
    let taker_trade = |status| AccountTrade {
        trade_id: "trade-1".into(),
        taker_order_id: "order-a04".into(),
        token_id: token.clone(),
        side: AccountTradeSide::Buy,
        price: d("0.5"),
        size: d("40"),
        match_time: chrono::Utc::now(),
        role: AccountTradeRole::Taker,
        status,
        maker_orders: Vec::new(),
    };

    for status in [
        AccountTradeStatus::Matched,
        AccountTradeStatus::Mined,
        AccountTradeStatus::Retrying,
        AccountTradeStatus::Failed,
        AccountTradeStatus::Unknown,
    ] {
        let evaluated = venue_cash_cache::worker::evaluate_trade_confirmation(
            &[taker_trade(status)],
            "order-a04",
            AccountTradeSide::Buy,
        );
        assert!(
            !matches!(
                evaluated,
                venue_cash_cache::worker::TradeConfirmation::Confirmed { .. }
            ),
            "{status:?} must not confirm a deduction"
        );
    }

    // A foreign trade (another order) and a missing trade confirm nothing.
    let foreign = AccountTrade {
        taker_order_id: "someone-else".into(),
        ..taker_trade(AccountTradeStatus::Confirmed)
    };
    assert!(!matches!(
        venue_cash_cache::worker::evaluate_trade_confirmation(
            &[foreign],
            "order-a04",
            AccountTradeSide::Buy
        ),
        venue_cash_cache::worker::TradeConfirmation::Confirmed { .. }
    ));
    assert!(!matches!(
        venue_cash_cache::worker::evaluate_trade_confirmation(
            &[],
            "order-a04",
            AccountTradeSide::Buy
        ),
        venue_cash_cache::worker::TradeConfirmation::Confirmed { .. }
    ));

    // A confirmed exact-order trade does confirm.
    let confirmed = venue_cash_cache::worker::evaluate_trade_confirmation(
        &[taker_trade(AccountTradeStatus::Confirmed)],
        "order-a04",
        AccountTradeSide::Buy,
    );
    let venue_cash_cache::worker::TradeConfirmation::Confirmed { principal, members } = confirmed
    else {
        panic!("a confirmed exact-order trade must confirm");
    };
    assert_eq!(members, 1);
    assert_eq!(principal, d("20"));

    // The confirmation still needs an eligible snapshot before the money is
    // released.
    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => assert_eq!(view.available, d("80")),
        other => panic!("unexpected admission: {other:?}"),
    }
}

/// A04: several confirmed members of one order must cover the whole order
/// before the deduction is fully confirmed.
#[tokio::test]
async fn a04_several_confirmed_members_must_cover_the_whole_order() {
    let pool = temp_pool("a04-members").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "maker-a04").await;
    let token = OutcomeTokenId::from_str("900001").expect("token");
    let maker_trade = |id: &str, qty: &str| AccountTrade {
        trade_id: id.into(),
        taker_order_id: "other-taker".into(),
        token_id: token.clone(),
        side: AccountTradeSide::Buy,
        price: d("0.5"),
        size: d("40"),
        match_time: chrono::Utc::now(),
        role: AccountTradeRole::Maker,
        status: AccountTradeStatus::Confirmed,
        maker_orders: vec![AccountTradeMakerFill {
            order_id: "maker-a04".into(),
            asset_id: token.clone(),
            matched_amount: d(qty),
            price: d("0.5"),
            side: AccountTradeSide::Buy,
        }],
    };

    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("maker-a04"),
        d("40"),
        d("0"),
    )
    .await
    .expect("spend");
    drop(conn);

    let evaluated = venue_cash_cache::worker::evaluate_trade_confirmation(
        &[maker_trade("t1", "40"), maker_trade("t2", "40")],
        "maker-a04",
        AccountTradeSide::Buy,
    );
    let venue_cash_cache::worker::TradeConfirmation::Confirmed { principal, members } = evaluated
    else {
        panic!("confirmed members must confirm");
    };
    assert_eq!(members, 2);
    assert_eq!(
        principal,
        d("40"),
        "two confirmed members of 40 shares each cover 40 USDC at 0.5"
    );
}

/// A05: a partial cumulative spend is retired in parts. An older callback is
/// a no-op and a later increase stays held.
#[tokio::test]
async fn a05_a_partial_cumulative_spend_is_retired_in_parts() {
    let pool = temp_pool("a05").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-a05").await;
    let now = chrono::Utc::now().timestamp_millis();

    let first = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &first, d("100"), d("100"), now)
        .await
        .expect("adopt");

    // The first 10 is recorded and confirmed.
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a05"),
        d("10"),
        d("0"),
    )
    .await
    .expect("spend");
    venue_cash_cache::record_confirmation_with_conn(&mut conn, 1, attempt_id, d("10"), 1)
        .await
        .expect("confirmation");
    drop(conn);

    let second = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &second, d("90"), d("90"), now)
        .await
        .expect("adopt");
    let covered: String = sqlx::query_scalar(
        "SELECT covered_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("covered");
    assert_eq!(covered, "10", "only the confirmed 10 may be retired");

    // The cumulative spend grows to 20, but the new 10 is not confirmed
    // yet. An older confirmation is a no-op: it must not lower the confirmed
    // amount and it must not retire the new 10 either.
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a05"),
        d("10"),
        d("0"),
    )
    .await
    .expect("spend");
    venue_cash_cache::record_confirmation_with_conn(&mut conn, 1, attempt_id, d("10"), 1)
        .await
        .expect("stale confirmation");
    drop(conn);
    let confirmed: String = sqlx::query_scalar(
        "SELECT confirmed_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("confirmed");
    assert_eq!(
        confirmed, "10",
        "an older confirmation must not lower the amount"
    );

    // A later snapshot cannot retire the unconfirmed 10.
    let third = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &third, d("80"), d("80"), now)
        .await
        .expect("adopt");
    let covered: String = sqlx::query_scalar(
        "SELECT covered_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("covered");
    assert_eq!(covered, "10", "the later 10 must remain held");

    // Only the new confirmation, followed by a snapshot issued after it,
    // releases the rest.
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_confirmation_with_conn(&mut conn, 1, attempt_id, d("20"), 2)
        .await
        .expect("confirmation");
    drop(conn);

    // An older callback arriving afterwards is still a no-op: it must never
    // lower the confirmed amount.
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_confirmation_with_conn(&mut conn, 1, attempt_id, d("10"), 1)
        .await
        .expect("late stale confirmation");
    drop(conn);
    let confirmed: String = sqlx::query_scalar(
        "SELECT confirmed_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("confirmed");
    assert_eq!(
        confirmed, "20",
        "an older confirmation must not lower the confirmed amount"
    );
    let fourth = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &fourth, d("80"), d("80"), now)
        .await
        .expect("adopt");
    let covered: String = sqlx::query_scalar(
        "SELECT covered_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("covered");
    assert_eq!(covered, "20", "the confirmed remainder may now be retired");
}

/// A06: two intents of one account hold their money together; the combined
/// claim can never exceed what the snapshot allows.
#[tokio::test]
async fn a06_two_intents_never_claim_more_than_the_account_has() {
    let pool = temp_pool("a06").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-a06").await;

    // A second, still active intent of the same account, on its own token.
    let second_event: i64 = sqlx::query_scalar(
        "INSERT INTO leader_events (leader_id, canonical_event_key, condition_id, token_id, \
         outcome_index, side, size, price, occurred_at, observed_at) \
         VALUES (1, 'synthetic-cash-key-2', '0xcond', '900002', 0, 'BUY', '10', '0.5', \
         '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z') RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .expect("second event");
    sqlx::query(
        "INSERT INTO copy_intents (event_id, account_id, leader_id, token_id, side, \
         config_snapshot_json, config_snapshot_hash, shard_scheme_version, lane_count, shard_id, \
         status, decision_deadline_at, planned_qty, planned_price, planned_notional_usdc, \
         planned_fee_usdc, reserved_qty) \
         SELECT ?, account_id, leader_id, '900002', 'BUY', config_snapshot_json, \
         config_snapshot_hash, shard_scheme_version, lane_count, shard_id, 'in_progress', \
         '2099-01-01T00:00:00Z', '10', '0.5', '5', '0', '10' FROM copy_intents WHERE id = ?",
    )
    .bind(second_event)
    .bind(intent_id)
    .execute(&pool)
    .await
    .expect("second intent");

    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let now = chrono::Utc::now().timestamp_millis();
    venue_cash_cache::adopt_snapshot(&pool, 1, &request, d("30"), d("30"), now)
        .await
        .expect("adopt");

    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a06"),
        d("20"),
        d("0"),
    )
    .await
    .expect("spend");
    drop(conn);

    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => {
            // The active intent holds 5 (its reservation) and the terminal
            // attempt holds its 20 of uncovered spend. 30 - 25 = 5.
            assert_eq!(view.held, d("25"));
            assert_eq!(view.available, d("5"));
        }
        other => panic!("unexpected admission: {other:?}"),
    }
}

/// A07: a failure between the observation write and the commit changes
/// neither the observation nor the pending amounts.
#[tokio::test]
async fn a07_a_failed_adoption_changes_neither_the_snapshot_nor_the_spends() {
    let pool = temp_pool("a07").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-a07").await;
    let now = chrono::Utc::now().timestamp_millis();

    let first = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &first, d("100"), d("100"), now)
        .await
        .expect("adopt");

    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a07"),
        d("20"),
        d("0"),
    )
    .await
    .expect("spend");
    venue_cash_cache::record_confirmation_with_conn(&mut conn, 1, attempt_id, d("20"), 1)
        .await
        .expect("confirmation");
    drop(conn);

    // An observation that is refused because it is too old leaves everything
    // as it was.
    let stale = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let outcome =
        venue_cash_cache::adopt_snapshot(&pool, 1, &stale, d("80"), d("80"), now + 60_000)
            .await
            .expect("adopt");
    assert!(
        matches!(outcome, Adoption::Rejected(_)),
        "an observation older than the maximum age must be refused"
    );
    let balance: String = sqlx::query_scalar(
        "SELECT observed_balance FROM venue_cash_cache_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("balance");
    assert_eq!(balance, "100", "the old observation must survive");
    let covered: String = sqlx::query_scalar(
        "SELECT covered_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("covered");
    assert_eq!(covered, "0", "the pending spend must survive");
}

/// A08: a restart invalidates the previous process's cached observation while
/// every pending amount and watermark survives.
#[tokio::test]
async fn a08_a_restart_invalidates_the_cache_but_keeps_every_hold() {
    let pool = temp_pool("a08").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-a08").await;
    let now = chrono::Utc::now().timestamp_millis();

    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &request, d("100"), d("100"), now)
        .await
        .expect("adopt");
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a08"),
        d("20"),
        d("0"),
    )
    .await
    .expect("spend");
    drop(conn);

    // The restart.
    venue_cash_cache::invalidate_after_restart(&pool, 1)
        .await
        .expect("invalidate");

    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::NotReady(CacheNotReady::ProcessChanged) => {}
        other => panic!("a restart must invalidate the previous observation: {other:?}"),
    }
    let pending: String = sqlx::query_scalar(
        "SELECT principal_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("pending");
    assert_eq!(pending, "20", "the pending amount must survive the restart");
    let issued: i64 = sqlx::query_scalar(
        "SELECT last_issued_seq FROM venue_cash_cache_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("issued");
    assert!(issued > 0, "the request sequence must survive the restart");
}

/// A09: the durable cutover separates a replayed pre-mode receipt from a
/// genuinely increased late fact.
#[tokio::test]
async fn a09_the_cutover_separates_a_replay_from_a_later_increase() {
    let pool = temp_pool("a09").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-a09").await;

    // The mode is enabled now: the cutover is stamped.
    venue_cash_cache::bootstrap(&pool, 1, chrono::Utc::now().timestamp_millis())
        .await
        .expect("bootstrap");
    let cutover: i64 =
        sqlx::query_scalar("SELECT cutover_at_ms FROM venue_cash_cache_state WHERE account_id = 1")
            .fetch_one(&pool)
            .await
            .expect("cutover");
    assert!(cutover > 0, "the cutover must be durable");

    sqlx::query("UPDATE copy_intents SET planned_fee_usdc='1' WHERE id=?")
        .bind(intent_id)
        .execute(&pool)
        .await
        .unwrap();
    for (qty, principal, accounted) in [("40", "20", "40"), ("60", "30", "40"), ("60", "30", "60")]
    {
        let receipt = polycopy_engine::venue::OrderReceipt::new(d("60"), d("60"), d(qty), d("0"))
            .unwrap()
            .with_executed_principal(d(principal))
            .unwrap();
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        venue_cash_cache::record_receipt_spend_with_conn(
            &mut tx,
            intent_id,
            attempt_id,
            &receipt,
            d(accounted),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        if qty == "40" {
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM venue_cash_pending_spends")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(count, 0, "pre-cutover replay creates no debit");
        }
    }
    let (principal, fee): (String, String) = sqlx::query_as(
        "SELECT principal_usdc,fee_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        (d(&principal), d(&fee)),
        (d("10"), d("0")),
        "only the new cumulative cash delta is recorded"
    );
}

/// A10: a stale cache refuses admission instead of falling back to a venue
/// request, and it says why.
#[tokio::test]
async fn a10_a_stale_cache_refuses_and_never_falls_back_to_the_venue() {
    let pool = temp_pool("a10").await;
    seed(&pool, true).await;
    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    let now = chrono::Utc::now().timestamp_millis();
    venue_cash_cache::adopt_snapshot(&pool, 1, &request, d("100"), d("100"), now)
        .await
        .expect("adopt");

    // Still fresh.
    assert!(matches!(
        admission(&pool, 1, None, now).await.expect("admission"),
        CacheAdmission::Ready(_)
    ));
    // Past the maximum age.
    match admission(&pool, 1, None, now + 60_000)
        .await
        .expect("admission")
    {
        CacheAdmission::NotReady(CacheNotReady::Stale) => {}
        other => panic!("a stale cache must refuse: {other:?}"),
    }
}

/// A11: a manual withdrawal lowers the future availability through the
/// snapshot alone, and a deposit is credited exactly once.
#[tokio::test]
async fn a11_manual_activity_is_reflected_by_the_snapshot_alone() {
    let pool = temp_pool("a11").await;
    seed(&pool, true).await;
    let now = chrono::Utc::now().timestamp_millis();

    let first = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &first, d("100"), d("100"), now)
        .await
        .expect("adopt");

    // A manual withdrawal of 30 shows up in the next snapshot.
    let second = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &second, d("70"), d("70"), now)
        .await
        .expect("adopt");
    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => assert_eq!(view.available, d("70")),
        other => panic!("unexpected admission: {other:?}"),
    }

    // A deposit is credited once, through the snapshot, and never on top of
    // a local credit.
    let third = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .expect("issue");
    venue_cash_cache::adopt_snapshot(&pool, 1, &third, d("120"), d("120"), now)
        .await
        .expect("adopt");
    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => assert_eq!(view.available, d("120")),
        other => panic!("unexpected admission: {other:?}"),
    }
}

/// A14: one background refresh makes exactly one venue request and adopts
/// exactly one observation. The hot path makes none.
#[tokio::test]
async fn a14_the_background_worker_makes_one_bounded_request_per_pass() {
    let pool = temp_pool("a14").await;
    seed(&pool, true).await;
    let venue = Arc::new(FixedVenue::new("100", "100"));
    let now = chrono::Utc::now().timestamp_millis();

    venue_cash_cache::worker::refresh_once(&pool, 1, venue.as_ref())
        .await
        .expect("refresh");
    assert_eq!(
        venue.calls.load(Ordering::SeqCst),
        2,
        "one snapshot is one balance read and one allowance read"
    );
    match admission(&pool, 1, None, now).await.expect("admission") {
        CacheAdmission::Ready(view) => assert_eq!(view.available, d("100")),
        other => panic!("unexpected admission: {other:?}"),
    }
}

/// A04: a trade-history read that fails is not an empty history and confirms
/// nothing.
struct FailingHistory;

#[async_trait::async_trait]
impl StrictTradeHistoryReader for FailingHistory {
    async fn trades_for_token_between(
        &self,
        _token_id: &OutcomeTokenId,
        _after: chrono::DateTime<chrono::Utc>,
        _before: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Err(StrictTradeHistoryError::InvalidWindow)
    }
}

#[tokio::test]
async fn a04_a_failing_trade_history_confirms_nothing() {
    let pool = temp_pool("a04-failing").await;
    let intent_id = seed(&pool, true).await;
    let attempt_id = seed_attempt(&pool, intent_id, "order-a04-fail").await;
    let mut conn = pool.acquire().await.expect("connection");
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt_id,
        intent_id,
        Some("order-a04-fail"),
        d("20"),
        d("0"),
    )
    .await
    .expect("spend");
    drop(conn);

    let confirmed = venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &FailingHistory)
        .await
        .expect("confirmation pass");
    assert_eq!(confirmed, 0, "a failed history read confirms nothing");
    let confirmed_amount: String = sqlx::query_scalar(
        "SELECT confirmed_usdc FROM venue_cash_pending_spends WHERE attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&pool)
    .await
    .expect("confirmed");
    assert_eq!(confirmed_amount, "0");
    let held: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM venue_cash_pending_spends WHERE covered_usdc = '0'",
    )
    .fetch_one(&pool)
    .await
    .expect("held");
    assert_eq!(held, 1, "the money stays held without a confirmation");
}

#[tokio::test]
async fn review_restart_issued_request_does_not_reauthorize_old_balance() {
    let pool = temp_pool("review-restart").await;
    seed(&pool, true).await;
    let old = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    venue_cash_cache::adopt_snapshot(&pool, 1, &old, d("100"), d("100"), old.issued_at_ms)
        .await
        .unwrap();
    venue_cash_cache::invalidate_after_restart(&pool, 1)
        .await
        .unwrap();
    let fresh = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    assert!(
        matches!(
            admission(&pool, 1, None, fresh.issued_at_ms).await,
            Some(CacheAdmission::NotReady(_))
        ),
        "issuing HTTP is not a fresh balance"
    );
    assert!(matches!(
        venue_cash_cache::adopt_snapshot(&pool, 1, &old, d("100"), d("100"), fresh.issued_at_ms)
            .await
            .unwrap(),
        Adoption::Rejected(_)
    ));
    venue_cash_cache::adopt_snapshot(&pool, 1, &fresh, d("80"), d("80"), fresh.issued_at_ms)
        .await
        .unwrap();
    assert!(matches!(
        admission(&pool, 1, None, fresh.issued_at_ms).await,
        Some(CacheAdmission::Ready(_))
    ));
}

#[tokio::test]
async fn review_receipt_cumulative_money_survives_replay_and_fee_increase() {
    let mut pool = temp_pool("review-money").await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "review-order").await;
    sqlx::query("UPDATE copy_intents SET planned_price='0.6', planned_fee_usdc='1' WHERE id=?")
        .bind(intent)
        .execute(&pool)
        .await
        .unwrap();
    for (qty, principal, accounted) in [("10", "4", "0"), ("20", "10", "10"), ("20", "10", "20")] {
        let receipt = polycopy_engine::venue::OrderReceipt::new(d("20"), d("20"), d(qty), d("0"))
            .unwrap()
            .with_executed_principal(d(principal))
            .unwrap();
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        venue_cash_cache::record_receipt_spend_with_conn(
            &mut tx,
            intent,
            attempt,
            &receipt,
            d(accounted),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let (principal, fee): (String, String) = sqlx::query_as(
        "SELECT principal_usdc,fee_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        (d(&principal), d(&fee)),
        (d("10"), d("1")),
        "cash uses cumulative money, not share-proportional deltas"
    );
    let path: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(&pool)
            .await
            .unwrap();
    pool.close().await;
    pool = open_and_migrate(path).await.unwrap();
    venue_cash_cache::invalidate_after_restart(&pool, 1)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET planned_fee_usdc='2' WHERE id=?")
        .bind(intent)
        .execute(&pool)
        .await
        .unwrap();
    let receipt = polycopy_engine::venue::OrderReceipt::new(d("20"), d("20"), d("20"), d("0"))
        .unwrap()
        .with_executed_principal(d("10"))
        .unwrap();
    for rollback in [true, false, false] {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        venue_cash_cache::record_receipt_spend_with_conn(
            &mut tx,
            intent,
            attempt,
            &receipt,
            d("20"),
        )
        .await
        .unwrap();
        if rollback {
            tx.rollback().await.unwrap();
            let fee: String = sqlx::query_scalar(
                "SELECT fee FROM venue_cash_receipt_watermarks WHERE attempt_id=?",
            )
            .bind(attempt)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                d(&fee),
                d("1"),
                "rollback must restore the replay watermark too"
            );
        } else {
            tx.commit().await.unwrap();
        }
    }
    let fee: String =
        sqlx::query_scalar("SELECT fee_usdc FROM venue_cash_pending_spends WHERE attempt_id=?")
            .bind(attempt)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(d(&fee), d("2"));
}

#[test]
fn review_duplicate_trade_members_are_not_double_confirmation() {
    let trade = AccountTrade {
        trade_id: "review-trade".into(),
        taker_order_id: "review-order".into(),
        token_id: OutcomeTokenId::from_str("900001").unwrap(),
        side: AccountTradeSide::Buy,
        price: d("0.5"),
        size: d("10"),
        match_time: chrono::Utc::now(),
        role: AccountTradeRole::Taker,
        status: AccountTradeStatus::Confirmed,
        maker_orders: vec![],
    };
    let result = venue_cash_cache::worker::evaluate_trade_confirmation(
        &[trade.clone(), trade.clone()],
        "review-order",
        AccountTradeSide::Buy,
    );
    assert_eq!(
        result,
        venue_cash_cache::worker::TradeConfirmation::Confirmed {
            principal: d("5"),
            members: 1
        }
    );
    let failed = AccountTrade {
        status: AccountTradeStatus::Failed,
        ..trade.clone()
    };
    assert!(
        !matches!(
            venue_cash_cache::worker::evaluate_trade_confirmation(
                &[trade, failed],
                "review-order",
                AccountTradeSide::Buy
            ),
            venue_cash_cache::worker::TradeConfirmation::Confirmed { .. }
        ),
        "conflicting duplicate evidence must not retire cash"
    );
}

#[tokio::test]
async fn review_uncertain_attempt_keeps_cash_when_intent_needs_reconcile() {
    let pool = temp_pool("review-uncertain").await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "uncertain-review-order").await;
    sqlx::query("UPDATE copy_intents SET status='needs_reconcile', reserved_qty='40', planned_price='0.5', planned_notional_usdc='20', planned_fee_usdc='1' WHERE id=?")
        .bind(intent).execute(&pool).await.unwrap();
    sqlx::query("UPDATE order_attempts SET status='uncertain' WHERE id=?")
        .bind(attempt)
        .execute(&pool)
        .await
        .unwrap();
    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    venue_cash_cache::adopt_snapshot(&pool, 1, &request, d("100"), d("100"), request.issued_at_ms)
        .await
        .unwrap();
    let Some(CacheAdmission::Ready(view)) = admission(&pool, 1, None, request.issued_at_ms).await
    else {
        panic!("ready")
    };
    assert_eq!(
        view.available,
        d("79"),
        "uncertain submission is still a fee-inclusive cash obligation"
    );
}

#[tokio::test]
async fn review_legacy_older_partial_replay_cannot_lower_cash_baseline() {
    let pool = temp_pool("review-legacy-replay").await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "review-legacy-order").await;
    for (qty, principal) in [("10", "4"), ("20", "10"), ("20", "10")] {
        let receipt = polycopy_engine::venue::OrderReceipt::new(d("20"), d("20"), d(qty), d("0"))
            .unwrap()
            .with_executed_principal(d(principal))
            .unwrap();
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        venue_cash_cache::record_receipt_spend_with_conn(
            &mut tx,
            intent,
            attempt,
            &receipt,
            d("20"),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM venue_cash_pending_spends")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "legacy partial then full replay must not recreate covered cash"
    );
}

struct ReviewHistory(Vec<AccountTrade>);
#[async_trait::async_trait]
impl StrictTradeHistoryReader for ReviewHistory {
    async fn trades_for_token_between(
        &self,
        _: &OutcomeTokenId,
        _: chrono::DateTime<chrono::Utc>,
        _: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Ok(self.0.clone())
    }
    async fn trades_between_unfiltered(
        &self,
        _: &OutcomeTokenId,
        _: chrono::DateTime<chrono::Utc>,
        _: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Ok(self.0.clone())
    }
}
fn review_trade(order: &str, price: &str, qty: &str) -> AccountTrade {
    AccountTrade {
        trade_id: format!("trade-{order}"),
        taker_order_id: order.into(),
        token_id: OutcomeTokenId::from_str("900001").unwrap(),
        side: AccountTradeSide::Buy,
        price: d(price),
        size: d(qty),
        match_time: chrono::Utc::now(),
        role: AccountTradeRole::Taker,
        status: AccountTradeStatus::Confirmed,
        maker_orders: vec![],
    }
}
#[tokio::test]
async fn fix_confirmation_queue_rotates_past_sixteen_unresolved_orders_after_reopen() {
    let mut pool = temp_pool("fair-queue").await;
    let intent = seed(&pool, true).await;
    venue_cash_cache::bootstrap(&pool, 1, chrono::Utc::now().timestamp_millis())
        .await
        .unwrap();
    for i in 1..=17 {
        let id:i64=sqlx::query_scalar("INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,venue_order_id) VALUES(?,?,'{}','finalized','40',?) RETURNING id")
            .bind(intent).bind(i).bind(format!("queue-{i}")).fetch_one(&pool).await.unwrap();
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        venue_cash_cache::record_spend_with_conn(
            &mut tx,
            1,
            id,
            intent,
            Some(&format!("queue-{i}")),
            d("20"),
            d("1"),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let history = ReviewHistory(vec![review_trade("queue-17", "0.5", "40")]);
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    let path: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(&pool)
            .await
            .unwrap();
    pool.close().await;
    pool = open_and_migrate(path).await.unwrap();
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    let value: String = sqlx::query_scalar(
        "SELECT confirmed_usdc FROM venue_cash_pending_spends WHERE venue_order_id='queue-17'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        d(&value),
        d("20"),
        "unknown fees and missing history must not starve later orders"
    );
    let held: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM venue_cash_pending_spends WHERE covered_usdc='0'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(held, 17, "rotating the queue releases no cash");
}
#[tokio::test]
async fn fix_maker_receipt_uses_its_signed_attempt_price() {
    let pool = temp_pool("maker-signed").await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "maker-signed").await;
    sqlx::query("UPDATE copy_intents SET planned_price='0.51',execution_price_usdc='0.49',planned_fee_usdc='0' WHERE id=?").bind(intent).execute(&pool).await.unwrap();
    sqlx::query("UPDATE order_attempts SET envelope_json=? WHERE id=?")
        .bind(r#"{"order_type":"GTD","price":"0.48"}"#)
        .bind(attempt)
        .execute(&pool)
        .await
        .unwrap();
    let receipt =
        polycopy_engine::venue::OrderReceipt::new(d("40"), d("40"), d("40"), d("0")).unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    venue_cash_cache::record_receipt_spend_with_conn(&mut tx, intent, attempt, &receipt, d("0"))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let principal: String = sqlx::query_scalar(
        "SELECT principal_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(d(&principal), d("19.2"));
    let maker_trade = AccountTrade {
        role: AccountTradeRole::Maker,
        side: AccountTradeSide::Sell,
        maker_orders: vec![AccountTradeMakerFill {
            order_id: "maker-signed".into(),
            asset_id: OutcomeTokenId::from_str("900001").unwrap(),
            side: AccountTradeSide::Buy,
            price: d("0.48"),
            matched_amount: d("40"),
        }],
        ..review_trade("counterparty-order", "0.48", "40")
    };
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &ReviewHistory(vec![maker_trade]))
        .await
        .unwrap();
    let confirmed: String = sqlx::query_scalar(
        "SELECT confirmed_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        d(&confirmed),
        d("19.2"),
        "maker confirmation uses the member side, not the taker aggregate side"
    );
}
#[tokio::test]
async fn fix_confirmed_fak_fee_retires_only_with_later_snapshot() {
    let pool = temp_pool("confirmed-fee").await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "fee-order").await;
    sqlx::query("UPDATE copy_intents SET planned_price='0.5', planned_fee_usdc='2',taker_fee_rate='0.1',taker_fee_exponent=1 WHERE id=?").bind(intent).execute(&pool).await.unwrap();
    let receipt = polycopy_engine::venue::OrderReceipt::new(d("40"), d("40"), d("40"), d("0"))
        .unwrap()
        .with_executed_principal(d("20"))
        .unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    venue_cash_cache::record_receipt_spend_with_conn(&mut tx, intent, attempt, &receipt, d("0"))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let before = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    let history = ReviewHistory(vec![review_trade("fee-order", "0.5", "40")]);
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    let (fee, confirmed): (String, String) = sqlx::query_as(
        "SELECT fee_usdc,confirmed_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        d(&fee),
        d("1"),
        "actual computed fee, not the reservation ceiling"
    );
    assert_eq!(
        d(&confirmed),
        d("21"),
        "confirmed exact fills cover principal plus computed fee"
    );
    venue_cash_cache::adopt_snapshot(
        &pool,
        1,
        &before,
        d("79"),
        d("79"),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    let covered: String =
        sqlx::query_scalar("SELECT covered_usdc FROM venue_cash_pending_spends WHERE attempt_id=?")
            .bind(attempt)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(d(&covered), d("0"));
    let after = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    venue_cash_cache::adopt_snapshot(
        &pool,
        1,
        &after,
        d("79"),
        d("79"),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    let Some(CacheAdmission::Ready(view)) =
        admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await
    else {
        panic!("ready")
    };
    assert_eq!(view.available, d("79"));
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    venue_cash_cache::record_receipt_spend_with_conn(&mut tx, intent, attempt, &receipt, d("40"))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let Some(CacheAdmission::Ready(view)) =
        admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await
    else {
        panic!("ready")
    };
    assert_eq!(view.available, d("79"));
}

#[tokio::test]
async fn fee_confirmation_is_partial_idempotent_and_atomic() {
    let pool = temp_pool("partial-fee").await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "partial-fee").await;
    sqlx::query("UPDATE copy_intents SET taker_fee_rate='0.1',taker_fee_exponent=1 WHERE id=?")
        .bind(intent)
        .execute(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    venue_cash_cache::record_spend_with_conn(
        &mut tx,
        1,
        attempt,
        intent,
        Some("partial-fee"),
        d("20"),
        d("1"),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let first = review_trade("partial-fee", "0.5", "20");
    let second = AccountTrade {
        trade_id: "partial-second".into(),
        status: AccountTradeStatus::Matched,
        ..first.clone()
    };
    let partial = ReviewHistory(vec![first.clone(), first.clone(), second.clone()]);
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &partial)
        .await
        .unwrap();
    let confirmed: String = sqlx::query_scalar(
        "SELECT confirmed_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        d(&confirmed),
        d("10.5"),
        "duplicates and unconfirmed members cannot contribute fees"
    );
    let complete = ReviewHistory(vec![
        first,
        AccountTrade {
            status: AccountTradeStatus::Confirmed,
            ..second
        },
    ]);
    sqlx::query("CREATE TRIGGER fail_fee_confirmation BEFORE UPDATE OF confirmed_usdc ON venue_cash_pending_spends BEGIN SELECT RAISE(ABORT,'injected fee confirmation failure'); END").execute(&pool).await.unwrap();
    assert!(
        venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &complete)
            .await
            .is_err()
    );
    let state: (String, String) = sqlx::query_as(
        "SELECT confirmed_usdc,covered_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((d(&state.0), d(&state.1)), (d("10.5"), d("0")));
    sqlx::query("DROP TRIGGER fail_fee_confirmation")
        .execute(&pool)
        .await
        .unwrap();
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &complete)
        .await
        .unwrap();
    let confirmed: String = sqlx::query_scalar(
        "SELECT confirmed_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(d(&confirmed), d("21"));
}

#[tokio::test]
async fn unknown_fee_policy_never_retires_the_fee_ceiling() {
    let pool = temp_pool("unknown-fee").await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "unknown-fee").await;
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    venue_cash_cache::record_spend_with_conn(
        &mut tx,
        1,
        attempt,
        intent,
        Some("unknown-fee"),
        d("20"),
        d("2"),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let history = ReviewHistory(vec![review_trade("unknown-fee", "0.5", "40")]);
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    venue_cash_cache::adopt_snapshot(
        &pool,
        1,
        &request,
        d("79"),
        d("79"),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    let Some(CacheAdmission::Ready(view)) =
        admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await
    else {
        panic!("ready")
    };
    assert_eq!(view.held, d("2"));
    assert_eq!(view.available, d("77"));
}

/// The background refresh must keep working while the fuse is paused, so an
/// owner can start the engine with the fuse paused and see a healthy cache
/// before resuming trading. The worker never consults the fuse, refreshes on
/// demand only, and an idle account makes no further venue calls.
#[tokio::test]
async fn worker_refreshes_on_demand_while_the_fuse_is_paused() {
    let pool = temp_pool("fuse-paused").await;
    seed(&pool, true).await;
    polycopy_engine::copytrading::pause_persistent_fuse(&pool, 1, "paused for test", "test")
        .await
        .expect("pause");
    let venue = Arc::new(FixedVenue::new("100", "100"));
    let settings = venue_cash_cache::resolve_settings(Some(50), Some(10_000)).expect("settings");
    let worker =
        venue_cash_cache::worker::spawn_venue_cash_worker(pool.clone(), 1, venue.clone(), settings);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let adopted = loop {
        let now = chrono::Utc::now().timestamp_millis();
        if let Some(CacheAdmission::Ready(view)) = admission(&pool, 1, None, now).await {
            break Some(view.available);
        }
        if std::time::Instant::now() > deadline {
            break None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    };
    assert_eq!(
        adopted,
        Some(d("100")),
        "the paused fuse must not stop the refresh"
    );
    let after_startup = venue.calls.load(Ordering::SeqCst);
    assert_eq!(after_startup, 2, "one snapshot asks balance and allowance");

    // Idle: no unconfirmed pending spend and no event, so the worker must not
    // keep polling the venue on a timer.
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    assert_eq!(
        venue.calls.load(Ordering::SeqCst),
        after_startup,
        "an idle account must not poll the venue"
    );

    // An explicit event wakes the worker for exactly one coalesced snapshot.
    venue_cash_cache::request_refresh(1);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while venue.calls.load(Ordering::SeqCst) < after_startup + 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "an on-demand refresh must reach the venue"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    worker.abort();
}

/// A slow trade-history read must not hold snapshots back: the two loops are
/// independent, so admission keeps seeing a fresh balance while a
/// confirmation pass waits on the venue.
struct SlowHistoryVenue {
    balance: Decimal,
    allowance: Decimal,
    snapshots: AtomicU64,
    history_calls: AtomicU64,
}

#[async_trait::async_trait]
impl StrictTokenBalanceReader for SlowHistoryVenue {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait::async_trait]
impl StrictAccountBalanceReader for SlowHistoryVenue {
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.snapshots.fetch_add(1, Ordering::SeqCst);
        Ok(self.balance)
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.snapshots.fetch_add(1, Ordering::SeqCst);
        Ok(self.allowance)
    }
}

#[async_trait::async_trait]
impl StrictTradeHistoryReader for SlowHistoryVenue {
    async fn trades_for_token_between(
        &self,
        _: &OutcomeTokenId,
        _: chrono::DateTime<chrono::Utc>,
        _: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        self.history_calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(800)).await;
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn worker_refreshes_while_a_confirmation_pass_is_blocked() {
    let pool = temp_pool("decoupled-worker").await;
    let intent = seed(&pool, true).await;
    venue_cash_cache::bootstrap(&pool, 1, chrono::Utc::now().timestamp_millis())
        .await
        .expect("bootstrap");
    let attempt: i64 = sqlx::query_scalar(
        "INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,venue_order_id) \
         VALUES(?,1,'{\"order_type\":\"FAK\"}','accepted','40','slow-1') RETURNING id",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("attempt");
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.expect("tx");
    venue_cash_cache::record_spend_with_conn(
        &mut tx,
        1,
        attempt,
        intent,
        Some("slow-1"),
        d("20"),
        d("1"),
    )
    .await
    .expect("spend");
    tx.commit().await.expect("commit");

    let venue = Arc::new(SlowHistoryVenue {
        balance: d("100"),
        allowance: d("100"),
        snapshots: AtomicU64::new(0),
        history_calls: AtomicU64::new(0),
    });
    let settings = venue_cash_cache::VenueCashCacheSettings {
        refresh_interval_ms: 40,
        max_age_ms: 10_000,
    };
    let worker =
        venue_cash_cache::worker::spawn_venue_cash_worker(pool.clone(), 1, venue.clone(), settings);
    tokio::time::sleep(std::time::Duration::from_millis(350)).await;
    assert!(
        venue.history_calls.load(Ordering::SeqCst) >= 1,
        "the confirmation pass must have started"
    );
    assert!(
        venue.snapshots.load(Ordering::SeqCst) >= 4,
        "snapshots must continue while a confirmation pass waits on trade history: {}",
        venue.snapshots.load(Ordering::SeqCst)
    );
    worker.abort();
}

/// The defaults are tightened for on-demand refresh: at most one snapshot per
/// second and a two-second maximum snapshot age.
#[tokio::test]
async fn resolve_settings_defaults_tighten_freshness() {
    let settings = venue_cash_cache::resolve_settings(None, None).expect("defaults");
    assert_eq!(settings.refresh_interval_ms, 1_000);
    assert_eq!(settings.max_age_ms, 2_000);
}

#[async_trait::async_trait]
impl StrictTradeHistoryReader for FixedVenue {
    async fn trades_for_token_between(
        &self,
        _token_id: &OutcomeTokenId,
        _after: chrono::DateTime<chrono::Utc>,
        _before: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Ok(Vec::new())
    }
}

/// Drive the process startup boundary, not only a worker spawned in isolation.
#[tokio::test]
async fn paused_startup_warms_cache_but_never_reaches_execution_before_resume() {
    let pool = temp_pool("paused-startup").await;
    seed(&pool, true).await;
    sqlx::query("UPDATE accounts SET venue_cash_cache_refresh_interval_ms=25")
        .execute(&pool)
        .await
        .unwrap();
    polycopy_engine::copytrading::pause_persistent_fuse(&pool, 1, "operator pause", "test")
        .await
        .unwrap();
    venue_cash_cache::startup::check(&pool, 1)
        .await
        .expect("paused cache startup must be allowed");
    let venue = Arc::new(FixedVenue::new("100", "100"));
    let mut startup = Box::pin(cash_startup::start(&pool, 1, venue.clone()));
    let deadline = tokio::time::sleep(std::time::Duration::from_secs(5));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            result = &mut startup => panic!("startup must wait for explicit resume: {}", result.is_ok()),
            _ = &mut deadline => panic!("cache did not warm"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {
                if matches!(admission(&pool,1,None,chrono::Utc::now().timestamp_millis()).await,
                    Some(CacheAdmission::Ready(_))) { break; }
            }
        }
    }
    assert!(polycopy_engine::copytrading::ensure_fuse_clear(&pool, 1)
        .await
        .is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM order_attempts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    polycopy_engine::copytrading::resume_persistent_fuse(&pool, 1, "explicit test resume")
        .await
        .unwrap();
    let worker = tokio::time::timeout(std::time::Duration::from_secs(3), startup)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!worker.is_finished());
}

#[tokio::test]
async fn paused_startup_without_cache_keeps_original_rejection() {
    let pool = temp_pool("paused-no-cache").await;
    seed(&pool, false).await;
    polycopy_engine::copytrading::pause_persistent_fuse(&pool, 1, "pause", "test")
        .await
        .unwrap();
    let venue = Arc::new(FixedVenue::new("100", "100"));
    let result = cash_startup::start(&pool, 1, venue.clone()).await;
    assert!(result.is_err());
    assert_eq!(venue.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM venue_cash_cache_state")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn paused_startup_preserves_uncertain_and_submitting_recovery_gates() {
    for state in ["uncertain", "submitting"] {
        let pool = temp_pool(state).await;
        let intent = seed(&pool, true).await;
        let attempt = seed_attempt(&pool, intent, "synthetic-startup").await;
        sqlx::query("UPDATE order_attempts SET status=? WHERE id=?")
            .bind(state)
            .bind(attempt)
            .execute(&pool)
            .await
            .unwrap();
        polycopy_engine::copytrading::pause_persistent_fuse(&pool, 1, "pause", "test")
            .await
            .unwrap();
        let venue = Arc::new(FixedVenue::new("100", "100"));
        let error = cash_startup::start(&pool, 1, venue.clone())
            .await
            .err()
            .expect("must reject");
        assert!(error.contains("unresolved"));
        assert_eq!(venue.calls.load(Ordering::SeqCst), 0);
        assert!(polycopy_engine::copytrading::ensure_fuse_clear(&pool, 1)
            .await
            .is_err());
    }
}

#[tokio::test]
async fn paused_startup_preserves_open_case_gate() {
    let pool = temp_pool("paused-case").await;
    seed(&pool, true).await;
    sqlx::query("INSERT INTO reconciliation_cases(account_id,token_id,case_type) VALUES(1,'900001','other')")
        .execute(&pool).await.unwrap();
    polycopy_engine::copytrading::pause_persistent_fuse(&pool, 1, "pause", "test")
        .await
        .unwrap();
    let venue = Arc::new(FixedVenue::new("100", "100"));
    assert!(cash_startup::start(&pool, 1, venue.clone()).await.is_err());
    assert_eq!(venue.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn cancelling_paused_startup_stops_worker_and_retains_obligations() {
    let pool = temp_pool("cancel-paused").await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "synthetic-cancel-startup").await;
    let mut conn = pool.acquire().await.unwrap();
    venue_cash_cache::record_spend_with_conn(
        &mut conn,
        1,
        attempt,
        intent,
        Some("synthetic-cancel-startup"),
        d("20"),
        d("1"),
    )
    .await
    .unwrap();
    drop(conn);
    sqlx::query("UPDATE accounts SET venue_cash_cache_refresh_interval_ms=25")
        .execute(&pool)
        .await
        .unwrap();
    polycopy_engine::copytrading::pause_persistent_fuse(&pool, 1, "pause", "test")
        .await
        .unwrap();
    let venue = Arc::new(FixedVenue::new("100", "100"));
    let task_pool = pool.clone();
    let task_venue = venue.clone();
    let task = tokio::spawn(async move { cash_startup::start(&task_pool, 1, task_venue).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if matches!(
                admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await,
                Some(CacheAdmission::Ready(_))
            ) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    task.abort();
    assert!(matches!(task.await, Err(error) if error.is_cancelled()));
    tokio::task::yield_now().await;
    let calls = venue.calls.load(Ordering::SeqCst);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(venue.calls.load(Ordering::SeqCst), calls);
    let Some(CacheAdmission::Ready(view)) =
        admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await
    else {
        panic!("cache")
    };
    assert_eq!(view.held, d("21"));
    assert!(polycopy_engine::copytrading::ensure_fuse_clear(&pool, 1)
        .await
        .is_err());
}

/// A venue whose first balance request never answers; later ones do.
struct HangOnceVenue {
    inner: FixedVenue,
    hung: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl StrictTokenBalanceReader for HangOnceVenue {
    async fn position_for_token_strict(
        &self,
        token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        self.inner.position_for_token_strict(token_id).await
    }
}

#[async_trait::async_trait]
impl StrictAccountBalanceReader for HangOnceVenue {
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        if !self.hung.swap(true, Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.inner.collateral_balance_strict().await
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.inner.collateral_allowance_strict().await
    }
}

/// Regression: one balance request that never returns must not stall the
/// worker. The refresh gives up at its deadline, records the failure, adopts
/// nothing, and the next refresh issues a new request and restores admission.
#[tokio::test]
async fn regression_a_hung_balance_request_times_out_and_the_next_refresh_recovers() {
    let pool = temp_pool("hung-balance").await;
    seed(&pool, true).await;
    let venue = HangOnceVenue {
        inner: FixedVenue::new("100", "100"),
        hung: std::sync::atomic::AtomicBool::new(false),
    };
    let bound =
        std::time::Duration::from_millis(venue_cash_cache::worker::SNAPSHOT_DEADLINE_MS + 3_000);
    let first = tokio::time::timeout(
        bound,
        venue_cash_cache::worker::refresh_once(&pool, 1, &venue),
    )
    .await
    .expect("a hung balance request must not hang the refresh");
    let error = first.expect_err("a timed-out snapshot is never adopted");
    assert!(error.contains("timed out"), "unexpected error: {error}");
    let reason: Option<String> = sqlx::query_scalar(
        "SELECT last_failure_reason FROM venue_cash_cache_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(reason.unwrap_or_default().contains("timed out"));
    assert!(
        !matches!(
            admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await,
            Some(CacheAdmission::Ready(_))
        ),
        "nothing was adopted from the abandoned request"
    );

    tokio::time::timeout(
        bound,
        venue_cash_cache::worker::refresh_once(&pool, 1, &venue),
    )
    .await
    .expect("second refresh must not hang")
    .expect("the next refresh issues a fresh request and adopts it");
    match admission(&pool, 1, None, chrono::Utc::now().timestamp_millis())
        .await
        .expect("admission")
    {
        CacheAdmission::Ready(view) => assert_eq!(view.available, d("100")),
        other => panic!("unexpected admission: {other:?}"),
    }
}

/// A GTD BUY booked at its signed limit (40 shares x 0.50 = 20 USDC).
async fn gtd_spend_fixture(tag: &str, order: &str) -> (SqlitePool, i64) {
    let pool = temp_pool(tag).await;
    let intent = seed(&pool, true).await;
    venue_cash_cache::bootstrap(&pool, 1, chrono::Utc::now().timestamp_millis())
        .await
        .unwrap();
    let attempt = seed_attempt(&pool, intent, order).await;
    sqlx::query(
        "UPDATE order_attempts SET envelope_json=?, filled_qty='40', accounted_filled_qty='40' WHERE id=?",
    )
    .bind(r#"{"order_type":"GTD","price":"0.50"}"#)
    .bind(attempt)
    .execute(&pool)
    .await
    .unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    venue_cash_cache::record_spend_with_conn(
        &mut tx,
        1,
        attempt,
        intent,
        Some(order),
        d("20"),
        d("0"),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    (pool, attempt)
}

fn gtd_maker_trade(trade_id: &str, order: &str, price: &str, qty: &str) -> AccountTrade {
    AccountTrade {
        trade_id: trade_id.into(),
        role: AccountTradeRole::Maker,
        side: AccountTradeSide::Sell,
        maker_orders: vec![AccountTradeMakerFill {
            order_id: order.into(),
            asset_id: OutcomeTokenId::from_str("900001").unwrap(),
            side: AccountTradeSide::Buy,
            price: d(price),
            matched_amount: d(qty),
        }],
        ..review_trade("counterparty-order", price, qty)
    }
}

async fn spend_state(pool: &SqlitePool, attempt: i64) -> (Decimal, Decimal, i64) {
    let (principal, confirmed, full): (String, String, i64) = sqlx::query_as(
        "SELECT principal_usdc, confirmed_usdc, fully_confirmed FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(pool)
    .await
    .unwrap();
    (d(&principal), d(&confirmed), full)
}

/// Regression: a member priced above the BUY limit (25 x 0.80 = 20) must
/// not cover the 40 x 0.50 pending principal.
#[tokio::test]
async fn regression_gtd_member_above_limit_confirms_nothing() {
    let (pool, attempt) = gtd_spend_fixture("gtd-over-limit", "gtd-over-limit").await;
    let history = ReviewHistory(vec![gtd_maker_trade("t-1", "gtd-over-limit", "0.80", "25")]);
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    assert_eq!(spend_state(&pool, attempt).await, (d("20"), d("0"), 0));
}

/// Regression: confirmed members short of the booked quantity can confirm
/// only their own principal and never mark the spend fully confirmed.
#[tokio::test]
async fn regression_gtd_members_short_of_booked_quantity_stay_partial() {
    let (pool, attempt) = gtd_spend_fixture("gtd-short", "gtd-short").await;
    let history = ReviewHistory(vec![gtd_maker_trade("t-1", "gtd-short", "0.50", "30")]);
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    assert_eq!(spend_state(&pool, attempt).await, (d("20"), d("15"), 0));
    // Members beyond the booked quantity are contradictory and confirm nothing new.
    let over = ReviewHistory(vec![
        gtd_maker_trade("t-1", "gtd-short", "0.50", "30"),
        gtd_maker_trade("t-2", "gtd-short", "0.50", "20"),
    ]);
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &over)
        .await
        .unwrap();
    assert_eq!(spend_state(&pool, attempt).await, (d("20"), d("15"), 0));
}

/// Regression: a complete fill at a better price (40 x 0.40 = 16) fully
/// confirms and releases the 4 USDC booked above the actual spend, so a
/// later snapshot leaves nothing held.
#[tokio::test]
async fn regression_gtd_complete_fill_below_limit_releases_the_difference() {
    let (pool, attempt) = gtd_spend_fixture("gtd-better", "gtd-better").await;
    let history = ReviewHistory(vec![gtd_maker_trade("t-1", "gtd-better", "0.40", "40")]);
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    assert_eq!(spend_state(&pool, attempt).await, (d("16"), d("16"), 1));
    // Replaying the same evidence is a no-op.
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    assert_eq!(spend_state(&pool, attempt).await, (d("16"), d("16"), 1));
    let venue = FixedVenue::new("100", "100");
    venue_cash_cache::worker::refresh_once(&pool, 1, &venue)
        .await
        .expect("refresh");
    match admission(&pool, 1, None, chrono::Utc::now().timestamp_millis())
        .await
        .expect("admission")
    {
        CacheAdmission::Ready(view) => assert_eq!(
            view.available,
            d("100"),
            "no residual hold may remain after a complete confirmation"
        ),
        other => panic!("unexpected admission: {other:?}"),
    }
}
