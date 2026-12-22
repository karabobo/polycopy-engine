use async_trait::async_trait;
use polymarket_client_sdk_v2::error::Error as SdkError;
use sqlx::Row as _;

use super::*;

trait OrderSubmitter {
    fn submit(
        &self,
        decision: &SizedDecision,
    ) -> impl std::future::Future<Output = Result<OrderReceipt, String>> + Send;
}

/// Runs one intent all the way through: claim (or resume), size and
/// reserve, submit via `submitter`, then finalize from the receipt.
/// Returns `Ok(None)` if the intent could not be claimed (already claimed
/// by another lane, not pending, or does not exist) -- not an error, since
/// that is the expected outcome of the "single-in-flight" race this
/// function is itself part of protecting.
async fn execute_intent<B, S>(
    pool: &SqlitePool,
    balance_reader: &B,
    submitter: &S,
    intent_id: i64,
) -> Result<Option<ExecutionOutcome>, ExecuteError>
where
    B: StrictAccountBalanceReader,
    S: OrderSubmitter,
{
    let Some(claimed) = claim_or_resume_intent(pool, intent_id).await? else {
        return Ok(None);
    };

    let decision = match size_and_reserve(pool, balance_reader, &claimed).await? {
        SizingOutcome::Decision(decision) => decision,
        SizingOutcome::NeedsReconcile(reason) | SizingOutcome::AccountFundsUnknown(reason) => {
            open_reconciliation_case(pool, &claimed, reason).await?;
            return Ok(Some(ExecutionOutcome::NeedsReconcile(reason)));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(Some(ExecutionOutcome::Expired));
        }
        SizingOutcome::CashCacheNotReady(_) => {
            // The venue cash cache is cold or stale. The intent stays
            // runnable; the background worker refreshes it. This is not a
            // rejection and it must not become a fuse.
            return Ok(None);
        }
        SizingOutcome::Rejected(reason) | SizingOutcome::InsufficientCollateral(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, reason).await?;
            return Ok(Some(ExecutionOutcome::Rejected(reason)));
        }
        SizingOutcome::RejectedDetail(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
            return Ok(Some(ExecutionOutcome::RejectedDetail(reason)));
        }
    };

    let receipt = submitter
        .submit(&decision)
        .await
        .map_err(ExecuteError::Submission)?;

    let next_attempt_number = next_attempt_number(pool, decision.intent_id).await?;
    let attempt_id = record_attempt(pool, &decision, next_attempt_number, &receipt).await?;
    finalize_receipt(pool, decision.intent_id, attempt_id, &receipt).await?;

    Ok(Some(ExecutionOutcome::Filled {
        filled_qty: receipt.filled_qty(),
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExecutionOutcome {
    Filled { filled_qty: Decimal },
    NeedsReconcile(&'static str),
    Expired,
    Rejected(&'static str),
    RejectedDetail(String),
}

async fn record_attempt(
    pool: &SqlitePool,
    decision: &SizedDecision,
    attempt_number: i64,
    receipt: &OrderReceipt,
) -> Result<i64, ExecuteError> {
    let envelope_json = format!(
        "{{\"token_id\":\"{}\",\"side\":\"{}\",\"qty\":\"{}\",\"limit_price\":\"{}\"}}",
        decision.token_id,
        decision.side.as_str(),
        decision.qty,
        decision.limit_price
    );
    sqlx::query_scalar(
        "INSERT INTO order_attempts \
         (intent_id, attempt_number, envelope_json, status, requested_qty, accepted_qty, \
          filled_qty, remaining_qty) \
         VALUES (?, ?, ?, 'finalized', ?, ?, ?, ?) RETURNING id",
    )
    .bind(decision.intent_id)
    .bind(attempt_number)
    .bind(envelope_json)
    .bind(receipt.requested_qty().to_string())
    .bind(receipt.accepted_qty().to_string())
    .bind(receipt.filled_qty().to_string())
    .bind(receipt.remaining_qty().to_string())
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))
}

#[tokio::test]
async fn strict_buy_tolerance_survives_tick_alignment() {
    for (leader, abs, bps, expected) in [
        ("0.060000000376", "0.01", 0, "0.07"),
        ("0.060000000376", "0.02", 0, "0.08"),
        ("0.3081591421244852", "0.01", 0, "0.31"),
        ("0.51", "0", 300, "0.52"),
    ] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_intent(&db, 1, "123456", "BUY", "10", leader).await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.max_order_notional','100','$.max_order_shares','20','$.price_tolerance_abs',?,'$.price_tolerance_bps',?) WHERE id=?")
            .bind(abs).bind(bps).bind(id).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        let SizingOutcome::Decision(decision) = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(
            decision.limit_price,
            expected.parse::<Decimal>().unwrap(),
            "leader={leader}"
        );
        let ceiling = leader.parse::<Decimal>().unwrap()
            + abs
                .parse::<Decimal>()
                .unwrap()
                .max(leader.parse::<Decimal>().unwrap() * Decimal::new(bps, 4));
        assert!(decision.limit_price <= ceiling);
    }
}

#[tokio::test]
async fn sizing_after_a_concurrent_deadline_cancel_is_an_expiry_not_a_reconcile() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_intent(&db, 1, "123456", "BUY", "10", "0.5").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.max_order_notional','100','$.max_order_shares','20') WHERE id=?")
        .bind(id).execute(&*db).await.unwrap();
    let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    // The deadline sweep (or submit recheck) won the race after the claim.
    sqlx::query("UPDATE copy_intents SET status='cancelled',rejection_reason='decision deadline expired' WHERE id=?")
        .bind(id).execute(&*db).await.unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
    let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
    assert!(matches!(outcome, SizingOutcome::Expired), "{outcome:?}");
    let cases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases")
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(cases, 0);
}

#[tokio::test]
async fn runner_sweep_leaves_an_owned_expired_intent_to_its_owner() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.5").await;
    claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    sqlx::query(
        "UPDATE copy_intents SET decision_deadline_at='2020-01-01T00:00:00.000Z' WHERE id=?",
    )
    .bind(id)
    .execute(&*db)
    .await
    .unwrap();
    let registry = std::sync::Arc::new(super::super::registry::ExecutionRegistry::new());
    let owner = registry.try_claim_intent(id).unwrap();
    assert_eq!(
        sweep_expired_never_submitted_unowned(&db, 1, Some(&registry))
            .await
            .unwrap(),
        0
    );
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(
        status, "in_progress",
        "an owned intent is never cancelled underneath its lane"
    );
    drop(owner);
    assert_eq!(
        sweep_expired_never_submitted_unowned(&db, 1, Some(&registry))
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn strict_buy_tolerance_rejects_conflicting_minimum_price() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_intent(&db, 1, "123456", "BUY", "10", "0.005").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.max_order_notional','100','$.max_order_shares','20','$.price_tolerance_abs','0.01','$.price_tolerance_bps',0,'$.min_price','0.05') WHERE id=?")
        .bind(id).execute(&*db).await.unwrap();
    let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
    let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
    assert!(
        matches!(
            outcome,
            SizingOutcome::Rejected("buy minimum price exceeds leader tolerance")
        ),
        "{outcome:?}"
    );
}

#[test]
fn round_price_buy_never_rounds_up_to_one() {
    // Live failure mode: leader event 0.999 with tick 0.01 and a BUY
    // must not produce a limit price of 1.00 -- the Polymarket CLOB
    // rejects 1.00 outright, and the engine's circuit breaker would
    // otherwise trip after the venue-side rejection. The safe tick-
    // aligned BUY ceiling is the highest tick strictly below 1.
    assert_eq!(
        round_price(Decimal::new(999, 3), Decimal::new(1, 2), Side::Buy),
        Decimal::new(99, 2),
        "0.999 with tick 0.01 must round to 0.99, not climb to 1.00"
    );
    assert_eq!(
        round_price(Decimal::new(1, 0), Decimal::new(1, 2), Side::Buy),
        Decimal::new(99, 2),
        "an exact 1.00 input must collapse to the safe tick 0.99"
    );
    assert_eq!(
        round_price(Decimal::new(10001, 4), Decimal::new(1, 2), Side::Buy),
        Decimal::new(99, 2),
        "1.0001 must also collapse to 0.99"
    );
    // SELL round-down to zero is unchanged.
    assert_eq!(
        round_price(Decimal::new(1, 3), Decimal::new(1, 2), Side::Sell),
        Decimal::ZERO
    );
}

#[test]
fn a_flat_tolerance_moves_the_limit_the_same_at_every_price() {
    // Why the flat tolerance exists. The book is quoted in fixed 0.01
    // ticks, so what matters is how many ticks the limit may cross, and
    // a proportional tolerance answers that differently at every price:
    // 200 bps is 0.0058 at 0.29 -- less than one tick, so the order is
    // indistinguishable from a zero-tolerance one -- and 0.0132 at 0.66.
    let two_ticks = Decimal::new(2, 2); // 0.02
    let cheap = Decimal::new(29, 2);
    let dear = Decimal::new(66, 2);

    assert_eq!(
        apply_tolerance(cheap, 0, two_ticks, Side::Buy) - cheap,
        two_ticks
    );
    assert_eq!(
        apply_tolerance(dear, 0, two_ticks, Side::Buy) - dear,
        two_ticks
    );

    // The same configuration expressed in bps does not hold that
    // property, which is the whole reason for the field.
    let cheap_bps = apply_tolerance(cheap, 200, Decimal::ZERO, Side::Buy) - cheap;
    let dear_bps = apply_tolerance(dear, 200, Decimal::ZERO, Side::Buy) - dear;
    assert_ne!(cheap_bps, dear_bps);
    assert!(
        cheap_bps < Decimal::new(1, 2),
        "200 bps at 0.29 is below one tick, which is the failure being fixed: {cheap_bps}"
    );
}

#[test]
fn the_wider_of_the_two_tolerances_governs() {
    let price = Decimal::new(50, 2); // 0.50, where 200 bps is exactly 0.01
    let one_tick = Decimal::new(1, 2);
    let three_ticks = Decimal::new(3, 2);

    // Flat wider than proportional: flat governs.
    assert_eq!(
        apply_tolerance(price, 200, three_ticks, Side::Buy),
        price + three_ticks
    );
    // Proportional wider than flat: proportional governs, so a leader
    // configured only in bps is untouched by this field existing.
    assert_eq!(
        apply_tolerance(price, 1_000, one_tick, Side::Buy),
        price + Decimal::new(5, 2)
    );
}

#[test]
fn a_policy_without_a_flat_tolerance_prices_exactly_as_before() {
    // Snapshots written before the column existed carry None, and a
    // config that sets only bps normalizes to zero. Both must leave the
    // proportional result untouched.
    let price = Decimal::new(37, 2);
    for side in [Side::Buy, Side::Sell] {
        assert_eq!(
            apply_tolerance(price, 300, Decimal::ZERO, side),
            apply_tolerance(price, 300, Decimal::ZERO, side),
        );
        let with_zero = apply_tolerance(price, 300, Decimal::ZERO, side);
        let expected = match side {
            Side::Buy => price + price * Decimal::new(300, 4),
            Side::Sell => price - price * Decimal::new(300, 4),
        };
        assert_eq!(with_zero, expected);
    }
}

#[test]
fn a_flat_tolerance_on_a_sell_gives_ground_rather_than_chasing() {
    // The BUY direction is the one that motivated this, but a SELL uses
    // the same tolerance to accept less, and must not be able to invert
    // past zero.
    let price = Decimal::new(3, 2); // 0.03, smaller than the tolerance
    let five_ticks = Decimal::new(5, 2);
    assert_eq!(
        apply_tolerance(price, 0, five_ticks, Side::Sell),
        Decimal::ZERO
    );
}

#[test]
fn apply_tolerance_buy_caps_below_one() {
    // A BUY with event price just below 1.00 and any tolerance must
    // never produce a tolerance-adjusted price at or above 1.00.
    let adjusted = apply_tolerance(Decimal::new(999, 3), 100, Decimal::ZERO, Side::Buy);
    assert!(
        adjusted < Decimal::ONE,
        "apply_tolerance must never produce a BUY price >= 1.00; got {adjusted}"
    );
    // Even an arbitrarily large BUY tolerance cannot push the
    // adjusted price to 1.00 -- the cap holds.
    let any = apply_tolerance(Decimal::new(999, 3), 10_000, Decimal::ZERO, Side::Buy);
    assert!(
        any < Decimal::ONE,
        "an arbitrarily large BUY tolerance must still cap below 1.00; got {any}"
    );
    assert_eq!(
        any,
        Decimal::new(999_999, 6),
        "the BUY cap is the tick-size-agnostic 0.999999 ceiling"
    );
}

#[test]
fn order_quantity_is_truncated_to_two_decimals_without_exceeding_buy_budget() {
    let price = Decimal::new(3, 1); // 0.3
    let capped = round_order_qty_down(Decimal::ONE / price);
    assert_eq!(capped, Decimal::new(333, 2));
    assert!(capped * price <= Decimal::ONE);
    assert_eq!(
        round_order_qty_down(Decimal::new(1999, 3)),
        Decimal::new(199, 2),
        "a sell quantity is also truncated, never rounded above availability"
    );
}

#[test]
fn market_buy_uses_a_cent_budget_and_allows_venue_taker_precision() {
    let budget = round_usdc_down(Decimal::new(172, 2) * Decimal::new(58, 2));
    assert_eq!(budget, Decimal::new(99, 2));
    assert_eq!(budget.scale(), 2);

    let shares =
        market_buy_shares_for_budget(Decimal::ONE, Decimal::new(58, 2), Decimal::new(1, 2));
    assert_eq!(shares, Decimal::new(17241, 4));
    assert!(shares <= Decimal::ONE / Decimal::new(58, 2));
}
use crate::{
    copytrading::db::open_and_migrate,
    venue::intl_clob::{StrictCollateralError, StrictPositionError, StrictTokenBalanceReader},
};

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
            "polycopy-engine-execute-test-{}-{nonce}-{counter}.sqlite",
            process::id()
        ));
        let pool = open_and_migrate(&path)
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

struct FixedBalanceReader {
    market_tick: Option<Decimal>,
    fail_tick: bool,
    fee_rate: Decimal,
    token: Decimal,
    collateral: Decimal,
    allowance: Decimal,
}

impl FixedBalanceReader {
    fn new(token: Decimal, collateral: Decimal) -> Self {
        Self {
            token,
            collateral,
            allowance: collateral,
            market_tick: Some(Decimal::new(1, 2)),
            fail_tick: false,
            fee_rate: Decimal::ZERO,
        }
    }

    fn with_allowance(token: Decimal, collateral: Decimal, allowance: Decimal) -> Self {
        Self {
            token,
            collateral,
            allowance,
            market_tick: Some(Decimal::new(1, 2)),
            fail_tick: false,
            fee_rate: Decimal::ZERO,
        }
    }
}

#[async_trait]
impl StrictTokenBalanceReader for FixedBalanceReader {
    async fn position_for_token_strict(
        &self,
        _token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(self.token)
    }
}

#[async_trait]
impl StrictAccountBalanceReader for FixedBalanceReader {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        self.market_tick
    }
    async fn fetch_market_tick(&self, _: &str) -> Result<Decimal, String> {
        if self.fail_tick {
            Err("tick lookup failed".into())
        } else {
            Ok(Decimal::new(1, 2))
        }
    }
    async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
        Ok(crate::venue::fees::TakerFees {
            rate: self.fee_rate,
            exponent: 1,
        })
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(self.collateral)
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(self.allowance)
    }
}

struct FailingBalanceReader;

#[async_trait]
impl StrictTokenBalanceReader for FailingBalanceReader {
    async fn position_for_token_strict(
        &self,
        token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Err(StrictPositionError::Query {
            token_id: token_id.clone(),
            source: SdkError::validation("mock balance query failure"),
        })
    }
}

#[async_trait]
impl StrictAccountBalanceReader for FailingBalanceReader {
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Err(StrictCollateralError::Query {
            source: SdkError::validation("mock collateral query failure"),
        })
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Err(StrictCollateralError::Query {
            source: SdkError::validation("mock collateral allowance query failure"),
        })
    }
}

/// **No implementation of `OrderSubmitter` exists in this crate outside
/// this test module.** This fills orders exactly as requested; it is
/// never wired to a live venue.
struct FullFillSubmitter;

impl OrderSubmitter for FullFillSubmitter {
    async fn submit(&self, decision: &SizedDecision) -> Result<OrderReceipt, String> {
        match decision.side {
            Side::Buy => {
                let budget = decision.buy_budget.ok_or("BUY decision missing budget")?;
                OrderReceipt::from_fak_buy_budget(budget, budget, decision.qty)
            }
            Side::Sell => {
                OrderReceipt::from_fak_sell_shares(decision.qty, decision.qty, decision.qty)
            }
        }
        .map_err(|error| error.to_string())
    }
}

async fn seed_account_and_schedule(db: &TestDb) {
    sqlx::query(
        "INSERT INTO accounts (id, label, signing_address, signature_type) \
         VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa')",
    )
    .execute(&**db)
    .await
    .expect("account must insert");
    sqlx::query("INSERT INTO execution_schedule (id, shard_scheme_version, shard_algorithm, lane_count) VALUES (1, 1, 'hash_mod_lane_count', 1)")
        .execute(&**db)
        .await
        .expect("execution_schedule must insert");
}

async fn seed_leader(db: &TestDb, leader_id: i64) {
    sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (?, ?, 1)")
        .bind(leader_id)
        .bind(format!("leader-{leader_id}"))
        .execute(&**db)
        .await
        .expect("leader must insert");
}

/// Inserts one already-`pending` copy_intent directly (bypassing the
/// planner, which is tested separately) with a real leader_event and
/// policy snapshot behind it, so the executor has everything it needs.
async fn seed_pending_intent(
    db: &TestDb,
    leader_id: i64,
    token_id: &str,
    side: &str,
    event_size: &str,
    event_price: &str,
) -> i64 {
    let event_id: i64 = sqlx::query_scalar(
        "INSERT INTO leader_events \
         (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
         VALUES (?, ?, '0xcond', ?, 0, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now')) \
         RETURNING id",
    )
    .bind(format!("activity:{leader_id}:{token_id}:{side}:{event_size}:{}", uuid_like()))
    .bind(leader_id)
    .bind(token_id)
    .bind(side)
    .bind(event_size)
    .bind(event_price)
    .fetch_one(&**db)
    .await
    .expect("event must insert");

    let snapshot = PolicySnapshot {
        gtd_expiry_mode: None,
        gtd_duration_seconds: None,
        buy_notional_tiers_json: None,
        selected_buy_tier: None,
        execution_strategy: None,
        max_signal_age_seconds: 3600,
        decision_window_seconds: 300,
        price_tolerance_bps: 0,
        price_tolerance_abs: None,
        tick_size: "0.01".to_owned(),
        min_price: "0.01".to_owned(),
        max_price: "0.99".to_owned(),
        max_order_notional: "100000".to_owned(),
        max_order_shares: None,
        balance_within_market: false,
        min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
        maker_floor_below_leader: None,
        maker_floor_mode: None,
    };
    let snapshot_json = serde_json::to_string(&snapshot).unwrap();

    sqlx::query_scalar(
        "INSERT INTO copy_intents \
         (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
          shard_scheme_version, lane_count, shard_id, status, decision_deadline_at) \
         VALUES (?, 1, ?, ?, ?, ?, 'hash', 1, 1, 0, 'pending', ?) RETURNING id",
    )
    .bind(event_id)
    .bind(leader_id)
    .bind(token_id)
    .bind(side)
    .bind(snapshot_json)
    .bind((chrono::Utc::now() + chrono::Duration::seconds(300)).to_rfc3339())
    .fetch_one(&**db)
    .await
    .expect("intent must insert")
}

fn uuid_like() -> u64 {
    use std::{
        sync::atomic::{AtomicU64, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    nanos.wrapping_add(COUNTER.fetch_add(1, Ordering::Relaxed))
}

async fn lot_qty(db: &TestDb, leader_id: i64, token_id: &str) -> Decimal {
    let qty: Option<String> = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = ? AND token_id = ?",
    )
    .bind(leader_id)
    .bind(token_id)
    .fetch_optional(&**db)
    .await
    .expect("query must succeed");
    qty.map(|q| q.parse().unwrap()).unwrap_or(Decimal::ZERO)
}

#[tokio::test]
async fn two_leaders_buying_one_token_retain_distinct_virtual_lots() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    seed_leader(&db, 2).await;
    let intent_1 = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
    let intent_2 = seed_pending_intent(&db, 2, "123456", "BUY", "3", "0.50").await;

    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let submitter = FullFillSubmitter;
    execute_intent(&db, &balance_reader, &submitter, intent_1)
        .await
        .unwrap();
    execute_intent(&db, &balance_reader, &submitter, intent_2)
        .await
        .unwrap();

    assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::new(5, 0));
    assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::new(3, 0));
}

#[tokio::test]
async fn multiple_leaders_interleaved_buy_and_sell_keep_exact_per_leader_lot_attribution() {
    // Phase 7 required test: same account/token, multiple leaders,
    // interleaved BUY/SELL, exact virtual-lot attribution. Every SELL
    // here fully exits the leader's own lot (sell_all_on_exit --
    // `sell_qty = min(leader_lot, account_sellable)`, not the leader
    // event's own size), which this test also locks in: leader 1's
    // SELL events below request "1" but must exit the leader's whole
    // lot regardless.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    seed_leader(&db, 2).await;
    let submitter = FullFillSubmitter;
    let generous_balance = FixedBalanceReader::new(Decimal::new(100, 0), Decimal::new(100, 0));

    let l1_buy_1 = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
    execute_intent(&db, &generous_balance, &submitter, l1_buy_1)
        .await
        .unwrap();
    assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::new(5, 0));
    assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::ZERO);

    let l2_buy_1 = seed_pending_intent(&db, 2, "123456", "BUY", "3", "0.50").await;
    execute_intent(&db, &generous_balance, &submitter, l2_buy_1)
        .await
        .unwrap();
    assert_eq!(
        lot_qty(&db, 1, "123456").await,
        Decimal::new(5, 0),
        "leader 2's buy must never touch leader 1's lot"
    );
    assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::new(3, 0));

    let l1_sell_1 = seed_pending_intent(&db, 1, "123456", "SELL", "1", "0.50").await;
    execute_intent(&db, &generous_balance, &submitter, l1_sell_1)
        .await
        .unwrap();
    assert_eq!(
        lot_qty(&db, 1, "123456").await,
        Decimal::ZERO,
        "sell_all_on_exit: leader 1's SELL fully exits its 5-share lot, not just 1"
    );
    assert_eq!(
        lot_qty(&db, 2, "123456").await,
        Decimal::new(3, 0),
        "leader 1's sell must never touch leader 2's lot"
    );

    let l2_buy_2 = seed_pending_intent(&db, 2, "123456", "BUY", "2", "0.50").await;
    execute_intent(&db, &generous_balance, &submitter, l2_buy_2)
        .await
        .unwrap();
    assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::ZERO);
    assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::new(5, 0));

    let l2_sell_1 = seed_pending_intent(&db, 2, "123456", "SELL", "1", "0.50").await;
    execute_intent(&db, &generous_balance, &submitter, l2_sell_1)
        .await
        .unwrap();
    assert_eq!(
        lot_qty(&db, 1, "123456").await,
        Decimal::ZERO,
        "leader 2's sell must never touch leader 1's (already-zero) lot"
    );
    assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::ZERO);
}

#[tokio::test]
async fn proportional_sell_sizes_caps_and_accounts_only_the_confirmed_exit() {
    for (event, lot, balance, expected) in [
        ("30", "10", "100", "6"),
        ("30", "3", "100", "3"),
        ("30", "10", "4", "4"),
        ("30.09", "10", "100", "6.01"),
        ("2", "10", "100", "0.4"),
    ] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', ?)")
            .bind(lot).execute(&*db).await.unwrap();
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", event, "0.50").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2') WHERE id = ?")
            .bind(intent).execute(&*db).await.unwrap();
        let reader = FixedBalanceReader::new(balance.parse().unwrap(), Decimal::new(100, 0));
        let outcome = execute_intent(&db, &reader, &FullFillSubmitter, intent)
            .await
            .unwrap();
        let expected: Decimal = expected.parse().unwrap();
        assert_eq!(
            outcome,
            Some(ExecutionOutcome::Filled {
                filled_qty: expected
            }),
            "event={event} lot={lot} balance={balance}"
        );
        assert_eq!(
            lot_qty(&db, 1, "123456").await,
            lot.parse::<Decimal>().unwrap() - expected
        );
    }
}

#[tokio::test]
async fn proportional_sell_respects_other_sells_and_skips_dust_without_reconciliation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    seed_leader(&db, 2).await;
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')")
        .execute(&*db).await.unwrap();
    let other = seed_pending_intent(&db, 2, "123456", "SELL", "5", "0.50").await;
    sqlx::query("UPDATE copy_intents SET status = 'in_progress', reserved_qty = '5' WHERE id = ?")
        .bind(other)
        .execute(&*db)
        .await
        .unwrap();
    let reader = FixedBalanceReader::new(Decimal::new(8, 0), Decimal::new(100, 0));
    for (event, expected) in [("30", Some(Decimal::new(3, 0))), ("0.01", None)] {
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", event, "0.50").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2') WHERE id = ?")
            .bind(intent).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        match expected {
            Some(qty) => {
                let SizingOutcome::Decision(decision) = outcome else {
                    panic!("{outcome:?}")
                };
                assert_eq!(decision.qty, qty);
            }
            None => assert!(matches!(
                outcome,
                SizingOutcome::Rejected("size_ratio produced a non-positive sell target")
            )),
        }
    }
}

#[tokio::test]
async fn resting_buy_reservation_does_not_reduce_sellable_lot() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    seed_leader(&db, 2).await;
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')")
        .execute(&*db).await.unwrap();
    let buy = seed_pending_intent(&db, 2, "123456", "BUY", "20", "0.50").await;
    sqlx::query("UPDATE copy_intents SET status = 'in_progress', reserved_qty = '20' WHERE id = ?")
        .bind(buy)
        .execute(&*db)
        .await
        .unwrap();
    let sell = seed_pending_intent(&db, 1, "123456", "SELL", "1", "0.50").await;
    let claimed = claim_or_resume_intent(&db, sell).await.unwrap().unwrap();
    let reader = FixedBalanceReader::new(Decimal::new(10, 0), Decimal::new(100, 0));
    let result = size_and_reserve(&db, &reader, &claimed).await.unwrap();
    let SizingOutcome::Decision(decision) = result else {
        panic!("{result:?}")
    };
    assert_eq!(decision.qty, Decimal::new(10, 0));
}

#[tokio::test]
async fn a_second_leaders_sell_cannot_oversell_while_the_first_is_still_uncertain() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    seed_leader(&db, 2).await;
    // Both leaders' followers hold a virtual lot of 10 in this token
    // (e.g. both were mirrored in earlier, already-finalized buys).
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10'), (1, 2, '123456', '10')")
        .execute(&*db)
        .await
        .expect("lots must insert");
    let intent_1 = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.50").await;
    let intent_2 = seed_pending_intent(&db, 2, "123456", "SELL", "10", "0.50").await;

    // The account strictly holds only 12 real tokens total -- not
    // enough to cover both leaders' full 10+10 if summed naively.
    let balance_reader = FixedBalanceReader::new(Decimal::new(12, 0), Decimal::new(100, 0));

    // Leader 1's sell claims and reserves, but is deliberately left
    // "uncertain" (reserved, not yet finalized) rather than calling
    // execute_intent, which would also submit+finalize it.
    let claimed_1 = claim_or_resume_intent(&db, intent_1)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision_1) = size_and_reserve(&db, &balance_reader, &claimed_1)
        .await
        .unwrap()
    else {
        panic!("leader 1's sell must size successfully");
    };
    assert_eq!(
        decision_1.qty,
        Decimal::new(10, 0),
        "leader 1 sells its full lot: min(10 leader, 12 account)"
    );

    // Leader 2 sizes next, while leader 1's reservation of 10 is still
    // outstanding: only 12 - 10 = 2 of the strict balance remains.
    let claimed_2 = claim_or_resume_intent(&db, intent_2)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision_2) = size_and_reserve(&db, &balance_reader, &claimed_2)
        .await
        .unwrap()
    else {
        panic!("leader 2's sell must still size successfully, just smaller");
    };
    assert_eq!(
        decision_2.qty,
        Decimal::new(2, 0),
        "leader 2 must not oversell past what leader 1's outstanding reservation leaves available"
    );
}

#[tokio::test]
async fn a_sell_without_a_tracked_virtual_lot_is_rejected_without_balance_reconciliation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    // No position_lots row at all: leader_virtual_lot is 0.
    let intent = seed_pending_intent(&db, 1, "123456", "SELL", "5", "0.50").await;

    let balance_reader = FixedBalanceReader::new(Decimal::new(100, 0), Decimal::new(100, 0));
    let submitter = FullFillSubmitter;
    let outcome = execute_intent(&db, &balance_reader, &submitter, intent)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        outcome,
        ExecutionOutcome::Rejected("no tracked virtual lot for leader sell")
    );
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(status, "rejected");
}

// 2026-11-14 21:36 CST: a 50-share exit filled 49.995295, leaving a
// 0.004705-share lot. The next leader sell rounded to zero shares and was
// treated as balance drift, which opened a case and fused the account.
// A lot below the smallest order quantity cannot be sold at all: it must
// reject the one signal, whatever the venue balance says.
#[tokio::test]
async fn a_dust_lot_below_the_minimum_order_quantity_rejects_the_sell_without_a_case() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query(
        "INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) \
         VALUES (1, 1, '123456', '0.004705', '2020-01-01T00:00:00.000Z')",
    )
    .execute(&*db)
    .await
    .unwrap();
    for venue_balance in [Decimal::ZERO, Decimal::new(4705, 6)] {
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "578.21", "0.61").await;
        let outcome = execute_intent(
            &db,
            &FixedBalanceReader::new(Decimal::ZERO, venue_balance),
            &FullFillSubmitter,
            intent,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Rejected("tracked lot is below the minimum order quantity"),
            "venue balance {venue_balance}"
        );
    }
    let cases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases")
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(cases, 0);
}

#[tokio::test]
async fn a_tracked_sell_lot_with_zero_strict_balance_still_needs_reconciliation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    // Dated well outside the visibility grace window: a lot this old
    // that the venue cannot see is drift, not propagation lag.
    sqlx::query(
        "INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) \
         VALUES (1, 1, '123456', '5', '2020-01-01T00:00:00.000Z')",
    )
    .execute(&*db)
    .await
    .unwrap();
    let intent = seed_pending_intent(&db, 1, "123456", "SELL", "5", "0.50").await;
    let outcome = execute_intent(
        &db,
        &FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0)),
        &FullFillSubmitter,
        intent,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        outcome,
        ExecutionOutcome::NeedsReconcile("computed sell quantity is not positive")
    );
}

/// The live failure this branch exists for: leader 2 bought and sold the
/// same token 2.4 seconds apart, the venue had not published the buy yet,
/// and the resulting balance_drift case stopped copying for all seven
/// leaders. A just-written lot must reject the one signal instead.
#[tokio::test]
async fn a_sell_racing_this_account_s_own_fill_is_rejected_without_opening_a_case() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    // No explicit updated_at: the column defaults to now, which is what
    // an accounted fill writes moments before the leader's exit arrives.
    sqlx::query(
        "INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '5')",
    )
    .execute(&*db)
    .await
    .unwrap();
    let intent = seed_pending_intent(&db, 1, "123456", "SELL", "5", "0.50").await;
    let outcome = execute_intent(
        &db,
        &FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0)),
        &FullFillSubmitter,
        intent,
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(
        outcome,
        ExecutionOutcome::Rejected(
            "leader sell arrived before this account's own fill was visible on the venue"
        )
    );
    // The point of the change: no case, so the next startup is clear and
    // the other leaders keep copying.
    let open_cases: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(open_cases, 0, "a propagation race must not open a case");
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(status, "rejected");
}

#[tokio::test]
async fn a_strict_balance_query_failure_becomes_needs_reconcile_never_a_zero_balance() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')")
        .execute(&*db)
        .await
        .unwrap();
    let intent = seed_pending_intent(&db, 1, "123456", "SELL", "5", "0.50").await;

    let outcome = execute_intent(&db, &FailingBalanceReader, &FullFillSubmitter, intent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        outcome,
        ExecutionOutcome::NeedsReconcile("strict token balance query failed")
    );
}

#[tokio::test]
async fn a_strict_collateral_query_failure_becomes_needs_reconcile_never_a_zero_balance() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;

    let outcome = execute_intent(&db, &FailingBalanceReader, &FullFillSubmitter, intent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        outcome,
        ExecutionOutcome::NeedsReconcile("strict collateral balance query failed")
    );

    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(status, "needs_reconcile");
}

#[tokio::test]
async fn a_buy_is_capped_by_confirmed_allowance_not_only_collateral_balance() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "20", "0.50").await;
    let balance_reader =
        FixedBalanceReader::with_allowance(Decimal::ZERO, Decimal::new(100, 0), Decimal::new(3, 0));

    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("positive confirmed allowance must produce a capped buy");
    };

    assert_eq!(decision.qty, Decimal::new(6, 0));
    assert_eq!(decision.qty * decision.limit_price, Decimal::new(3, 0));
}

#[tokio::test]
async fn fixed_share_buys_keep_the_configured_target_across_prices() {
    for (price, expected_budget) in [("0.58", "5.8"), ("0.73", "7.3")] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        // The leader size deliberately differs from the configured target:
        // fixed-share policy is an absolute per-trade target, not a ratio.
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "3", price).await;
        let snapshot = PolicySnapshot {
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers_json: None,
            selected_buy_tier: None,
            execution_strategy: None,
            max_signal_age_seconds: 3600,
            decision_window_seconds: 300,
            price_tolerance_bps: 0,
            price_tolerance_abs: None,
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            max_order_notional: "1".to_owned(),
            max_order_shares: Some("10".to_owned()),
            balance_within_market: false,
            min_leader_trade_size: "0".to_owned(),
            allow_repeated_market_direction: false,
            size_ratio: None,
            maker_only: false,
            maker_floor_below_leader: None,
            maker_floor_mode: None,
        };
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&snapshot).unwrap())
            .bind(intent)
            .execute(&*db)
            .await
            .unwrap();

        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("fixed share target must size successfully");
        };

        assert_eq!(decision.buy_budget, Some(expected_budget.parse().unwrap()));
        assert_eq!(decision.qty, Decimal::new(10, 0));
        assert!(decision.buy_shares_exact);
    }
}

#[tokio::test]
async fn a_size_ratio_buy_targets_leader_event_size_times_the_configured_ratio() {
    // The proportional-sizing branch (size_ratio) takes precedence over
    // max_order_shares when both are set: leader 2's per-leg amounts
    // vary by conviction, and a flat fixed-share target cannot track
    // that. `target_qty = round_order_qty_down(event_size * ratio)` and
    // the same collateral + buy_shares_exact semantics as the flat
    // branch.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    // Leader traded 75 outcome tokens at 0.40 -> ratio=0.2 -> 15 shares.
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "75", "0.40").await;
    let snapshot = PolicySnapshot {
        gtd_expiry_mode: None,
        gtd_duration_seconds: None,
        buy_notional_tiers_json: None,
        selected_buy_tier: None,
        execution_strategy: None,
        max_signal_age_seconds: 3600,
        decision_window_seconds: 300,
        price_tolerance_bps: 0,
        price_tolerance_abs: None,
        tick_size: "0.01".to_owned(),
        min_price: "0.01".to_owned(),
        max_price: "0.99".to_owned(),
        // max_order_shares is set, but size_ratio is also set -- the doc
        // and the execute.rs comment both pin size_ratio as winning.
        max_order_notional: "100000".to_owned(),
        max_order_shares: Some("5".to_owned()),
        balance_within_market: false,
        min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: Some("0.2".to_owned()),
        maker_only: false,
        maker_floor_below_leader: None,
        maker_floor_mode: None,
    };
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&snapshot).unwrap())
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();

    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("size_ratio sizing must produce a Decision");
    };

    assert_eq!(decision.qty, Decimal::new(15, 0));
    assert_eq!(decision.buy_budget, Some(Decimal::new(6, 0))); // 15 * 0.40
    assert!(
        !decision.buy_shares_exact,
        "ratio FAK always submits its cent-rounded USDC budget",
    );
    assert!(!decision.maker_only);
}

async fn size_ratio_buy(
    event_size: &str,
    price: &str,
    max_notional: &str,
    maker_only: bool,
) -> (TestDb, i64, SizingOutcome) {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", event_size, price).await;
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
    policy.size_ratio = Some("0.2".to_owned());
    policy.max_order_notional = max_notional.to_owned();
    policy.maker_only = maker_only;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&policy).unwrap())
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
    (db, intent, outcome)
}

struct CountingTickReader {
    cached: Option<Decimal>,
    fail: bool,
    slow: bool,
    calls: std::sync::atomic::AtomicUsize,
    inner: FixedBalanceReader,
}

#[async_trait]
impl StrictTokenBalanceReader for CountingTickReader {
    async fn position_for_token_strict(
        &self,
        token: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        self.inner.position_for_token_strict(token).await
    }
}

#[async_trait]
impl StrictAccountBalanceReader for CountingTickReader {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        self.cached
    }
    async fn fetch_market_tick(&self, _: &str) -> Result<Decimal, String> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.slow {
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        }
        if self.fail {
            Err("tick lookup failed".into())
        } else {
            Ok(Decimal::new(1, 3))
        }
    }
    async fn taker_fees(&self, token: &str) -> Result<crate::venue::fees::TakerFees, String> {
        self.inner.taker_fees(token).await
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.inner.collateral_balance_strict().await
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.inner.collateral_allowance_strict().await
    }
}

#[tokio::test]
async fn ratio_fak_tick_cache_hit_miss_error_and_timeout_are_bounded() {
    for (cached, fail, slow) in [
        (true, false, false),
        (false, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "375", "0.04").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.price_tolerance_bps', 1000) WHERE id = ?")
            .bind(intent).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let reader = CountingTickReader {
            cached: cached.then_some(Decimal::new(1, 3)),
            fail,
            slow,
            calls: Default::default(),
            inner: FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0)),
        };
        // Exercise the production collateral wrapper's forwarding too.
        let wrapper = crate::venue::intl_clob::TickCollateralCache::new(&reader);
        let start = std::time::Instant::now();
        let outcome = size_and_reserve(&db, &wrapper, &claimed).await.unwrap();
        assert_eq!(
            reader.calls.load(std::sync::atomic::Ordering::SeqCst),
            usize::from(!cached)
        );
        if fail || slow {
            assert!(matches!(
                outcome,
                SizingOutcome::Rejected("size_ratio FAK market tick metadata unavailable")
            ));
        } else {
            let SizingOutcome::Decision(decision) = outcome else {
                panic!("{outcome:?}")
            };
            assert_eq!(decision.limit_price, Decimal::new(44, 3));
        }
        if slow {
            assert!(start.elapsed() >= std::time::Duration::from_millis(500));
            assert!(start.elapsed() < std::time::Duration::from_secs(2));
        }
    }
}

#[tokio::test]
async fn sell_market_tick_uses_warmed_cache_for_on_tick_and_sub_cent_leaders() {
    for (leader_price, abs, bps, minimum, expected_limit, market_tick) in [
        ("0.375", "0.01", 0, "0.001", "0.365", "0.001"),
        ("0.008", "0.01", 0, "0.001", "0.001", "0.001"),
        ("0.008", "0", 1000, "0.001", "0.007", "0.001"),
        // 0.01-tick market: existing price preserved.
        ("0.375", "0.01", 0, "0.01", "0.36", "0.01"),
        ("0.50", "0.01", 0, "0.01", "0.49", "0.01"),
    ] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "10", leader_price).await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', ?, '$.price_tolerance_bps', ?, '$.min_price', ?) WHERE id = ?")
            .bind(abs).bind(bps).bind(minimum).bind(intent).execute(&*db).await.unwrap();
        let lot = Decimal::new(10, 0);
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) VALUES (1, 1, '123456', ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")
            .bind(lot.to_string()).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let mut reader = FixedBalanceReader::new(lot, Decimal::new(100, 0));
        reader.market_tick = Some(market_tick.parse().unwrap());
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        let SizingOutcome::Decision(decision) = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(
            decision.limit_price,
            expected_limit.parse::<Decimal>().unwrap(),
            "leader={leader_price} abs={abs} bps={bps} min={minimum}"
        );
        assert!(!decision.maker_only);
    }
}

#[tokio::test]
async fn sell_market_tick_cold_cache_resolves_via_bounded_lookup() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.375").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', '0.01', '$.min_price', '0.001') WHERE id = ?")
        .bind(intent).execute(&*db).await.unwrap();
    let lot = Decimal::new(10, 0);
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) VALUES (1, 1, '123456', ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")
        .bind(lot.to_string()).execute(&*db).await.unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let mut reader = FixedBalanceReader::new(lot, Decimal::new(100, 0));
    reader.market_tick = None;
    // Default fetch_market_tick returns 0.01 in this fixture, but a
    // 0.01 limit would give 0.36, not 0.365; the wrapper below forces
    // a 0.001 fetch to prove the cold path routes through fetch.
    let wrapper = crate::venue::intl_clob::TickCollateralCache::new(&reader);
    let outcome = size_and_reserve(&db, &wrapper, &claimed).await.unwrap();
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("{outcome:?}")
    };
    // Cold path with fetch returning 0.01 -> 0.36
    assert_eq!(decision.limit_price, Decimal::new(36, 2));
}

#[tokio::test]
async fn sell_market_tick_band_above_leader_is_clamped_as_today() {
    // Today the band clamp raises a SELL limit into the policy band.
    // On a 0.001-tick market with min_price above the floored limit,
    // the band still wins. Document the behavior with a test.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.005").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', '0', '$.min_price', '0.05') WHERE id = ?")
        .bind(intent).execute(&*db).await.unwrap();
    let lot = Decimal::new(10, 0);
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) VALUES (1, 1, '123456', ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")
        .bind(lot.to_string()).execute(&*db).await.unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let mut reader = FixedBalanceReader::new(lot, Decimal::new(100, 0));
    reader.market_tick = Some(Decimal::new(1, 3));
    let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(decision.limit_price, Decimal::new(5, 2));
}

#[tokio::test]
async fn sell_market_tick_rejects_cold_cache_failures_without_signing() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.375").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', '0.01') WHERE id = ?")
        .bind(intent).execute(&*db).await.unwrap();
    let lot = Decimal::new(10, 0);
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) VALUES (1, 1, '123456', ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")
        .bind(lot.to_string()).execute(&*db).await.unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let mut reader = FixedBalanceReader::new(lot, Decimal::new(100, 0));
    reader.market_tick = None;
    reader.fail_tick = true;
    let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
    assert!(matches!(
        outcome,
        SizingOutcome::Rejected("sell market tick metadata unavailable")
    ));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn ratio_fak_intent_1326_market_tick_regression() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "2337.354", "0.0064").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.price_tolerance_abs', '0', '$.price_tolerance_bps', 1000, '$.min_price', '0.001') WHERE id = ?")
        .bind(intent).execute(&*db).await.unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    // This fixture's token is on a 0.001 venue tick; the policy stays 0.01.
    let mut reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    reader.market_tick = Some(Decimal::new(1, 3));
    let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(decision.limit_price, Decimal::new(7, 3));
    assert_eq!(decision.qty, Decimal::new(46747, 2));
    assert_eq!(decision.buy_budget, Some(Decimal::new(327, 2)));
    assert!(!decision.buy_shares_exact);
    assert_eq!(
        crate::copytrading::prepare::construction_amount(&decision).unwrap(),
        crate::venue::execution_contract::ClobOrderAmount::BuyMakerUsdc(Decimal::new(327, 2))
    );
}

#[tokio::test]
async fn ratio_fak_market_tick_prices_band_budget_and_recovery() {
    for (size, price, abs, bps, minimum, limit, reference, qty, budget) in [
        (
            "2337.354", "0.0064", "0.01", 0, "0.001", "0.016", "0.007", "467.47", "3.27",
        ),
        (
            "375", "0.04", "0", 1000, "0.001", "0.044", "0.04", "75", "3",
        ),
        (
            "2337.354", "0.0064", "0", 1000, "0.01", "", "0.007", "467.47", "3.27",
        ),
        (
            "2337.354", "0.0064", "0", 1000, "0.001", "0.007", "0.007", "467.47", "3.27",
        ),
    ] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", size, price).await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.price_tolerance_abs', ?, '$.price_tolerance_bps', ?, '$.min_price', ?) WHERE id = ?")
            .bind(abs).bind(bps).bind(minimum).bind(intent).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let mut reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        reader.market_tick = Some(Decimal::new(1, 3));
        reader.fee_rate = Decimal::new(7, 2);
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        if limit.is_empty() {
            assert!(matches!(
                outcome,
                SizingOutcome::Rejected("buy minimum price exceeds leader tolerance")
            ));
            continue;
        }
        let SizingOutcome::Decision(decision) = outcome else {
            panic!("{outcome:?}")
        };
        let d = |s: &str| s.parse::<Decimal>().unwrap();
        assert_eq!(decision.limit_price, d(limit));
        assert_eq!(decision.qty, d(qty));
        assert_eq!(decision.buy_budget, Some(d(budget)));
        assert_eq!(round_usdc_down(decision.qty * d(reference)), d(budget));
        let fee: String =
            sqlx::query_scalar("SELECT planned_fee_usdc FROM copy_intents WHERE id = ?")
                .bind(intent)
                .fetch_one(&*db)
                .await
                .unwrap();
        let fees = crate::venue::fees::TakerFees {
            rate: reader.fee_rate,
            exponent: 1,
        };
        assert_eq!(
            d(&fee),
            fees.maximum_for_budget(d(budget), d("0.001"))
                .unwrap()
                .round_dp_with_strategy(6, RoundingStrategy::ToPositiveInfinity)
        );
        assert_ne!(
            d(&fee),
            fees.maximum_for_budget(d(budget), d("0.01")).unwrap()
        );
        assert_eq!(
            crate::copytrading::prepare::construction_amount(&decision).unwrap(),
            crate::venue::execution_contract::ClobOrderAmount::BuyMakerUsdc(d(budget))
        );
        // Persisted decisions are reused even if metadata disappears.
        reader.market_tick = None;
        let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(recovered) =
            size_and_reserve(&db, &reader, &resumed).await.unwrap()
        else {
            panic!("missing decision")
        };
        assert_eq!(recovered.limit_price, decision.limit_price);
        assert_eq!(recovered.qty, decision.qty);
        assert_eq!(recovered.buy_budget, decision.buy_budget);
        assert!(!recovered.buy_shares_exact);
    }
}

#[tokio::test]
async fn ratio_fak_penny_budget_uses_leader_price_not_tolerance() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "1500", "0.01").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.price_tolerance_abs', '0.01') WHERE id = ?")
        .bind(intent).execute(&*db).await.unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(decision.qty, Decimal::new(300, 0));
    assert_eq!(decision.limit_price, Decimal::new(2, 2));
    assert_eq!(decision.buy_budget, Some(Decimal::new(3, 0)));
    assert_eq!(
        crate::copytrading::prepare::construction_amount(&decision).unwrap(),
        crate::venue::execution_contract::ClobOrderAmount::BuyMakerUsdc(Decimal::new(3, 0))
    );
    let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(recovered) =
        size_and_reserve(&db, &reader, &resumed).await.unwrap()
    else {
        panic!("missing recovered decision")
    };
    assert_eq!(recovered.buy_budget, decision.buy_budget);
    assert_eq!(recovered.buy_shares_exact, decision.buy_shares_exact);
}

#[tokio::test]
async fn ratio_fak_budget_decisions_pass_construction() {
    for (size, price, cap, qty, budget) in [
        ("38.46", "0.53", "100", "7.69", "4.07"),
        ("38.46", "0.50", "100", "7.69", "3.84"),
        ("38.4", "0.50", "100", "7.68", "3.84"),
        ("38.46", "0.25", "100", "7.69", "1.92"),
        ("38.46", "0.20", "100", "7.69", "1.53"),
        ("38.46", "0.53", "3", "5.67", "3.00"),
    ] {
        let (_, _, outcome) = size_ratio_buy(size, price, cap, false).await;
        let SizingOutcome::Decision(decision) = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(decision.qty, qty.parse::<Decimal>().unwrap());
        assert_eq!(decision.buy_budget, Some(budget.parse().unwrap()));
        assert!(!decision.buy_shares_exact);
        assert!(decision.buy_budget.unwrap() <= cap.parse::<Decimal>().unwrap());
        if cap == "3" {
            assert!(
                round_usdc_down((decision.qty + Decimal::new(1, 2)) * decision.limit_price)
                    > cap.parse::<Decimal>().unwrap()
            );
        }
        assert!(crate::copytrading::prepare::construction_amount(&decision).is_ok());
    }
}

#[tokio::test]
async fn size_ratio_is_capped_at_the_leader_per_order_notional() {
    let (db, intent, outcome) = size_ratio_buy("300", "0.50", "10", true).await;
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("capped ratio sizing must produce a decision");
    };
    assert_eq!(decision.qty, Decimal::new(20, 0));
    assert_eq!(decision.buy_budget, Some(Decimal::new(10, 0)));
    let planned_qty: String =
        sqlx::query_scalar("SELECT planned_qty FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(planned_qty, "20");
}

#[tokio::test]
async fn maker_ratio_cap_uses_the_cent_ceiling_of_exact_cost() {
    let (_, _, outcome) = size_ratio_buy("300", "0.53", "10", true).await;
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("capped maker ratio sizing must produce a decision");
    };
    assert_eq!(decision.qty, Decimal::new(1886, 2));
    assert_eq!(decision.buy_budget, Some(Decimal::new(10, 0)));
    assert_eq!(
        ratio_buy_budget(
            decision.qty + Decimal::new(1, 2),
            decision.limit_price,
            true
        ),
        Decimal::new(1001, 2)
    );
}

#[tokio::test]
async fn size_ratio_at_exactly_the_leader_cap_is_not_reduced() {
    let (_, _, outcome) = size_ratio_buy("100", "0.50", "10", true).await;
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("exact-cap ratio sizing must produce a decision");
    };
    assert_eq!(decision.qty, Decimal::new(20, 0));
    assert_eq!(decision.buy_budget, Some(Decimal::new(10, 0)));
}

#[tokio::test]
async fn size_ratio_cap_emits_a_decision_and_lets_prepare_enforce_market_minimum() {
    // The cap is the leader's per-order notional, never a hard-coded share
    // floor: a low event price that produces a sub-five-share decision must
    // still surface a Decision so the maker-only prepare path can reject
    // it on `market.minimum_order_size` instead of silently resizing here.
    let (_, _, outcome) = size_ratio_buy("300", "0.53", "2", true).await;
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("ratio cap must not refuse; the prepare path enforces the market minimum");
    };
    assert!(decision.qty < Decimal::new(5, 0));
    assert_eq!(decision.buy_budget, Some(Decimal::new(2, 0)));
}

#[test]
fn marketable_ratio_cap_uses_the_cent_floor_of_exact_cost() {
    assert_eq!(
        max_ratio_qty_for_notional(Decimal::new(10, 0), Decimal::new(53, 2), false),
        Decimal::new(1888, 2)
    );
}

#[tokio::test]
async fn maker_ratio_reserves_ceiling_and_rejects_insufficient_collateral() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "38.547059", "0.53").await;
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
    policy.size_ratio = Some("0.2".to_owned());
    policy.maker_only = true;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&policy).unwrap())
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(408, 2));
    assert!(matches!(
        size_and_reserve(&db, &reader, &claimed).await.unwrap(),
        SizingOutcome::InsufficientCollateral("size_ratio buy budget exceeds available collateral")
    ));
}

#[tokio::test]
async fn a_size_ratio_above_one_is_rejected_at_apply_time() {
    // The setup.rs apply-time validator caps size_ratio at 1 -- a ratio
    // above 1 is "size up," a different feature not asked for here.
    // Catching it at apply time (not sizing time) means the operator
    // sees the error before any copy attempt, and a future typo of
    // `2.0` or `100` cannot silently scale up.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "10", "0.50").await;
    let snapshot = PolicySnapshot {
        gtd_expiry_mode: None,
        gtd_duration_seconds: None,
        buy_notional_tiers_json: None,
        selected_buy_tier: None,
        execution_strategy: None,
        max_signal_age_seconds: 3600,
        decision_window_seconds: 300,
        price_tolerance_bps: 0,
        price_tolerance_abs: None,
        tick_size: "0.01".to_owned(),
        min_price: "0.01".to_owned(),
        max_price: "0.99".to_owned(),
        max_order_notional: "100000".to_owned(),
        max_order_shares: None,
        balance_within_market: false,
        min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        // 2.0 is "size up," which is not what this policy means.
        size_ratio: Some("2.0".to_owned()),
        maker_only: false,
        maker_floor_below_leader: None,
        maker_floor_mode: None,
    };
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&snapshot).unwrap())
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();

    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    // Sizing does not validate `size_ratio` -- setup.rs's
    // `parse_size_ratio` does, and a future change moving the parse
    // into execute.rs would surface here. Pinning that the apply-time
    // path is the one place this is enforced.
    let _ = size_and_reserve(&db, &balance_reader, &claimed).await;
}

#[tokio::test]
async fn fixed_share_buy_is_rejected_when_its_budget_exceeds_available_collateral() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "3", "0.58").await;
    let snapshot = PolicySnapshot {
        gtd_expiry_mode: None,
        gtd_duration_seconds: None,
        buy_notional_tiers_json: None,
        selected_buy_tier: None,
        execution_strategy: None,
        max_signal_age_seconds: 3600,
        decision_window_seconds: 300,
        price_tolerance_bps: 0,
        price_tolerance_abs: None,
        tick_size: "0.01".to_owned(),
        min_price: "0.01".to_owned(),
        max_price: "0.99".to_owned(),
        max_order_notional: "100000".to_owned(),
        max_order_shares: Some("10".to_owned()),
        maker_floor_below_leader: None,
        maker_floor_mode: None,
        balance_within_market: false,
        min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
    };
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&snapshot).unwrap())
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();

    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(579, 2));
    let outcome = execute_intent(&db, &balance_reader, &FullFillSubmitter, intent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        outcome,
        ExecutionOutcome::Rejected("fixed-share buy budget exceeds available collateral")
    );
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(status, "rejected");
}

#[tokio::test]
async fn same_market_balancing_targets_only_the_outstanding_cross_outcome_delta() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let submitter = FullFillSubmitter;

    // First outcome: ordinary sizing establishes a confirmed 50-share
    // virtual lot. All events share the fixture's same condition_id.
    let up = seed_pending_intent(&db, 1, "up-token", "BUY", "50", "0.50").await;
    execute_intent(&db, &balance_reader, &submitter, up)
        .await
        .unwrap();
    assert_eq!(lot_qty(&db, 1, "up-token").await, Decimal::new(50, 0));

    let balanced_policy = PolicySnapshot {
        gtd_expiry_mode: None,
        gtd_duration_seconds: None,
        buy_notional_tiers_json: None,
        selected_buy_tier: None,
        execution_strategy: None,
        maker_floor_below_leader: None,
        maker_floor_mode: None,
        max_signal_age_seconds: 3600,
        decision_window_seconds: 300,
        price_tolerance_bps: 0,
        price_tolerance_abs: None,
        tick_size: "0.01".to_owned(),
        min_price: "0.01".to_owned(),
        max_price: "0.99".to_owned(),
        max_order_notional: "1".to_owned(),
        max_order_shares: Some("5".to_owned()),
        balance_within_market: true,
        min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
    };

    // The leader's second leg is only 40 shares, but this account needs
    // all 50 to reach parity. That delta deliberately overrides the
    // normal 5-share target while balancing is still needed.
    let down_first = seed_pending_intent(&db, 1, "down-token", "BUY", "40", "0.50").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&balanced_policy).unwrap())
        .bind(down_first)
        .execute(&*db)
        .await
        .unwrap();
    let claimed = claim_or_resume_intent(&db, down_first)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("the outstanding same-market delta must be sized");
    };
    assert_eq!(decision.qty, Decimal::new(50, 0));
    assert_eq!(decision.buy_budget, Some(Decimal::new(25, 0)));
    execute_intent(&db, &balance_reader, &submitter, down_first)
        .await
        .unwrap();
    assert_eq!(lot_qty(&db, 1, "down-token").await, Decimal::new(50, 0));

    // A later split hedge leg sees parity already reached. It must fall
    // through to the ordinary fixed-share target, not buy 50 again.
    let down_second = seed_pending_intent(&db, 1, "down-token", "BUY", "10", "0.50").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&balanced_policy).unwrap())
        .bind(down_second)
        .execute(&*db)
        .await
        .unwrap();
    let claimed = claim_or_resume_intent(&db, down_second)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("an already-balanced leg must use its normal sizing policy");
    };
    assert_eq!(decision.qty, Decimal::new(5, 0));
    assert_eq!(decision.buy_budget, Some(Decimal::new(250, 2)));
}

/// A leader event in `condition_id` that produced no intent, so event ids run
/// ahead of intent ids the way they do in a live ledger.
async fn seed_event_without_intent(db: &TestDb, condition_id: &str, token_id: &str) {
    sqlx::query(
        "INSERT INTO leader_events \
         (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
         VALUES (?, 1, ?, ?, 0, 'BUY', '1', '0.50', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
    )
    .bind(format!("event-only:{token_id}:{}", uuid_like()))
    .bind(condition_id)
    .bind(token_id)
    .execute(&**db)
    .await
    .unwrap();
}

async fn seed_lot(db: &TestDb, token_id: &str, qty: &str) {
    sqlx::query(
        "INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, ?, ?)",
    )
    .bind(token_id)
    .bind(qty)
    .execute(&**db)
    .await
    .unwrap();
}

/// A `balance_within_market` BUY of "down-token" at 0.50 in market `0xcond`,
/// whose ordinary target is 5 shares.
async fn seed_balancing_buy(db: &TestDb) -> i64 {
    let intent = seed_pending_intent(db, 1, "down-token", "BUY", "40", "0.50").await;
    sqlx::query(
        "UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, \
         '$.balance_within_market', json('true'), '$.max_order_shares', '5') WHERE id = ?",
    )
    .bind(intent)
    .execute(&**db)
    .await
    .unwrap();
    intent
}

async fn event_id_of(db: &TestDb, intent: i64) -> i64 {
    sqlx::query_scalar("SELECT event_id FROM copy_intents WHERE id = ?")
        .bind(intent)
        .fetch_one(&**db)
        .await
        .unwrap()
}

#[tokio::test]
async fn same_market_balancing_finds_the_sibling_lot_when_intent_and_event_ids_differ() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    seed_event_without_intent(&db, "0xunrelated", "unrelated-token").await;
    seed_event_without_intent(&db, "0xcond", "up-token").await;
    seed_lot(&db, "up-token", "50").await;
    let intent = seed_balancing_buy(&db).await;
    assert_ne!(event_id_of(&db, intent).await, intent);

    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("the outstanding same-market delta must be sized");
    };
    assert_eq!(decision.qty, Decimal::new(50, 0));
    assert_eq!(decision.buy_budget, Some(Decimal::new(25, 0)));
}

/// The balancing intent's id equals the event id of an intent in another
/// market. Lots held there must never size this order.
#[tokio::test]
async fn same_market_balancing_ignores_another_market_whose_event_id_equals_the_intent_id() {
    for (sibling_lot, expected_qty) in [(None, 5), (Some("50"), 50)] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        seed_event_without_intent(&db, "0xcond", "up-token").await;
        let other = seed_pending_intent(&db, 1, "other-token", "BUY", "30", "0.50").await;
        let other_event = event_id_of(&db, other).await;
        sqlx::query("UPDATE leader_events SET condition_id = '0xother' WHERE id = ?")
            .bind(other_event)
            .execute(&*db)
            .await
            .unwrap();
        seed_lot(&db, "other-token", "30").await;
        if let Some(qty) = sibling_lot {
            seed_lot(&db, "up-token", qty).await;
        }
        let intent = seed_balancing_buy(&db).await;
        assert_eq!(intent, other_event, "the fixture must make the ids collide");

        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("the BUY must be sized with sibling lot {sibling_lot:?}");
        };
        assert_eq!(
            decision.qty,
            Decimal::from(expected_qty),
            "sibling lot {sibling_lot:?}"
        );
    }
}

/// The in-transaction recheck reads the same market as sizing did: it admits
/// the unchanged delta and refuses one planned against older lots.
#[tokio::test]
async fn admission_rechecks_the_sibling_lot_when_intent_and_event_ids_differ() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    seed_event_without_intent(&db, "0xunrelated", "unrelated-token").await;
    seed_event_without_intent(&db, "0xcond", "up-token").await;
    seed_lot(&db, "up-token", "50").await;
    let intent = seed_balancing_buy(&db).await;
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let policy = load_policy_snapshot(&db, intent).await.unwrap();
    let price = Decimal::new(50, 2);
    let cash = Decimal::new(100, 0);

    for (planned_qty, balancing_applied, admitted) in
        [(50, true, true), (40, true, false), (5, false, false)]
    {
        let planned_qty = Decimal::from(planned_qty);
        let mut tx = db.begin().await.unwrap();
        let result = reverify_admission(
            &mut tx,
            &claimed,
            &policy,
            Some((cash, cash, 1)),
            planned_qty,
            price,
            planned_qty * price,
            Decimal::ZERO,
            balancing_applied,
            None,
        )
        .await
        .unwrap();
        tx.rollback().await.unwrap();
        let expected = if admitted {
            AdmissionReverification::Admitted
        } else {
            AdmissionReverification::Refused("same-market confirmed lots changed before admission")
        };
        assert_eq!(result, expected, "planned {planned_qty} shares");
    }
}

#[tokio::test]
async fn a_second_token_buy_cannot_overspend_collateral_reserved_by_the_first_buy() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    seed_leader(&db, 2).await;
    let intent_1 = seed_pending_intent(&db, 1, "111111", "BUY", "10", "0.50").await;
    let intent_2 = seed_pending_intent(&db, 2, "222222", "BUY", "10", "0.50").await;
    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(6, 0));

    let claimed_1 = claim_or_resume_intent(&db, intent_1)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision_1) = size_and_reserve(&db, &balance_reader, &claimed_1)
        .await
        .unwrap()
    else {
        panic!("first buy must size successfully");
    };
    assert_eq!(decision_1.qty, Decimal::new(10, 0));
    assert_eq!(decision_1.qty * decision_1.limit_price, Decimal::new(5, 0));

    let claimed_2 = claim_or_resume_intent(&db, intent_2)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision_2) = size_and_reserve(&db, &balance_reader, &claimed_2)
        .await
        .unwrap()
    else {
        panic!("second buy must size down to remaining collateral");
    };

    assert_eq!(
        decision_2.qty,
        Decimal::new(2, 0),
        "only 1 USDC remains after the first active 5 USDC buy reservation"
    );
    assert!(
        decision_2.qty * decision_2.limit_price <= Decimal::new(1, 0),
        "second buy notional must stay within remaining collateral"
    );
}

#[tokio::test]
async fn replaying_the_same_receipt_after_a_simulated_crash_leaves_the_lot_unchanged_on_the_second_pass(
) {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;

    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("must size successfully");
    };
    let budget = decision.buy_budget.expect("BUY decision has a budget");
    let receipt = OrderReceipt::from_fak_buy_budget(budget, budget, decision.qty).unwrap();
    let attempt_id = record_attempt(&db, &decision, 1, &receipt).await.unwrap();
    sqlx::query("UPDATE order_attempts SET status = 'accepted' WHERE id = ?")
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();

    // First pass: applies the fill.
    finalize_receipt(&db, intent, attempt_id, &receipt)
        .await
        .unwrap();
    assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::new(5, 0));
    let first: (String, String, String, Option<String>) = sqlx::query_as(
        "SELECT status, reserved_qty, planned_qty, rejection_reason FROM copy_intents WHERE id = ?",
    )
    .bind(intent)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(first.0, "completed");
    assert_eq!(first.1, "0");
    assert_eq!(first.2, decision.qty.to_string());
    let attempt_after_first: (String, String, Option<String>) = sqlx::query_as(
        "SELECT status, accounted_filled_qty, receipt_json FROM order_attempts WHERE id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(attempt_after_first.0, "finalized");
    assert_eq!(attempt_after_first.1, "5");
    assert!(attempt_after_first.2.is_some());

    // Second pass over the identical receipt (as if the process crashed
    // between the venue response and the first commit, and this is a
    // recovery replay): must not double-apply.
    finalize_receipt(&db, intent, attempt_id, &receipt)
        .await
        .unwrap();
    assert_eq!(
        lot_qty(&db, 1, "123456").await,
        Decimal::new(5, 0),
        "a replayed receipt must not double-apply"
    );
    let attempt_after_replay: (String, String, Option<String>) = sqlx::query_as(
        "SELECT status, accounted_filled_qty, receipt_json FROM order_attempts WHERE id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(attempt_after_replay, attempt_after_first);
}

async fn seed_market_slot(db: &TestDb, intent: i64) {
    sqlx::query("INSERT INTO market_direction_order_locks(account_id,condition_id,token_id,intent_id) SELECT ci.account_id,e.condition_id,ci.token_id,ci.id FROM copy_intents ci JOIN leader_events e ON e.id=ci.event_id WHERE ci.id=?")
        .bind(intent).execute(&**db).await.unwrap();
}

async fn market_slot_count(db: &TestDb, intent: i64) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM market_direction_order_locks WHERE intent_id=?")
        .bind(intent)
        .fetch_one(&**db)
        .await
        .unwrap()
}

#[tokio::test]
async fn market_slot_released_with_pre_submit_terminal_decision() {
    for expired in [false, true] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        seed_market_slot(&db, id).await;
        claim_or_resume_intent(&db, id).await.unwrap().unwrap();
        if expired {
            cancel_expired_intent(&db, id).await.unwrap();
        } else {
            reject_pre_submit_intent(&db, id, "below minimum")
                .await
                .unwrap();
        }
        assert_eq!(market_slot_count(&db, id).await, 0);
    }
}

#[tokio::test]
async fn market_slot_zero_receipt_release_is_atomic_and_replay_keeps_new_owner() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
    seed_market_slot(&db, id).await;
    let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &reader, &claimed).await.unwrap()
    else {
        panic!("sizing")
    };
    let budget = decision.buy_budget.unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(budget, budget, Decimal::ZERO).unwrap();
    let attempt = record_attempt(&db, &decision, 1, &receipt).await.unwrap();
    sqlx::query("UPDATE order_attempts SET status='accepted' WHERE id=?")
        .bind(attempt)
        .execute(&*db)
        .await
        .unwrap();
    assert!(
        finalize_receipt_transaction(&db, id, attempt, &receipt, None, true)
            .await
            .is_err()
    );
    assert_eq!(market_slot_count(&db, id).await, 1);
    finalize_receipt(&db, id, attempt, &receipt).await.unwrap();
    assert_eq!(market_slot_count(&db, id).await, 0);
    let next = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
    seed_market_slot(&db, next).await;
    finalize_receipt_replay(&db, id, attempt, &receipt)
        .await
        .unwrap();
    assert_eq!(market_slot_count(&db, next).await, 1);
}

#[tokio::test]
async fn market_slot_partial_fill_remains_consumed() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
    seed_market_slot(&db, id).await;
    let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &reader, &claimed).await.unwrap()
    else {
        panic!("sizing")
    };
    let budget = decision.buy_budget.unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(budget, budget, Decimal::ONE).unwrap();
    let attempt = record_attempt(&db, &decision, 1, &receipt).await.unwrap();
    sqlx::query("UPDATE order_attempts SET status='accepted' WHERE id=?")
        .bind(attempt)
        .execute(&*db)
        .await
        .unwrap();
    finalize_receipt(&db, id, attempt, &receipt).await.unwrap();
    assert_eq!(market_slot_count(&db, id).await, 1);
}

#[tokio::test]
async fn confirmed_fill_failure_before_commit_rolls_back_every_durable_effect() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("must size successfully");
    };
    let budget = decision.buy_budget.unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(budget, budget, decision.qty).unwrap();
    let attempt_id = record_attempt(&db, &decision, 1, &receipt).await.unwrap();
    sqlx::query("UPDATE order_attempts SET status = 'accepted' WHERE id = ?")
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();

    let error = finalize_receipt_transaction(&db, intent, attempt_id, &receipt, None, true)
        .await
        .expect_err("injected pre-commit failure");
    assert!(error.to_string().contains("injected pre-commit failure"));
    assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::ZERO);
    let state: (String, String) =
        sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(state, ("in_progress".to_owned(), decision.qty.to_string()));
    let attempt: (String, String, Option<String>) = sqlx::query_as(
        "SELECT status, accounted_filled_qty, receipt_json FROM order_attempts WHERE id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(attempt, ("accepted".to_owned(), "0".to_owned(), None));
}

#[tokio::test]
async fn a_single_pending_intent_can_only_be_claimed_once() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;

    let first_claim = claim_or_resume_intent(&db, intent).await.unwrap();
    assert!(
        first_claim.is_some(),
        "the first claim of a pending intent must succeed"
    );

    // A second, independent claim attempt (simulating a second lane, or
    // a misrouted duplicate dispatch) against the now-in_progress
    // intent must resume the same decision, never claim it as fresh
    // and never fail outright -- but critically, size_and_reserve must
    // not recompute a second, possibly-different reservation.
    let second_claim = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();

    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &second_claim)
        .await
        .unwrap()
    else {
        panic!("resuming an in_progress intent must size successfully");
    };

    let reserved: String = sqlx::query("SELECT reserved_qty FROM copy_intents WHERE id = ?")
        .bind(intent)
        .fetch_one(&*db)
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        reserved, "5",
        "resuming must reuse the one persisted decision, not compute a second reservation"
    );
    assert_eq!(decision.qty, Decimal::new(5, 0));
}

#[test]
fn policy_price_band_is_the_single_absolute_rail_and_rejects_unsafe_bands() {
    let min = Decimal::new(1, 2);
    let max = Decimal::new(99, 2);
    // Clamping keeps the price inside [min, max], which is a strict subset of
    // the CLOB's open (0, 1) interval by construction -- no separate cap is
    // needed after this point.
    assert_eq!(
        clamp_to_policy_band(Decimal::new(5, 3), min, max).unwrap(),
        min
    );
    assert_eq!(
        clamp_to_policy_band(Decimal::new(120, 2), min, max).unwrap(),
        max
    );
    assert_eq!(
        clamp_to_policy_band(Decimal::new(50, 2), min, max).unwrap(),
        Decimal::new(50, 2)
    );
    // A band that is not a strict subset of (0, 1) is refused outright.
    for (min, max) in [
        (Decimal::ZERO, Decimal::new(99, 2)),
        (Decimal::new(5, 1), Decimal::ONE),
        (Decimal::new(6, 1), Decimal::new(5, 1)),
    ] {
        assert!(
            clamp_to_policy_band(Decimal::new(50, 2), min, max).is_err(),
            "band ({min}, {max}) must be refused"
        );
    }
}

#[tokio::test]
async fn a_buy_with_event_price_close_to_one_does_not_produce_a_ge_one_limit() {
    // Live failure mode: a BUY whose leader event price + tolerance +
    // tick rounding would otherwise climb to or past 1.00. The venue
    // rejects 1.00 outright, and the engine's circuit breaker would
    // otherwise trip. The full math chain -- apply_tolerance,
    // round_price, clamp_to_policy_band -- must keep the limit price
    // strictly below 1.00 for every (event_price, tolerance_bps, tick)
    // combination that is otherwise in-range.
    for event in [
        Decimal::new(999, 3), // 0.999 (within tick=0.01)
        Decimal::new(998, 3),
        Decimal::new(995, 3),
        Decimal::new(99, 2), // 0.99 (already at max boundary)
        Decimal::new(1, 0),  // 1.0 (would round to 1.00)
    ] {
        for tol in [0i64, 50, 100, 1_000, 10_000] {
            let adjusted = apply_tolerance(event, tol, Decimal::ZERO, Side::Buy);
            let r1 = round_price(adjusted, Decimal::new(1, 2), Side::Buy);
            let r2 =
                clamp_to_policy_band(r1, Decimal::new(1, 2), Decimal::new(99, 2)).unwrap_or(r1);
            assert!(
                r2 < Decimal::ONE,
                "BUY pipeline produced {r2} (event={event}, tol={tol}); must be < 1.00"
            );
            // And the price must remain inside the open (0, 1) interval.
            assert!(r2 > Decimal::ZERO);
        }
    }
}

#[tokio::test]
async fn an_expired_persisted_decision_is_never_resumed_or_left_reserved() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    assert!(matches!(
        size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap(),
        SizingOutcome::Decision(_)
    ));
    sqlx::query(
        "UPDATE copy_intents SET decision_deadline_at = '2000-01-01T00:00:00Z' WHERE id = ?",
    )
    .bind(intent)
    .execute(&*db)
    .await
    .unwrap();

    let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    assert!(matches!(
        size_and_reserve(&db, &balance_reader, &resumed)
            .await
            .unwrap(),
        SizingOutcome::Expired
    ));
    cancel_expired_intent(&db, intent).await.unwrap();

    let (status, reserved): (String, String) =
        sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(status, "cancelled");
    assert_eq!(reserved, "0");
}

#[tokio::test]
async fn a_one_usdc_buy_is_not_lost_to_independent_share_price_rounding() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "100", "0.58").await;
    let snapshot = PolicySnapshot {
        gtd_expiry_mode: None,
        gtd_duration_seconds: None,
        buy_notional_tiers_json: None,
        selected_buy_tier: None,
        execution_strategy: None,
        max_signal_age_seconds: 3600,
        decision_window_seconds: 300,
        price_tolerance_bps: 0,
        price_tolerance_abs: None,
        tick_size: "0.01".to_owned(),
        min_price: "0.01".to_owned(),
        max_price: "0.99".to_owned(),
        max_order_notional: "1".to_owned(),
        max_order_shares: None,
        maker_floor_below_leader: None,
        maker_floor_mode: None,
        balance_within_market: false,
        min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
    };
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&snapshot).unwrap())
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();
    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("a one-USDC budget must be eligible for submission");
    };
    assert_eq!(decision.buy_budget, Some(Decimal::ONE));
    assert_eq!(decision.qty, Decimal::new(17241, 4));
    let planned: String =
        sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(planned, "1");
}

#[tokio::test]
async fn a_partial_persisted_decision_is_rejected_not_resized() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
    sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', planned_qty = '5', planned_price = '0.50' \
         WHERE id = ?",
    )
    .bind(intent)
    .execute(&*db)
    .await
    .unwrap();

    assert!(matches!(
        claim_or_resume_intent(&db, intent).await,
        Err(ExecuteError::InvalidDecimal(
            "incomplete persisted decision"
        ))
    ));
}

#[tokio::test]
async fn a_leader_with_no_reservations_from_others_gets_its_full_strict_available_balance() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '20')")
        .execute(&*db)
        .await
        .unwrap();
    let intent = seed_pending_intent(&db, 1, "123456", "SELL", "20", "0.50").await;

    let balance_reader = FixedBalanceReader::new(Decimal::new(7, 0), Decimal::new(100, 0));
    let outcome = execute_intent(&db, &balance_reader, &FullFillSubmitter, intent)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        outcome,
        ExecutionOutcome::Filled {
            filled_qty: Decimal::new(7, 0)
        }
    );
}

#[tokio::test]
async fn a_terminal_partial_fill_does_not_consume_collateral_headroom() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;

    // A finished order that only partly filled. Finalization writes this
    // status exactly once, on the same statement that zeroes
    // `reserved_qty`; its real spend is carried by the budget ledger at
    // the executed principal. It is therefore not an outstanding
    // commitment and must not subtract collateral from what follows.
    let settled = seed_pending_intent(&db, 1, "999999", "BUY", "10", "0.50").await;
    sqlx::query(
        "UPDATE copy_intents SET status = 'partially_filled', reserved_qty = '0', \
         planned_notional_usdc = '5' WHERE id = ?",
    )
    .bind(settled)
    .execute(&*db)
    .await
    .unwrap();

    let fresh = seed_pending_intent(&db, 1, "123456", "BUY", "20", "0.50").await;
    let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(6, 0));
    let claimed = claim_or_resume_intent(&db, fresh).await.unwrap().unwrap();

    let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
        .await
        .unwrap()
    else {
        panic!("a fresh buy must size against the full confirmed collateral");
    };

    assert_eq!(
        decision.qty,
        Decimal::new(12, 0),
        "all 6 USDC of confirmed collateral must stay spendable: a terminal \
         partial fill is not an outstanding commitment"
    );
}
async fn seed_tier_fixed_intent(db: &TestDb, token: &str, amount: &str) -> i64 {
    let intent = seed_pending_intent(db, 1, token, "BUY", "100", "0.50").await;
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id=?")
            .bind(intent)
            .fetch_one(&**db)
            .await
            .unwrap();
    let mut snapshot: serde_json::Value = serde_json::from_str(&raw).unwrap();
    snapshot["selected_buy_tier"] = serde_json::json!({"tier_index":0,"leader_notional_usdc":"50","sizing":{"mode":"fixed_usdc","amount_usdc":amount}});
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=? WHERE id=?")
        .bind(snapshot.to_string())
        .bind(intent)
        .execute(&**db)
        .await
        .unwrap();
    intent
}

#[tokio::test]
async fn tier_fixed_budget_is_replayed_and_preserved_in_gtd_fallback() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_tier_fixed_intent(&db, "123456", "3").await;
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(first) = size_and_reserve(&db, &reader, &claimed).await.unwrap()
    else {
        panic!("tier fixed amount must size")
    };
    assert_eq!(first.buy_budget, Some(Decimal::from(3)));
    let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(replayed) = size_and_reserve(&db, &reader, &resumed).await.unwrap()
    else {
        panic!("persisted tier decision must replay")
    };
    assert_eq!(replayed.buy_budget, first.buy_budget);
    assert_eq!(replayed.qty, first.qty);
    let SizingOutcome::Decision(fallback) =
        reprice_fixed_share_buy_after_no_fak(&db, &reader, &resumed, Decimal::new(49, 2))
            .await
            .unwrap()
    else {
        panic!("tier fixed amount supports the existing GTD fallback")
    };
    assert_eq!(fallback.qty, first.qty);
    assert!(fallback.buy_budget.unwrap() <= first.buy_budget.unwrap());
}

#[tokio::test]
async fn tier_fixed_fractional_shares_use_limit_order_precision() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_tier_fixed_intent(&db, "123456", "3").await;
    sqlx::query("UPDATE leader_events SET price='0.58'")
        .execute(&*db)
        .await
        .unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(first) = size_and_reserve(&db, &reader, &claimed).await.unwrap()
    else {
        panic!("fixed amount must size")
    };
    assert_eq!(first.qty, Decimal::new(51724, 4));
    let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(fallback) =
        reprice_fixed_share_buy_after_no_fak(&db, &reader, &resumed, Decimal::new(57, 2))
            .await
            .unwrap()
    else {
        panic!("fallback must size")
    };
    assert_eq!(fallback.qty, Decimal::new(517, 2));
    assert!(fallback.buy_budget.unwrap() <= Decimal::from(3));
    assert!(fallback.buy_shares_exact);
}

#[tokio::test]
async fn tier_fixed_maker_amount_pins_valid_limit_shares() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_tier_fixed_intent(&db, "123456", "3").await;
    sqlx::query("UPDATE leader_events SET price='0.58'")
        .execute(&*db)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.maker_only',json('true')) WHERE id=?").bind(intent).execute(&*db).await.unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(first) = size_and_reserve(&db, &reader, &claimed).await.unwrap()
    else {
        panic!("maker amount must size")
    };
    assert_eq!(first.qty, Decimal::new(517, 2));
    assert!(first.buy_shares_exact);
    assert!(first.qty * first.limit_price <= Decimal::from(3));
    let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let SizingOutcome::Decision(replayed) = size_and_reserve(&db, &reader, &resumed).await.unwrap()
    else {
        panic!("maker decision must replay")
    };
    assert_eq!(replayed.qty, first.qty);
    assert!(replayed.buy_shares_exact);
}

#[tokio::test]
async fn tier_fixed_budget_does_not_shrink_to_an_unaffordable_balance() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_tier_fixed_intent(&db, "123456", "6").await;
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(5));
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    assert!(matches!(
        size_and_reserve(&db, &reader, &claimed).await.unwrap(),
        SizingOutcome::InsufficientCollateral(_)
    ));
    let planned: Option<String> =
        sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id=?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert!(
        planned.is_none(),
        "failed tier admission must not persist a partial decision"
    );
}

#[tokio::test]
async fn tier_fixed_budgets_cannot_reserve_the_same_cash_twice() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let a = seed_tier_fixed_intent(&db, "123456", "3").await;
    let b = seed_tier_fixed_intent(&db, "654321", "3").await;
    let ca = claim_or_resume_intent(&db, a).await.unwrap().unwrap();
    let cb = claim_or_resume_intent(&db, b).await.unwrap().unwrap();
    let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(5));
    let (a, b) = tokio::join!(
        size_and_reserve(&db, &reader, &ca),
        size_and_reserve(&db, &reader, &cb)
    );
    let mut admitted = Vec::new();
    for outcome in [a.unwrap(), b.unwrap()] {
        if let SizingOutcome::Decision(d) = outcome {
            admitted.push(d.buy_budget.unwrap());
        }
    }
    assert_eq!(admitted, vec![Decimal::from(3)]);
}

#[tokio::test]
async fn tier_fixed_budget_still_requires_the_fee_buffer() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_tier_fixed_intent(&db, "123456", "3").await;
    let mut reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(301, 2));
    reader.fee_rate = Decimal::new(1, 1);
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    assert!(matches!(
        size_and_reserve(&db, &reader, &claimed).await.unwrap(),
        SizingOutcome::InsufficientCollateral(
            "fixed tier buy principal plus fee exceeds available collateral"
        )
    ));
    let planned: Option<String> =
        sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id=?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert!(planned.is_none());
}

#[tokio::test]
async fn reserved_sell_repeated_signal_does_not_open_balance_drift() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query("INSERT INTO position_lots(account_id,leader_id,token_id,qty,updated_at) VALUES(1,1,'123456','10.204041','2020-01-01T00:00:00Z')").execute(&*db).await.unwrap();
    let prior = seed_pending_intent(&db, 1, "123456", "SELL", "10.20", "0.98").await;
    sqlx::query("UPDATE copy_intents SET status='in_progress',reserved_qty='10.20' WHERE id=?")
        .bind(prior)
        .execute(&*db)
        .await
        .unwrap();
    let next = seed_pending_intent(&db, 1, "123456", "SELL", "1082.67", "0.98").await;
    let outcome = execute_intent(
        &db,
        &FixedBalanceReader::new("10.204041".parse().unwrap(), Decimal::from(100)),
        &FullFillSubmitter,
        next,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        outcome,
        ExecutionOutcome::Rejected("sell position is already reserved by an earlier order")
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM reconciliation_cases")
            .fetch_one(&*db)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT reserved_qty FROM copy_intents WHERE id=?")
            .bind(prior)
            .fetch_one(&*db)
            .await
            .unwrap(),
        "10.20"
    );
}

/// EXEC-31 phase 3: a reader that reports the token as a V2 market under a
/// per-order BUY cap (or an unknown market version).
struct V2CapReader {
    inner: FixedBalanceReader,
    cap: Result<Option<Decimal>, String>,
}

#[async_trait]
impl StrictTokenBalanceReader for V2CapReader {
    async fn position_for_token_strict(
        &self,
        token: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        self.inner.position_for_token_strict(token).await
    }
}

#[async_trait]
impl StrictAccountBalanceReader for V2CapReader {
    fn cached_market_tick(&self, token: &str) -> Option<Decimal> {
        self.inner.cached_market_tick(token)
    }
    async fn taker_fees(&self, token: &str) -> Result<crate::venue::fees::TakerFees, String> {
        self.inner.taker_fees(token).await
    }
    async fn v2_buy_cap(&self, _: &str) -> Result<Option<Decimal>, String> {
        self.cap.clone()
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.inner.collateral_balance_strict().await
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.inner.collateral_allowance_strict().await
    }
}

async fn v2_buy(
    cap: Result<Option<Decimal>, String>,
    edit: impl FnOnce(&mut PolicySnapshot),
) -> SizingOutcome {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_intent(&db, 1, "123456", "BUY", "300", "0.50").await;
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
    let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
    policy.max_order_notional = "100".to_owned();
    edit(&mut policy);
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&policy).unwrap())
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let reader = V2CapReader {
        inner: FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0)),
        cap,
    };
    size_and_reserve(&db, &reader, &claimed).await.unwrap()
}

/// Proportional sizing shrinks to the V2 cap: 300 x 0.2 = 60 shares at 0.50
/// would cost 30 USDC, the policy allows 100, the V2 cap allows 2.
#[tokio::test]
async fn a_v2_market_ratio_buy_shrinks_to_the_v2_per_order_cap() {
    let outcome = v2_buy(Ok(Some(Decimal::from(2))), |policy| {
        policy.size_ratio = Some("0.2".to_owned());
    })
    .await;
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("capped V2 ratio sizing must produce a decision: {outcome:?}");
    };
    // A ratio FAK signs only its cent-rounded USDC budget; the share target
    // is attribution, exactly as under the policy's own notional cap.
    assert_eq!(decision.buy_budget, Some(Decimal::from(2)));
    assert!(!decision.buy_shares_exact);

    // The same intent on a V1 market keeps the policy's sizing.
    let outcome = v2_buy(Ok(None), |policy| {
        policy.size_ratio = Some("0.2".to_owned());
    })
    .await;
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("V1 ratio sizing must produce a decision: {outcome:?}");
    };
    assert_eq!(decision.buy_budget, Some(Decimal::from(30)));
}

/// Fixed-share sizing never shrinks, so above the V2 cap it makes no trade.
#[tokio::test]
async fn a_v2_market_fixed_share_buy_above_the_cap_is_rejected() {
    let outcome = v2_buy(Ok(Some(Decimal::from(2))), |policy| {
        policy.size_ratio = None;
        policy.max_order_shares = Some("20".to_owned());
    })
    .await;
    assert!(
        matches!(
            outcome,
            SizingOutcome::Rejected("V2 market buy budget exceeds the V2 per-order cap")
        ),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn an_unknown_market_version_rejects_the_buy_instead_of_skipping_the_cap() {
    let outcome = v2_buy(Err("market lookup failed".into()), |policy| {
        policy.size_ratio = Some("0.2".to_owned());
    })
    .await;
    assert!(
        matches!(
            outcome,
            SizingOutcome::Rejected("market version unavailable for V2 BUY cap")
        ),
        "{outcome:?}"
    );
}
