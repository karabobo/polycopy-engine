use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

use super::*;
#[path = "latency_tests.rs"]
mod latency_tests;

#[path = "delayed_fak_tests.rs"]
mod delayed_fak_tests;
#[path = "fak_fallback_tests.rs"]
mod fak_fallback_tests;
#[path = "gtd_spec_tests.rs"]
mod gtd_spec_tests;
#[path = "maker_only_tests.rs"]
mod maker_only_tests;
#[path = "recovery_tests.rs"]
mod recovery_tests;
#[path = "runner_tests.rs"]
mod runner_tests;
use crate::copytrading::persistent::{
    init_config, PersistentRuntimeConfig, PersistentSubmitMarker,
};
use crate::venue::intl_clob::StrictTokenBalanceReader;
use crate::{
    copytrading::{db::open_and_migrate, plan::PolicySnapshot, reconcile::OrderId},
    venue::{
        intl_clob::{
            AccountTrade, OutcomeTokenId, StrictCollateralError, StrictPositionError,
            StrictTradeHistoryError,
        },
        OrderReceipt,
    },
};

/// Builds a `MarketResponse` fixture with sensible defaults for everything
/// except the fields a GTD-marker test wants to vary. Kept in tests because
/// the SDK's `MarketResponse` is `#[non_exhaustive]` and `derive_builder`-
/// required; a real production path never constructs one of these.
#[cfg(test)]
fn gtd_market_fixture(
    closed: bool,
    accepting_orders: bool,
    minimum_tick_size: Decimal,
    end_date_iso: Option<DateTime<Utc>>,
) -> polymarket_client_sdk_v2::clob::types::response::MarketResponse {
    use polymarket_client_sdk_v2::clob::types::response::{MarketResponse, Rewards};
    use polymarket_client_sdk_v2::types::{address, b256};

    MarketResponse::builder()
        .enable_order_book(true)
        .active(true)
        .closed(closed)
        .archived(false)
        .accepting_orders(accepting_orders)
        .accepting_order_timestamp("2024-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap())
        .minimum_order_size(Decimal::ONE)
        .minimum_tick_size(minimum_tick_size)
        .condition_id(b256!(
            "0x0000000000000000000000000000000000000000000000000000000000000001"
        ))
        .question_id(b256!(
            "0x0000000000000000000000000000000000000000000000000000000000000002"
        ))
        .question("test market".to_owned())
        .description("test description".to_owned())
        .market_slug("test-slug".to_owned())
        .end_date_iso(
            end_date_iso
                .unwrap_or_else(|| "2099-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()),
        )
        .seconds_delay(0)
        .fpmm(address!("0x0000000000000000000000000000000000000001"))
        .maker_base_fee(Decimal::ZERO)
        .taker_base_fee(Decimal::ZERO)
        .notifications_enabled(false)
        .neg_risk(false)
        .neg_risk_market_id(b256!(
            "0x0000000000000000000000000000000000000000000000000000000000000003"
        ))
        .neg_risk_request_id(b256!(
            "0x0000000000000000000000000000000000000000000000000000000000000004"
        ))
        .icon(String::new())
        .image(String::new())
        .rewards(Rewards::default())
        .is_50_50_outcome(false)
        .tokens(Vec::new())
        .tags(Vec::new())
        .build()
}

struct ExpiringPreparation<'a> {
    venue: &'a FakeVenue,
    pool: &'a SqlitePool,
}

impl EnvelopeFactory for ExpiringPreparation<'_> {
    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        let envelope = self.venue.prepare(decision).await?;
        // Deterministic preparation kill-point: time ran out during signing.
        sqlx::query(
            "UPDATE copy_intents SET decision_deadline_at = '2000-01-01T00:00:00Z' WHERE id = ?",
        )
        .bind(decision.intent_id)
        .execute(self.pool)
        .await
        .map_err(|e| e.to_string())?;
        Ok(envelope)
    }
}

#[tokio::test]
async fn deadline_expired_during_preparation_never_crosses_either_submit_marker() {
    for persistent in [false, true] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_buy(&db).await;
        let cfg =
            PersistentRuntimeConfig::from_values(1, true, "1", "10", "100", 86400, 1, 60).unwrap();
        init_config(&db, &cfg).await.unwrap();
        let venue = FakeVenue::succeeding(Decimal::new(5, 0));
        let factory = ExpiringPreparation {
            venue: &venue,
            pool: &db.pool,
        };
        let now = Utc::now();
        let result = if persistent {
            execute_one_intent_with_marker(
                &db,
                &FixedBalance(Decimal::new(100, 0)),
                &venue,
                &factory,
                &EmptyHistory,
                &PersistentSubmitMarker {
                    config: &cfg,
                    gate: None,
                },
                id,
                now,
            )
            .await
            .unwrap()
        } else {
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::new(100, 0)),
                &venue,
                &factory,
                &EmptyHistory,
                id,
                now,
            )
            .await
            .unwrap()
        };
        assert_eq!(result, OrchestrateOutcome::Expired);
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
        let row: (String, String) =
            sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id = ?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(row, ("cancelled".into(), "0".into()));
        let crossed: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM order_attempts WHERE submission_started_at IS NOT NULL",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(crossed, 0);
        let reserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM persistent_budget_reservations WHERE state = 'reserved'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(reserved, 0);
    }
}

struct DelayedMetadataFactory {
    venue: FakeVenue,
    warmed: std::sync::atomic::AtomicBool,
    started: std::sync::Arc<AtomicU64>,
}

impl EnvelopeFactory for DelayedMetadataFactory {
    fn warm_metadata<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            self.started.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            self.warmed.store(true, Ordering::SeqCst);
            Ok(())
        })
    }

    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        assert!(self.warmed.load(Ordering::SeqCst));
        self.venue.prepare(decision).await
    }
}

struct DelayedCollateral(std::sync::Arc<AtomicU64>);

#[async_trait]
impl StrictTokenBalanceReader for DelayedCollateral {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait]
impl StrictAccountBalanceReader for DelayedCollateral {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        Some(Decimal::new(1, 2))
    }
    async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
        Ok(crate::venue::fees::TakerFees {
            rate: Decimal::ZERO,
            exponent: 1,
        })
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        Ok(Decimal::new(100, 0))
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(Decimal::new(100, 0))
    }
}

#[tokio::test]
async fn metadata_and_collateral_overlap_before_fak_preparation() {
    let (db, id, _) = ratio_fak_fixture("38.46").await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let started = std::sync::Arc::new(AtomicU64::new(0));
    let balance = DelayedCollateral(started.clone());
    let factory = DelayedMetadataFactory {
        venue: FakeVenue::succeeding(Decimal::ZERO),
        warmed: std::sync::atomic::AtomicBool::new(false),
        started: started.clone(),
    };
    // Pause only after database setup. Keep a runnable driver while SQLite's
    // worker thread performs I/O, so automatic clock jumps cannot mask order.
    tokio::time::pause();
    let work = execute_one_intent(
        &db,
        &balance,
        &venue,
        &factory,
        &EmptyHistory,
        id,
        Utc::now(),
    );
    tokio::pin!(work);
    let start = tokio::time::Instant::now();
    let mut advanced = false;
    let watchdog = std::time::Instant::now();
    loop {
        assert!(
            watchdog.elapsed() < std::time::Duration::from_secs(10),
            "lookups did not overlap"
        );
        tokio::select! {
            biased;
            result = &mut work => {
                assert!(matches!(result.unwrap(), OrchestrateOutcome::Filled { .. }));
                break;
            }
            _ = tokio::task::yield_now() => {
                if !advanced && started.load(Ordering::SeqCst) == 2 {
                    // Tokio's timer wheel may round the deadline up by 1 ms.
                    tokio::time::advance(std::time::Duration::from_millis(201)).await;
                    advanced = true;
                }
            }
        }
    }
    assert!(advanced);
    assert_eq!(start.elapsed(), std::time::Duration::from_millis(201));
}

struct UnavailablePrefetch {
    venue: FakeVenue,
    timeout: bool,
    normal_preparations: AtomicU64,
}

impl EnvelopeFactory for UnavailablePrefetch {
    fn warm_metadata<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            if self.timeout {
                std::future::pending::<()>().await;
            }
            Err("advisory metadata unavailable".to_owned())
        })
    }

    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        self.normal_preparations.fetch_add(1, Ordering::SeqCst);
        self.venue.prepare(decision).await
    }
}

#[tokio::test]
async fn latency_expired_buy_cancels_advisory_warm() {
    let (db, id, _) = ratio_fak_fixture("38.46").await;
    sqlx::query("UPDATE copy_intents SET decision_deadline_at='2020-01-01T00:00:00Z' WHERE id=?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let factory = DelayedMetadataFactory {
        venue: FakeVenue::succeeding(Decimal::ZERO),
        warmed: Default::default(),
        started: Default::default(),
    };
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::ZERO),
        &venue,
        &factory,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(matches!(outcome, OrchestrateOutcome::Expired));
    assert!(!factory.warmed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn prefetch_error_or_timeout_still_uses_normal_preparation() {
    for timeout in [false, true] {
        let (db, id, _) = ratio_fak_fixture("38.46").await;
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        let factory = UnavailablePrefetch {
            venue: FakeVenue::succeeding(Decimal::ZERO),
            timeout,
            normal_preparations: AtomicU64::new(0),
        };
        let outcome = execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &factory,
            &EmptyHistory,
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        assert!(matches!(outcome, OrchestrateOutcome::Filled { .. }));
        assert_eq!(factory.normal_preparations.load(Ordering::SeqCst), 1);
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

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
            "polycopy-engine-orchestrate-test-{}-{nonce}-{counter}.sqlite",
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

struct FixedBalance(Decimal);

#[test]
fn no_fak_retry_uses_only_the_best_ask_not_the_depth_needed_for_five_shares() {
    let quote = no_fak_sweep_quote(
        [
            (Decimal::new(45, 2), Decimal::new(2, 0)),
            (Decimal::new(47, 2), Decimal::new(2, 0)),
            (Decimal::new(50, 2), Decimal::new(4, 0)),
        ],
        Decimal::new(5, 0),
    )
    .expect("valid fresh book");

    assert_eq!(quote.limit_price, Decimal::new(45, 2));
    assert_eq!(quote.visible_shares, Decimal::new(2, 0));
}

#[test]
fn no_fak_retry_never_escalates_to_the_last_visible_ask_when_depth_is_short() {
    let quote = no_fak_sweep_quote(
        [
            (Decimal::new(45, 2), Decimal::new(1, 0)),
            (Decimal::new(48, 2), Decimal::new(2, 0)),
        ],
        Decimal::new(5, 0),
    )
    .expect("short book still permits a partial FAK");

    assert_eq!(quote.limit_price, Decimal::new(45, 2));
    assert_eq!(quote.visible_shares, Decimal::new(1, 0));
}

#[async_trait]
impl StrictTokenBalanceReader for FixedBalance {
    async fn position_for_token_strict(
        &self,
        _token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(self.0)
    }
}

#[async_trait]
impl StrictAccountBalanceReader for FixedBalance {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        Some(Decimal::new(1, 2))
    }
    async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
        Ok(crate::venue::fees::TakerFees {
            rate: Decimal::ZERO,
            exponent: 1,
        })
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(Decimal::new(100, 0))
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(Decimal::new(100, 0))
    }
}

struct EmptyHistory;

#[async_trait]
impl StrictTradeHistoryReader for EmptyHistory {
    async fn trades_for_token_between(
        &self,
        _token_id: &OutcomeTokenId,
        _after: DateTime<Utc>,
        _before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Ok(Vec::new())
    }
}

struct RecoveredHistory;

#[async_trait]
impl StrictTradeHistoryReader for RecoveredHistory {
    async fn trades_for_token_between(
        &self,
        token_id: &OutcomeTokenId,
        _after: DateTime<Utc>,
        _before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Ok(vec![AccountTrade {
            trade_id: "trade-1".to_owned(),
            taker_order_id: "0xdead0".to_owned(),
            token_id: token_id.clone(),
            side: crate::venue::intl_clob::AccountTradeSide::Buy,
            price: Decimal::new(55, 2),
            size: Decimal::new(5, 0),
            // The recovery query's upper bound is captured immediately
            // before this fake is called. Keep the fixture inside that
            // closed window instead of racing a freshly-created timestamp
            // against it.
            match_time: Utc::now() - chrono::Duration::seconds(1),
            role: crate::venue::intl_clob::AccountTradeRole::Taker,
            status: crate::venue::intl_clob::AccountTradeStatus::Matched,
            maker_orders: Vec::new(),
        }])
    }
}

struct FakeVenue {
    // Maker-only best-ask injection point. `None` (the audit baseline)
    // means "the live book returned a top-of-book asked to FakeVenue ...
    cancel_count: AtomicU64,
    fak_prepare_count: AtomicU64,
    prepare_count: AtomicU64,
    submit_count: AtomicU64,
    submit_result: Mutex<Result<OrderReceipt, SubmitError>>,
    submit_results: Mutex<VecDeque<Result<OrderReceipt, SubmitError>>>,
    order_status: Mutex<String>,
    last_salt: Mutex<Option<u64>>,
    // New fields added so tests can drive the audit-flagged but never-tested
    // orchestrator branches (P0-3): the order_lookup_result overrides
    // `order_for_receipt` to return Err and exercise the strict-query
    // path. `query_receipt_result` overrides `query_prepared_envelope`
    // to return either Ok(Some(receipt)) (driving the happy path
    // reconcile_or_finalize branch), Ok(None) (the audit baseline), or
    // Err(detail) (driving the audit-baseline Err arm that maps to
    // `OrchestrateError::Submit(SubmitError::Local(_))`).
    order_lookup_result: Mutex<Option<Result<crate::venue::types::VenueOrderState, String>>>,
    query_receipt_result: Mutex<Option<Result<Option<OrderReceipt>, String>>>,
    // P0-3 step 8: `None` means "use the audit baseline size_matched
    // (5)"; a `Some(_)` value is surfaced verbatim by
    // `order_for_receipt`. Used by the zero-matched-size Err
    // e2e test below.
    size_matched_override: Mutex<Option<Decimal>>,
    // Maker-only best-ask injection point. `None` (the audit baseline)
    // means "the live book returned a top-of-book ask of 0.40," which
    // is more favorable than the leader-derived 0.42 ceiling for any
    // test that doesn't override it. `Some(Err(detail))` drives the
    // fail-closed path (best-ask fetch failure must become a
    // reject_pre_submit_intent, not a stale-price fallback). The
    // maker-only tests set this to Some(Ok(<their value>)) to verify
    // the min(leader-derived ceiling, best_ask) selection logic
    // branch-by-branch (best_ask < limit_price, > limit_price, == limit_price).
    best_ask_override: Mutex<Option<Result<Decimal, String>>>,
    minimum_order_size_override: Mutex<Option<Decimal>>,
    minimum_tick_size_override: Mutex<Option<Decimal>>,
}

impl FakeVenue {
    fn succeeding(filled: Decimal) -> Self {
        Self {
            prepare_count: AtomicU64::new(0),
            cancel_count: AtomicU64::new(0),
            fak_prepare_count: AtomicU64::new(0),
            submit_count: AtomicU64::new(0),
            submit_result: Mutex::new(Ok(OrderReceipt::from_fak_buy_budget(
                Decimal::new(5, 0),
                Decimal::new(5, 0),
                filled,
            )
            .expect("receipt"))),
            submit_results: Mutex::new(VecDeque::new()),
            order_status: Mutex::new("MATCHED".to_owned()),
            last_salt: Mutex::new(None),
            // Default: `order_for_receipt` succeeds with the current
            // `order_status`. Tests that need a failing lookup must
            // call `order_lookup_failure(...)` instead.
            order_lookup_result: Mutex::new(None),
            size_matched_override: Mutex::new(None),
            // Default: `query_prepared_envelope` returns Ok(None).
            query_receipt_result: Mutex::new(None),
            best_ask_override: Mutex::new(None),
            minimum_order_size_override: Mutex::new(None),
            minimum_tick_size_override: Mutex::new(None),
        }
    }

    fn transport_error() -> Self {
        Self {
            prepare_count: AtomicU64::new(0),
            cancel_count: AtomicU64::new(0),
            fak_prepare_count: AtomicU64::new(0),
            submit_count: AtomicU64::new(0),
            submit_result: Mutex::new(Err(SubmitError::Transport("connection reset".into()))),
            submit_results: Mutex::new(VecDeque::new()),
            order_status: Mutex::new("MATCHED".to_owned()),
            last_salt: Mutex::new(None),
            order_lookup_result: Mutex::new(None),
            size_matched_override: Mutex::new(None),
            query_receipt_result: Mutex::new(None),
            best_ask_override: Mutex::new(None),
            minimum_order_size_override: Mutex::new(None),
            minimum_tick_size_override: Mutex::new(None),
        }
    }

    /// Submission returns a *local* error (reconstruction/validation
    /// failed before the request left the process). Distinct from
    /// `transport_error()` because AGENTS.md requires a local failure
    /// to open a reconciliation case without ever marking the attempt
    /// `uncertain` -- the request never reached the venue.
    fn local_submission_failure(detail: &str) -> Self {
        Self {
            prepare_count: AtomicU64::new(0),
            cancel_count: AtomicU64::new(0),
            fak_prepare_count: AtomicU64::new(0),
            submit_count: AtomicU64::new(0),
            submit_result: Mutex::new(Err(SubmitError::Local(detail.to_owned()))),
            submit_results: Mutex::new(VecDeque::new()),
            order_status: Mutex::new("MATCHED".to_owned()),
            last_salt: Mutex::new(None),
            order_lookup_result: Mutex::new(None),
            size_matched_override: Mutex::new(None),
            query_receipt_result: Mutex::new(None),
            best_ask_override: Mutex::new(None),
            minimum_order_size_override: Mutex::new(None),
            minimum_tick_size_override: Mutex::new(None),
        }
    }

    /// `order_for_receipt` (the strict lookup in the query-first path)
    /// fails. Tests must pin that this opens `strict_query_failure`
    /// rather than retrying: the request may have crossed the network
    /// boundary and the venue is the only source of truth for the
    /// order's real state.
    fn order_lookup_failure(detail: &str) -> Self {
        Self {
            prepare_count: AtomicU64::new(0),
            cancel_count: AtomicU64::new(0),
            fak_prepare_count: AtomicU64::new(0),
            submit_count: AtomicU64::new(0),
            submit_result: Mutex::new(Ok(OrderReceipt::from_fak_buy_budget(
                Decimal::new(5, 0),
                Decimal::new(5, 0),
                Decimal::new(5, 0),
            )
            .expect("receipt"))),
            submit_results: Mutex::new(VecDeque::new()),
            order_status: Mutex::new("MATCHED".to_owned()),
            last_salt: Mutex::new(None),
            order_lookup_result: Mutex::new(Some(Err(detail.to_owned()))),
            query_receipt_result: Mutex::new(None),
            size_matched_override: Mutex::new(None),
            best_ask_override: Mutex::new(None),
            minimum_order_size_override: Mutex::new(None),
            minimum_tick_size_override: Mutex::new(None),
        }
    }

    /// `query_prepared_envelope` returns `Ok(Some(receipt))`. Drives
    /// the audit-flagged `reconcile_or_finalize` Some(receipt) branch
    /// (orchestrate.rs:522-532) without the venue-side race that
    /// currently keeps it untested. Pairs with a fixture that has
    /// already advanced the attempt past the submit boundary (so
    /// the recovery matrix routes the orchestrator to
    /// `RecoveryAction::ReconcileOrFinalize`).
    fn pre_accepted_with_receipt(receipt: OrderReceipt) -> Self {
        Self {
            prepare_count: AtomicU64::new(0),
            cancel_count: AtomicU64::new(0),
            fak_prepare_count: AtomicU64::new(0),
            submit_count: AtomicU64::new(0),
            // `submit_result` is unused on this path -- the attempt
            // is *already* accepted -- but seed it with the same
            // receipt so a future refactor that mistakenly routes
            // through `submit_exact_envelope` still produces a
            // matching receipt.
            submit_result: Mutex::new(Ok(receipt.clone())),
            submit_results: Mutex::new(VecDeque::new()),
            order_status: Mutex::new("MATCHED".to_owned()),
            last_salt: Mutex::new(None),
            order_lookup_result: Mutex::new(None),
            size_matched_override: Mutex::new(None),
            best_ask_override: Mutex::new(None),
            minimum_order_size_override: Mutex::new(None),
            minimum_tick_size_override: Mutex::new(None),
            query_receipt_result: Mutex::new(Some(Ok(Some(receipt)))),
        }
    }

    /// `query_prepared_envelope` returns `Err(detail)`. Drives the
    /// post-submission lookup-error arm of `reconcile_or_finalize`,
    /// which must open `strict_query_failure` and return
    /// `NeedsReconcile` (never propagate as a local pre-submit error).
    /// The request may have crossed the venue boundary, so only a later
    /// proven query may resolve it; the executor must never resubmit.
    ///
    /// Like `pre_accepted_with_receipt`, pairs with a fixture whose
    /// attempt is in `accepted` state so the orchestrator enters
    /// `RecoveryAction::ReconcileOrFinalize`.
    fn query_prepared_envelope_failure(detail: &str) -> Self {
        Self {
            prepare_count: AtomicU64::new(0),
            cancel_count: AtomicU64::new(0),
            fak_prepare_count: AtomicU64::new(0),
            submit_count: AtomicU64::new(0),
            submit_result: Mutex::new(Err(SubmitError::Local(
                "submit_result unused on this path".to_owned(),
            ))),
            submit_results: Mutex::new(VecDeque::new()),
            order_status: Mutex::new("MATCHED".to_owned()),
            last_salt: Mutex::new(None),
            order_lookup_result: Mutex::new(None),
            size_matched_override: Mutex::new(None),
            best_ask_override: Mutex::new(None),
            minimum_order_size_override: Mutex::new(None),
            minimum_tick_size_override: Mutex::new(None),
            query_receipt_result: Mutex::new(Some(Err(detail.to_owned()))),
        }
    }

    /// Sets the `order_for_receipt` `size_matched` override. Use
    /// to drive the audit-flagged zero-matched-size Err branch in
    /// `receipt_from_terminal_order_state` (orchestrate.rs:547-552)
    /// without hand-crafting an `OrderLookupResult` payload.
    fn with_size_matched(&self, size_matched: Decimal) -> &Self {
        *self
            .size_matched_override
            .lock()
            .expect("size matched lock") = Some(size_matched);
        self
    }

    fn set_order_status(&self, status: &str) {
        *self.order_status.lock().expect("order status lock") = status.to_owned();
    }

    fn no_fak_then_fill(filled: Decimal) -> Self {
        let venue = Self::succeeding(filled);
        *venue.submit_results.lock().expect("submit sequence lock") = VecDeque::from([
            Err(SubmitError::Rejected(
                "400 no orders found to match with FAK order".to_owned(),
            )),
            Ok(
                OrderReceipt::from_fak_buy_shares(Decimal::new(5, 0), Decimal::new(5, 0), filled)
                    .expect("fixed-share receipt"),
            ),
        ]);
        venue
    }

    fn with_minimum_order_size(&self, minimum_order_size: Decimal) -> &Self {
        self.minimum_order_size_override
            .lock()
            .expect("minimum_order_size_override lock")
            .replace(minimum_order_size);
        self
    }

    fn with_minimum_tick_size(&self, minimum_tick_size: Decimal) -> &Self {
        self.minimum_tick_size_override
            .lock()
            .expect("minimum_tick_size_override lock")
            .replace(minimum_tick_size);
        self
    }
}

impl EnvelopeFactory for FakeVenue {
    #[allow(clippy::manual_async_fn)]
    fn prepare(
        &self,
        decision: &SizedDecision,
    ) -> impl std::future::Future<Output = Result<PreparedOrderEnvelope, String>> + Send {
        let count = self.prepare_count.fetch_add(1, Ordering::SeqCst);
        self.fak_prepare_count.fetch_add(1, Ordering::SeqCst);
        let envelope = PreparedOrderEnvelope {
            token_id: decision.token_id.clone(),
            side: decision.side.as_str().to_owned(),
            price: decision.limit_price.to_string(),
            size: decision.qty.to_string(),
            buy_budget_usdc: decision.buy_budget.map(|budget| budget.to_string()),
            buy_shares_exact: decision.buy_shares_exact,
            salt: 1000 + count,
            order_type: "FAK".to_owned(),
            expires_at: None,
            post_only: false,
            expected_taker_order_id: format!("0xdead{count}"),
            signed_order_json: r#"{"order":{}}"#.to_owned(),
        };
        async move { Ok(envelope) }
    }

    fn sweep_quote_for_no_fak_retry<'a>(
        &'a self,
        _token_id: &'a str,
        _target_shares: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<NoFakSweepQuote, String>> + Send + 'a>> {
        Box::pin(async {
            Ok(NoFakSweepQuote {
                limit_price: Decimal::new(60, 2),
                visible_shares: Decimal::new(5, 0),
            })
        })
    }

    fn market_spec_for_gtd<'a>(
        &'a self,
        condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        // The fixture deliberately uses a hex-shaped condition id (`0xcond`)
        // and a decimal token id (`123456`). This assertion makes every
        // maker-only test a regression test for looking up GTD market data by
        // condition id rather than outcome token id.
        assert_eq!(
            condition_id, "0xcond",
            "GTD market lookup must use condition_id"
        );
        Box::pin(async {
            let minimum_order_size = (*self
                .minimum_order_size_override
                .lock()
                .expect("minimum_order_size_override lock"))
            .unwrap_or(Decimal::new(5, 0));
            let minimum_tick_size = (*self
                .minimum_tick_size_override
                .lock()
                .expect("minimum_tick_size_override lock"))
            .unwrap_or(Decimal::new(1, 2));
            Ok(GtdMarketSpec {
                expires_at: Utc::now() + chrono::Duration::minutes(5),
                tick_size: minimum_tick_size,
                minimum_order_size,
                game_start_time: None,
            })
        })
    }

    fn prepare_post_only_gtd_buy<'a>(
        &'a self,
        decision: &'a SizedDecision,
        expires_at: chrono::DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        // Every post-only GTD decision carries the market tick it was priced
        // and persisted with, so signing never validates against a stale
        // client tick cache (intents 238/256, 2026-12-04/05).
        let market_tick = (*self
            .minimum_tick_size_override
            .lock()
            .expect("minimum_tick_size_override lock"))
        .unwrap_or(Decimal::new(1, 2));
        assert_eq!(
            decision.tick_size,
            Some(market_tick),
            "post-only GTD decision must carry the persisted market tick"
        );
        let count = self.prepare_count.fetch_add(1, Ordering::SeqCst);
        let envelope = PreparedOrderEnvelope {
            token_id: decision.token_id.clone(),
            side: decision.side.as_str().to_owned(),
            price: decision.limit_price.to_string(),
            size: decision.qty.to_string(),
            buy_budget_usdc: decision.buy_budget.map(|budget| budget.to_string()),
            buy_shares_exact: true,
            salt: 1000 + count,
            order_type: "GTD".to_owned(),
            expires_at: Some(expires_at.to_rfc3339()),
            post_only: true,
            expected_taker_order_id: format!("0xgtd{count}"),
            signed_order_json: r#"{"order":{}}"#.to_owned(),
        };
        Box::pin(async move { Ok(envelope) })
    }

    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        _token_id: &'a str,
        leader_price: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
        // Override: `Some(Err(detail))` -> fail-closed. `Some(Ok(p))` -> fixed
        // best ask for this call (tests assert min(decision.limit_price, p)).
        // `None` -> audit baseline 0.40, which is more favorable than the
        // typical 0.42 leader-derived ceiling used in the maker-only tests.
        let result = self
            .best_ask_override
            .lock()
            .expect("best_ask_override lock")
            .clone();
        Box::pin(async move {
            match result {
                Some(value) => value.and_then(|price| {
                    observe_book([], [(price, Decimal::ONE)], leader_price, Utc::now())
                }),
                None => observe_book(
                    [],
                    [(Decimal::new(40, 2), Decimal::ONE)],
                    leader_price,
                    Utc::now(),
                ),
            }
        })
    }
}

struct FailingEnvelopeFactory;

impl EnvelopeFactory for FailingEnvelopeFactory {
    #[allow(clippy::manual_async_fn)]
    fn prepare(
        &self,
        _decision: &SizedDecision,
    ) -> impl std::future::Future<Output = Result<PreparedOrderEnvelope, String>> + Send {
        async { Err("signer unavailable".to_owned()) }
    }
}

impl CopyExecution for FakeVenue {
    async fn cancel_order(&self, id: &OrderId) -> Result<OrderId, String> {
        self.cancel_count.fetch_add(1, Ordering::SeqCst);
        Ok(id.clone())
    }

    #[allow(clippy::manual_async_fn)]
    fn position_for_token_strict(
        &self,
        _token_id: &str,
    ) -> impl std::future::Future<Output = Result<Decimal, String>> + Send {
        async { Ok(Decimal::ZERO) }
    }

    #[allow(clippy::manual_async_fn)]
    fn order_for_receipt(
        &self,
        order_id: &OrderId,
    ) -> impl std::future::Future<
        Output = Result<crate::copytrading::reconcile::VenueOrderState, String>,
    > + Send {
        let order_id = order_id.clone();
        let lookup_override = self
            .order_lookup_result
            .lock()
            .expect("order lookup lock")
            .clone();
        let status = self.order_status.lock().expect("order status lock").clone();
        let size_override = *self
            .size_matched_override
            .lock()
            .expect("size matched lock");
        async move {
            // Default behavior (no override): succeed with the current
            // `order_status`. Tests that need a failing lookup set the
            // override via `order_lookup_failure(...)`. Tests that need
            // a zero/non-default `size_matched` set the override via
            // `with_size_matched(...)` or the convenience
            // `with_terminal_zero_matched()`.
            if let Some(result) = lookup_override {
                return result;
            }
            Ok(crate::venue::types::VenueOrderState {
                gtd_settlement: crate::venue::types::GtdSettlement::Confirmed,
                order_id,
                status,
                size_matched: size_override.unwrap_or_else(|| Decimal::new(5, 0)),
            })
        }
    }

    fn query_delayed_fak(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        self.query_prepared_envelope(envelope)
    }

    #[allow(clippy::manual_async_fn)]
    fn query_prepared_envelope(
        &self,
        _envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        // P0-3 step 3 + step 7: honour the override if set, otherwise
        // fall back to the audit-baseline Ok(None). The override has
        // three meaningful shapes:
        //
        //   * `None`               -- audit baseline: Ok(None)
        //   * `Some(Ok(None))`     -- explicit Ok(None)
        //   * `Some(Ok(Some(r)))`  -- Some(receipt) happy path
        //   * `Some(Err(detail))`  -- Err arm (audited-but-untested
        //                             before step 7, drives
        //                             `OrchestrateError::Submit(
        //                             SubmitError::Local(_))`)
        let override_value = self
            .query_receipt_result
            .lock()
            .expect("query receipt lock")
            .clone();
        async move {
            match override_value {
                Some(result) => {
                    result.map(|receipt| receipt.map(|receipt| fake_principal(receipt, _envelope)))
                }
                None => Ok(None),
            }
        }
    }

    #[allow(clippy::manual_async_fn)]
    fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<OrderReceipt, SubmitError>> + Send {
        self.submit_count.fetch_add(1, Ordering::SeqCst);
        *self.last_salt.lock().expect("salt lock") = Some(envelope.salt);
        let result = self
            .submit_results
            .lock()
            .expect("submit sequence lock")
            .pop_front()
            .unwrap_or_else(|| {
                self.submit_result
                    .lock()
                    .expect("submit result lock")
                    .clone()
            });
        async move { result.map(|receipt| fake_principal(receipt, envelope)) }
    }
}

// Legacy fake fills execute at the envelope price unless a test explicitly
// supplies actual principal (price improvement / partial-fill regressions).
fn fake_principal(receipt: OrderReceipt, envelope: &PreparedOrderEnvelope) -> OrderReceipt {
    if envelope.side != "BUY" || receipt.executed_principal().is_some() {
        return receipt;
    }
    let principal = receipt.filled_qty() * envelope.price.parse::<Decimal>().unwrap();
    receipt.with_executed_principal(principal).unwrap()
}

async fn seed_account_and_schedule(db: &TestDb) {
    sqlx::query(
        "INSERT INTO accounts (id, label, signing_address, signature_type) \
         VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa')",
    )
    .execute(&db.pool)
    .await
    .expect("account must insert");
    sqlx::query(
        "INSERT INTO execution_schedule (id, shard_scheme_version, shard_algorithm, lane_count) \
         VALUES (1, 1, 'hash_mod_lane_count', 1)",
    )
    .execute(&db.pool)
    .await
    .expect("execution_schedule must insert");
}

async fn seed_leader(db: &TestDb, leader_id: i64) {
    sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (?, ?, 1)")
        .bind(leader_id)
        .bind(format!("leader-{leader_id}"))
        .execute(&db.pool)
        .await
        .expect("leader must insert");
}

async fn seed_pending_buy(db: &TestDb) -> i64 {
    seed_pending_buy_with_event_key(db, "activity:1:tok:BUY:5:1").await
}

async fn seed_pending_buy_with_event_key(db: &TestDb, event_key: &str) -> i64 {
    let event_id: i64 = sqlx::query_scalar(
        "INSERT INTO leader_events \
         (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
         VALUES (?, 1, '0xcond', '123456', 0, 'BUY', '5', '0.55', \
          strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now')) RETURNING id",
    )
    .bind(event_key)
    .fetch_one(&db.pool)
    .await
    .expect("event");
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
    sqlx::query_scalar(
        "INSERT INTO copy_intents \
         (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
          shard_scheme_version, lane_count, shard_id, status, decision_deadline_at) \
         VALUES (?, 1, 1, '123456', 'BUY', ?, 'hash', 1, 1, 0, 'pending', ?) RETURNING id",
    )
    .bind(event_id)
    .bind(serde_json::to_string(&snapshot).unwrap())
    .bind((Utc::now() + chrono::Duration::seconds(300)).to_rfc3339())
    .fetch_one(&db.pool)
    .await
    .expect("intent")
}

async fn set_fixed_share_policy(db: &TestDb, intent_id: i64) {
    set_fixed_share_policy_with_max_price(db, intent_id, "0.99").await;
}

async fn set_fixed_share_policy_with_max_price(db: &TestDb, intent_id: i64, max_price: &str) {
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
        max_price: max_price.to_owned(),
        maker_floor_below_leader: None,
        maker_floor_mode: None,
        max_order_notional: "100000".to_owned(),
        max_order_shares: Some("5".to_owned()),
        balance_within_market: false,
        min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
    };
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&snapshot).unwrap())
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
}

async fn seed_pending_sell(db: &TestDb) -> i64 {
    seed_pending_sell_with_event_key(db, "activity:1:tok:SELL:5:1").await
}

async fn seed_pending_sell_with_event_key(db: &TestDb, event_key: &str) -> i64 {
    let event_id: i64 = sqlx::query_scalar(
        "INSERT INTO leader_events \
         (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
         VALUES (?, 1, '0xcond', '123456', 0, 'SELL', '5', '0.55', \
          strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now')) RETURNING id",
    )
    .bind(event_key)
    .fetch_one(&db.pool)
    .await
    .expect("event");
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
    sqlx::query_scalar(
        "INSERT INTO copy_intents \
         (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
          shard_scheme_version, lane_count, shard_id, status, decision_deadline_at) \
         VALUES (?, 1, 1, '123456', 'SELL', ?, 'hash', 1, 1, 0, 'pending', ?) RETURNING id",
    )
    .bind(event_id)
    .bind(serde_json::to_string(&snapshot).unwrap())
    .bind((Utc::now() + chrono::Duration::seconds(300)).to_rfc3339())
    .fetch_one(&db.pool)
    .await
    .expect("intent")
}

async fn attempt_status(db: &TestDb, intent_id: i64) -> String {
    sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("attempt status")
}

#[test]
fn live_execute_guard_requires_exact_yes() {
    assert!(!live_execute_enabled(None));
    assert!(!live_execute_enabled(Some("YES")));
    assert!(!live_execute_enabled(Some("true")));
    assert!(live_execute_enabled(Some("yes")));
}

/// Replaces the persisted config_snapshot_json with a policy that has
/// `maker_only = true`. Used by the maker-only execution tests below to
/// route a sized decision through `prepare_maker_only_envelope` instead
/// of `envelopes.prepare`. The persisted snapshot is what
/// `load_policy_snapshot` reads in `size_and_reserve`, so flipping the
/// field on the persisted row is what flips the orchestrate branch.
async fn set_maker_only_policy(db: &TestDb, intent_id: i64) {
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
        // A flat 5-share target so SizedDecision.qty is a deterministic
        // 5 regardless of which branch (size_ratio vs flat) is taken.
        max_order_shares: Some("5".to_owned()),
        balance_within_market: false,
        min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: true,
        maker_floor_below_leader: None,
        maker_floor_mode: None,
    };
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&snapshot).unwrap())
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_crash_after_prepare_does_not_rebuild_the_envelope() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::new(528846, 5));
    let first = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("first pass");
    assert!(matches!(first, OrchestrateOutcome::Filled { .. }));
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 1);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);

    let db2 = TestDb::new().await;
    seed_account_and_schedule(&db2).await;
    seed_leader(&db2, 1).await;
    let intent_id = seed_pending_buy(&db2).await;
    let venue = FakeVenue::succeeding(Decimal::new(528846, 5));
    let claimed = claim_or_resume_intent(&db2, intent_id)
        .await
        .unwrap()
        .unwrap();
    let decision = match size_and_reserve(&db2, &FixedBalance(Decimal::new(100, 0)), &claimed)
        .await
        .unwrap()
    {
        SizingOutcome::Decision(decision) => decision,
        _ => panic!("expected a persisted sizing decision"),
    };
    let envelope = venue.prepare(&decision).await.unwrap();
    load_or_prepare_attempt(&db2, intent_id, 1, &envelope)
        .await
        .unwrap();
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 1);

    let outcome = execute_one_intent(
        &db2,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("resume");
    assert!(matches!(outcome, OrchestrateOutcome::Filled { .. }));
    assert_eq!(
        venue.prepare_count.load(Ordering::SeqCst),
        1,
        "resume must not sign a second envelope"
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(*venue.last_salt.lock().unwrap(), Some(1000));
}

struct AssertGtdIdBeforeSubmitting<'a> {
    expected_id: &'a str,
    fail_before_mark: bool,
}

impl SubmitAttemptMarker for AssertGtdIdBeforeSubmitting<'_> {
    fn mark_submitting<'a>(
        &'a self,
        pool: &'a SqlitePool,
        intent_id: i64,
        attempt_id: i64,
        now: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<(), OrchestrateError>> + Send + 'a>> {
        Box::pin(async move {
            let row: (String, Option<String>, String) = sqlx::query_as(
                "SELECT status, venue_order_id, envelope_json FROM order_attempts WHERE id = ? AND intent_id = ?",
            )
            .bind(attempt_id)
            .bind(intent_id)
            .fetch_one(pool)
            .await
            .unwrap();
            let envelope: PreparedOrderEnvelope = serde_json::from_str(&row.2).unwrap();
            assert_eq!(row.0, "prepared");
            assert_eq!(row.1.as_deref(), Some(self.expected_id));
            assert_eq!(envelope.expected_taker_order_id, self.expected_id);
            if self.fail_before_mark {
                return Err(OrchestrateError::Prepare(
                    "injected crash before submit marker".to_owned(),
                ));
            }
            StandardSubmitAttemptMarker::default()
                .mark_submitting(pool, intent_id, attempt_id, now)
                .await
        })
    }
}

#[tokio::test]
async fn legacy_prepared_gtd_backfills_original_id_before_submit_marker() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let claimed = claim_or_resume_intent(&db, intent_id)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision) =
        size_and_reserve(&db, &FixedBalance(Decimal::new(100, 0)), &claimed)
            .await
            .unwrap()
    else {
        panic!("decision");
    };
    let mut decision = decision;
    // As the production post-only path does: the persisted market tick.
    decision.tick_size = Some(Decimal::new(1, 2));
    let envelope = venue
        .prepare_post_only_gtd_buy(&decision, Utc::now() + chrono::Duration::minutes(5))
        .await
        .unwrap();
    load_or_prepare_attempt(&db, intent_id, 1, &envelope)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET venue_order_id = NULL WHERE intent_id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &AssertGtdIdBeforeSubmitting {
            expected_id: &envelope.expected_taker_order_id,
            fail_before_mark: false,
        },
        intent_id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Resting);
    assert_eq!(
        venue.prepare_count.load(Ordering::SeqCst),
        1,
        "resume must not sign again"
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn gtd_id_backfill_replays_without_resigning_after_pre_marker_crash() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let claimed = claim_or_resume_intent(&db, intent_id)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision) =
        size_and_reserve(&db, &FixedBalance(Decimal::new(100, 0)), &claimed)
            .await
            .unwrap()
    else {
        panic!("decision");
    };
    let mut decision = decision;
    // As the production post-only path does: the persisted market tick.
    decision.tick_size = Some(Decimal::new(1, 2));
    let envelope = venue
        .prepare_post_only_gtd_buy(&decision, Utc::now() + chrono::Duration::minutes(5))
        .await
        .unwrap();
    load_or_prepare_attempt(&db, intent_id, 1, &envelope)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET venue_order_id = NULL WHERE intent_id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let failing_marker = AssertGtdIdBeforeSubmitting {
        expected_id: &envelope.expected_taker_order_id,
        fail_before_mark: true,
    };
    let first = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &failing_marker,
        intent_id,
        Utc::now(),
    )
    .await;
    assert!(first.is_err());
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let state: (String, Option<String>) =
        sqlx::query_as("SELECT status, venue_order_id FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        state,
        (
            "prepared".to_owned(),
            Some(envelope.expected_taker_order_id.clone())
        )
    );

    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &AssertGtdIdBeforeSubmitting {
            expected_id: &envelope.expected_taker_order_id,
            fail_before_mark: false,
        },
        intent_id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Resting);
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 1);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn conflicting_prepared_gtd_order_id_blocks_before_marker_and_venue() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let claimed = claim_or_resume_intent(&db, intent_id)
        .await
        .unwrap()
        .unwrap();
    let SizingOutcome::Decision(decision) =
        size_and_reserve(&db, &FixedBalance(Decimal::new(100, 0)), &claimed)
            .await
            .unwrap()
    else {
        panic!("decision");
    };
    let mut decision = decision;
    // As the production post-only path does: the persisted market tick.
    decision.tick_size = Some(Decimal::new(1, 2));
    let envelope = venue
        .prepare_post_only_gtd_buy(&decision, Utc::now() + chrono::Duration::minutes(5))
        .await
        .unwrap();
    load_or_prepare_attempt(&db, intent_id, 1, &envelope)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET venue_order_id = 'other-id' WHERE intent_id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        OrchestrateOutcome::NeedsReconcile("GTD prepared order ID is not verified",)
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let row: (String, String) =
        sqlx::query_as("SELECT status, venue_order_id FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(row, ("prepared".to_owned(), "other-id".to_owned()));
    let cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(cases, 1);
}

#[tokio::test]
async fn a_transport_error_marks_uncertain_and_never_resubmits() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::transport_error();
    let first = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("transport pass");
    assert_eq!(first, OrchestrateOutcome::Uncertain);
    assert_eq!(attempt_status(&db, intent_id).await, "uncertain");
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);

    let second = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("query-first pass");
    assert_eq!(
        second,
        OrchestrateOutcome::NeedsReconcile("lost submission")
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn open_reconciliation_for_account_token_excludes_and_blocks_later_intents() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let blocked_intent = seed_pending_buy_with_event_key(&db, "activity:1:tok:BUY:5:blocked").await;
    crate::copytrading::reconcile::open_reconciliation_case(
        &db,
        blocked_intent,
        None,
        "unknown_submission",
        "manual unresolved canary",
    )
    .await
    .expect("reconciliation case");
    let later_intent = seed_pending_buy_with_event_key(&db, "activity:1:tok:BUY:5:later").await;

    let runnable = list_runnable_intents(&db, 1).await.expect("runnable");
    assert!(
        !runnable.contains(&later_intent),
        "a later same-token intent must not be runnable while an open case exists"
    );

    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        later_intent,
        Utc::now(),
    )
    .await
    .expect("direct execute must fail closed");
    assert_eq!(
        outcome,
        OrchestrateOutcome::Blocked("account/token needs reconciliation")
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let later_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(later_intent)
        .fetch_one(&db.pool)
        .await
        .expect("later status");
    assert_eq!(later_status, "pending");
}

#[tokio::test]
async fn runnable_intents_are_prioritized_by_earliest_deadline_not_token_name() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let later_deadline = seed_pending_buy_with_event_key(&db, "activity:1:tok:BUY:5:later").await;
    let earlier_deadline =
        seed_pending_buy_with_event_key(&db, "activity:1:tok:BUY:5:earlier").await;

    // Deliberately make the later deadline sort first lexicographically by
    // token. The old ORDER BY token_id, id would starve the urgent intent.
    sqlx::query("UPDATE copy_intents SET token_id = ?, decision_deadline_at = ? WHERE id = ?")
        .bind("aaa-later-deadline")
        .bind("2030-01-01T00:01:00.000Z")
        .bind(later_deadline)
        .execute(&db.pool)
        .await
        .expect("later deadline must update");
    sqlx::query("UPDATE copy_intents SET token_id = ?, decision_deadline_at = ? WHERE id = ?")
        .bind("zzz-earlier-deadline")
        .bind("2030-01-01T00:00:01.000Z")
        .bind(earlier_deadline)
        .execute(&db.pool)
        .await
        .expect("earlier deadline must update");

    assert_eq!(
        list_runnable_intents(&db, 1)
            .await
            .expect("runnable intents"),
        vec![earlier_deadline, later_deadline]
    );
}

#[tokio::test]
async fn resting_gtd_does_not_starve_next_same_token_intent() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let old = seed_pending_buy_with_event_key(&db, "activity:old:gtd").await;
    set_maker_only_policy(&db, old).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            old,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    let fresh = seed_pending_buy_with_event_key(&db, "activity:fresh:buy").await;
    sqlx::query("UPDATE copy_intents SET decision_deadline_at = ? WHERE id = ?")
        .bind((Utc::now() + chrono::Duration::seconds(30)).to_rfc3339())
        .bind(fresh)
        .execute(&db.pool)
        .await
        .unwrap();
    // This fixture represents a leader whose repeat-direction policy already
    // admitted the new signal; the runner must not bypass planning's gate.
    let (polls, work) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert_eq!(polls, vec![old]);
    assert_eq!(work, vec![fresh]);
    venue.set_order_status("LIVE");
    for id in polls {
        assert_eq!(
            poll_accepted_gtd_intent(&db, &venue, id, Utc::now())
                .await
                .unwrap(),
            OrchestrateOutcome::Resting
        );
    }
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        work[0],
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(
        matches!(outcome, OrchestrateOutcome::Filled { .. }),
        "{outcome:?}"
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(fresh)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_ne!(status, "cancelled");
}

#[tokio::test]
async fn reconciliation_locked_gtd_still_enters_poll_phase_and_blocks_new_work() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let old = seed_pending_buy_with_event_key(&db, "activity:locked:gtd").await;
    set_maker_only_policy(&db, old).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            old,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    let fresh = seed_pending_buy_with_event_key(&db, "activity:locked:new").await;
    sqlx::query("INSERT INTO reconciliation_cases (account_id, token_id, intent_id, case_type, detail) VALUES (1, '123456', ?, 'unknown_submission', 'manual lock')")
        .bind(fresh).execute(&db.pool).await.unwrap();
    let (polls, work) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert_eq!(polls, vec![old]);
    assert!(work.is_empty());
    let outcome = poll_accepted_gtd_intent(&db, &venue, polls[0], Utc::now())
        .await
        .unwrap();
    assert!(matches!(outcome, OrchestrateOutcome::Blocked(_)));
    assert!(gtd_poll_requires_fuse(&outcome));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let fresh_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(fresh)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(fresh_status, "pending");
}

#[test]
fn unsafe_gtd_poll_outcomes_stop_the_tick_but_retry_does_not() {
    assert!(!gtd_poll_requires_fuse(
        &OrchestrateOutcome::GtdLookupRetry {
            detail: "temporary 404".into(),
            remaining: chrono::Duration::seconds(30),
        }
    ));
    assert!(gtd_poll_requires_fuse(&OrchestrateOutcome::Uncertain));
    assert!(gtd_poll_requires_fuse(&OrchestrateOutcome::NeedsReconcile(
        "unknown"
    )));
    assert!(gtd_poll_requires_fuse(&OrchestrateOutcome::Blocked(
        "locked"
    )));
}

#[tokio::test]
async fn all_accepted_gtds_are_polled_before_one_new_intent() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let mut old_ids = Vec::new();
    for key in ["activity:gtd:first", "activity:gtd:second"] {
        let id = seed_pending_buy_with_event_key(&db, key).await;
        set_maker_only_policy(&db, id).await;
        assert_eq!(
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::new(100, 0)),
                &venue,
                &venue,
                &EmptyHistory,
                id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Resting
        );
        old_ids.push(id);
    }
    let fresh = seed_pending_buy_with_event_key(&db, "activity:gtd:third").await;
    let (polls, work) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert_eq!(polls, old_ids);
    assert_eq!(work, vec![fresh]);
    venue.set_order_status("LIVE");
    for id in polls {
        assert_eq!(
            poll_accepted_gtd_intent(&db, &venue, id, Utc::now())
                .await
                .unwrap(),
            OrchestrateOutcome::Resting
        );
    }
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    assert!(execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        work[0],
        Utc::now()
    )
    .await
    .is_ok());
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn expired_zero_fill_gtd_releases_budget_for_next_signal() {
    for matched in [Decimal::ZERO, Decimal::new(2, 0)] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_buy(&db).await;
        sqlx::query("INSERT INTO market_direction_order_locks(account_id,condition_id,token_id,intent_id) SELECT ci.account_id,e.condition_id,ci.token_id,ci.id FROM copy_intents ci JOIN leader_events e ON e.id=ci.event_id WHERE ci.id=?")
            .bind(id).execute(&db.pool).await.unwrap();
        set_maker_only_policy(&db, id).await;
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        let cfg =
            PersistentRuntimeConfig::from_values(1, true, "1", "5", "5", 86400, 1, 60).unwrap();
        init_config(&db, &cfg).await.unwrap();
        let first = execute_one_intent_with_marker(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            &PersistentSubmitMarker {
                config: &cfg,
                gate: None,
            },
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(first, OrchestrateOutcome::Resting);
        venue.set_order_status("EXPIRED");
        *venue.size_matched_override.lock().unwrap() = Some(matched);
        let result = poll_accepted_gtd_intent(&db, &venue, id, Utc::now())
            .await
            .unwrap();
        let state: String = sqlx::query_scalar("SELECT state FROM persistent_budget_reservations WHERE order_attempt_id IN (SELECT id FROM order_attempts WHERE intent_id = ?)")
            .bind(id).fetch_one(&db.pool).await.unwrap();
        let slots: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM market_direction_order_locks WHERE intent_id=?",
        )
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(slots, i64::from(matched > Decimal::ZERO));
        if matched == Decimal::ZERO {
            assert_eq!(result, OrchestrateOutcome::Expired);
            assert_eq!(state, "released_pre_boundary");
            let next = seed_pending_buy_with_event_key(&db, "activity:after-zero-gtd").await;
            set_maker_only_policy(&db, next).await;
            venue.set_order_status("LIVE");
            assert_eq!(
                execute_one_intent_with_marker(
                    &db,
                    &FixedBalance(Decimal::new(100, 0)),
                    &venue,
                    &venue,
                    &EmptyHistory,
                    &PersistentSubmitMarker {
                        config: &cfg,
                        gate: None,
                    },
                    next,
                    Utc::now()
                )
                .await
                .unwrap(),
                OrchestrateOutcome::Resting
            );
        } else {
            assert_eq!(
                result,
                OrchestrateOutcome::Filled {
                    filled_qty: matched
                }
            );
            assert_eq!(state, "reserved");
        }
    }
}

#[tokio::test]
async fn filled_class_gtd_zero_match_is_uncertain_not_expired() {
    for status in ["MATCHED", "FILLED", "CONFIRMED", "MINED"] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_buy(&db).await;
        set_maker_only_policy(&db, id).await;
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        let cfg =
            PersistentRuntimeConfig::from_values(1, true, "1", "10", "100", 86400, 1, 60).unwrap();
        init_config(&db, &cfg).await.unwrap();
        let result = execute_one_intent_with_marker(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            &PersistentSubmitMarker {
                config: &cfg,
                gate: None,
            },
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(result, OrchestrateOutcome::Resting);
        venue.set_order_status(status);
        *venue.size_matched_override.lock().unwrap() = Some(Decimal::ZERO);
        let result = poll_accepted_gtd_intent(&db, &venue, id, Utc::now())
            .await
            .unwrap();
        assert_eq!(result, OrchestrateOutcome::Uncertain, "{status}");
        let row: (String, String) = sqlx::query_as("SELECT a.status, i.status FROM order_attempts a JOIN copy_intents i ON i.id = a.intent_id WHERE i.id = ?")
            .bind(id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(row, ("uncertain".into(), "needs_reconcile".into()));
        let cases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND case_type = 'unknown_submission'")
            .bind(id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(cases, 1);
        let state: String = sqlx::query_scalar("SELECT state FROM persistent_budget_reservations WHERE order_attempt_id IN (SELECT id FROM order_attempts WHERE intent_id = ?)")
            .bind(id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(state, "reserved");
        let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(lots, 0);
    }
}

#[tokio::test]
async fn gtd_lookup_retry_does_not_change_accepted_attempt() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let old = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, old).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            old,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    let fresh = seed_pending_buy_with_event_key(&db, "activity:retry:fresh").await;
    let failed_lookup = FakeVenue::order_lookup_failure("temporary 404");
    let (polls, work) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert_eq!(polls, vec![old]);
    assert_eq!(work, vec![fresh]);
    let retry = poll_accepted_gtd_intent(&db, &failed_lookup, polls[0], Utc::now())
        .await
        .unwrap();
    assert!(matches!(retry, OrchestrateOutcome::GtdLookupRetry { .. }));
    assert!(!gtd_poll_requires_fuse(&retry));
    let status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ?")
            .bind(old)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "accepted");
    let open_cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(old)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open_cases, 0, "retry must not create a reconciliation lock");
    assert!(execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &failed_lookup,
        &failed_lookup,
        &EmptyHistory,
        work[0],
        Utc::now()
    )
    .await
    .is_ok());
    assert_eq!(failed_lookup.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn expired_gtd_lookup_failure_stops_before_new_intent() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let old = seed_pending_buy_with_event_key(&db, "activity:failure:gtd").await;
    set_maker_only_policy(&db, old).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            old,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.expires_at', ?) WHERE intent_id = ?")
        .bind((Utc::now() - chrono::Duration::minutes(6)).to_rfc3339())
        .bind(old).execute(&db.pool).await.unwrap();
    let fresh = seed_pending_buy_with_event_key(&db, "activity:failure:fresh").await;
    let failed_lookup = FakeVenue::order_lookup_failure("404");
    let (polls, work) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert_eq!(polls, vec![old]);
    assert_eq!(work, vec![fresh]);
    let outcome = poll_accepted_gtd_intent(&db, &failed_lookup, polls[0], Utc::now())
        .await
        .unwrap();
    // EVIDENCE-02: no venue terminal isolates the token instead of fusing;
    // the open case still stops new work on that token before it starts.
    assert_eq!(outcome, OrchestrateOutcome::Resting);
    assert!(!gtd_poll_requires_fuse(&outcome));
    let (_, work) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert!(
        !work.contains(&fresh),
        "the isolated token admits no new work"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(fresh)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "pending");
    assert_eq!(failed_lookup.submit_count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovered_order_id_with_non_terminal_order_state_opens_reconciliation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::transport_error();

    let first = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("transport pass");
    assert_eq!(first, OrchestrateOutcome::Uncertain);
    venue.set_order_status("LIVE");

    let recovered = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &RecoveredHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("recovery pass");
    assert_eq!(
        recovered,
        OrchestrateOutcome::NeedsReconcile("strict order state not terminal")
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);

    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent status");
    assert_eq!(intent_status, "needs_reconcile");
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND case_type = 'unknown_submission' AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("case count");
    assert_eq!(case_count, 1);
    let lot_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .expect("lot count");
    assert_eq!(lot_count, 0);
}

#[tokio::test]
async fn a_buy_fill_uses_the_receipt_filled_qty_not_the_requested_size() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let filled = Decimal::new(528846, 5);
    let venue = FakeVenue::succeeding(filled);
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("fill");
    assert_eq!(outcome, OrchestrateOutcome::Filled { filled_qty: filled });
    let lot: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("lot");
    assert_eq!(lot.parse::<Decimal>().unwrap(), filled);
    assert_ne!(lot.parse::<Decimal>().unwrap(), Decimal::new(5, 0));
}

#[tokio::test]
async fn a_fixed_share_buy_accounts_a_venue_overfill_instead_of_local_failure() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_fixed_share_policy(&db, intent_id).await;
    let filled = Decimal::new(54, 1);
    let venue = FakeVenue::succeeding(filled);
    *venue.submit_result.lock().unwrap() =
        Ok(
            OrderReceipt::from_fak_buy_shares(Decimal::new(5, 0), Decimal::new(5, 0), filled)
                .expect("overfill receipt"),
        );

    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("overfill must be accounted");
    assert_eq!(outcome, OrchestrateOutcome::Filled { filled_qty: filled });
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let lot: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("lot");
    assert_eq!(lot.parse::<Decimal>().unwrap(), filled);
    let cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("cases");
    assert_eq!(cases, 0);
}

#[tokio::test]
async fn maker_only_sell_uses_market_millitick_instead_of_policy_cent_tick() {
    struct MillitickBalance;

    #[async_trait]
    impl StrictTokenBalanceReader for MillitickBalance {
        async fn position_for_token_strict(
            &self,
            _: &OutcomeTokenId,
        ) -> Result<Decimal, StrictPositionError> {
            Ok(Decimal::new(100, 0))
        }
    }

    #[async_trait]
    impl StrictAccountBalanceReader for MillitickBalance {
        fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
            Some(Decimal::new(1, 3))
        }
        async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Ok(Decimal::new(100, 0))
        }
        async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Ok(Decimal::new(100, 0))
        }
    }

    for (leader_price, tolerance, expected_price) in [
        ("0.375", "0.01", "0.365"),
        ("0.007", "0", "0.007"),
        ("0.007", "0.01", "0.001"),
    ] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')")
            .execute(&db.pool).await.unwrap();
        let intent = seed_pending_sell(&db).await;
        set_maker_only_policy(&db, intent).await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.tick_size', '0.01', '$.min_price', '0.001', '$.price_tolerance_abs', ?) WHERE id = ?")
            .bind(tolerance).bind(intent).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE leader_events SET size = '30', price = ? WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
            .bind(leader_price).bind(intent).execute(&db.pool).await.unwrap();
        let venue = FakeVenue::succeeding(Decimal::new(6, 0));
        let outcome = execute_one_intent(
            &db,
            &MillitickBalance,
            &venue,
            &venue,
            &EmptyHistory,
            intent,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            OrchestrateOutcome::Filled {
                filled_qty: Decimal::new(6, 0)
            }
        );
        let json: String =
            sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
                .bind(intent)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let envelope: PreparedOrderEnvelope = serde_json::from_str(&json).unwrap();
        assert_eq!(
            envelope.price.parse::<Decimal>().unwrap(),
            expected_price.parse::<Decimal>().unwrap(),
            "leader={leader_price} tolerance={tolerance}"
        );
        assert_eq!(envelope.side, "SELL");
        assert_eq!(envelope.order_type, "FAK");
        assert!(!envelope.post_only);
        assert_eq!(
            envelope.size.parse::<Decimal>().unwrap(),
            Decimal::new(6, 0)
        );
    }
}

#[tokio::test]
async fn a_sell_fill_decrements_the_leader_virtual_lot() {
    // P0-4 (end-to-end): the SELL path was zero-covered by the
    // orchestrator tests before this round. The `execute` module
    // has SELL tests (seed_pending_intent + FullFillSubmitter), but
    // the orchestrator's `execute_one_intent` flow -- the one that
    // walks `submit_exact_envelope` + `finalize_receipt` + lot
    // decrement -- was never exercised end-to-end for SELL.
    //
    // AGENTS.md invariant: only confirmed `filled_qty` changes
    // virtual lots. For a SELL this means decrementing the
    // leader-specific virtual lot, not the account's strict balance.
    // This test pins that a successful SELL finalizes with a lot
    // decrement and the receipt's filled_qty is authoritative.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;

    // Pre-seed a leader-1 virtual lot of 10 so the SELL has
    // something to decrement. The `a_sell_without_a_tracked_virtual_lot_is_rejected`
    // test in execute.rs already pins the rejection path; here we
    // exercise the happy path.
    sqlx::query(
        "INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')",
    )
    .execute(&db.pool)
    .await
    .expect("seed lot");

    let intent_id = seed_pending_sell(&db).await;
    let filled = Decimal::new(5_000_000, 6); // 5.0 shares
    let venue = FakeVenue::succeeding(filled);

    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("sell fill");

    assert_eq!(outcome, OrchestrateOutcome::Filled { filled_qty: filled });

    // The leader's lot must be decremented by the receipt's
    // filled_qty. AGENTS.md: "only confirmed `filled_qty` changes
    // virtual lots" applies to SELL decrement exactly as it does
    // to BUY increment.
    let lot: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("lot after sell");
    assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::new(5, 0));

    // No phantom lot on a different token: the SELL must not have
    // created any other lots.
    let lot_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .expect("lot count");
    assert_eq!(lot_count, 1);
}

#[tokio::test]
async fn an_accepted_sell_recovery_decrements_the_virtual_lot_without_resubmit() {
    // P3-3: recovery coverage must be side-complete. An accepted SELL
    // whose receipt was lost after the venue boundary must query/finalize
    // exactly once, decrement its leader-specific virtual lot by confirmed
    // filled_qty, and never submit or prepare a duplicate FAK.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query(
        "INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')",
    )
    .execute(&db.pool)
    .await
    .expect("seed SELL lot");
    let intent_id = seed_pending_sell(&db).await;
    let filled = Decimal::new(5, 0);
    let venue = FakeVenue::succeeding(filled);

    // First pass establishes the exact persisted prepared envelope and
    // attempt. Its receipt represents the venue-side fill.
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(10, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now(),
        )
        .await
        .expect("initial SELL submit"),
        OrchestrateOutcome::Filled { filled_qty: filled }
    );

    // Rewind only the durable local accounting to model a crash between
    // accepted and receipt finalization. Restore the pre-sale lot so the
    // recovery pass proves the decrement itself, not an already-applied
    // effect.
    sqlx::query(
        "UPDATE position_lots SET qty = '10' \
         WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .execute(&db.pool)
    .await
    .expect("restore pre-crash lot");
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', accounted_filled_qty = '0' \
         WHERE intent_id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .expect("rewind accepted attempt");
    sqlx::query("UPDATE copy_intents SET status = 'in_progress' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("rewind intent");

    let recovery_venue = FakeVenue::pre_accepted_with_receipt(
        OrderReceipt::from_fak_sell_shares(Decimal::new(5, 0), Decimal::new(5, 0), filled)
            .expect("SELL receipt"),
    );
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(10, 0)),
            &recovery_venue,
            &recovery_venue,
            &EmptyHistory,
            intent_id,
            Utc::now(),
        )
        .await
        .expect("recovery must finalize confirmed SELL"),
        OrchestrateOutcome::Filled { filled_qty: filled }
    );
    assert_eq!(recovery_venue.submit_count.load(Ordering::SeqCst), 0);
    assert_eq!(recovery_venue.prepare_count.load(Ordering::SeqCst), 0);
    let lot: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("SELL lot after recovery");
    assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::new(5, 0));
    assert_eq!(attempt_status(&db, intent_id).await, "finalized");
}

#[tokio::test]
async fn a_pre_submit_envelope_failure_releases_reservation_without_attempt_or_submit() {
    // P3-4: signing/preparation happens before the HTTP boundary. A failure
    // must be a definitive local rejection, not a stranded in_progress
    // reservation and not an exception a runner may blindly retry.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));

    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &FailingEnvelopeFactory,
            &EmptyHistory,
            intent_id,
            Utc::now(),
        )
        .await
        .expect("local preparation failure must be finalized locally"),
        OrchestrateOutcome::Rejected
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let (status, reserved): (String, String) =
        sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "rejected");
    assert_eq!(reserved, "0");
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(attempts, 0);
    let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots WHERE account_id = 1")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lots, 0);
}

#[tokio::test]
async fn a_definitive_rejection_prepares_one_fresh_retry_without_phantom_lot() {
    // P3-4: a venue 4xx proves no order was created, so exactly one fresh
    // envelope may be prepared on the next cycle. This is deliberately
    // unlike Transport/lookup failures: it must not mark uncertain or open
    // reconciliation, and it must never credit a lot before a receipt.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Rejected("price moved".to_owned()));

    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Rejected
    );
    assert_eq!(attempt_status(&db, intent_id).await, "rejected");
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots WHERE account_id = 1")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lots, 0);

    // The next run uses a new signed envelope/attempt, then a proven receipt
    // can finalize exactly one lot. It does not reuse the rejected attempt.
    *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_budget(
        Decimal::new(5, 0),
        Decimal::new(5, 0),
        Decimal::new(5, 0),
    )
    .unwrap());
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(5, 0)
        }
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    let attempt_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(attempt_count, 2);
    let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::new(5, 0));
}

async fn set_ratio_retry_policy(db: &TestDb, intent_id: i64, flat_shares: Option<&str>) {
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
    policy.size_ratio = Some("0.2".to_owned());
    policy.max_order_shares = flat_shares.map(str::to_owned);
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&policy).unwrap())
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE leader_events SET size = '75' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
        .bind(intent_id).execute(&db.pool).await.unwrap();
}

async fn ratio_fak_fixture_with_price(
    size: &str,
    price: &str,
) -> (TestDb, i64, PersistentRuntimeConfig) {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    set_ratio_retry_policy(&db, id, None).await;
    sqlx::query("UPDATE leader_events SET size = ?, price = ? WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
        .bind(size).bind(price).bind(id).execute(&db.pool).await.unwrap();
    let cfg =
        PersistentRuntimeConfig::from_values(1, true, "1", "10", "100", 86400, 1, 60).unwrap();
    init_config(&db, &cfg).await.unwrap();
    (db, id, cfg)
}

async fn ratio_fak_fixture(size: &str) -> (TestDb, i64, PersistentRuntimeConfig) {
    ratio_fak_fixture_with_price(size, "0.53").await
}

/// The per-Leader budget exists so one Leader running dry does not stop the
/// others. That only holds if the runner's own path turns the error into a
/// skipped signal; the variant was introduced with a comment saying the
/// caller would intercept it, and nothing did. In production the error
/// travelled up as EXIT_BUDGET_STATE -- which systemd is configured not to
/// restart -- and "leader 2 rolling budget exhausted: used=9.36
/// requested=9.3590 cap=10" halted copying for all seven Leaders for eight
/// hours. This drives the real marker, so an `Err` here is that outage.
#[tokio::test]
async fn a_leader_out_of_budget_is_a_skipped_signal_not_a_halt() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;

    // A budget this Leader cannot afford the pending order under, while the
    // account ceiling stays generous: the per-Leader gate is what fires.
    sqlx::query(
        "INSERT INTO leader_policy \
         (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
          tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, \
          rolling_budget_usdc, budget_window_seconds) \
         VALUES (1, 3, 3, 100, '0.01', '0.01', '0.99', '5', '0', '0.5', 600)",
    )
    .execute(&db.pool)
    .await
    .expect("leader policy");

    let cfg = PersistentRuntimeConfig::from_values(1, true, "1", "5", "1000", 86_400, 1, 60)
        .expect("valid persistent config");
    init_config(&db, &cfg)
        .await
        .expect("init persistent config");

    sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', \
         planned_qty = '5', planned_price = '0.55', planned_notional_usdc = '1' \
         WHERE id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .expect("seed intent in_progress + planned fields");

    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        intent_id,
        Utc::now(),
    )
    .await
    .expect("an exhausted Leader budget must not propagate as a runner error");

    assert_eq!(outcome, OrchestrateOutcome::Rejected);

    let (status, reason): (String, Option<String>) =
        sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("intent row");
    assert_eq!(status, "rejected", "the signal is skipped, durably");
    assert!(
        reason
            .unwrap_or_default()
            .contains("rolling budget exhausted"),
        "the ledger must say which limit skipped it"
    );

    // Nothing was submitted and nothing was reserved: this is a pre-boundary
    // refusal, so it must not consume budget it was just denied.
    let reserved: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM persistent_budget_reservations WHERE state = 'reserved'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("reservation count");
    assert_eq!(reserved, 0);
}

/// Account rolling-window partner to
/// `a_leader_out_of_budget_is_a_skipped_signal_not_a_halt`. The per-Leader
/// path was changed to skip the signal instead of halting; the owner wants
/// the same for the account cap so a 24h spent budget no longer takes the
/// runner down for everyone. The two paths used to share the same fail-closed
/// exit; this test pins the new shape against the real
/// `PersistentSubmitMarker` so a regression to the legacy `BudgetExceeded`
/// path (and therefore an `Err` propagating to the runner) fails loudly.
#[tokio::test]
async fn an_account_out_of_budget_is_a_skipped_signal_not_a_halt() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;

    // Generous per-Leader budget so the per-Leader gate does NOT fire -- the
    // account cap must be the one that refuses. The per-order ceiling must
    // stay above the pending order, otherwise the test would trip the
    // per-order check first and the rolling-window path would never be reached
    // (see the ordering at persistent.rs: per-order -> per-Leader ->
    // account).
    sqlx::query(
        "INSERT INTO leader_policy \
         (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
          tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, \
          rolling_budget_usdc, budget_window_seconds) \
         VALUES (1, 3, 3, 100, '0.01', '0.01', '0.99', '10', '0', '1000', 86_400)",
    )
    .execute(&db.pool)
    .await
    .expect("leader policy");

    // A 4 USDC per-order cap inside a 4 USDC account rolling budget,
    // with 3 USDC already reserved in the window: a further 2 USDC order
    // passes the per-order gate and trips the rolling cap.
    let cfg = PersistentRuntimeConfig::from_values(1, true, "1", "4", "4", 86_400, 1, 60)
        .expect("valid persistent config: 4 USDC per-order, 4 USDC account rolling cap");
    init_config(&db, &cfg)
        .await
        .expect("init persistent config");
    let prior_intent =
        seed_pending_buy_with_event_key(&db, "activity:prior-reservation:tok:BUY:5:1").await;
    let prior_attempt: i64 = sqlx::query_scalar(
        "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, requested_qty) \
         VALUES (?, 1, '{}', 'finalized', '6') RETURNING id",
    )
    .bind(prior_intent)
    .fetch_one(&db.pool)
    .await
    .expect("prior attempt");
    sqlx::query(
        "INSERT INTO persistent_budget_reservations \
         (account_id, leader_id, order_attempt_id, amount_usdc, reserved_at, state) \
         VALUES (1, 1, ?, '3', strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), 'reserved')",
    )
    .bind(prior_attempt)
    .execute(&db.pool)
    .await
    .expect("prior reservation");

    // The pending order: 2 USDC. Below the per-order ceiling (4), but
    // 3 USDC already reserved + 2 USDC would exceed the account rolling
    // cap (4), so the rolling-window check is the one that trips.
    sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', \
         planned_qty = '4', planned_price = '0.5', planned_notional_usdc = '2' \
         WHERE id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .expect("seed intent in_progress + planned fields above the account cap");

    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        intent_id,
        Utc::now(),
    )
    .await
    .expect("an exhausted account rolling budget must not propagate as a runner error");

    assert_eq!(outcome, OrchestrateOutcome::Rejected);

    let (status, reason): (String, Option<String>) =
        sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("intent row");
    assert_eq!(status, "rejected", "the signal is skipped, durably");
    let reason = reason.unwrap_or_default();
    assert!(
        reason.starts_with("account rolling budget exhausted:"),
        "the ledger must identify the limit by its stable Display prefix, got: {reason:?}"
    );

    // The attempt is durably rejected (the orchestrator marked it after the
    // marker refused), and no reservation row was written -- nothing crossed
    // the venue boundary.
    let (attempt_status, attempt_count): (String, i64) =
        sqlx::query_as("SELECT status, COUNT(*) OVER () FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("attempt row");
    assert_eq!(attempt_status, "rejected");
    assert_eq!(attempt_count, 1);

    let reserved: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM persistent_budget_reservations WHERE state = 'reserved'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("reservation count");
    assert_eq!(reserved, 1, "only the pre-existing reservation may remain");

    // The fuse must NOT be latched: that was the whole point of the change.
    let fuse_open: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM persistent_execution_fuse WHERE account_id = 1)",
    )
    .fetch_one(&db.pool)
    .await
    .expect("fuse check");
    assert_eq!(fuse_open, 0, "a refused signal must not latch the fuse");
}

#[tokio::test]
async fn an_account_per_order_overage_rejects_only_the_intent_without_opening_the_fuse() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let cfg = PersistentRuntimeConfig::from_values(1, true, "1", "1", "1000", 86_400, 1, 60)
        .expect("valid persistent config");
    init_config(&db, &cfg)
        .await
        .expect("init persistent config");
    sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', \
         planned_qty = '5', planned_price = '0.55', planned_notional_usdc = '1.01' \
         WHERE id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .expect("seed over-cap intent");

    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        intent_id,
        Utc::now(),
    )
    .await
    .expect("one over-cap intent must not propagate as a runner error");

    assert_eq!(outcome, OrchestrateOutcome::Rejected);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let (intent_status, reason): (String, Option<String>) =
        sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("intent row");
    assert_eq!(intent_status, "rejected");
    assert!(reason
        .unwrap_or_default()
        .contains("per-order notional exceeded"));
    let attempt_status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("attempt row");
    assert_eq!(attempt_status, "rejected");
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .expect("reservation count");
    assert_eq!(reservations, 0);
    let fuse_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM persistent_execution_fuse")
        .fetch_one(&db.pool)
        .await
        .expect("fuse count");
    assert_eq!(fuse_rows, 0);
}

struct VersionedFactory<'a> {
    venue: &'a FakeVenue,
    pool: &'a SqlitePool,
    intent: i64,
}
impl EnvelopeFactory for VersionedFactory<'_> {
    async fn prepare(&self, d: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        self.venue.prepare(d).await
    }
    fn market_spec_for_gtd<'a>(
        &'a self,
        c: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        self.venue.market_spec_for_gtd(c)
    }
    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        _: &'a str,
        p: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
        Box::pin(async move {
            observe_book(
                [(Decimal::new(51, 2), Decimal::ONE)],
                [(Decimal::new(55, 2), Decimal::ONE)],
                p,
                Utc::now(),
            )
        })
    }
    fn prepare_post_only_gtd<'a>(
        &'a self,
        d: &'a SizedDecision,
        expiry: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        Box::pin(async move {
            let (tif, price, expires): (String, String, String) = sqlx::query_as(
                "SELECT execution_tif,planned_price,gtd_expires_at FROM copy_intents WHERE id=?",
            )
            .bind(self.intent)
            .fetch_one(self.pool)
            .await
            .unwrap();
            assert_eq!(tif, "GTD");
            assert_eq!(price.parse::<Decimal>().unwrap(), d.limit_price);
            assert_eq!(expires, expiry.to_rfc3339());
            self.venue.prepare_post_only_gtd_buy(d, expiry).await
        })
    }
}
#[tokio::test]
async fn versioned_post_only_sell_persists_before_signing_and_books_terminal_fill_once() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query(
        "INSERT INTO position_lots(account_id,leader_id,token_id,qty) VALUES(1,1,'123456','10')",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let intent = seed_pending_sell(&db).await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','post_only_gtd_v1','$.size_ratio','0.2') WHERE id=?")
        .bind(intent).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE leader_events SET size='30' WHERE id=(SELECT event_id FROM copy_intents WHERE id=?)").bind(intent).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let factory = VersionedFactory {
        venue: &venue,
        pool: &db.pool,
        intent,
    };
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &factory,
            &EmptyHistory,
            intent,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    assert_eq!(venue.fak_prepare_count.load(Ordering::SeqCst), 0);
    let raw: String =
        sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id=?")
            .bind(intent)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let env: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
    assert_eq!(env.side, "SELL");
    assert!(env.post_only);
    assert_eq!(env.price.parse::<Decimal>().unwrap(), Decimal::new(55, 2));
    venue.with_size_matched(Decimal::from(6));
    assert_eq!(
        poll_accepted_gtd_intent(&db.pool, &venue, intent, Utc::now())
            .await
            .unwrap(),
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(6)
        }
    );
    let _ = poll_accepted_gtd_intent(&db.pool, &venue, intent, Utc::now())
        .await
        .unwrap();
    let qty: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id=1 AND token_id='123456'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::from(4));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn explicit_fak_version_keeps_fak_first_even_with_legacy_maker_flag() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent).await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','fak_first_v1') WHERE id=?").bind(intent).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::from(5));
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        intent,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(venue.fak_prepare_count.load(Ordering::SeqCst), 1);
    let kind: String = sqlx::query_scalar(
        "SELECT json_extract(envelope_json,'$.order_type') FROM order_attempts WHERE intent_id=?",
    )
    .bind(intent)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(kind, "FAK");
}

#[tokio::test]
async fn funding_regression_closed_admission_still_allows_read_only_fak_recovery() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::from(5));
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        intent,
        Utc::now(),
    )
    .await
    .unwrap();
    sqlx::query("DELETE FROM position_lots")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE order_attempts SET status='accepted',accounted_filled_qty='0' WHERE intent_id=?",
    )
    .bind(intent)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE copy_intents SET status='in_progress' WHERE id=?")
        .bind(intent)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json,baseline) VALUES(1,'ready','synthetic fixture','{}','100')").execute(&db.pool).await.unwrap();
    crate::copytrading::shared_funding::recover_after_restart(&db.pool)
        .await
        .unwrap();
    let receipt =
        OrderReceipt::from_fak_buy_budget(Decimal::from(5), Decimal::from(5), Decimal::from(5))
            .unwrap();
    let recovered = FakeVenue::pre_accepted_with_receipt(receipt);
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &recovered,
        &recovered,
        &EmptyHistory,
        intent,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.prepare_count.load(Ordering::SeqCst), 0);
    assert_eq!(recovered.submit_count.load(Ordering::SeqCst), 0);
    assert!(
        !crate::copytrading::shared_funding::admission_open(&db.pool, 1)
            .await
            .unwrap()
    );
    let qty: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id=1 AND token_id='123456'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::from(5));
    assert_eq!(
        outcome,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(5)
        },
        "closed admission must not block read-only recovery"
    );
}

#[tokio::test]
async fn funding_regression_closed_gate_never_prepares_or_resubmits() {
    for status in ["pending", "prepared", "rejected"] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_buy(&db).await;
        let venue = FakeVenue::succeeding(Decimal::from(5));
        if status != "pending" {
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::from(100)),
                &venue,
                &venue,
                &EmptyHistory,
                intent,
                Utc::now(),
            )
            .await
            .unwrap();
            sqlx::query("UPDATE order_attempts SET status=? WHERE intent_id=?")
                .bind(status)
                .bind(intent)
                .execute(&db.pool)
                .await
                .unwrap();
            sqlx::query("UPDATE copy_intents SET status='in_progress' WHERE id=?")
                .bind(intent)
                .execute(&db.pool)
                .await
                .unwrap();
        }
        sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json) VALUES(1,'maintenance','test gate','{}')").execute(&db.pool).await.unwrap();
        let fresh = FakeVenue::succeeding(Decimal::from(5));
        let outcome = execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &fresh,
            &fresh,
            &EmptyHistory,
            intent,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(outcome, OrchestrateOutcome::NotAdmitted, "{status}");
        assert_eq!(fresh.prepare_count.load(Ordering::SeqCst), 0);
        assert_eq!(fresh.submit_count.load(Ordering::SeqCst), 0);
    }
}

/// PR #18 regression: the maker-only GTD path wrote the executed maker price
/// into `copy_intents.planned_price`, which `claim_or_resume_intent` later
/// reads back as the retry's price ceiling. After a post-only crossing
/// rejection the retry could therefore only price at or below the previous
/// maker price, so a book that moved up was never re-priced toward. The
/// executed price belongs in the audit column; the sizing decision (and its
/// ceiling) must survive the attempt.
#[tokio::test]
async fn maker_only_crossing_retry_reprices_up_after_book_moves_above_previous_maker_price() {
    let (db, id, cfg) = ratio_fak_fixture_with_price("38.46", "0.55").await;
    set_maker_only_policy(&db, id).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    // First attempt: best ask 0.54 sits below the 0.55 sizing ceiling, so the
    // maker price is 0.53; the venue rejects it because the book moved.
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(54, 2)));
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Rejected(
        "invalid post-only order: order crosses book".to_owned(),
    ));
    let first = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(first, OrchestrateOutcome::Rejected);
    assert!(immediate_crossing_retry(&db, id).await.unwrap());
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);

    // Retry after the book moved up to 0.60. The signed sizing ceiling is
    // still 0.55, so the retry must be allowed to price at 0.55. If the
    // previous executed maker price (0.53) was written back into planned_price,
    // the ceiling collapses to 0.53 and the retry can never re-price up.
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(60, 2)));
    *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_shares(
        Decimal::new(5, 0),
        Decimal::new(5, 0),
        Decimal::new(5, 0),
    )
    .unwrap());
    let second = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(second, OrchestrateOutcome::Resting);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);

    let maker_prices: Vec<String> = sqlx::query_scalar(
        "SELECT maker_price FROM intent_book_snapshots WHERE intent_id = ? ORDER BY rowid",
    )
    .bind(id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        maker_prices,
        vec!["0.53".to_owned(), "0.55".to_owned()],
        "a post-only crossing retry must re-price against the fresh book up to the signed ceiling"
    );
    let planned_price: String =
        sqlx::query_scalar("SELECT planned_price FROM copy_intents WHERE id = ?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        planned_price, "0.55",
        "the sizing ceiling must survive the maker attempt"
    );
}

/// A marker that refuses at the venue boundary exactly like a closed
/// shared-funding admission (the durable submit marker maps ADMISSION_CLOSED
/// to `PersistentError::AdmissionClosed`).
struct AdmissionClosedMarker;

impl SubmitAttemptMarker for AdmissionClosedMarker {
    fn mark_submitting<'a>(
        &'a self,
        _pool: &'a SqlitePool,
        _intent_id: i64,
        _attempt_id: i64,
        _now: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<(), OrchestrateError>> + Send + 'a>> {
        Box::pin(async {
            Err(OrchestrateError::Persistent(
                crate::copytrading::persistent::PersistentError::AdmissionClosed,
            ))
        })
    }
}

/// A closed admission is a refusal to act now, not a failed attempt. Rejecting
/// the prepared attempt here stranded the intent: the recovery scheduler drops
/// rejected attempts while admission is closed, planning is skipped, and the
/// still-in_progress intent keeps the ledger non-quiescent so reconciliation
/// can never reopen the gate. The attempt must stay `prepared` for a later
/// round, with no submit request issued.
#[tokio::test]
async fn closed_admission_at_submit_boundary_keeps_the_prepared_attempt_for_retry() {
    let (db, id, _cfg) = ratio_fak_fixture("38.46").await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &AdmissionClosedMarker,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::NotAdmitted);
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        0,
        "a closed admission must not reach the venue"
    );
    let (attempt_status, intent_status): (String, String) = sqlx::query_as(
        "SELECT a.status, i.status FROM order_attempts a JOIN copy_intents i ON i.id = a.intent_id \
         WHERE a.intent_id = ? ORDER BY a.attempt_number DESC LIMIT 1",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        (attempt_status.as_str(), intent_status.as_str()),
        ("prepared", "in_progress"),
        "the durable decision must survive a transient admission refusal"
    );
}

async fn fallback_pricing_fixture(leader: &str, tolerance: &str, max_price: &str) -> (TestDb, i64) {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    set_fixed_share_policy_with_max_price(&db, id, max_price).await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.price_tolerance_abs',?,'$.execution_strategy','fak_first_v1') WHERE id=?")
        .bind(tolerance).bind(id).execute(&db.pool).await.unwrap();
    sqlx::query(
        "UPDATE leader_events SET price=? WHERE id=(SELECT event_id FROM copy_intents WHERE id=?)",
    )
    .bind(leader)
    .bind(id)
    .execute(&db.pool)
    .await
    .unwrap();
    (db, id)
}

async fn fallback_pricing_orders(db: &TestDb, id: i64) -> Vec<PreparedOrderEnvelope> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT envelope_json FROM order_attempts WHERE intent_id=? ORDER BY attempt_number",
    )
    .bind(id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    rows.iter()
        .map(|raw| serde_json::from_str(raw).unwrap())
        .collect()
}

async fn fallback_pricing_enroll(db: &TestDb, baseline: &str) {
    use crate::copytrading::shared_funding::{
        apply_reconciliation_evidence, capture_reconciliation, enroll,
    };
    use crate::venue::funding_evidence::{Anchor, FundingBinding, VerifiedReconciliation};
    let binding = FundingBinding {
        chain_id: 137,
        signer: format!("0x{}", "a".repeat(40)),
        holder: format!("0x{}", "a".repeat(40)),
        signature_type: "eoa".into(),
        collateral: format!("0x{}", "b".repeat(40)),
        history_start_block: 100,
    };
    sqlx::query(
        "UPDATE accounts SET signing_address=?,funder_address=NULL,signature_type='eoa' WHERE id=1",
    )
    .bind(&binding.signer)
    .execute(&db.pool)
    .await
    .unwrap();
    enroll(&db.pool, 1, &binding).await.unwrap();
    let request = capture_reconciliation(&db.pool, 1).await.unwrap();
    let proof = VerifiedReconciliation::fixture(
        request,
        baseline,
        Anchor {
            number: 200,
            hash: format!("0x{}", "c".repeat(64)),
            timestamp_ms: Utc::now().timestamp_millis(),
        },
        vec![],
    );
    apply_reconciliation_evidence(&db.pool, &proof)
        .await
        .unwrap();
}

#[path = "post_only_repricing_tests.rs"]
mod post_only_repricing_tests;

struct NoHotPathCollateral;
#[async_trait]
impl StrictTokenBalanceReader for NoHotPathCollateral {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::from(100))
    }
}
#[async_trait]
impl StrictAccountBalanceReader for NoHotPathCollateral {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        Some(Decimal::new(1, 2))
    }
    async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
        Ok(crate::venue::fees::TakerFees {
            rate: Decimal::ZERO,
            exponent: 1,
        })
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        panic!("BUY hot path queried collateral balance")
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        panic!("BUY hot path queried collateral allowance")
    }
}
#[tokio::test]
async fn cutover_goal_both_buy_routes_and_fak_fallback_use_no_balance_rpc() {
    for mode in ["fak-fill", "fak-fallback", "direct-post-only"] {
        let (db, id) = fallback_pricing_fixture("0.50", "0.02", "0.99").await;
        let strategy = if mode == "direct-post-only" {
            "post_only_gtd_v1"
        } else {
            "fak_first_v1"
        };
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy',?) WHERE id=?")
            .bind(strategy).bind(id).execute(&db.pool).await.unwrap();
        fallback_pricing_enroll(&db, "100").await;
        let venue = if mode == "fak-fallback" {
            FakeVenue::no_fak_then_fill(Decimal::ZERO)
        } else if mode == "fak-fill" {
            FakeVenue::succeeding(Decimal::from(5))
        } else {
            FakeVenue::succeeding(Decimal::ZERO)
        };
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(49, 2)));
        let result = execute_one_intent(
            &db,
            &NoHotPathCollateral,
            &venue,
            &venue,
            &EmptyHistory,
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        if mode == "fak-fill" {
            assert_eq!(
                result,
                OrchestrateOutcome::Filled {
                    filled_qty: Decimal::from(5)
                }
            );
        } else {
            assert_eq!(result, OrchestrateOutcome::Resting);
        }
        assert_eq!(
            venue.submit_count.load(Ordering::SeqCst),
            if mode == "fak-fallback" { 2 } else { 1 }
        );
    }
}

#[tokio::test]
async fn market_close_uses_frozen_policy_instead_of_live_policy() {
    let (db, id, _) = ratio_fak_fixture("38.46").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.gtd_expiry_mode','market_close') WHERE id=?")
        .bind(id).execute(&*db).await.unwrap();
    let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    // This factory supports legacy GTD only. A frozen market-close decision
    // must use the distinct method, even after live config is disabled.
    let result = market_spec_for_intent(&db, &venue, &claimed, "0xcond").await;
    assert_eq!(result.unwrap_err(), "market close lookup unavailable");
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_remove(config_snapshot_json,'$.gtd_expiry_mode') WHERE id=?")
        .bind(id).execute(&*db).await.unwrap();
    assert!(market_spec_for_intent(&db, &venue, &claimed, "0xcond")
        .await
        .is_ok());
}

#[path = "policy_limits_tests.rs"]
mod policy_limits_tests;

#[path = "gtd_eligibility_tests.rs"]
mod gtd_eligibility_tests;

#[tokio::test]
async fn market_slot_gtd_zero_retains_shared_hold_until_evidence_retires_it() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    fallback_pricing_enroll(&db, "100").await;
    let id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, id).await;
    sqlx::query("INSERT INTO market_direction_order_locks(account_id,condition_id,token_id,intent_id) SELECT ci.account_id,e.condition_id,ci.token_id,ci.id FROM copy_intents ci JOIN leader_events e ON e.id=ci.event_id WHERE ci.id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let cfg = PersistentRuntimeConfig::from_values(1, true, "1", "5", "5", 86400, 1, 60).unwrap();
    init_config(&db, &cfg).await.unwrap();
    assert_eq!(
        execute_one_intent_with_marker(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &EmptyHistory,
            &PersistentSubmitMarker {
                config: &cfg,
                gate: None
            },
            id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    venue.set_order_status("EXPIRED");
    *venue.size_matched_override.lock().unwrap() = Some(Decimal::ZERO);
    assert_eq!(
        poll_accepted_gtd_intent(&db, &venue, id, Utc::now())
            .await
            .unwrap(),
        OrchestrateOutcome::Expired
    );
    let slot: i64 =
        sqlx::query_scalar("SELECT count(*) FROM market_direction_order_locks WHERE intent_id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        slot, 1,
        "terminal venue zero must not erase retained funding obligations"
    );
    let amount: String =
        sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(amount.parse::<Decimal>().unwrap() > Decimal::ZERO);
    // Synthetic post-reconciliation state: the actual funding verifier owns this
    // transition. Slot code may only observe it, never clear the hold itself.
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::query("UPDATE shared_funding_holds SET phase='retired',amount='0' WHERE intent_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        crate::copytrading::market_slots::release_if_unused(&mut tx, id)
            .await
            .unwrap()
    );
}

#[path = "feedback_tests.rs"]
mod feedback_tests;

#[path = "continuation_tests.rs"]
mod continuation_tests;

#[tokio::test]
async fn expired_gtd_404_isolates_its_token_then_settles_from_ws_cancellation() {
    use crate::venue::user_stream::{EventKind, UserEvent};
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    // The signed GTD expired long ago and the venue no longer serves it.
    sqlx::query("UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.expires_at','2020-01-01T00:00:00Z') WHERE intent_id=?")
        .bind(intent_id).execute(&db.pool).await.unwrap();
    let failing = FakeVenue::order_lookup_failure("404 Not Found");
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &failing,
            &failing,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting,
        "EVIDENCE-02: isolate the token, never fuse"
    );
    let (attempt, status): (i64, String) =
        sqlx::query_as("SELECT id,status FROM order_attempts WHERE intent_id=?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "accepted");
    let open = |db: &TestDb| {
        let pool = db.pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    assert_eq!(open(&db).await, 1);
    // The authenticated user channel carries the exact zero-fill cancellation.
    let (raw, market): (String, String) = sqlx::query_as(
        "SELECT a.envelope_json,e.condition_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id \
         JOIN leader_events e ON e.id=i.event_id WHERE a.id=?",
    ).bind(attempt).fetch_one(&db.pool).await.unwrap();
    let envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
    let cancel = UserEvent {
        order_id: envelope.expected_taker_order_id.clone(),
        market,
        token: envelope.token_id.clone(),
        side: envelope.side.clone(),
        price: envelope.price.parse().unwrap(),
        event: EventKind::Order {
            state: "cancellation".into(),
            matched: Some(Decimal::ZERO),
            original: None,
        },
    };
    crate::copytrading::user_feedback::enqueue(&db.pool, 1, &[cancel])
        .await
        .unwrap();
    crate::copytrading::user_feedback::apply_pending(&db.pool, 1)
        .await
        .unwrap();
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &failing,
        &failing,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(
        !matches!(
            outcome,
            OrchestrateOutcome::Uncertain
                | OrchestrateOutcome::Blocked(_)
                | OrchestrateOutcome::NeedsReconcile(_)
        ),
        "{outcome:?}"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=?")
        .bind(attempt)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_ne!(
        status, "accepted",
        "the venue zero-fill terminal closes the GTD"
    );
    assert_eq!(
        open(&db).await,
        0,
        "the isolation case resolves with the terminal"
    );
    assert_eq!(failing.submit_count.load(Ordering::SeqCst), 0);
    let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lots, 0);
}

#[tokio::test]
async fn requeue_gtd_ws_terminal_needs_the_exact_cancellation_and_then_closes_normally() {
    use crate::copytrading::persistent::requeue_gtd_ws_terminal;
    use crate::copytrading::PersistentError;
    use crate::venue::user_stream::{EventKind, UserEvent};
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .unwrap();
    let attempt: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id=?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    // The pre-EVIDENCE-02 escalation that fused production (case 5).
    assert!(crate::copytrading::mark_attempt_gtd_lookup_failed(
        &db.pool,
        intent_id,
        attempt,
        "GTD live-order lookup failed after expiry margin or without a valid expires_at: 404"
    )
    .await
    .unwrap());
    assert!(
        matches!(
            requeue_gtd_ws_terminal(&db.pool, 1, attempt).await,
            Err(PersistentError::UnresolvedRecovery)
        ),
        "no terminal evidence: refuse"
    );
    let (raw, market): (String, String) = sqlx::query_as(
        "SELECT a.envelope_json,e.condition_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id \
         JOIN leader_events e ON e.id=i.event_id WHERE a.id=?",
    ).bind(attempt).fetch_one(&db.pool).await.unwrap();
    let envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
    let cancel = UserEvent {
        order_id: envelope.expected_taker_order_id.clone(),
        market,
        token: envelope.token_id.clone(),
        side: envelope.side.clone(),
        price: envelope.price.parse().unwrap(),
        event: EventKind::Order {
            state: "cancellation".into(),
            matched: Some(Decimal::ZERO),
            original: None,
        },
    };
    crate::copytrading::user_feedback::enqueue(&db.pool, 1, &[cancel])
        .await
        .unwrap();
    crate::copytrading::user_feedback::apply_pending(&db.pool, 1)
        .await
        .unwrap();
    requeue_gtd_ws_terminal(&db.pool, 1, attempt).await.unwrap();
    let open: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(open, 0);
    let failing = FakeVenue::order_lookup_failure("404 Not Found");
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &failing,
        &failing,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(
        !matches!(
            outcome,
            OrchestrateOutcome::Uncertain
                | OrchestrateOutcome::Blocked(_)
                | OrchestrateOutcome::NeedsReconcile(_)
        ),
        "{outcome:?}"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=?")
        .bind(attempt)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_ne!(status, "accepted");
    assert_eq!(failing.submit_count.load(Ordering::SeqCst), 0);
}
