use chrono::{TimeZone as _, Utc};
use sqlx::Row as _;

use super::*;
use crate::copytrading::db::open_and_migrate;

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
            "polycopy-engine-reconcile-test-{}-{nonce}-{counter}.sqlite",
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

async fn seed_intent(db: &TestDb) -> i64 {
    sqlx::query(
        "INSERT INTO accounts (id, label, signing_address, signature_type) \
         VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa')",
    )
    .execute(&db.pool)
    .await
    .expect("account must insert");
    sqlx::query("INSERT INTO leader_config (id, label) VALUES (1, 'leader-one')")
        .execute(&db.pool)
        .await
        .expect("leader must insert");
    let event_id: i64 = sqlx::query_scalar(
        "INSERT INTO leader_events \
         (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
         VALUES ('activity:1', 1, '0xcond', '123456', 0, 'BUY', '5', '0.5', strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now')) \
         RETURNING id",
    )
    .fetch_one(&db.pool)
    .await
    .expect("event must insert");
    sqlx::query_scalar(
        "INSERT INTO copy_intents \
         (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
          shard_scheme_version, lane_count, shard_id) \
         VALUES (?, 1, 1, '123456', 'BUY', '{}', 'hash', 1, 1, 0) RETURNING id",
    )
    .bind(event_id)
    .fetch_one(&db.pool)
    .await
    .expect("intent must insert")
}

fn envelope(salt: u64) -> PreparedOrderEnvelope {
    PreparedOrderEnvelope {
        token_id: "123456".to_owned(),
        side: "BUY".to_owned(),
        price: "0.5".to_owned(),
        size: "5".to_owned(),
        buy_budget_usdc: Some("2.50".to_owned()),
        buy_shares_exact: false,
        salt,
        order_type: "FAK".to_owned(),
        expires_at: None,
        post_only: false,
        expected_taker_order_id: "order-a".to_owned(),
        signed_order_json: r#"{"order":{"maker":"0xexample"},"orderType":"FAK"}"#.to_owned(),
    }
}

fn trade_history_window() -> TradeHistoryWindow {
    TradeHistoryWindow::new(
        Utc.with_ymd_and_hms(2026, 9, 1, 12, 0, 0)
            .single()
            .expect("timestamp must be valid"),
        Utc.with_ymd_and_hms(2026, 9, 1, 12, 0, 10)
            .single()
            .expect("timestamp must be valid"),
    )
    .expect("window must be valid")
}

fn account_trade(
    trade_id: &str,
    order_id: &str,
    side: AccountTradeSide,
    price: Decimal,
    size: Decimal,
    role: AccountTradeRole,
    second: u32,
) -> AccountTrade {
    AccountTrade {
        trade_id: trade_id.to_owned(),
        taker_order_id: order_id.to_owned(),
        token_id: OutcomeTokenId::from_str("123456").expect("valid token ID"),
        side,
        price,
        size,
        match_time: Utc
            .with_ymd_and_hms(2026, 9, 1, 12, 0, second)
            .single()
            .expect("timestamp must be valid"),
        role,
        status: AccountTradeStatus::Matched,
        maker_orders: Vec::new(),
    }
}

fn gtd_envelope(salt: u64) -> PreparedOrderEnvelope {
    let mut envelope = envelope(salt);
    envelope.order_type = "GTD".to_owned();
    envelope.post_only = true;
    envelope.buy_shares_exact = true;
    envelope
}

#[tokio::test]
async fn new_gtd_attempt_persists_order_id_with_immutable_envelope() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let envelope = gtd_envelope(42);
    load_or_prepare_attempt(&db, intent_id, 1, &envelope)
        .await
        .unwrap();
    let (status, order_id, raw): (String, Option<String>, String) = sqlx::query_as(
        "SELECT status, venue_order_id, envelope_json FROM order_attempts WHERE intent_id = ?",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(status, "prepared");
    assert_eq!(
        order_id.as_deref(),
        Some(envelope.expected_taker_order_id.as_str())
    );
    assert_eq!(
        serde_json::from_str::<PreparedOrderEnvelope>(&raw).unwrap(),
        envelope
    );
}

#[tokio::test]
async fn new_gtd_attempt_without_a_valid_expected_id_writes_nothing() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let mut envelope = gtd_envelope(42);
    envelope.expected_taker_order_id = " ".to_owned();
    assert!(matches!(
        load_or_prepare_attempt(&db, intent_id, 1, &envelope).await,
        Err(ReconcileError::MissingVenueOrderId)
    ));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

fn maker_fill(order_id: &str, matched_amount: Decimal, price: Decimal) -> AccountTradeMakerFill {
    AccountTradeMakerFill {
        order_id: order_id.to_owned(),
        asset_id: OutcomeTokenId::from_str("123456").expect("fixture token"),
        matched_amount,
        price,
        side: AccountTradeSide::Buy,
    }
}

/// `side` is the maker order's direction; the trade's top-level side is
/// the opposite taker direction, as in the CLOB response.
/// A maker-role trade fixture: `taker_order_id`/`price`/`size` are the
/// counterparty taker's aggregate fields and are deliberately filled
/// with values a correct maker matcher must never read (`price` set to
/// an impossible `9` outside any valid (0,1) tick, `size` set far larger
/// than any single `maker_orders` entry) so a regression that
/// accidentally reads them is caught by a wrong-answer test failure
/// rather than silently reading a value that happens to be correct.
fn maker_role_trade(
    trade_id: &str,
    side: AccountTradeSide,
    maker_orders: Vec<AccountTradeMakerFill>,
    second: u32,
) -> AccountTrade {
    AccountTrade {
        trade_id: trade_id.to_owned(),
        taker_order_id: "counterparty-taker-order".to_owned(),
        token_id: OutcomeTokenId::from_str("123456").expect("valid token ID"),
        side: match side {
            AccountTradeSide::Buy => AccountTradeSide::Sell,
            AccountTradeSide::Sell => AccountTradeSide::Buy,
            AccountTradeSide::Unknown => AccountTradeSide::Unknown,
        },
        price: Decimal::new(9, 0),
        size: Decimal::new(999, 0),
        match_time: Utc
            .with_ymd_and_hms(2026, 9, 1, 12, 0, second)
            .single()
            .expect("timestamp must be valid"),
        role: AccountTradeRole::Maker,
        status: AccountTradeStatus::Confirmed,
        maker_orders,
    }
}

enum FakeTradeHistoryReply {
    Trades(Vec<AccountTrade>),
    Failure,
}

struct FakeTradeHistoryReader {
    reply: FakeTradeHistoryReply,
}

#[async_trait::async_trait]
impl StrictTradeHistoryReader for FakeTradeHistoryReader {
    async fn trades_between_unfiltered(
        &self,
        token: &OutcomeTokenId,
        after: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        self.trades_for_token_between(token, after, before).await
    }

    async fn trades_for_token_between(
        &self,
        _token_id: &OutcomeTokenId,
        _after: DateTime<Utc>,
        _before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        match &self.reply {
            FakeTradeHistoryReply::Trades(trades) => Ok(trades.clone()),
            FakeTradeHistoryReply::Failure => Err(StrictTradeHistoryError::InvalidWindow),
        }
    }
}

async fn prepared_submitting_attempt(db: &TestDb) -> (i64, i64, DateTime<Utc>) {
    let intent_id = seed_intent(db).await;
    load_or_prepare_attempt(db, intent_id, 1, &envelope(42))
        .await
        .expect("prepared envelope must persist");
    let attempt_id: i64 = sqlx::query_scalar(
        "SELECT id FROM order_attempts WHERE intent_id = ? AND attempt_number = 1",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("prepared attempt must exist");
    let started_at = Utc
        .with_ymd_and_hms(2026, 9, 1, 12, 0, 0)
        .single()
        .expect("timestamp must be valid");
    mark_attempt_submitting(db, intent_id, attempt_id, started_at)
        .await
        .expect("prepared attempt must become submitting before any send");
    (intent_id, attempt_id, started_at)
}

#[test]
fn trade_history_recovers_one_taker_fak_order_and_sums_its_fills() {
    let trades = vec![
        account_trade(
            "trade-a",
            "order-a",
            AccountTradeSide::Buy,
            Decimal::new(49, 2),
            Decimal::new(2, 0),
            AccountTradeRole::Taker,
            1,
        ),
        account_trade(
            "trade-b",
            "order-a",
            AccountTradeSide::Buy,
            Decimal::new(48, 2),
            Decimal::new(3_288_460, 6),
            AccountTradeRole::Taker,
            2,
        ),
    ];

    let recovered =
        recover_fak_taker_order_from_trades(&envelope(42), trade_history_window(), &trades)
            .expect("a valid trade history must be matchable");

    assert_eq!(
        recovered,
        TradeHistoryLookup::Recovered {
            order_id: OrderId("order-a".to_owned()),
            filled_qty: Decimal::new(5_288_460, 6),
            maker_notional_usdc: Decimal::new(25_584_608, 7),
        }
    );
}

#[test]
fn trade_history_never_uses_requested_buy_size_as_matched_shares() {
    let trades = vec![account_trade(
        "trade-a",
        "order-a",
        AccountTradeSide::Buy,
        Decimal::new(49, 2),
        Decimal::new(5_288_460, 6),
        AccountTradeRole::Taker,
        1,
    )];

    let recovered =
        recover_fak_taker_order_from_trades(&envelope(42), trade_history_window(), &trades)
            .expect("a better-priced BUY fill can exceed the requested budget value");

    assert!(matches!(
        recovered,
        TradeHistoryLookup::Recovered { filled_qty, .. }
            if filled_qty == Decimal::new(5_288_460, 6)
    ));
}

#[test]
fn an_unrelated_order_id_is_never_selected_by_token_side_price_and_time() {
    let trades = vec![
        account_trade(
            "trade-a",
            "order-a",
            AccountTradeSide::Buy,
            Decimal::new(49, 2),
            Decimal::ONE,
            AccountTradeRole::Taker,
            1,
        ),
        account_trade(
            "trade-b",
            "order-b",
            AccountTradeSide::Buy,
            Decimal::new(49, 2),
            Decimal::ONE,
            AccountTradeRole::Taker,
            2,
        ),
    ];

    assert_eq!(
        recover_fak_taker_order_from_trades(&envelope(42), trade_history_window(), &trades)
            .expect("only the persisted fingerprint may identify a recovered order"),
        TradeHistoryLookup::Recovered {
            order_id: OrderId("order-a".to_owned()),
            filled_qty: Decimal::ONE,
            maker_notional_usdc: Decimal::new(49, 2),
        }
    );
}

#[test]
fn maker_or_limit_incompatible_trades_never_recover_a_fak_taker_order() {
    let trades = vec![
        account_trade(
            "trade-a",
            "order-a",
            AccountTradeSide::Buy,
            Decimal::new(49, 2),
            Decimal::ONE,
            AccountTradeRole::Maker,
            1,
        ),
        account_trade(
            "trade-b",
            "order-b",
            AccountTradeSide::Buy,
            Decimal::new(51, 2),
            Decimal::ONE,
            AccountTradeRole::Taker,
            2,
        ),
    ];

    assert_eq!(
        recover_fak_taker_order_from_trades(&envelope(42), trade_history_window(), &trades)
            .expect("a completed no-match is not a query failure"),
        TradeHistoryLookup::NotFound
    );
}

#[test]
fn conflicting_duplicate_trade_ids_fail_closed() {
    let first = account_trade(
        "trade-a",
        "order-a",
        AccountTradeSide::Buy,
        Decimal::new(49, 2),
        Decimal::ONE,
        AccountTradeRole::Taker,
        1,
    );
    let second = account_trade(
        "trade-a",
        "order-b",
        AccountTradeSide::Buy,
        Decimal::new(49, 2),
        Decimal::ONE,
        AccountTradeRole::Taker,
        1,
    );

    assert!(matches!(
        recover_fak_taker_order_from_trades(
            &envelope(42),
            trade_history_window(),
            &[first, second]
        ),
        Err(TradeHistoryRecoveryError::ConflictingDuplicateTrade { .. })
    ));
}

#[test]
fn a_legacy_envelope_without_a_precomputed_order_id_never_uses_heuristics() {
    let mut legacy = envelope(42);
    legacy.expected_taker_order_id.clear();

    assert!(matches!(
        recover_fak_taker_order_from_trades(&legacy, trade_history_window(), &[]),
        Err(TradeHistoryRecoveryError::MissingOrderFingerprint)
    ));
}

#[test]
fn failed_or_unknown_trade_status_never_recovers_an_order_id() {
    let mut failed = account_trade(
        "trade-a",
        "order-a",
        AccountTradeSide::Buy,
        Decimal::new(49, 2),
        Decimal::ONE,
        AccountTradeRole::Taker,
        1,
    );
    failed.status = AccountTradeStatus::Failed;

    assert_eq!(
        recover_fak_taker_order_from_trades(&envelope(42), trade_history_window(), &[failed])
            .expect("failed trade records are a completed non-match"),
        TradeHistoryLookup::NotFound
    );
}

// P2-6: defensive / fail-closed branch coverage for the trade-history
// matcher. Each branch in recover_fak_taker_order_from_trades that
// returns a TradeHistoryRecoveryError must be pinned by a direct unit
// test so a future refactor that accidentally turns one into an
// Ok-pass-through is caught by CI. AGENTS.md: "Receipt accounting,
// reservation release, and intent finalization must be idempotent
// and atomic" -- a fail-open recovery path is the same class of bug
// as a fail-open receipt path.

#[test]
fn recover_fak_rejects_an_envelope_whose_order_type_is_not_fak() {
    // P2-6 pin: order_type != "FAK" -> UnsupportedOrderType.
    // The recovery matrix only matches FAK envelopes (GTC/FOK orders
    // belong to a different code path); a non-FAK must fail closed.
    let mut env = envelope(42);
    env.order_type = "GTC".to_owned();
    assert_eq!(
        recover_fak_taker_order_from_trades(&env, trade_history_window(), &[]),
        Err(TradeHistoryRecoveryError::UnsupportedOrderType)
    );
}

#[test]
fn recover_fak_rejects_an_envelope_whose_signed_order_json_is_not_a_json_object() {
    // P2-6 pin: signed_order_json must be a JSON object (the SDK
    // serializes SignedOrder as a JSON object; any other JSON shape
    // means a corrupted or hand-rolled envelope).
    for bad in [r#""""#, r#"null"#, r#"[]"#, r#"42"#, r#"not even json"#] {
        let mut env = envelope(42);
        env.signed_order_json = bad.to_owned();
        assert_eq!(
            recover_fak_taker_order_from_trades(&env, trade_history_window(), &[]),
            Err(TradeHistoryRecoveryError::InvalidSignedOrderJson),
            "signed_order_json={bad:?} must fail closed"
        );
    }
}

#[test]
fn recover_fak_rejects_an_envelope_whose_side_is_not_buy_or_sell() {
    // P2-6 pin: side != "BUY" && side != "SELL" -> InvalidSide.
    // The downstream limit-price test (is_limit_compatible) keys off
    // the parsed side; an unknown side would silently accept trades
    // without ever testing the limit-price contract.
    for bad in ["BUY ", "buy", "SHORT", "BUY/SELL", ""] {
        let mut env = envelope(42);
        env.side = bad.to_owned();
        assert_eq!(
            recover_fak_taker_order_from_trades(&env, trade_history_window(), &[]),
            Err(TradeHistoryRecoveryError::InvalidSide),
            "side={bad:?} must fail closed"
        );
    }
}

#[test]
fn recover_fak_rejects_an_envelope_whose_limit_price_is_outside_the_open_interval() {
    // P2-6 pin: limit_price must be parseable AND strictly inside
    // (0, 1) -- a phantom-orderable price (==0, ==1, outside the
    // tokens, or unparseable) must fail closed.
    for bad in ["0", "1", "1.05", "0.00", "-0.50", "not-a-decimal", ""] {
        let mut env = envelope(42);
        env.price = bad.to_owned();
        assert_eq!(
            recover_fak_taker_order_from_trades(&env, trade_history_window(), &[]),
            Err(TradeHistoryRecoveryError::InvalidLimitPrice),
            "price={bad:?} must fail closed"
        );
    }
    // Also verify that the boundary JUST inside the interval is
    // accepted (e.g. 0.01 and 0.99) so the test pins both the
    // rejection and the pass-through halves of the contract.
    for ok in ["0.01", "0.5", "0.99"] {
        let mut env = envelope(42);
        env.price = ok.to_owned();
        // We pass no trades, so we expect NotFound (the open-
        // interval check passed but no matching trade exists).
        assert_eq!(
            recover_fak_taker_order_from_trades(&env, trade_history_window(), &[]),
            Ok(TradeHistoryLookup::NotFound),
            "price={ok:?} must pass the open-interval check"
        );
    }
}

#[test]
fn recover_fak_rejects_an_envelope_whose_token_id_is_empty_or_not_all_digits() {
    // P2-6 pin: token_id must be a non-empty ASCII-digit string.
    // The on-chain token id is a U256 rendered as decimal digits; any
    // other shape (empty, whitespace, letters, hex prefix) means a
    // corrupted envelope and must fail closed rather than be
    // matched against arbitrary trade history.
    for bad in ["", "12a456", "0x123456", " 123456", "123 456"] {
        let mut env = envelope(42);
        env.token_id = bad.to_owned();
        assert_eq!(
            recover_fak_taker_order_from_trades(&env, trade_history_window(), &[]),
            Err(TradeHistoryRecoveryError::InvalidTokenId),
            "token_id={bad:?} must fail closed"
        );
    }
}

#[test]
fn trade_history_window_new_rejects_an_inverted_time_range() {
    // P2-6 pin: TradeHistoryWindow::new returns
    // TradeHistoryRecoveryError::InvalidWindow when after > before.
    // This is the OTHER branch the risk review enumerated -- the
    // other six are already pinned by the defensive matcher tests
    // above. Pin it here directly so a future refactor that loosens
    // the check (e.g. silently swapping after and before) is caught
    // before any malformed window reaches the matcher.
    let after = Utc
        .with_ymd_and_hms(2026, 9, 1, 12, 0, 10)
        .single()
        .unwrap();
    let before = Utc.with_ymd_and_hms(2026, 9, 1, 12, 0, 0).single().unwrap();
    assert_eq!(
        TradeHistoryWindow::new(after, before),
        Err(TradeHistoryRecoveryError::InvalidWindow)
    );
    // And the happy path is the same call with after < before.
    assert!(TradeHistoryWindow::new(before, after).is_ok());
}

#[test]
fn recover_fak_rejects_a_trade_with_unknown_side_regardless_of_price() {
    // P2-6 pin (defense in depth): the matcher's
    // `is_limit_compatible` for AccountTradeSide::Unknown returns
    // false (line 212 of trade_history_recovery.rs). Today this is
    // unreachable because envelope.side is parsed first and trade.side
    // is later compared to that parsed envelope.side -- a trade
    // whose side is Unknown would fail the parsed-side equality
    // check before reaching is_limit_compatible. This test pins the
    // fallback guard directly so a future refactor that removes the
    // parsed-side equality check (or that adds a new code path
    // skipping it) does not silently start matching Unknown-side
    // trades. The expected outcome is NotFound -- the Unknown-side
    // trade is filtered, not an Err.
    let unknown_side_trade = account_trade(
        "trade-unknown",
        "order-a",
        AccountTradeSide::Unknown,
        Decimal::new(49, 2), // would match a BUY envelope at price 0.50
        Decimal::new(5, 0),
        AccountTradeRole::Taker,
        1,
    );
    assert_eq!(
        recover_fak_taker_order_from_trades(
            &envelope(42),
            trade_history_window(),
            &[unknown_side_trade]
        ),
        Ok(TradeHistoryLookup::NotFound)
    );
}

// P2-6: pin the BUY-side ExceedsRequested branch (the SELL-side
// version is already covered in tests/receipt.rs). BUY's bound
// semantics differ (matched_shares has no upper bound) but the
// accepted_qty > requested_qty guard is symmetric.

#[test]
fn gtd_maker_buy_matches_by_maker_leg_even_when_taker_buys_complement() {
    let mut valid = maker_role_trade(
        "trade-a",
        AccountTradeSide::Buy,
        vec![maker_fill(
            "maker-a",
            Decimal::new(2, 0),
            Decimal::new(49, 2),
        )],
        1,
    );
    let expected = TradeHistoryLookup::Recovered {
        order_id: OrderId("maker-a".to_owned()),
        filled_qty: Decimal::new(2, 0),
        maker_notional_usdc: Decimal::new(98, 2),
    };
    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &gtd_envelope(42),
            "maker-a",
            trade_history_window(),
            &[valid.clone()]
        ),
        Ok(expected)
    );
    valid.side = AccountTradeSide::Buy;
    valid.token_id = OutcomeTokenId::from_str("654321").unwrap();
    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &gtd_envelope(42),
            "maker-a",
            trade_history_window(),
            &[valid]
        ),
        Ok(TradeHistoryLookup::Recovered {
            order_id: OrderId("maker-a".to_owned()),
            filled_qty: Decimal::new(2, 0),
            maker_notional_usdc: Decimal::new(98, 2),
        })
    );
}

#[test]
fn gtd_maker_sell_rejects_wrong_maker_side() {
    let mut sell = gtd_envelope(42);
    sell.side = "SELL".to_owned();
    let mut valid = maker_role_trade(
        "trade-a",
        AccountTradeSide::Sell,
        vec![AccountTradeMakerFill {
            side: AccountTradeSide::Sell,
            ..maker_fill("maker-a", Decimal::new(2, 0), Decimal::new(51, 2))
        }],
        1,
    );
    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &sell,
            "maker-a",
            trade_history_window(),
            &[valid.clone()]
        ),
        Ok(TradeHistoryLookup::Recovered {
            order_id: OrderId("maker-a".to_owned()),
            filled_qty: Decimal::new(2, 0),
            maker_notional_usdc: Decimal::new(102, 2),
        })
    );
    valid.maker_orders[0].side = AccountTradeSide::Buy;
    assert_eq!(
        recover_gtd_maker_order_from_trades(&sell, "maker-a", trade_history_window(), &[valid]),
        Ok(TradeHistoryLookup::NotFound)
    );
}

#[test]
fn cross_asset_gtd_maker_fill_recovers_both_legs_with_atomic_price_artifact() {
    let mut envelope = gtd_envelope(42);
    envelope.price = "0.15".to_owned();
    envelope.token_id =
        "11111111111111111111111111111111111111111111111111111111111111111111111111111".to_owned();
    let complementary = OutcomeTokenId::from_str(
        "22222222222222222222222222222222222222222222222222222222222222222222222222222",
    )
    .unwrap();
    let own = OutcomeTokenId::from_str(&envelope.token_id).unwrap();
    let make_trade = |id: &str, amount: Decimal, price: Decimal| {
        let mut trade = maker_role_trade(
            id,
            AccountTradeSide::Buy,
            vec![maker_fill(
                "0xabababababababababababababababababababababababababababababababab",
                amount,
                price,
            )],
            29,
        );
        trade.token_id = complementary.clone();
        trade.side = AccountTradeSide::Buy;
        trade.match_time = Utc.with_ymd_and_hms(2026, 9, 1, 12, 0, 5).single().unwrap();
        trade.maker_orders[0].asset_id = own.clone();
        trade
    };
    let trades = [
        make_trade("leg-1", Decimal::new(2_370_000, 6), Decimal::new(15, 2)),
        make_trade(
            "leg-2",
            Decimal::new(10_623_526, 6),
            Decimal::from_str("0.1500000094130706").unwrap(),
        ),
    ];
    let expected = TradeHistoryLookup::Recovered {
        order_id: OrderId(
            "0xabababababababababababababababababababababababababababababababab".to_owned(),
        ),
        filled_qty: Decimal::new(12_993_526, 6),
        maker_notional_usdc: Decimal::new(1_949_029, 6),
    };
    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &envelope,
            "0xabababababababababababababababababababababababababababababababab",
            trade_history_window(),
            &trades
        ),
        Ok(expected)
    );
}

#[test]
fn gtd_exact_order_hash_on_wrong_maker_asset_is_not_a_fill() {
    let mut trade = maker_role_trade(
        "wrong-asset",
        AccountTradeSide::Buy,
        vec![maker_fill(
            "maker-a",
            Decimal::new(2, 0),
            Decimal::new(49, 2),
        )],
        1,
    );
    trade.maker_orders[0].asset_id = OutcomeTokenId::from_str("654321").unwrap();
    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &gtd_envelope(42),
            "maker-a",
            trade_history_window(),
            &[trade]
        ),
        Ok(TradeHistoryLookup::NotFound)
    );
}

#[test]
fn gtd_settlement_unresolved_member_must_not_finalize_confirmed_subset() {
    for status in [
        AccountTradeStatus::Matched,
        AccountTradeStatus::Mined,
        AccountTradeStatus::Retrying,
        AccountTradeStatus::Failed,
        AccountTradeStatus::Unknown,
    ] {
        let mut confirmed = maker_role_trade(
            "settled",
            AccountTradeSide::Buy,
            vec![maker_fill(
                "maker-a",
                Decimal::new(3, 0),
                Decimal::new(49, 2),
            )],
            1,
        );
        confirmed.status = AccountTradeStatus::Confirmed;
        let mut unresolved = maker_role_trade(
            "unresolved",
            AccountTradeSide::Buy,
            vec![maker_fill(
                "maker-a",
                Decimal::new(2, 0),
                Decimal::new(49, 2),
            )],
            2,
        );
        unresolved.status = status;
        assert!(
            recover_gtd_maker_order_from_trades(
                &gtd_envelope(42),
                "maker-a",
                trade_history_window(),
                &[confirmed, unresolved]
            )
            .is_err(),
            "unresolved or failed settlement must retain the obligation, not finalize a subset"
        );
    }
}

// GTD/post-only maker-fill matcher
// (docs/poll-resting-gtd-404-permanently-blocks-startup.md, "the
// load-bearing gap"). Mirrors the FAK matcher's test structure above,
// but keyed on the attempt's persisted maker_order_id (never
// envelope.expected_taker_order_id) against AccountTradeRole::Maker
// trades' per-order maker_orders breakdown.

#[test]
fn recover_gtd_maker_sums_only_the_matching_order_ids_fills_across_trades_and_makers() {
    let trades = vec![
        // One sweep matches two resting maker orders at once: ours
        // ("maker-a") and a counterparty's ("maker-other"). Only
        // "maker-a"'s matched_amount/price may contribute.
        maker_role_trade(
            "trade-a",
            AccountTradeSide::Buy,
            vec![
                maker_fill("maker-a", Decimal::new(2, 0), Decimal::new(49, 2)),
                maker_fill("maker-other", Decimal::new(3, 0), Decimal::new(49, 2)),
            ],
            1,
        ),
        // A second, later trade tops up the same maker order.
        maker_role_trade(
            "trade-b",
            AccountTradeSide::Buy,
            vec![maker_fill(
                "maker-a",
                Decimal::new(3_288_460, 6),
                Decimal::new(48, 2),
            )],
            2,
        ),
    ];

    let recovered = recover_gtd_maker_order_from_trades(
        &gtd_envelope(42),
        "maker-a",
        trade_history_window(),
        &trades,
    )
    .expect("a valid maker trade history must be matchable");

    assert_eq!(
        recovered,
        TradeHistoryLookup::Recovered {
            order_id: OrderId("maker-a".to_owned()),
            filled_qty: Decimal::new(5_288_460, 6),
            maker_notional_usdc: Decimal::new(2_558_461, 6),
        }
    );
}

#[test]
fn recover_gtd_maker_never_reads_the_trades_top_level_size_or_price() {
    // The trade-level `size`/`price` on `maker_role_trade` fixtures are
    // deliberately set to impossible sentinel values (see its doc
    // comment). A correct matcher must derive filled_qty/notional
    // purely from the matching `maker_orders` entry.
    let trades = vec![maker_role_trade(
        "trade-a",
        AccountTradeSide::Buy,
        vec![maker_fill(
            "maker-a",
            Decimal::new(2, 0),
            Decimal::new(49, 2),
        )],
        1,
    )];

    let recovered = recover_gtd_maker_order_from_trades(
        &gtd_envelope(42),
        "maker-a",
        trade_history_window(),
        &trades,
    )
    .expect("a valid maker trade history must be matchable");

    assert_eq!(
        recovered,
        TradeHistoryLookup::Recovered {
            order_id: OrderId("maker-a".to_owned()),
            filled_qty: Decimal::new(2, 0),
            maker_notional_usdc: Decimal::new(98, 2),
        }
    );
}

#[test]
fn recover_gtd_maker_rejects_an_envelope_whose_order_type_is_not_gtd() {
    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &envelope(42), // order_type == "FAK"
            "maker-a",
            trade_history_window(),
            &[]
        ),
        Err(TradeHistoryRecoveryError::UnsupportedOrderType)
    );
}

#[test]
fn recover_gtd_maker_rejects_an_empty_or_blank_maker_order_id() {
    for bad in ["", "   "] {
        assert_eq!(
            recover_gtd_maker_order_from_trades(
                &gtd_envelope(42),
                bad,
                trade_history_window(),
                &[]
            ),
            Err(TradeHistoryRecoveryError::MissingMakerOrderId),
            "maker_order_id={bad:?} must fail closed"
        );
    }
}

#[test]
fn recover_gtd_maker_never_matches_a_taker_role_trade_even_with_the_right_order_id() {
    // Defense in depth, symmetric with the FAK matcher's own
    // maker-vs-taker exclusion: a trade where this account was the
    // TAKER must never contribute, even if (implausibly) its
    // `maker_orders` list happens to contain an entry with the exact
    // target order id (e.g. a counterparty's order that collided in a
    // test fixture -- in production, real order ids are unique
    // deterministic hashes, but the matcher's role check must not
    // depend on that).
    let taker_role_trade_with_matching_maker_entry = AccountTrade {
        trade_id: "trade-a".to_owned(),
        taker_order_id: "some-taker-order".to_owned(),
        token_id: OutcomeTokenId::from_str("123456").expect("valid token ID"),
        side: AccountTradeSide::Buy,
        price: Decimal::new(49, 2),
        size: Decimal::new(2, 0),
        match_time: Utc
            .with_ymd_and_hms(2026, 9, 1, 12, 0, 1)
            .single()
            .expect("timestamp must be valid"),
        role: AccountTradeRole::Taker,
        status: AccountTradeStatus::Matched,
        maker_orders: vec![maker_fill(
            "maker-a",
            Decimal::new(2, 0),
            Decimal::new(49, 2),
        )],
    };

    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &gtd_envelope(42),
            "maker-a",
            trade_history_window(),
            &[taker_role_trade_with_matching_maker_entry]
        ),
        Ok(TradeHistoryLookup::NotFound)
    );
}

#[test]
fn recover_gtd_maker_ignores_an_unrelated_order_id_in_the_same_maker_orders_list() {
    let trades = vec![maker_role_trade(
        "trade-a",
        AccountTradeSide::Buy,
        vec![maker_fill(
            "some-other-makers-order",
            Decimal::new(5, 0),
            Decimal::new(49, 2),
        )],
        1,
    )];

    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &gtd_envelope(42),
            "maker-a",
            trade_history_window(),
            &trades
        ),
        Ok(TradeHistoryLookup::NotFound)
    );
}

#[test]
fn recover_gtd_maker_excludes_a_fill_priced_worse_than_the_post_only_limit() {
    // A post-only BUY at 0.50 must never accept a fill priced above its
    // own limit -- the matcher's is_limit_compatible check applies to
    // each maker_orders entry's own price, not the trade's top-level
    // (sentinel) price.
    let trades = vec![maker_role_trade(
        "trade-a",
        AccountTradeSide::Buy,
        vec![maker_fill(
            "maker-a",
            Decimal::new(5, 0),
            Decimal::new(51, 2),
        )],
        1,
    )];

    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &gtd_envelope(42),
            "maker-a",
            trade_history_window(),
            &trades
        ),
        Ok(TradeHistoryLookup::NotFound)
    );
}

#[test]
fn recover_gtd_maker_conflicting_duplicate_trade_ids_fail_closed() {
    let first = maker_role_trade(
        "trade-a",
        AccountTradeSide::Buy,
        vec![maker_fill(
            "maker-a",
            Decimal::new(2, 0),
            Decimal::new(49, 2),
        )],
        1,
    );
    let second = maker_role_trade(
        "trade-a",
        AccountTradeSide::Buy,
        vec![maker_fill(
            "maker-a",
            Decimal::new(3, 0),
            Decimal::new(49, 2),
        )],
        1,
    );

    assert!(matches!(
        recover_gtd_maker_order_from_trades(
            &gtd_envelope(42),
            "maker-a",
            trade_history_window(),
            &[first, second]
        ),
        Err(TradeHistoryRecoveryError::ConflictingDuplicateTrade { .. })
    ));
}

#[test]
fn a_gtd_envelope_is_never_resolved_by_the_fak_taker_matcher_even_with_matching_history() {
    // The regression the doc's "load-bearing gap" section asks for,
    // direction one: feed the FAK matcher a GTD envelope plus a trade
    // that would satisfy every other FAK check (taker role, matching
    // taker_order_id, price, side, window) if order_type were ignored.
    // It must still fail closed on the order_type guard alone.
    let gtd = gtd_envelope(42);
    let would_satisfy_fak_if_type_were_ignored = account_trade(
        "trade-a",
        &gtd.expected_taker_order_id,
        AccountTradeSide::Buy,
        Decimal::new(49, 2),
        Decimal::new(2, 0),
        AccountTradeRole::Taker,
        1,
    );
    assert_eq!(
        recover_fak_taker_order_from_trades(
            &gtd,
            trade_history_window(),
            &[would_satisfy_fak_if_type_were_ignored]
        ),
        Err(TradeHistoryRecoveryError::UnsupportedOrderType)
    );
}

#[test]
fn a_fak_envelope_is_never_resolved_by_the_gtd_maker_matcher_even_with_matching_history() {
    // Direction two of the same regression: feed the GTD maker matcher
    // a FAK envelope plus a maker-role trade whose maker_orders entry
    // exactly matches an order id, satisfying every other check. It
    // must still fail closed on the order_type guard alone.
    let fak = envelope(42);
    let trades = vec![maker_role_trade(
        "trade-a",
        AccountTradeSide::Buy,
        vec![maker_fill(
            &fak.expected_taker_order_id,
            Decimal::new(2, 0),
            Decimal::new(49, 2),
        )],
        1,
    )];
    assert_eq!(
        recover_gtd_maker_order_from_trades(
            &fak,
            &fak.expected_taker_order_id,
            trade_history_window(),
            &trades
        ),
        Err(TradeHistoryRecoveryError::UnsupportedOrderType)
    );
}

#[tokio::test]
async fn lost_response_recovery_records_only_the_exact_precomputed_order_id() {
    let db = TestDb::new().await;
    let (intent_id, attempt_id, _) = prepared_submitting_attempt(&db).await;
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Trades(vec![account_trade(
            "trade-a",
            "order-a",
            AccountTradeSide::Buy,
            Decimal::new(49, 2),
            Decimal::new(5_288_460, 6),
            AccountTradeRole::Taker,
            1,
        )]),
    };

    let outcome = recover_lost_submission_response(
        &db,
        &reader,
        intent_id,
        attempt_id,
        trade_history_window().before(),
    )
    .await
    .expect("a unique exact ID must be recoverable without a venue write");
    assert_eq!(
        outcome,
        LostSubmissionRecoveryOutcome::Recovered {
            order_id: OrderId("order-a".to_owned()),
            matched_qty: Decimal::new(5_288_460, 6),
        }
    );

    let row: (Option<String>, String) =
        sqlx::query_as("SELECT venue_order_id, status FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&*db)
            .await
            .expect("recovered ID must be durable");
    assert_eq!(row.0.as_deref(), Some("order-a"));
    assert_eq!(
        row.1, "uncertain",
        "receipt still requires strict by-ID confirmation"
    );

    let case_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&*db)
            .await
            .expect("case query must succeed");
    assert_eq!(
        case_count, 0,
        "a uniquely recovered ID is not a receipt or a failure"
    );
}

#[tokio::test]
async fn operator_inspection_recovers_crash_left_submitting_without_resubmission() {
    // All three crash windows have the same durable boundary state:
    // marker committed, HTTP in flight, response before classification.
    for point in ["after-marker", "during-http", "after-http"] {
        let db = TestDb::new().await;
        let (intent, attempt, _) = prepared_submitting_attempt(&db).await;
        let reader = FakeTradeHistoryReader {
            reply: FakeTradeHistoryReply::Trades(vec![]),
        };
        let result = inspect_uncertain_attempt_for_operator(
            &db,
            &reader,
            1,
            attempt,
            trade_history_window().before(),
        )
        .await;
        assert_eq!(
            result.unwrap(),
            OperatorUncertainLookup::NotFound,
            "{point}"
        );
        let row: (String, String) = sqlx::query_as(
            "SELECT a.status, i.status FROM order_attempts a JOIN copy_intents i ON i.id = a.intent_id WHERE a.id = ?")
            .bind(attempt).fetch_one(&db.pool).await.unwrap();
        assert_eq!(row, ("uncertain".into(), "needs_reconcile".into()));
        let cases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND case_type = 'unknown_submission'")
            .bind(intent).fetch_one(&db.pool).await.unwrap();
        assert_eq!(cases, 1);
        let repeat = inspect_uncertain_attempt_for_operator(
            &db,
            &reader,
            1,
            attempt,
            trade_history_window().before(),
        )
        .await
        .unwrap();
        assert_eq!(repeat, OperatorUncertainLookup::NotFound);
    }
}

#[tokio::test]
async fn operator_inspection_reports_not_found_without_mutating_uncertain_state() {
    let db = TestDb::new().await;
    let (intent_id, attempt_id, _) = prepared_submitting_attempt(&db).await;
    sqlx::query("UPDATE order_attempts SET status = 'uncertain' WHERE id = ?")
        .bind(attempt_id)
        .execute(&db.pool)
        .await
        .expect("make the possibly-sent attempt query-only");
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Trades(vec![]),
    };

    let result = inspect_uncertain_attempt_for_operator(
        &db,
        &reader,
        1,
        attempt_id,
        trade_history_window().before(),
    )
    .await
    .expect("empty authenticated history is a result, not a rejection");
    assert_eq!(result, OperatorUncertainLookup::NotFound);
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .expect("attempt remains durable");
    let cases: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("inspection writes no case");
    assert_eq!(status, "uncertain");
    assert_eq!(cases, 0);
}

#[tokio::test]
async fn delayed_or_empty_trade_history_blocks_the_key_and_never_retries() {
    let db = TestDb::new().await;
    let (intent_id, attempt_id, _) = prepared_submitting_attempt(&db).await;
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Trades(vec![]),
    };

    let outcome = recover_lost_submission_response(
        &db,
        &reader,
        intent_id,
        attempt_id,
        trade_history_window().before(),
    )
    .await
    .expect("an empty history is handled by the fail-closed recovery path");
    assert_eq!(outcome, LostSubmissionRecoveryOutcome::NeedsReconcile);

    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .expect("intent must remain queryable");
    assert_eq!(intent_status, "needs_reconcile");
    let attempt_status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&*db)
            .await
            .expect("attempt must remain queryable");
    assert_eq!(attempt_status, "uncertain");

    // Re-running a delayed-history query must not manufacture a second
    // case or turn the empty result into permission to submit again.
    let second = recover_lost_submission_response(
        &db,
        &reader,
        intent_id,
        attempt_id,
        trade_history_window().before(),
    )
    .await
    .expect("an unresolved attempt remains read-only on repeat recovery");
    assert_eq!(second, LostSubmissionRecoveryOutcome::NeedsReconcile);
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND order_attempt_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .expect("case count must be queryable");
    assert_eq!(case_count, 1, "recovery cases are idempotent");
}

#[tokio::test]
async fn a_trade_history_query_failure_becomes_a_visible_strict_query_case() {
    let db = TestDb::new().await;
    let (intent_id, attempt_id, _) = prepared_submitting_attempt(&db).await;
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Failure,
    };

    assert_eq!(
        recover_lost_submission_response(
            &db,
            &reader,
            intent_id,
            attempt_id,
            trade_history_window().before(),
        )
        .await
        .expect("strict read failure must be recorded rather than retried"),
        LostSubmissionRecoveryOutcome::NeedsReconcile
    );
    let case_type: String = sqlx::query_scalar(
        "SELECT case_type FROM reconciliation_cases WHERE intent_id = ? AND order_attempt_id = ?",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .expect("strict query failure must have a visible case");
    assert_eq!(case_type, "strict_query_failure");
}

#[tokio::test]
async fn a_conflicting_preexisting_venue_id_blocks_recovery_instead_of_overwriting_it() {
    let db = TestDb::new().await;
    let (intent_id, attempt_id, _) = prepared_submitting_attempt(&db).await;
    sqlx::query("UPDATE order_attempts SET venue_order_id = 'different-order' WHERE id = ?")
        .bind(attempt_id)
        .execute(&*db)
        .await
        .expect("test setup must record a conflicting ID");
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Trades(vec![account_trade(
            "trade-a",
            "order-a",
            AccountTradeSide::Buy,
            Decimal::new(49, 2),
            Decimal::ONE,
            AccountTradeRole::Taker,
            1,
        )]),
    };

    assert_eq!(
        recover_lost_submission_response(
            &db,
            &reader,
            intent_id,
            attempt_id,
            trade_history_window().before(),
        )
        .await
        .expect("conflicting recovered IDs must enter reconciliation"),
        LostSubmissionRecoveryOutcome::NeedsReconcile
    );
    let venue_order_id: Option<String> =
        sqlx::query_scalar("SELECT venue_order_id FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&*db)
            .await
            .expect("attempt must remain queryable");
    assert_eq!(venue_order_id.as_deref(), Some("different-order"));
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND order_attempt_id = ? AND case_type = 'unknown_submission'",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .expect("conflict must produce a visible case");
    assert_eq!(case_count, 1);
}

#[tokio::test]
async fn a_fresh_attempt_persists_the_offered_candidate_envelope() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;

    let persisted = load_or_prepare_attempt(&db, intent_id, 1, &envelope(42))
        .await
        .unwrap();
    assert_eq!(persisted.salt, 42);

    let row_count: i64 = sqlx::query(
        "SELECT COUNT(*) FROM order_attempts WHERE intent_id = ? AND attempt_number = 1",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap()
    .get(0);
    assert_eq!(row_count, 1);

    let requested_qty: String = sqlx::query_scalar(
        "SELECT requested_qty FROM order_attempts WHERE intent_id = ? AND attempt_number = 1",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(requested_qty, "2.50");
}

#[tokio::test]
async fn concurrent_calls_for_one_attempt_persist_only_one_identical_envelope() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;

    // Two "concurrent" callers each build their own candidate envelope
    // (different salts, as if each raced to prepare attempt 1
    // independently) and race to persist it for the same
    // (intent_id, attempt_number).
    let candidate_a = envelope(111);
    let candidate_b = envelope(222);
    let (first, second) = tokio::join!(
        load_or_prepare_attempt(&db, intent_id, 1, &candidate_a),
        load_or_prepare_attempt(&db, intent_id, 1, &candidate_b),
    );
    let first = first.expect("first caller must succeed");
    let second = second.expect("second caller must succeed");

    assert_eq!(
        first, second,
        "both callers must observe the same, single persisted envelope"
    );

    let row_count: i64 = sqlx::query(
        "SELECT COUNT(*) FROM order_attempts WHERE intent_id = ? AND attempt_number = 1",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap()
    .get(0);
    assert_eq!(
        row_count, 1,
        "exactly one row, whichever candidate won the race"
    );
}

#[tokio::test]
async fn a_second_load_reads_back_the_first_callers_envelope_not_a_new_one() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;

    let first = load_or_prepare_attempt(&db, intent_id, 1, &envelope(1))
        .await
        .unwrap();
    let second = load_or_prepare_attempt(&db, intent_id, 1, &envelope(999))
        .await
        .unwrap();

    assert_eq!(first, second);
    assert_eq!(
        second.salt, 1,
        "the second call's own candidate salt (999) must never be used"
    );
}

#[test]
fn the_recovery_matrix_matches_every_documented_state() {
    assert_eq!(
        permitted_recovery_action("prepared", true, 0),
        RecoveryAction::MarkSubmittingThenSubmit
    );
    assert_eq!(
        permitted_recovery_action("submitting", true, 0),
        RecoveryAction::QueryFirst
    );
    assert_eq!(
        permitted_recovery_action("uncertain", true, 0),
        RecoveryAction::QueryFirst
    );
    assert_eq!(
        permitted_recovery_action("accepted", true, 0),
        RecoveryAction::ReconcileOrFinalize
    );
    assert_eq!(
        permitted_recovery_action("finalized", true, 0),
        RecoveryAction::ReconcileOrFinalize
    );
    assert_eq!(
        permitted_recovery_action("rejected", true, 0),
        RecoveryAction::MayPrepareNewAttempt
    );
}

#[test]
fn a_crash_during_submitting_never_permits_a_direct_resubmission_on_restart() {
    // The core of "a crash after the request may have crossed the
    // network boundary never causes a direct resubmission on restart":
    // `submitting` found on restart must query first, never resubmit.
    assert_ne!(
        permitted_recovery_action("submitting", true, 0),
        RecoveryAction::MarkSubmittingThenSubmit
    );
    assert_eq!(
        permitted_recovery_action("submitting", true, 0),
        RecoveryAction::QueryFirst
    );
}

#[test]
fn an_indefinite_rejection_is_blocked_regardless_of_retry_budget() {
    let action = permitted_recovery_action("rejected", false, 0);
    assert!(matches!(action, RecoveryAction::Blocked(_)));
}

#[test]
fn an_exhausted_retry_budget_blocks_even_a_definitive_rejection() {
    let action = permitted_recovery_action("rejected", true, MAX_ATTEMPTS_PER_WINDOW);
    assert!(matches!(action, RecoveryAction::Blocked(_)));
}

#[test]
fn an_unrecognized_status_is_blocked_not_defaulted_to_resubmission() {
    let action = permitted_recovery_action("some_future_status", true, 0);
    assert!(matches!(action, RecoveryAction::Blocked(_)));
}

#[tokio::test]
async fn attempts_in_window_counts_only_recent_attempts_for_this_intent() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;

    for attempt_number in 1..=3 {
        load_or_prepare_attempt(
            &db,
            intent_id,
            attempt_number,
            &envelope(attempt_number as u64),
        )
        .await
        .unwrap();
    }
    // A different intent's attempts must not be counted here.
    sqlx::query("INSERT INTO leader_config (id, label) VALUES (2, 'leader-two')")
        .execute(&*db)
        .await
        .unwrap();

    let count = attempts_in_window(&db, intent_id).await.unwrap();
    assert_eq!(count, 3);
}

#[tokio::test]
async fn a_strict_query_failure_opens_a_visible_case_and_blocks_the_intent() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;

    open_reconciliation_case(
        &db,
        intent_id,
        None,
        "strict_query_failure",
        "mock venue query error",
    )
    .await
    .unwrap();

    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(status, "needs_reconcile");

    let case_count: i64 = sqlx::query("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND case_type = 'strict_query_failure'")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap()
        .get(0);
    assert_eq!(case_count, 1);
}

#[tokio::test]
async fn mark_attempt_gtd_lookup_failed_promotes_an_accepted_attempt_to_uncertain() {
    // Unit pin for the helper that backs `poll_resting_gtd`'s
    // lookup-error arm in the orchestrator (see
    // `docs/poll-resting-gtd-404-permanently-blocks-startup.md`).
    //
    // Three properties to pin -- the orchestrator fix needs all
    // three; missing any of them re-creates the startup deadlock:
    //
    //   1. The transition only fires from `status = 'accepted'`.
    //      `'submitting'` / `'uncertain'` / `'rejected'` /
    //      `'finalized'` attempts must NOT silently move -- the
    //      orchestrator and operator command already cover those
    //      transitions via other helpers, and double-transitioning
    //      here would silently violate the recovery-matrix
    //      ordering.
    //   2. `submission_started_at` is preserved when it is
    //      already set (the FAK-then-flip-to-GTD path is rare but
    //      valid; the recovery-matrix window must not jump), and
    //      backfilled from `created_at` when NULL (defense in
    //      depth for any pre-migration-0006 historical attempt
    //      that lands on this code path).
    //   3. `failure_detail` carries the lookup error verbatim so
    //      the operator dashboard sees the same string the runner
    //      would otherwise have crashed with.
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let mut gtd = envelope(42);
    gtd.order_type = "GTD".to_owned();
    gtd.post_only = true;
    load_or_prepare_attempt(&db, intent_id, 1, &gtd)
        .await
        .unwrap();
    let attempt_id: i64 = sqlx::query_scalar(
        "SELECT id FROM order_attempts WHERE intent_id = ? AND attempt_number = 1",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    let now = Utc::now();
    mark_attempt_submitting(&db, intent_id, attempt_id, now)
        .await
        .unwrap();
    // submit boundary passed; venue responded with accepted. Submit-
    // ting -> accepted does NOT clear submission_started_at, so
    // mark_attempt_accepted-style behavior here is emulated by direct
    // UPDATE (the production helper is in orchestrate not reconcile).
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND intent_id = ?",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .execute(&*db)
    .await
    .unwrap();
    let pre_started: Option<String> =
        sqlx::query_scalar("SELECT submission_started_at FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(pre_started.as_deref(), Some(now.to_rfc3339().as_str()));

    // Property 1 + 3: a single call from `'accepted'` lands
    // the attempt on `'uncertain'`, records the detail, and
    // returns `Ok(true)`.
    let transitioned = mark_attempt_gtd_lookup_failed(
        &db,
        intent_id,
        attempt_id,
        "venue returned 404: order not found",
    )
    .await
    .expect("the helper must translate a clean accepted attempt");
    assert!(
        transitioned,
        "the helper must report true when the row was in 'accepted'"
    );

    let (status, detail, started): (String, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT status, failure_detail, submission_started_at \
         FROM order_attempts WHERE id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(
        status, "uncertain",
        "the accepted GTD attempt must move to 'uncertain' so subsequent startups \
         route through the recovery matrix, not poll_resting_gtd's 404 path"
    );
    assert_eq!(
        detail.as_deref(),
        Some("venue returned 404: order not found"),
        "failure_detail must carry the lookup error verbatim for the operator dashboard"
    );
    assert_eq!(
        started, pre_started,
        "submission_started_at must be preserved across the accepted -> uncertain transition"
    );
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(intent_status, "needs_reconcile");
    let cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND order_attempt_id = ? AND case_type = 'strict_query_failure' AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(cases, 1, "the same transaction must open exactly one case");

    // Idempotence: a second call observes 'uncertain' (not
    // 'accepted') and returns Ok(false); the call site uses that
    // to decide whether to open the reconciliation case.
    let transitioned_again =
        mark_attempt_gtd_lookup_failed(&db, intent_id, attempt_id, "second call must be a no-op")
            .await
            .expect("the helper must be safe on already-promoted rows");
    assert!(!transitioned_again);
    let cases_after: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND order_attempt_id = ?",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(cases_after, 1, "repeat calls must not duplicate the case");
}

#[tokio::test]
async fn gtd_lookup_failure_rolls_back_the_attempt_when_case_insertion_fails() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let mut gtd = envelope(42);
    gtd.order_type = "GTD".to_owned();
    load_or_prepare_attempt(&db, intent_id, 1, &gtd)
        .await
        .unwrap();
    let attempt_id: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET status = 'accepted' WHERE id = ?")
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER block_gtd_case BEFORE INSERT ON reconciliation_cases BEGIN SELECT RAISE(ABORT, 'case insert failed'); END")
        .execute(&*db)
        .await
        .unwrap();
    assert!(
        mark_attempt_gtd_lookup_failed(&db, intent_id, attempt_id, "404")
            .await
            .is_err()
    );
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
        .bind(attempt_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(
        status, "accepted",
        "failed case insertion must roll back attempt transition"
    );
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_ne!(
        intent_status, "needs_reconcile",
        "intent update must roll back too"
    );
}

#[tokio::test]
async fn a_promoted_gtd_attempt_with_no_matching_history_reports_not_found_via_the_maker_matcher() {
    // Closes "the load-bearing gap"
    // (docs/poll-resting-gtd-404-permanently-blocks-startup.md): a GTD
    // attempt promoted to 'uncertain' by mark_attempt_gtd_lookup_failed
    // (the shape of intent 723 / attempt 537) must now route through
    // the GTD maker matcher, not fail with UnsupportedOrderType. Empty
    // trade history is a completed non-match (NotFound), the same
    // fail-closed-but-not-erroring contract the FAK path already has.
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let gtd = gtd_envelope(42);
    load_or_prepare_attempt(&db, intent_id, 1, &gtd)
        .await
        .unwrap();
    let attempt_id: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    // Fixed timestamp (not real `Utc::now()`), matching the fixed dates
    // the `account_trade`/`maker_role_trade` fixture helpers use, so
    // the recovery window in this test lines up with fixture match
    // times the same way `prepared_submitting_attempt` already does.
    let started_at = trade_history_window().after();
    // Persist the precomputed signed-order hash before acceptance, as
    // `orchestrate::persist_expected_venue_order_id` does in production.
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', submission_started_at = ?, \
         venue_order_id = ? WHERE id = ?",
    )
    .bind(started_at.to_rfc3339())
    .bind(&gtd.expected_taker_order_id)
    .bind(attempt_id)
    .execute(&*db)
    .await
    .unwrap();
    assert!(
        mark_attempt_gtd_lookup_failed(&db, intent_id, attempt_id, "404")
            .await
            .unwrap()
    );
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Trades(vec![]),
    };
    let result = inspect_uncertain_attempt_for_operator(
        &db,
        &reader,
        1,
        attempt_id,
        trade_history_window().before(),
    )
    .await
    .expect("a GTD attempt must now be inspectable, not UnsupportedOrderType");
    assert_eq!(result, OperatorUncertainLookup::NotFound);
}

#[tokio::test]
async fn gtd_settlement_operator_recovery_keeps_failed_and_pending_cases_open() {
    for status in [AccountTradeStatus::Matched, AccountTradeStatus::Failed] {
        let db = TestDb::new().await;
        let intent_id = seed_intent(&db).await;
        let gtd = gtd_envelope(42);
        load_or_prepare_attempt(&db, intent_id, 1, &gtd)
            .await
            .unwrap();
        let attempt_id: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id=?")
            .bind(intent_id)
            .fetch_one(&*db)
            .await
            .unwrap();
        sqlx::query("UPDATE order_attempts SET status='accepted',submission_started_at=?,venue_order_id=? WHERE id=?")
            .bind(trade_history_window().after().to_rfc3339()).bind(&gtd.expected_taker_order_id)
            .bind(attempt_id).execute(&*db).await.unwrap();
        mark_attempt_gtd_lookup_failed(&db, intent_id, attempt_id, "synthetic settlement gap")
            .await
            .unwrap();
        let mut trade = maker_role_trade(
            "member",
            AccountTradeSide::Buy,
            vec![maker_fill(
                &gtd.expected_taker_order_id,
                Decimal::from(2),
                Decimal::new(49, 2),
            )],
            1,
        );
        trade.status = status;
        let reader = FakeTradeHistoryReader {
            reply: FakeTradeHistoryReply::Trades(vec![trade]),
        };
        assert!(inspect_uncertain_attempt_for_operator(
            &db,
            &reader,
            1,
            attempt_id,
            trade_history_window().before()
        )
        .await
        .is_err());
        let state: (String, String) =
            sqlx::query_as("SELECT status,accounted_filled_qty FROM order_attempts WHERE id=?")
                .bind(attempt_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(state, ("uncertain".into(), "0".into()));
        let cases:i64=sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE order_attempt_id=? AND resolved_at IS NULL")
            .bind(attempt_id).fetch_one(&*db).await.unwrap();
        assert_eq!(cases, 1);
    }
}

#[tokio::test]
async fn a_promoted_gtd_attempt_with_a_matching_maker_fill_is_recovered() {
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let gtd = gtd_envelope(42);
    load_or_prepare_attempt(&db, intent_id, 1, &gtd)
        .await
        .unwrap();
    let attempt_id: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    let started_at = trade_history_window().after();
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', submission_started_at = ?, \
         venue_order_id = ? WHERE id = ?",
    )
    .bind(started_at.to_rfc3339())
    .bind(&gtd.expected_taker_order_id)
    .bind(attempt_id)
    .execute(&*db)
    .await
    .unwrap();
    assert!(
        mark_attempt_gtd_lookup_failed(&db, intent_id, attempt_id, "404")
            .await
            .unwrap()
    );
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Trades(vec![maker_role_trade(
            "trade-a",
            AccountTradeSide::Buy,
            vec![maker_fill(
                &gtd.expected_taker_order_id,
                Decimal::new(2, 0),
                Decimal::new(49, 2),
            )],
            1,
        )]),
    };
    let result = inspect_uncertain_attempt_for_operator(
        &db,
        &reader,
        1,
        attempt_id,
        trade_history_window().before(),
    )
    .await
    .expect("a matching maker fill must be recovered");
    assert_eq!(
        result,
        OperatorUncertainLookup::Recovered {
            order_id: OrderId(gtd.expected_taker_order_id.clone()),
            filled_qty: Decimal::new(2, 0),
            maker_notional_usdc: Decimal::new(98, 2),
            trade_members: Some(vec![("trade-a".to_owned(), Decimal::new(2, 0))]),
        }
    );
}

#[tokio::test]
async fn a_promoted_gtd_attempt_with_no_recorded_venue_order_id_fails_closed() {
    // Defense in depth: a GTD attempt somehow promoted to 'uncertain'
    // without ever having a venue_order_id recorded (should not happen
    // via the real 'accepted' -> mark_attempt_gtd_lookup_failed path,
    // since acceptance always persists it first, but the operator
    // command must not guess or silently fall back to NotFound if it
    // ever does) must refuse rather than report an unproven no-fill.
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let gtd = gtd_envelope(42);
    load_or_prepare_attempt(&db, intent_id, 1, &gtd)
        .await
        .unwrap();
    let attempt_id: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
    let now = Utc::now();
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', venue_order_id = NULL, submission_started_at = ? \
         WHERE id = ?",
    )
    .bind(now.to_rfc3339())
    .bind(attempt_id)
    .execute(&*db)
    .await
    .unwrap();
    assert!(
        mark_attempt_gtd_lookup_failed(&db, intent_id, attempt_id, "404")
            .await
            .unwrap()
    );
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Trades(vec![]),
    };
    let error = inspect_uncertain_attempt_for_operator(&db, &reader, 1, attempt_id, Utc::now())
        .await
        .expect_err("a GTD attempt with no venue_order_id must fail closed, not resolve");
    assert!(matches!(error, ReconcileError::MissingVenueOrderId));
}

#[tokio::test]
async fn mark_attempt_gtd_lookup_failed_backfills_submission_started_at_when_null() {
    // Defense-in-depth pin: if a legacy attempt (pre-migration-
    // 0006, or any code path that ever cleared submission_started_at)
    // arrives with `submission_started_at IS NULL`, the helper must
    // backfill it from `created_at` so the strict trade-history
    // window the recovery matrix uses has a non-null `after` bound.
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let mut gtd = envelope(42);
    gtd.order_type = "GTD".to_owned();
    gtd.post_only = true;
    load_or_prepare_attempt(&db, intent_id, 1, &gtd)
        .await
        .unwrap();
    let attempt_id: i64 = sqlx::query_scalar(
        "SELECT id FROM order_attempts WHERE intent_id = ? AND attempt_number = 1",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', submission_started_at = NULL \
         WHERE id = ? AND intent_id = ?",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .execute(&*db)
    .await
    .unwrap();

    let transitioned = mark_attempt_gtd_lookup_failed(
        &db,
        intent_id,
        attempt_id,
        "venue returned 404: order not found",
    )
    .await
    .expect("a NULL submission_started_at must not break the helper");
    assert!(transitioned);

    let (status, started): (String, Option<String>) =
        sqlx::query_as("SELECT status, submission_started_at FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(status, "uncertain");
    assert!(
        started.is_some(),
        "the helper must COALESCE submission_started_at from created_at so \
         the recovery matrix's strict-lookup window has a non-null `after` bound"
    );
}

#[tokio::test]
async fn mark_attempt_gtd_lookup_failed_refuses_to_move_a_non_accepted_attempt() {
    // The GTD-version of the existing helper contract: only
    // `'accepted'` may transition here. Other statuses are handled
    // by their own helpers (`mark_attempt_rejected`,
    // `mark_attempt_finalized`, `mark_attempt_uncertain_after_submission_error`,
    // ...); silently moving them here would violate the recovery
    // matrix. The orchestrator fix reaches this helper only via
    // `walk_existing_attempt`'s explicit `'accepted' && GTD' arm,
    // and the operator command enforces the same status guard at
    // its own call site, so this unit pin guards against a future
    // refactor of either caller.
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;
    let mut gtd = envelope(42);
    gtd.order_type = "GTD".to_owned();
    gtd.post_only = true;
    load_or_prepare_attempt(&db, intent_id, 1, &gtd)
        .await
        .unwrap();
    let attempt_id: i64 = sqlx::query_scalar(
        "SELECT id FROM order_attempts WHERE intent_id = ? AND attempt_number = 1",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap();
    for status in ["submitting", "uncertain", "rejected", "finalized"] {
        sqlx::query(
            "UPDATE order_attempts SET status = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
             WHERE id = ? AND intent_id = ?",
        )
        .bind(status)
        .bind(attempt_id)
        .bind(intent_id)
        .execute(&*db)
        .await
        .unwrap();
        let transitioned = mark_attempt_gtd_lookup_failed(
            &db,
            intent_id,
            attempt_id,
            "must not move non-accepted",
        )
        .await
        .expect("the helper itself never errors on a non-match; it just returns Ok(false)");
        assert!(
            !transitioned,
            "the helper must NOT move an attempt whose status is {status:?}; \
             only `'accepted'` is the supported from-state"
        );
        let still: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(
            still, status,
            "the helper must leave status={status:?} rows untouched"
        );
    }
}

#[tokio::test]
async fn a_fak_partial_fill_receipt_finalizes_to_exactly_the_matched_amount_no_phantom_lot() {
    // "FAK zero-fill and partial-fill produce the correct receipt and
    // no phantom lot": OrderReceipt (receipt.rs, Phase 0) already keeps
    // requested/filled distinct; this confirms that distinction survives
    // all the way through to position_lots via execute::finalize_receipt.
    let db = TestDb::new().await;
    let intent_id = seed_intent(&db).await;

    let requested = Decimal::new(5, 0);
    let matched = Decimal::new(2, 0); // partial fill: only 2 of the requested 5
    let receipt = OrderReceipt::from_fak_buy_budget(requested, requested, matched).unwrap();

    let attempt_id: i64 = sqlx::query_scalar(
        "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, requested_qty) \
         VALUES (?, 1, '{}', 'finalized', '5') RETURNING id",
    )
    .bind(intent_id)
    .fetch_one(&*db)
    .await
    .unwrap();

    crate::copytrading::execute::finalize_receipt(&db, intent_id, attempt_id, &receipt)
        .await
        .unwrap();

    let lot_qty: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(
        lot_qty, "2",
        "the lot must reflect only the matched quantity, never the requested one"
    );
}

#[tokio::test]
async fn a_crash_between_dispatch_and_receipt_recovers_to_exactly_one_lot_no_resubmission() {
    // Phase 7 required test: "process death after request dispatch but
    // before receipt persistence, followed by recovery without a
    // duplicate lot or unsafe resubmission." Chains the actual recovery
    // path (recover_lost_submission_response) into the actual
    // finalization path (execute::finalize_receipt) end to end, the way
    // a restarted orchestrator would really walk it -- not just the
    // individual pieces each already-passing unit test covers alone.
    let db = TestDb::new().await;
    // "Process death after request dispatch": the attempt was marked
    // `submitting` (the request may have crossed the network boundary)
    // and the process then died before ever reading a response.
    let (intent_id, attempt_id, _started_at) = prepared_submitting_attempt(&db).await;

    // "Recovery": on restart, a read-only trade-history query finds the
    // exact taker order this attempt's envelope precomputed.
    let reader = FakeTradeHistoryReader {
        reply: FakeTradeHistoryReply::Trades(vec![account_trade(
            "trade-a",
            "order-a",
            AccountTradeSide::Buy,
            Decimal::new(49, 2),
            Decimal::new(5_288_460, 6),
            AccountTradeRole::Taker,
            1,
        )]),
    };
    let outcome = recover_lost_submission_response(
        &db,
        &reader,
        intent_id,
        attempt_id,
        trade_history_window().before(),
    )
    .await
    .expect("recovery must succeed");
    assert_eq!(
        outcome,
        LostSubmissionRecoveryOutcome::Recovered {
            order_id: OrderId("order-a".to_owned()),
            matched_qty: Decimal::new(5_288_460, 6),
        }
    );

    // Recovery alone must never touch position_lots -- it only attaches
    // an ID; a lot may change only once the normal strict by-ID receipt
    // lookup (simulated here) confirms the fill and finalize_receipt
    // runs.
    let lots_before_finalize: i64 = sqlx::query("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&*db)
        .await
        .unwrap()
        .get(0);
    assert_eq!(lots_before_finalize, 0);

    let receipt = OrderReceipt::from_fak_buy_budget(
        Decimal::new(5, 0),
        Decimal::new(5, 0),
        Decimal::new(5_288_460, 6),
    )
    .unwrap();
    crate::copytrading::execute::finalize_receipt(&db, intent_id, attempt_id, &receipt)
        .await
        .unwrap();

    let lot_qty: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(lot_qty, "5.288460");
    let lot_count: i64 = sqlx::query("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&*db)
        .await
        .unwrap()
        .get(0);
    assert_eq!(lot_count, 1, "exactly one lot row, never a duplicate");

    // The finalized attempt is terminal; replay only the confirmed
    // receipt transaction, which must not apply a second lot delta.
    let attempt_status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(attempt_status, "finalized");
    assert_eq!(
        permitted_recovery_action(&attempt_status, true, 1),
        RecoveryAction::ReconcileOrFinalize,
        "a finalized attempt must never enter the submit-again arm"
    );
    crate::copytrading::execute::finalize_receipt(&db, intent_id, attempt_id, &receipt)
        .await
        .expect("re-finalizing the identical receipt must not error");

    let lot_qty_after_replay: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&*db)
    .await
    .unwrap();
    assert_eq!(
        lot_qty_after_replay, "5.288460",
        "replaying recovery+finalize must leave the lot exactly where it was, never double it"
    );
    let lot_count_after_replay: i64 = sqlx::query("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&*db)
        .await
        .unwrap()
        .get(0);
    assert_eq!(lot_count_after_replay, 1);
    let case_count: i64 = sqlx::query("SELECT COUNT(*) FROM reconciliation_cases")
        .fetch_one(&*db)
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        case_count, 0,
        "a clean recovery must never open a reconciliation case"
    );
}

#[tokio::test]
async fn open_local_submission_failure_case_releases_reservation_and_opens_case_atomically() {
    // P0-3 step 6 direct unit test for the new helper. The orchestrator
    // tests in orchestrate.rs cover this helper end-to-end, but a
    // direct unit test isolates the helper's contract from the
    // orchestrator wiring and makes a regression that re-introduces
    // the two-transaction pattern easier to spot.
    let db = TestDb::new().await;
    let (intent_id, attempt_id, _started_at) = prepared_submitting_attempt(&db).await;

    // Pre-seed a persistent_budget_reservations row in 'reserved'
    // state so the release call inside the helper has something to
    // transition.
    sqlx::query(
        "INSERT INTO persistent_budget_reservations \
         (order_attempt_id, account_id, amount_usdc, reserved_at, state) \
         VALUES (?, 1, '1', strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'reserved')",
    )
    .bind(attempt_id)
    .execute(&db.pool)
    .await
    .expect("seed reservation");

    // Sanity: pre-state assertions so a test failure is unambiguous.
    let (state_before,): (String,) = sqlx::query_as(
        "SELECT state FROM persistent_budget_reservations WHERE order_attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .expect("reservation pre-state");
    assert_eq!(state_before, "reserved");
    let case_count_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("case count pre-state");
    assert_eq!(case_count_before, 0);

    open_local_submission_failure_case(&db, intent_id, attempt_id, "payload validation failed")
        .await
        .expect("open_local_submission_failure_case must succeed");

    // All three writes must be observable together -- a single
    // tx commit guarantee. A two-transaction regression would
    // satisfy these same assertions on the happy path, but the
    // rollback-on-error test below exercises the failure mode that
    // distinguishes the two.
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent status");
    assert_eq!(intent_status, "needs_reconcile");

    let (state_after, reason_after): (String, Option<String>) = sqlx::query_as(
        "SELECT state, release_reason FROM persistent_budget_reservations \
         WHERE order_attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .expect("reservation post-state");
    assert_eq!(state_after, "released_pre_boundary");
    assert_eq!(
        reason_after.as_deref(),
        Some("local submission failed before network boundary"),
        "release reason must match the helper's constant verbatim"
    );

    let attempt_status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .expect("attempt status");
    assert_eq!(attempt_status, "uncertain");

    let case_count_after: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND order_attempt_id = ? \
           AND case_type = 'local_submission_failure' \
           AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .expect("case count post-state");
    assert_eq!(case_count_after, 1);
}

#[tokio::test]
async fn open_local_submission_failure_case_is_idempotent_on_repeat() {
    // P0-3 step 6: idempotency under double-fire. A partial
    // recovery that re-runs the helper (e.g. after a crash
    // between commit and the caller's next step) must NOT
    // create a duplicate case row and must NOT touch the
    // reservation's `released_at` again -- the `state='reserved'`
    // filter in release_pre_boundary_failure_with_conn and the
    // `NOT EXISTS` clause in the INSERT are the two halves of
    // this contract.
    let db = TestDb::new().await;
    let (intent_id, attempt_id, _started_at) = prepared_submitting_attempt(&db).await;

    sqlx::query(
        "INSERT INTO persistent_budget_reservations \
         (order_attempt_id, account_id, amount_usdc, reserved_at, state) \
         VALUES (?, 1, '1', strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'reserved')",
    )
    .bind(attempt_id)
    .execute(&db.pool)
    .await
    .expect("seed reservation");

    open_local_submission_failure_case(&db, intent_id, attempt_id, "first")
        .await
        .expect("first call");

    let (first_released_at,): (Option<String>,) = sqlx::query_as(
        "SELECT released_at FROM persistent_budget_reservations \
         WHERE order_attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .expect("released_at after first call");
    let first_released_at = first_released_at.expect("released_at set on first call");

    // Sleep just enough to make the timestamp distinguishable in
    // case a second call were to overwrite released_at.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    open_local_submission_failure_case(&db, intent_id, attempt_id, "second")
        .await
        .expect("second call must not error");

    // Still exactly one case row (idempotency).
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND order_attempt_id = ? \
           AND case_type = 'local_submission_failure' \
           AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .expect("case count after second call");
    assert_eq!(
        case_count, 1,
        "NOT EXISTS clause must prevent duplicate case rows"
    );

    // released_at unchanged: the WHERE state='reserved' filter
    // excludes the already-released row, so the second call
    // updates 0 rows.
    let (second_released_at,): (Option<String>,) = sqlx::query_as(
        "SELECT released_at FROM persistent_budget_reservations \
         WHERE order_attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .expect("released_at after second call");
    assert_eq!(
        second_released_at.as_deref(),
        Some(first_released_at.as_str()),
        "released_at must not be touched by a second call on an already-released reservation"
    );
}

#[tokio::test]
async fn open_local_submission_failure_case_rolls_back_on_intent_not_found() {
    // P0-3 step 6 rollback pin: when the inner async block returns
    // an Err (here: SELECT account_id,token_id from copy_intents
    // returns RowNotFound because the intent_id is bogus), the
    // outer `match &result` arms on Err and best-effort rolls
    // back the transaction. Without the rollback the partial
    // writes from prior steps in the inner block (or, in future
    // refactors, the case-open step) could persist -- violating
    // the AGENTS.md atomic invariant.
    //
    // The intent-not-found path is the easiest deterministic
    // injection point in this helper: fetch_one on a missing
    // row returns sqlx::Error::RowNotFound, which is mapped to
    // ReconcileError::Database by db_err. This test exercises the
    // SAME rollback path that would fire on a step-5 INSERT
    // failure (e.g., a future FK violation in
    // reconciliation_cases) -- the helper's structure funnels
    // every inner Err through the same ROLLBACK arm.
    let db = TestDb::new().await;
    let (intent_id, attempt_id, _started_at) = prepared_submitting_attempt(&db).await;

    // Pre-seed a reservation row in 'reserved' state so the
    // release call inside the helper has something to either
    // release (on success) or leave alone (on rollback).
    sqlx::query(
        "INSERT INTO persistent_budget_reservations \
         (order_attempt_id, account_id, amount_usdc, reserved_at, state) \
         VALUES (?, 1, '1', strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'reserved')",
    )
    .bind(attempt_id)
    .execute(&db.pool)
    .await
    .expect("seed reservation");

    // Use a bogus intent_id so the helper's first SELECT returns
    // RowNotFound, aborting the inner block before any writes.
    let bogus_intent_id = intent_id + 10_000;
    let result = open_local_submission_failure_case(
        &db,
        bogus_intent_id,
        attempt_id,
        "intent gone before we could open the case",
    )
    .await;
    assert!(
        result.is_err(),
        "open_local_submission_failure_case must return Err when the intent is missing"
    );

    // The reservation row must still be 'reserved' -- the rollback
    // arm must have unwound any partial state. (In practice the
    // inner block never reaches the release call, so this is a
    // safety net for future refactors that move writes earlier.)
    let (state_after,): (String,) = sqlx::query_as(
        "SELECT state FROM persistent_budget_reservations WHERE order_attempt_id = ?",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .expect("reservation post-rollback state");
    assert_eq!(
        state_after, "reserved",
        "rollback must leave the reservation state untouched"
    );

    // The real intent (which still exists) must not have been
    // mutated -- the bogus intent_id must not leak writes into
    // the real intent's row.
    let real_intent_status: String =
        sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("real intent status");
    assert_eq!(
        real_intent_status, "pending",
        "the real intent must not have been touched by the failed call"
    );

    // And the attempt must still be in 'submitting' (its pre-
    // Local-arm state), since the helper aborted before reaching
    // the order_attempts UPDATE.
    let attempt_status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id)
            .fetch_one(&db.pool)
            .await
            .expect("attempt status after rollback");
    assert_eq!(
        attempt_status, "submitting",
        "attempt must remain in its pre-Local-arm state after rollback"
    );

    // No reconciliation_cases row was inserted (the inner block
    // aborted before the INSERT, and the rollback would have
    // unwound it anyway).
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id IN (?, ?)",
    )
    .bind(intent_id)
    .bind(bogus_intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("case count after rollback");
    assert_eq!(
        case_count, 0,
        "no reconciliation_cases row must exist after a rolled-back Local-arm helper call"
    );
}

/// (intent status, attempt status, [(case type, detail, auto-recoverable)])
async fn case_state(
    db: &TestDb,
    intent_id: i64,
    attempt_id: i64,
) -> (String, String, Vec<(String, String, bool)>) {
    let intent = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let attempt = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
        .bind(attempt_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let cases = sqlx::query_as(
        "SELECT case_type, detail, auto_recoverable FROM reconciliation_cases \
         WHERE account_id = 1 AND token_id = '123456' AND intent_id = ? ORDER BY id",
    )
    .bind(intent_id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    (intent, attempt, cases)
}

/// Every case writer decides for itself which attempts become uncertain,
/// whether the intent is blocked and whether an open case is repeated.
#[tokio::test]
async fn each_case_writer_keeps_its_own_transitions_and_duplicate_rule() {
    let row = |kind: &str, detail: &str, auto: bool| (kind.to_owned(), detail.to_owned(), auto);

    for (order_type, status, general_after, local_after) in [
        ("FAK", "submitting", "uncertain", "uncertain"),
        ("FAK", "accepted", "uncertain", "accepted"),
        ("GTD", "accepted", "accepted", "accepted"),
        ("FAK", "rejected", "rejected", "rejected"),
    ] {
        for local in [false, true] {
            let db = TestDb::new().await;
            let (intent, attempt, _) = prepared_submitting_attempt(&db).await;
            sqlx::query("UPDATE order_attempts SET status = ?, envelope_json = json_set(envelope_json, '$.order_type', ?) WHERE id = ?")
                .bind(status).bind(order_type).bind(attempt).execute(&db.pool).await.unwrap();
            // The first detail wins; repeating the call adds no second case.
            for detail in ["first", "second"] {
                if local {
                    open_local_submission_failure_case(&db, intent, attempt, detail)
                        .await
                        .unwrap();
                } else {
                    open_reconciliation_case(
                        &db,
                        intent,
                        Some(attempt),
                        "unknown_submission",
                        detail,
                    )
                    .await
                    .unwrap();
                }
            }
            let (after, kind) = if local {
                (local_after, "local_submission_failure")
            } else {
                (general_after, "unknown_submission")
            };
            assert_eq!(
                case_state(&db, intent, attempt).await,
                (
                    "needs_reconcile".to_owned(),
                    after.to_owned(),
                    vec![row(kind, "first", false)]
                ),
                "{order_type} {status} local={local}"
            );
        }
    }

    // Superseded-attempt cases leave the intent and the attempt alone.
    let db = TestDb::new().await;
    let (intent, attempt, _) = prepared_submitting_attempt(&db).await;
    for detail in ["first", "second"] {
        open_auto_recoverable_attempt_case(&db, intent, attempt, "strict_query_failure", detail)
            .await
            .unwrap();
        open_superseded_attempt_case(&db, intent, attempt, "unknown_submission", detail)
            .await
            .unwrap();
    }
    let mut expected = vec![
        row("strict_query_failure", "first", true),
        row("unknown_submission", "first", false),
    ];
    assert_eq!(
        case_state(&db, intent, attempt).await,
        (
            "pending".to_owned(),
            "submitting".to_owned(),
            expected.clone()
        )
    );

    // A failed GTD lookup records its own blocking case next to an open
    // auto-recoverable one, which alone would not block startup.
    sqlx::query("UPDATE order_attempts SET status = 'accepted', envelope_json = json_set(envelope_json, '$.order_type', 'GTD') WHERE id = ?")
        .bind(attempt).execute(&db.pool).await.unwrap();
    assert!(mark_attempt_gtd_lookup_failed(&db, intent, attempt, "404")
        .await
        .unwrap());
    expected.push(row("strict_query_failure", "404", false));
    assert_eq!(
        case_state(&db, intent, attempt).await,
        (
            "needs_reconcile".to_owned(),
            "uncertain".to_owned(),
            expected.clone()
        )
    );

    // Pre-submit sizing failures always record another case.
    let claimed = super::super::execute::ClaimedIntent {
        intent_id: intent,
        account_id: 1,
        leader_id: 1,
        token_id: "123456".to_owned(),
        condition_id: "0xcond".to_owned(),
        leader_price: Decimal::new(5, 1),
        side: Side::Buy,
        decision_deadline_at: None,
        existing_decision: None,
    };
    for _ in 0..2 {
        super::super::execute::open_reconciliation_case(&db, &claimed, "drift")
            .await
            .unwrap();
        expected.push(row("balance_drift", "drift", false));
    }
    assert_eq!(case_state(&db, intent, attempt).await.2, expected);
}
