use super::*;

struct ComplementaryHistory {
    trades: Vec<AccountTrade>,
    fail: bool,
}

#[async_trait::async_trait]
impl StrictTradeHistoryReader for ComplementaryHistory {
    async fn trades_for_token_between(
        &self,
        token: &OutcomeTokenId,
        _: chrono::DateTime<chrono::Utc>,
        _: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        // Emulate the venue's filter on the outer (taker) asset, not maker legs.
        Ok(self
            .trades
            .iter()
            .filter(|t| &t.token_id == token)
            .cloned()
            .collect())
    }

    async fn trades_between_unfiltered(
        &self,
        _: &OutcomeTokenId,
        _: chrono::DateTime<chrono::Utc>,
        _: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        if self.fail {
            Err(StrictTradeHistoryError::InvalidWindow)
        } else {
            Ok(self.trades.clone())
        }
    }
}

fn maker_trade(id: &str, qty: &str) -> AccountTrade {
    AccountTrade {
        trade_id: id.into(),
        token_id: OutcomeTokenId::from_str("900002").unwrap(),
        role: AccountTradeRole::Maker,
        maker_orders: vec![AccountTradeMakerFill {
            order_id: "complementary-order".into(),
            asset_id: OutcomeTokenId::from_str("900001").unwrap(),
            side: AccountTradeSide::Buy,
            price: d("0.5"),
            matched_amount: d(qty),
        }],
        ..review_trade("counterparty-order", "0.5", "100")
    }
}

async fn pending_gtd(tag: &str, fee: &str) -> (SqlitePool, i64) {
    let pool = temp_pool(tag).await;
    let intent = seed(&pool, true).await;
    let attempt = seed_attempt(&pool, intent, "complementary-order").await;
    sqlx::query("UPDATE order_attempts SET envelope_json=? WHERE id=?")
        .bind(r#"{"order_type":"GTD"}"#)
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
        Some("complementary-order"),
        d("20"),
        d(fee),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    (pool, attempt)
}

async fn cash_state(pool: &SqlitePool, attempt: i64) -> (Decimal, Decimal) {
    let (confirmed, covered): (String, String) = sqlx::query_as(
        "SELECT confirmed_usdc,covered_usdc FROM venue_cash_pending_spends WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(pool)
    .await
    .unwrap();
    (d(&confirmed), d(&covered))
}

async fn snapshot(pool: &SqlitePool) {
    let request = venue_cash_cache::issue_snapshot_request(pool, 1)
        .await
        .unwrap();
    venue_cash_cache::adopt_snapshot(pool, 1, &request, d("32"), d("32"), request.issued_at_ms)
        .await
        .unwrap();
}

#[tokio::test]
async fn gtd_cash_confirmation_includes_complementary_maker_fills_and_waits_for_snapshot() {
    let (pool, attempt) = pending_gtd("complementary-full", "0").await;
    let mut same_asset = maker_trade("same-asset-fill", "10");
    same_asset.token_id = OutcomeTokenId::from_str("900001").unwrap();
    let complement = maker_trade("complementary-fill", "30");
    let history = ComplementaryHistory {
        trades: vec![same_asset, complement.clone(), complement],
        fail: false,
    };
    let before = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    assert_eq!(cash_state(&pool, attempt).await, (d("20"), d("0")));
    venue_cash_cache::adopt_snapshot(&pool, 1, &before, d("32"), d("32"), before.issued_at_ms)
        .await
        .unwrap();
    assert_eq!(cash_state(&pool, attempt).await.1, d("0"));
    snapshot(&pool).await;
    assert_eq!(cash_state(&pool, attempt).await, (d("20"), d("20")));
    let Some(CacheAdmission::Ready(view)) =
        admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await
    else {
        panic!("ready")
    };
    assert_eq!(
        view.available,
        d("32"),
        "confirmed historical spend is not deducted twice"
    );
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    assert_eq!(
        cash_state(&pool, attempt).await,
        (d("20"), d("20")),
        "replay is idempotent"
    );
}

#[tokio::test]
async fn gtd_cash_confirmation_failed_unfiltered_query_preserves_hold() {
    let (pool, attempt) = pending_gtd("complementary-error", "0").await;
    let mut trade = maker_trade("filtered-fill", "40");
    trade.token_id = OutcomeTokenId::from_str("900001").unwrap();
    let history = ComplementaryHistory {
        trades: vec![trade],
        fail: true,
    };
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    snapshot(&pool).await;
    assert_eq!(cash_state(&pool, attempt).await, (d("0"), d("0")));
}

#[tokio::test]
async fn gtd_cash_confirmation_checks_exact_member_token_side_role_and_status() {
    for case in [
        "unrelated",
        "wrong-token",
        "wrong-side",
        "wrong-role",
        "pending",
        "unknown",
        "duplicate-conflict",
    ] {
        let (pool, attempt) = pending_gtd(case, "0").await;
        let mut trade = maker_trade("invalid-fill", "40");
        match case {
            "unrelated" => trade.maker_orders[0].order_id = "foreign-order".into(),
            "wrong-token" => {
                trade.maker_orders[0].asset_id = OutcomeTokenId::from_str("900003").unwrap()
            }
            "wrong-side" => trade.maker_orders[0].side = AccountTradeSide::Sell,
            "wrong-role" => trade.role = AccountTradeRole::Taker,
            "pending" => trade.status = AccountTradeStatus::Matched,
            "unknown" => trade.status = AccountTradeStatus::Unknown,
            _ => {}
        }
        let mut trades = vec![trade.clone()];
        if case == "duplicate-conflict" {
            trade.status = AccountTradeStatus::Failed;
            trades.push(trade);
        }
        let history = ComplementaryHistory {
            trades,
            fail: false,
        };
        venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
            .await
            .unwrap();
        snapshot(&pool).await;
        assert_eq!(cash_state(&pool, attempt).await, (d("0"), d("0")), "{case}");
    }
}

#[tokio::test]
async fn gtd_cash_confirmation_retires_only_confirmed_principal_preserving_fee() {
    let (pool, attempt) = pending_gtd("complementary-partial", "1").await;
    let confirmed = maker_trade("confirmed-member", "10");
    let mut pending = maker_trade("pending-member", "30");
    pending.status = AccountTradeStatus::Mined;
    let history = ComplementaryHistory {
        trades: vec![confirmed, pending],
        fail: false,
    };
    venue_cash_cache::worker::confirm_outstanding_once(&pool, 1, &history)
        .await
        .unwrap();
    snapshot(&pool).await;
    assert_eq!(cash_state(&pool, attempt).await, (d("5"), d("5")));
    let Some(CacheAdmission::Ready(view)) =
        admission(&pool, 1, None, chrono::Utc::now().timestamp_millis()).await
    else {
        panic!("ready")
    };
    assert_eq!(
        view.held,
        d("16"),
        "unconfirmed principal and fee remain held"
    );
}
