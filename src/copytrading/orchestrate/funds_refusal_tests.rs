//! What an intent becomes when the account's cash is short or unknown.
use super::*;

struct FundsReader {
    fee_rate: Decimal,
    balance_reads: AtomicU64,
    allowance_reads: AtomicU64,
    /// Fail the n-th balance or allowance read (1-based); 0 never fails.
    fail_balance_at: u64,
    fail_allowance_at: u64,
}

impl FundsReader {
    fn new(fee_rate: Decimal, fail_balance_at: u64, fail_allowance_at: u64) -> Self {
        Self {
            fee_rate,
            balance_reads: AtomicU64::new(0),
            allowance_reads: AtomicU64::new(0),
            fail_balance_at,
            fail_allowance_at,
        }
    }
}

fn read(counter: &AtomicU64, fail_at: u64) -> Result<Decimal, StrictCollateralError> {
    if counter.fetch_add(1, Ordering::SeqCst) + 1 == fail_at {
        return Err(StrictCollateralError::MissingAllowance);
    }
    Ok(Decimal::from(100))
}

#[async_trait]
impl StrictTokenBalanceReader for FundsReader {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait]
impl StrictAccountBalanceReader for FundsReader {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        Some(Decimal::new(1, 2))
    }
    async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
        Ok(crate::venue::fees::TakerFees {
            rate: self.fee_rate,
            exponent: 1,
        })
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        read(&self.balance_reads, self.fail_balance_at)
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        read(&self.allowance_reads, self.fail_allowance_at)
    }
}

/// An accepted BUY in another market that still holds 1 USDC.
async fn seed_earlier_accepted_buy(db: &TestDb) {
    let id = seed_pending_buy_with_event_key(db, "earlier").await;
    sqlx::query("UPDATE leader_events SET condition_id='0xother', token_id='999999' WHERE id=(SELECT event_id FROM copy_intents WHERE id=?)")
        .bind(id).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET token_id='999999', status='in_progress', planned_qty='2', reserved_qty='2', planned_price='0.5', planned_notional_usdc='1', planned_fee_usdc='0' WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, requested_qty) VALUES (?, 1, '{\"order_type\":\"GTD\"}', 'accepted', '2')")
        .bind(id).execute(&db.pool).await.unwrap();
}

const FIXED_TIER: &str = r#"'$.selected_buy_tier', json('{"tier_index":0,"leader_notional_usdc":"10","sizing":{"mode":"fixed_usdc","amount_usdc":"5"}}')"#;

/// Short cash waits while an earlier order may still release its hold, and is
/// a recorded rejection when nothing is pending.
#[tokio::test]
async fn short_cash_waits_only_while_an_earlier_order_may_release_it() {
    // (policy edit, taker fee rate, cash available to this intent, reason).
    // The leader event is 5 shares at 0.55, so its notional is 2.75 USDC.
    let cases = [
        (
            "'$.balance_within_market', json('true')",
            "0",
            "2",
            "same-market balancing buy budget exceeds available collateral",
        ),
        (
            FIXED_TIER,
            "0",
            "4",
            "fixed tier buy budget exceeds available collateral",
        ),
        (
            FIXED_TIER,
            "0.07",
            "5",
            "fixed tier buy principal plus fee exceeds available collateral",
        ),
        (
            "'$.size_ratio', '1'",
            "0",
            "2",
            "size_ratio buy budget exceeds available collateral",
        ),
        (
            "'$.size_ratio', '1'",
            "0.07",
            "2.75",
            "size_ratio buy budget exceeds available collateral",
        ),
        (
            "'$.max_order_shares', '5'",
            "0",
            "2",
            "fixed-share buy budget exceeds available collateral",
        ),
    ];
    for (policy, fee_rate, available, reason) in cases {
        for earlier_order in [true, false] {
            let db = TestDb::new().await;
            seed_account_and_schedule(&db).await;
            seed_leader(&db, 1).await;
            let mut cash: Decimal = available.parse().unwrap();
            if earlier_order {
                seed_earlier_accepted_buy(&db).await;
                cash += Decimal::ONE;
            }
            let id = seed_pending_buy(&db).await;
            // The sibling outcome this leader already holds, for balancing. The
            // lot query compares event ids with this intent id, so the sibling
            // event goes in after the intent to keep the two equal.
            sqlx::query("INSERT INTO leader_events (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) VALUES ('sibling', 1, '0xcond', '654321', 1, 'BUY', '5', '0.45', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')")
                .execute(&db.pool).await.unwrap();
            sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '654321', '5')")
                .execute(&db.pool).await.unwrap();
            sqlx::query(&format!("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json, {policy}) WHERE id=?"))
                .bind(id).execute(&db.pool).await.unwrap();
            enable_cash_cache(&db, &cash.to_string()).await;
            let venue = FakeVenue::succeeding(Decimal::from(5));

            let outcome = execute_one_intent(
                &db,
                &FundsReader::new(fee_rate.parse().unwrap(), 0, 0),
                &venue,
                &venue,
                &EmptyHistory,
                id,
                Utc::now(),
            )
            .await
            .unwrap();

            let row: (String, Option<String>) =
                sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id=?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            let context = format!("{reason} (earlier order: {earlier_order})");
            if earlier_order {
                assert_eq!(outcome, OrchestrateOutcome::NotAdmitted, "{context}");
                assert_eq!(row, ("in_progress".to_owned(), None), "{context}");
            } else {
                assert_eq!(outcome, OrchestrateOutcome::Rejected, "{context}");
                assert_eq!(
                    row,
                    ("rejected".to_owned(), Some(reason.to_owned())),
                    "{context}"
                );
            }
            assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0, "{context}");
        }
    }
}

/// A failed strict balance or allowance read leaves the account's funds
/// unknown: it is an account fault with one case under its stable detail,
/// both for a new order and for the GTD that follows a no-match FAK.
#[tokio::test]
async fn unknown_collateral_is_an_account_fault_on_new_orders_and_fallbacks() {
    for (nth_read, submitted) in [(1, 0), (2, 1)] {
        for (balance, allowance, detail) in [
            (nth_read, 0, "strict collateral balance query failed"),
            (0, nth_read, "strict collateral allowance query failed"),
        ] {
            let (db, id) = fallback_pricing_fixture("0.50", "0", "0.99").await;
            let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);

            let outcome = execute_one_intent(
                &db,
                &FundsReader::new(Decimal::ZERO, balance, allowance),
                &venue,
                &venue,
                &EmptyHistory,
                id,
                Utc::now(),
            )
            .await
            .unwrap();

            assert_eq!(outcome, OrchestrateOutcome::AccountFundsUncertain(detail));
            assert_eq!(venue.submit_count.load(Ordering::SeqCst), submitted);
            let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
            assert_eq!(status, "needs_reconcile");
            let cases: Vec<(String, String)> =
                sqlx::query_as("SELECT case_type, detail FROM reconciliation_cases")
                    .fetch_all(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(cases, [("balance_drift".to_owned(), detail.to_owned())]);
        }
    }
}
