use super::*;

async fn fixture() -> (TestDb, i64, FakeVenue) {
    let (db, id) = fallback_pricing_fixture("0.50", "0.02", "0.99").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','post_only_gtd_v1') WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    fallback_pricing_enroll(&db, "100").await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    venue.set_order_status("LIVE");
    venue.with_size_matched(Decimal::ZERO);
    venue.with_minimum_order_size(Decimal::ONE);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(49, 2)));
    (db, id, venue)
}

async fn step(db: &TestDb, id: i64, venue: &FakeVenue, now: DateTime<Utc>) -> OrchestrateOutcome {
    // Model a subsequent poll at a distinct millisecond (production polls are
    // seconds apart). Ordering in the cancellation protocol is strict.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    execute_one_intent(
        db,
        &FixedBalance(Decimal::from(100)),
        venue,
        venue,
        &EmptyHistory,
        id,
        now,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn direct_reprice_waits_for_cancel_ack_and_a_later_terminal_query() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    assert_eq!(
        step(&db, id, &venue, start).await,
        OrchestrateOutcome::Resting
    );
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Resting
    );
    assert_eq!(
        venue.cancel_count.load(Ordering::SeqCst),
        1,
        "moving book must request cancellation"
    );
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        1,
        "ack alone cannot authorize replacement"
    );
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Resting
    );
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        1,
        "still LIVE cannot authorize replacement"
    );
    venue.set_order_status("CANCELED");
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Resting
    );
    let orders = fallback_pricing_orders(&db, id).await;
    assert_eq!(orders.len(), 2);
    assert_eq!(
        orders[0].price.parse::<Decimal>().unwrap(),
        Decimal::new(48, 2)
    );
    assert_eq!(
        orders[1].price.parse::<Decimal>().unwrap(),
        Decimal::new(51, 2)
    );
    assert_eq!(orders[1].size, orders[0].size);
    assert_eq!(
        orders[1].expires_at, orders[0].expires_at,
        "replacement cannot extend exposure lifetime"
    );
    assert!(orders[1].post_only);
}

#[tokio::test]
async fn direct_reprice_preserves_old_cash_and_wont_cancel_without_replacement_funds() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    step(&db, id, &venue, start).await;
    sqlx::query("UPDATE shared_funding_accounts SET baseline='2.50' WHERE account_id=1")
        .execute(&db.pool)
        .await
        .unwrap();
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Resting
    );
    assert_eq!(
        venue.cancel_count.load(Ordering::SeqCst),
        0,
        "keep viable old order when extra cash cannot cover replacement"
    );
    let held: String =
        sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(held.parse::<Decimal>().unwrap(), Decimal::new(240, 2));
}

async fn request_cancel(db: &TestDb, id: i64, venue: &FakeVenue, start: DateTime<Utc>) {
    assert_eq!(
        step(db, id, venue, start).await,
        OrchestrateOutcome::Resting
    );
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    assert_eq!(
        step(db, id, venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Resting
    );
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 1);
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
}

#[tokio::test]
async fn direct_reprice_partial_fill_and_old_receipt_replay_preserve_target_and_cash() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    request_cancel(&db, id, &venue, start).await;
    venue.set_order_status("CANCELED");
    venue.with_size_matched(Decimal::from(2));
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Resting
    );
    let orders = fallback_pricing_orders(&db, id).await;
    assert_eq!(orders[1].size.parse::<Decimal>().unwrap(), Decimal::from(3));
    let old_id: i64 = sqlx::query_scalar("SELECT MIN(id) FROM order_attempts WHERE intent_id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let receipt = OrderReceipt::new(
        Decimal::from(5),
        Decimal::from(5),
        Decimal::from(2),
        Decimal::from(3),
    )
    .unwrap();
    for _ in 0..2 {
        crate::copytrading::execute::finalize_receipt_replay(&db, id, old_id, &receipt)
            .await
            .unwrap();
    }
    let (status, reserved): (String, String) =
        sqlx::query_as("SELECT status,reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "in_progress");
    assert_eq!(reserved.parse::<Decimal>().unwrap(), Decimal::from(3));
    let old_hold: String = sqlx::query_scalar(
        "SELECT amount FROM post_only_cancel_holds WHERE attempt_id=? AND retired=0",
    )
    .bind(old_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(old_hold.parse::<Decimal>().unwrap(), Decimal::new(240, 2));
    let view = crate::copytrading::shared_funding::available_with_conn(
        &mut db.pool.acquire().await.unwrap(),
        1,
        None,
        Utc::now().timestamp_millis(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(view.debit, Decimal::ZERO);
    assert_eq!(view.held, Decimal::new(393, 2)); // full old 2.40 plus new 1.53
    venue.set_order_status("MATCHED");
    venue.with_size_matched(Decimal::from(3));
    step(&db, id, &venue, start + chrono::Duration::seconds(4)).await;
    let lot: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id=1 AND token_id='123456'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::from(5));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    crate::copytrading::shared_funding::begin_maintenance(&db.pool, 1)
        .await
        .unwrap();
    let capture = crate::copytrading::shared_funding::capture_reconciliation(&db.pool, 1)
        .await
        .unwrap();
    assert_eq!(
        capture.obligations.len(),
        2,
        "both old and new signed orders still need chain settlement evidence"
    );
    use crate::venue::funding_evidence::{Anchor, CashSettlement, VerifiedReconciliation};
    let settlements = capture
        .obligations
        .iter()
        .enumerate()
        .map(|(index, obligation)| {
            let cash = obligation.filled_qty.parse::<Decimal>().unwrap()
                * obligation.envelope.price.parse::<Decimal>().unwrap();
            CashSettlement {
                attempt_id: obligation.attempt_id,
                transaction_hash: format!("0x{}", "d".repeat(64)),
                log_index: index as u64,
                block_hash: format!("0x{}", "e".repeat(64)),
                shares: obligation.filled_qty.clone(),
                principal: cash.to_string(),
                fee: "0".into(),
                cash_delta: (-cash).to_string(),
            }
        })
        .collect();
    let proof = VerifiedReconciliation::fixture(
        capture,
        "97.51",
        Anchor {
            number: 300,
            hash: format!("0x{}", "e".repeat(64)),
            timestamp_ms: Utc::now().timestamp_millis(),
        },
        settlements,
    );
    crate::copytrading::shared_funding::apply_reconciliation_evidence(&db.pool, &proof)
        .await
        .unwrap();
    let outstanding: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM post_only_cancel_holds WHERE account_id=1 AND retired=0",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        outstanding, 0,
        "only the fully covered chain rebase retires the old hold"
    );
    let available = crate::copytrading::shared_funding::available_with_conn(
        &mut db.pool.acquire().await.unwrap(),
        1,
        None,
        Utc::now().timestamp_millis(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(available.available, Decimal::new(9751, 2));
}

#[tokio::test]
async fn direct_reprice_confirmation_is_atomic_and_recovers_after_prepare_crash() {
    for failure in ["confirmation", "prepare"] {
        let (db, id, venue) = fixture().await;
        let start = Utc::now();
        request_cancel(&db, id, &venue, start).await;
        venue.set_order_status("CANCELED");
        venue.with_size_matched(Decimal::from(2));
        let sql = if failure == "confirmation" {
            "CREATE TRIGGER injected AFTER INSERT ON post_only_cancel_holds BEGIN SELECT RAISE(ABORT,'injected confirmation failure'); END"
        } else {
            "CREATE TRIGGER injected BEFORE INSERT ON order_attempts WHEN NEW.attempt_number>1 BEGIN SELECT RAISE(ABORT,'injected prepare failure'); END"
        };
        sqlx::query(sql).execute(&db.pool).await.unwrap();
        assert!(execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &EmptyHistory,
            id,
            start + chrono::Duration::seconds(3)
        )
        .await
        .is_err());
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
        if failure == "confirmation" {
            let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
                .fetch_one(&db.pool)
                .await
                .unwrap();
            assert_eq!(
                lots, 0,
                "failed atomic confirmation must not book any partial fill"
            );
        }
        if failure == "prepare" {
            let old_id: i64 =
                sqlx::query_scalar("SELECT MIN(id) FROM order_attempts WHERE intent_id=?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            let same = OrderReceipt::new(
                Decimal::from(5),
                Decimal::from(5),
                Decimal::from(2),
                Decimal::from(3),
            )
            .unwrap();
            crate::copytrading::execute::finalize_receipt_replay(&db, id, old_id, &same)
                .await
                .unwrap();
            let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
            assert_eq!(
                status, "in_progress",
                "duplicate old receipt cannot end a ready replacement after a crash"
            );
        }
        sqlx::query("DROP TRIGGER injected")
            .execute(&db.pool)
            .await
            .unwrap();
        // New adapter models losing all in-memory execution state.
        let resumed = FakeVenue::succeeding(Decimal::ZERO);
        resumed.with_minimum_order_size(Decimal::ONE);
        resumed.set_order_status("CANCELED");
        resumed.with_size_matched(Decimal::from(2));
        *resumed.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
        assert_eq!(
            step(&db, id, &resumed, start + chrono::Duration::seconds(4)).await,
            OrchestrateOutcome::Resting
        );
        assert_eq!(resumed.cancel_count.load(Ordering::SeqCst), 0);
        assert_eq!(resumed.submit_count.load(Ordering::SeqCst), 1);
        let orders = fallback_pricing_orders(&db, id).await;
        assert_eq!(orders.len(), 2);
        assert_eq!(orders[1].size.parse::<Decimal>().unwrap(), Decimal::from(3));
        let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id=1")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::from(2));
    }
}

struct CancelFault<'a> {
    venue: &'a FakeVenue,
    wrong: bool,
}
impl CopyExecution for CancelFault<'_> {
    async fn position_for_token_strict(&self, t: &str) -> Result<Decimal, String> {
        self.venue.position_for_token_strict(t).await
    }
    async fn order_for_receipt(&self, id: &OrderId) -> Result<VenueOrderState, String> {
        self.venue.order_for_receipt(id).await
    }
    async fn query_prepared_envelope(
        &self,
        e: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        self.venue.query_prepared_envelope(e).await
    }
    async fn submit_exact_envelope(
        &self,
        e: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        self.venue.submit_exact_envelope(e).await
    }
    async fn cancel_order(&self, _: &OrderId) -> Result<OrderId, String> {
        self.venue.cancel_count.fetch_add(1, Ordering::SeqCst);
        if self.wrong {
            Ok(OrderId("wrong-synthetic-order".into()))
        } else {
            Err("injected lost acknowledgement".into())
        }
    }
}
#[tokio::test]
async fn direct_reprice_lost_or_wrong_cancel_ack_never_authorizes_new_order() {
    for wrong in [false, true] {
        let (db, id, venue) = fixture().await;
        let start = Utc::now();
        step(&db, id, &venue, start).await;
        let fault = CancelFault {
            venue: &venue,
            wrong,
        };
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &fault,
            &venue,
            &EmptyHistory,
            id,
            start + chrono::Duration::seconds(3),
        )
        .await
        .unwrap();
        venue.set_order_status("CANCELED");
        step(&db, id, &venue, start + chrono::Duration::seconds(4)).await;
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
        assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 1);
        let held: String =
            sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(held.parse::<Decimal>().unwrap(), Decimal::new(240, 2));
    }
}

#[tokio::test]
async fn direct_reprice_interval_and_three_cycle_limit_survive_policy_changes() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    step(&db, id, &venue, start).await;
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(50, 2)));
    step(
        &db,
        id,
        &venue,
        start + chrono::Duration::milliseconds(1999),
    )
    .await;
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 0);
    sqlx::query("UPDATE leader_policy SET price_tolerance_abs='0.40' WHERE leader_id=1")
        .execute(&db.pool)
        .await
        .unwrap();
    for cycle in 1..=4 {
        venue.set_order_status("LIVE");
        venue.with_size_matched(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(49 + cycle, 2)));
        step(
            &db,
            id,
            &venue,
            start + chrono::Duration::seconds(cycle * 3),
        )
        .await;
        if cycle <= 3 {
            assert_eq!(venue.cancel_count.load(Ordering::SeqCst), cycle as u64);
            venue.set_order_status("CANCELED");
            step(
                &db,
                id,
                &venue,
                start + chrono::Duration::seconds(cycle * 3),
            )
            .await;
        }
    }
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 3);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 4);
    for e in fallback_pricing_orders(&db, id).await {
        assert!(e.price.parse::<Decimal>().unwrap() <= Decimal::new(52, 2));
        assert_eq!(e.size.parse::<Decimal>().unwrap(), Decimal::from(5));
    }
}

#[tokio::test]
async fn direct_reprice_closed_gate_or_restart_finishes_cancel_without_new_writes() {
    for mode in [
        "maintenance",
        "restart",
        "insufficient",
        "fractional",
        "minimum",
    ] {
        let (db, id, venue) = fixture().await;
        let start = Utc::now();
        request_cancel(&db, id, &venue, start).await;
        venue.set_order_status("CANCELED");
        match mode {
            "maintenance" => crate::copytrading::shared_funding::begin_maintenance(&db.pool, 1)
                .await
                .unwrap(),
            "restart" => crate::copytrading::shared_funding::recover_after_restart(&db.pool)
                .await
                .unwrap(),
            "insufficient" => {
                sqlx::query(
                    "UPDATE shared_funding_accounts SET baseline='2.50' WHERE account_id=1",
                )
                .execute(&db.pool)
                .await
                .unwrap();
            }
            "fractional" => {
                venue.with_size_matched(Decimal::new(2000001, 6));
            }
            "minimum" => {
                venue.with_size_matched(Decimal::from(4));
                venue.with_minimum_order_size(Decimal::from(2));
            }
            _ => unreachable!(),
        }
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await;
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1, "{mode}");
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert!(
            matches!(status.as_str(), "cancelled" | "partially_filled"),
            "{mode}: {status}"
        );
        let old: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM post_only_cancel_holds WHERE intent_id=? AND retired=0",
        )
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(old, 1);
    }
}

struct SellBook<'a> {
    venue: &'a FakeVenue,
    bid: Mutex<Decimal>,
}
impl EnvelopeFactory for SellBook<'_> {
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
        let bid = *self.bid.lock().unwrap();
        Box::pin(async move {
            observe_book(
                [(bid, Decimal::from(20))],
                [(bid + Decimal::new(2, 2), Decimal::from(20))],
                p,
                Utc::now(),
            )
        })
    }
    fn prepare_post_only_gtd<'a>(
        &'a self,
        d: &'a SizedDecision,
        e: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        self.venue.prepare_post_only_gtd_buy(d, e)
    }
}
#[tokio::test]
async fn direct_reprice_sell_retains_other_intents_share_reservations() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query(
        "INSERT INTO position_lots(account_id,leader_id,token_id,qty) VALUES(1,1,'123456','5')",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let id = seed_pending_sell(&db).await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','post_only_gtd_v1') WHERE id=?").bind(id).execute(&db.pool).await.unwrap();
    fallback_pricing_enroll(&db, "100").await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    venue.set_order_status("LIVE");
    venue.with_size_matched(Decimal::ZERO);
    venue.with_minimum_order_size(Decimal::ONE);
    let book = SellBook {
        venue: &venue,
        bid: Mutex::new(Decimal::new(60, 2)),
    };
    let start = Utc::now();
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(10)),
        &venue,
        &book,
        &EmptyHistory,
        id,
        start,
    )
    .await
    .unwrap();
    *book.bid.lock().unwrap() = Decimal::new(57, 2);
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(10)),
        &venue,
        &book,
        &EmptyHistory,
        id,
        start + chrono::Duration::seconds(3),
    )
    .await
    .unwrap();
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 1);
    let other = seed_pending_sell_with_event_key(&db, "synthetic-other-reservation").await;
    sqlx::query("UPDATE copy_intents SET status='in_progress',reserved_qty='5' WHERE id=?")
        .bind(other)
        .execute(&db.pool)
        .await
        .unwrap();
    venue.set_order_status("CANCELED");
    venue.with_size_matched(Decimal::from(2));
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(7)),
        &venue,
        &book,
        &EmptyHistory,
        id,
        start + chrono::Duration::seconds(4),
    )
    .await
    .unwrap();
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        1,
        "7 live shares minus 5 reserved cannot cover a 3-share replacement"
    );
}

struct CloseReplacementSubmit;
impl SubmitAttemptMarker for CloseReplacementSubmit {
    fn allows_repricing(&self) -> bool {
        true
    }
    fn mark_submitting<'a>(
        &'a self,
        _: &'a SqlitePool,
        _: i64,
        _: i64,
        _: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<(), OrchestrateError>> + Send + 'a>> {
        Box::pin(async {
            Err(OrchestrateError::Persistent(
                crate::copytrading::persistent::PersistentError::AdmissionClosed,
            ))
        })
    }
}
#[tokio::test]
async fn direct_reprice_expired_prepared_replacement_does_not_deadlock_closed_recovery() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    request_cancel(&db, id, &venue, start).await;
    venue.set_order_status("CANCELED");
    let result = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        &CloseReplacementSubmit,
        id,
        start + chrono::Duration::seconds(3),
    )
    .await
    .unwrap();
    assert_eq!(result, OrchestrateOutcome::NotAdmitted);
    sqlx::query("UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00Z' WHERE id=?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    crate::copytrading::shared_funding::begin_maintenance(&db.pool, 1)
        .await
        .unwrap();
    assert_eq!(
        crate::copytrading::execute::sweep_expired_never_submitted_intents(&db.pool, 1)
            .await
            .unwrap(),
        1
    );
    let old_hold: String = sqlx::query_scalar(
        "SELECT amount FROM post_only_cancel_holds WHERE intent_id=? AND retired=0",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(old_hold.parse::<Decimal>().unwrap(), Decimal::new(240, 2));
    let current: String =
        sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(current, "0");
    let capture = crate::copytrading::shared_funding::capture_reconciliation(&db.pool, 1)
        .await
        .unwrap();
    assert_eq!(capture.obligations.len(), 1);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn direct_reprice_respects_existing_total_attempt_budget() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    step(&db, id, &venue, start).await;
    sqlx::query("UPDATE order_attempts SET attempt_number=5 WHERE intent_id=?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    for number in 1..5 {
        sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,status,requested_qty) SELECT ?,intent_id,?,envelope_json,'rejected',requested_qty FROM order_attempts WHERE intent_id=? AND attempt_number=5")
            .bind(-100+number).bind(number).bind(id).execute(&db.pool).await.unwrap();
    }
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    step(&db, id, &venue, start + chrono::Duration::seconds(3)).await;
    assert_eq!(
        venue.cancel_count.load(Ordering::SeqCst),
        0,
        "chasing must not bypass the existing five-attempt budget"
    );
}

#[tokio::test]
async fn direct_reprice_requires_observation_strictly_after_cancel_ack() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    request_cancel(&db, id, &venue, start).await;
    venue.set_order_status("CANCELED");
    let mut fetched = fetch_accepted_gtd_status(&db, &venue, id)
        .await
        .unwrap()
        .unwrap();
    let ack: i64 =
        sqlx::query_scalar("SELECT cancel_ack_ms FROM post_only_repricing WHERE intent_id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    fetched.observed_at = DateTime::from_timestamp_millis(ack).unwrap();
    crate::copytrading::orchestrate::post_only_repricing::apply_with_repricing(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &StandardSubmitAttemptMarker::default(),
        fetched,
        start + chrono::Duration::seconds(3),
    )
    .await
    .unwrap();
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        1,
        "same timestamp cannot prove ordering across cancellation"
    );
}

#[tokio::test]
async fn direct_reprice_quantity_only_confirmation_does_not_invent_exact_cash_debit() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    request_cancel(&db, id, &venue, start).await;
    venue.set_order_status("CANCELED");
    venue.with_size_matched(Decimal::new(2000001, 6));
    step(&db, id, &venue, start + chrono::Duration::seconds(3)).await;
    let (debit,held):(String,String)=sqlx::query_as("SELECT r.debit,h.amount FROM shared_funding_receipts r JOIN post_only_cancel_holds h ON h.attempt_id=r.attempt_id WHERE r.intent_id=?")
        .bind(id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(
        debit, "0",
        "matched shares do not prove the exact six-decimal cash settlement"
    );
    assert_eq!(
        held.parse::<Decimal>().unwrap(),
        Decimal::new(240, 2),
        "retain the full old cash obligation until chain proof supplies actual principal"
    );
}

#[tokio::test]
async fn direct_reprice_fill_wins_cancel_race_without_an_extra_order() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    request_cancel(&db, id, &venue, start).await;
    venue.set_order_status("CANCELED");
    venue.with_size_matched(Decimal::from(5));
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(5)
        }
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "completed");
}

#[tokio::test]
async fn direct_reprice_full_fill_recovers_as_completed_after_confirmation_crash() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    request_cancel(&db, id, &venue, start).await;
    venue.set_order_status("CANCELED");
    venue.with_size_matched(Decimal::from(5));
    sqlx::query("CREATE TRIGGER simulate_stop_crash BEFORE UPDATE OF phase ON post_only_repricing WHEN NEW.phase='stopped' BEGIN SELECT RAISE(ABORT,'simulated crash after confirmation'); END")
        .execute(&db.pool).await.unwrap();
    let result = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        start + chrono::Duration::seconds(3),
    )
    .await;
    assert!(result.is_err());
    sqlx::query("DROP TRIGGER simulate_stop_crash")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00.000Z' WHERE id=?",
    )
    .bind(id)
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        crate::copytrading::execute::sweep_expired_never_submitted_intents(&db.pool, 1)
            .await
            .unwrap(),
        1
    );
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "completed");
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let held: String =
        sqlx::query_scalar("SELECT amount FROM post_only_cancel_holds WHERE intent_id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(held.parse::<Decimal>().unwrap(), Decimal::new(240, 2));
}

async fn settlement_observation(
    db: &TestDb,
    id: i64,
    venue: &FakeVenue,
    status: &str,
    settlement: crate::venue::types::GtdSettlement,
) {
    let attempt = load_latest_attempt(&db.pool, id).await.unwrap().unwrap();
    *venue.order_lookup_result.lock().unwrap() = Some(Ok(VenueOrderState {
        order_id: OrderId(attempt.envelope.expected_taker_order_id),
        status: status.into(),
        size_matched: Decimal::from(3),
        gtd_settlement: settlement,
    }));
}

async fn outstanding_cash(db: &TestDb, id: i64) -> String {
    sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

async fn assert_no_settlement_accounting(db: &TestDb, id: i64, held: &str) {
    let quantities: Vec<String> =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE intent_id=?")
            .bind(id)
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert!(quantities
        .iter()
        .all(|q| q.parse::<Decimal>().unwrap().is_zero()));
    let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots WHERE qty != '0'")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lots, 0, "unsettled fills must not create sellable lots");
    assert_eq!(outstanding_cash(db, id).await, held);
    let retired: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM shared_funding_receipts WHERE intent_id=? AND retired != 0",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(retired, 0);
}

#[tokio::test]
async fn gtd_settlement_poll_retains_failed_pending_and_unverified_obligations() {
    use crate::venue::types::GtdSettlement::*;
    for evidence in [Pending, Failed, Unverified] {
        let (db, id, venue) = fixture().await;
        step(&db, id, &venue, Utc::now()).await;
        let held = outstanding_cash(&db, id).await;
        settlement_observation(&db, id, &venue, "MATCHED", evidence).await;
        poll_accepted_gtd_intent(&db.pool, &venue, id, Utc::now())
            .await
            .unwrap();
        assert_no_settlement_accounting(&db, id, &held).await;
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn gtd_settlement_cancel_confirmation_cannot_book_or_replace_unsettled_fills() {
    use crate::venue::types::GtdSettlement::*;
    for evidence in [Pending, Failed, Unverified] {
        let (db, id, venue) = fixture().await;
        let start = Utc::now();
        step(&db, id, &venue, start).await;
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await;
        assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 1);
        let held = outstanding_cash(&db, id).await;
        settlement_observation(&db, id, &venue, "CANCELED", evidence).await;
        step(&db, id, &venue, start + chrono::Duration::seconds(4)).await;
        assert_no_settlement_accounting(&db, id, &held).await;
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn gtd_settlement_pending_survives_restart_and_confirmed_fill_is_applied_once() {
    use crate::venue::types::GtdSettlement::*;
    let (mut db, id, venue) = fixture().await;
    step(&db, id, &venue, Utc::now()).await;
    let held = outstanding_cash(&db, id).await;
    settlement_observation(&db, id, &venue, "MATCHED", Pending).await;
    poll_accepted_gtd_intent(&db.pool, &venue, id, Utc::now())
        .await
        .unwrap();
    assert_no_settlement_accounting(&db, id, &held).await;
    db.pool.close().await;
    db.pool = open_and_migrate(&db.path).await.unwrap();
    crate::copytrading::shared_funding::recover_after_restart(&db.pool)
        .await
        .unwrap();
    poll_accepted_gtd_intent(&db.pool, &venue, id, Utc::now())
        .await
        .unwrap();
    assert_no_settlement_accounting(&db, id, &held).await;
    settlement_observation(&db, id, &venue, "MATCHED", Confirmed).await;
    let fetched = fetch_accepted_gtd_status(&db.pool, &venue, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        apply_gtd_status(&db.pool, fetched.clone(), Utc::now())
            .await
            .unwrap(),
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(3)
        }
    );
    db.pool.close().await;
    db.pool = open_and_migrate(&db.path).await.unwrap();
    apply_gtd_status(&db.pool, fetched, Utc::now())
        .await
        .unwrap();
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::from(3));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn gtd_settlement_terminal_recovery_refuses_unverified_order_totals() {
    use crate::venue::types::GtdSettlement::*;
    let (db, id, venue) = fixture().await;
    step(&db, id, &venue, Utc::now()).await;
    let attempt = load_latest_attempt(&db.pool, id).await.unwrap().unwrap();
    for evidence in [Pending, Failed, Unverified] {
        let observation = VenueOrderState {
            order_id: OrderId(attempt.envelope.expected_taker_order_id.clone()),
            status: "MATCHED".into(),
            size_matched: Decimal::from(3),
            gtd_settlement: evidence,
        };
        assert!(receipt_from_terminal_order_state(&attempt.envelope, &observation).is_err());
    }
}

#[tokio::test]
async fn gtd_settlement_recovery_does_not_treat_shares_as_cash_principal() {
    let (db, id, venue) = fixture().await;
    step(&db, id, &venue, Utc::now()).await;
    let attempt = load_latest_attempt(&db.pool, id).await.unwrap().unwrap();
    let observation = VenueOrderState {
        order_id: OrderId(attempt.envelope.expected_taker_order_id.clone()),
        status: "MATCHED".into(),
        size_matched: Decimal::from(3),
        gtd_settlement: crate::venue::types::GtdSettlement::Confirmed,
    };
    let receipt = receipt_from_terminal_order_state(&attempt.envelope, &observation).unwrap();
    assert_eq!(
        receipt.executed_principal(),
        None,
        "confirmed shares alone cannot retire a cash obligation"
    );
}

#[tokio::test]
async fn gtd_settlement_cancel_restart_keeps_old_cash_and_accounts_once_with_gate_closed() {
    use crate::venue::types::GtdSettlement::*;
    let (mut db, id, venue) = fixture().await;
    let start = Utc::now();
    request_cancel(&db, id, &venue, start).await;
    let held = outstanding_cash(&db, id).await;
    settlement_observation(&db, id, &venue, "CANCELED", Pending).await;
    step(&db, id, &venue, start + chrono::Duration::seconds(4)).await;
    assert_no_settlement_accounting(&db, id, &held).await;
    db.pool.close().await;
    db.pool = open_and_migrate(&db.path).await.unwrap();
    crate::copytrading::shared_funding::recover_after_restart(&db.pool)
        .await
        .unwrap();
    settlement_observation(&db, id, &venue, "CANCELED", Confirmed).await;
    let fetched = fetch_accepted_gtd_status(&db.pool, &venue, id)
        .await
        .unwrap()
        .unwrap();
    let attempt_id = fetched.attempt_id;
    for _ in 0..2 {
        post_only_repricing::apply_with_repricing(
            &db.pool,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &StandardSubmitAttemptMarker::default(),
            fetched.clone(),
            Utc::now(),
        )
        .await
        .unwrap();
    }
    let quantity: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(quantity.parse::<Decimal>().unwrap(), Decimal::from(3));
    let old_cash: String = sqlx::query_scalar(
        "SELECT amount FROM post_only_cancel_holds WHERE attempt_id=? AND retired=0",
    )
    .bind(attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(old_cash, held);
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        1,
        "closed funding gate forbids replacement after restart"
    );
}

#[tokio::test]
async fn gtd_settlement_cancel_accounting_failure_rolls_back_before_replay() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    request_cancel(&db, id, &venue, start).await;
    let held = outstanding_cash(&db, id).await;
    settlement_observation(
        &db,
        id,
        &venue,
        "CANCELED",
        crate::venue::types::GtdSettlement::Confirmed,
    )
    .await;
    let fetched = fetch_accepted_gtd_status(&db.pool, &venue, id)
        .await
        .unwrap()
        .unwrap();
    sqlx::query("CREATE TRIGGER fail_settlement BEFORE INSERT ON position_lots BEGIN SELECT RAISE(ABORT, 'injected accounting failure'); END")
        .execute(&db.pool).await.unwrap();
    let result = post_only_repricing::apply_with_repricing(
        &db.pool,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &StandardSubmitAttemptMarker::default(),
        fetched.clone(),
        Utc::now(),
    )
    .await;
    assert!(result.is_err());
    assert_no_settlement_accounting(&db, id, &held).await;
    let phase: String =
        sqlx::query_scalar("SELECT phase FROM post_only_repricing WHERE intent_id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(phase, "cancel_pending");
    sqlx::query("DROP TRIGGER fail_settlement")
        .execute(&db.pool)
        .await
        .unwrap();
    for _ in 0..2 {
        post_only_repricing::apply_with_repricing(
            &db.pool,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &StandardSubmitAttemptMarker::default(),
            fetched.clone(),
            Utc::now(),
        )
        .await
        .unwrap();
    }
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::from(3));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    let old_cash: String = sqlx::query_scalar(
        "SELECT amount FROM post_only_cancel_holds WHERE attempt_id=? AND retired=0",
    )
    .bind(fetched.attempt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(old_cash, held);
}

#[tokio::test]
async fn pr43_user_feedback_keeps_cancel_pending_for_runner_replacement() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    step(&db, id, &venue, start).await;
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    step(&db, id, &venue, start + chrono::Duration::seconds(3)).await;
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 1);
    venue.set_order_status("CANCELED");
    crate::copytrading::user_feedback::schedule_repair(&db, 1)
        .await
        .unwrap();
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    crate::copytrading::user_feedback::repair_one(&db, 1, &registry, &venue)
        .await
        .unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        status, "in_progress",
        "read-only repair cannot terminate a pending replacement"
    );
    step(&db, id, &venue, start + chrono::Duration::seconds(3)).await;
    assert_eq!(fallback_pricing_orders(&db, id).await.len(), 2);
}

#[tokio::test]
async fn pr43_gtd_conflicting_confirmed_snapshot_reaches_settlement_deadline() {
    use crate::{
        copytrading::user_feedback,
        venue::user_stream::{EventKind, TradeState, UserEvent},
    };
    for positive in [false, true] {
        let (db, id, venue) = fixture().await;
        step(&db, id, &venue, Utc::now()).await;
        let a = load_latest_attempt(&db, id).await.unwrap().unwrap();
        let market:String=sqlx::query_scalar("SELECT e.condition_id FROM leader_events e JOIN copy_intents i ON i.event_id=e.id WHERE i.id=?").bind(id).fetch_one(&db.pool).await.unwrap();
        let event = UserEvent {
            order_id: a.envelope.expected_taker_order_id.clone(),
            market,
            token: a.envelope.token_id.clone(),
            side: "BUY".into(),
            price: a.envelope.price.parse().unwrap(),
            event: EventKind::Trade {
                trade_id: "synthetic-stale-gtd".into(),
                state: TradeState::Confirmed,
                quantity: Decimal::ONE,
            },
        };
        user_feedback::enqueue(&db, 1, &[event]).await.unwrap();
        venue.set_order_status("CANCELED");
        if positive {
            settlement_observation(
                &db,
                id,
                &venue,
                "CANCELED",
                crate::venue::types::GtdSettlement::ConfirmedMembers(vec![(
                    "different-rest-member".into(),
                    Decimal::from(3),
                )]),
            )
            .await;
        }
        let expiry = DateTime::parse_from_rfc3339(a.envelope.expires_at.as_ref().unwrap())
            .unwrap()
            .with_timezone(&Utc);
        let fetched = fetch_accepted_gtd_status(&db, &venue, id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            apply_gtd_status(&db, fetched, expiry + chrono::Duration::minutes(6))
                .await
                .unwrap(),
            OrchestrateOutcome::NeedsReconcile(_)
        ));
    }
}

#[tokio::test]
async fn pr43_cancel_replacement_waits_for_ws_members_and_reconciles_at_deadline() {
    use crate::{
        copytrading::user_feedback,
        venue::user_stream::{EventKind, TradeState, UserEvent},
    };
    for (states, disjoint_rest_member) in [
        (&[TradeState::Matched][..], false),
        (&[TradeState::Confirmed][..], false),
        (&[TradeState::Failed][..], false),
        (&[TradeState::Confirmed, TradeState::Failed][..], false),
        (&[TradeState::Confirmed][..], true),
    ] {
        let (db, id, venue) = fixture().await;
        let start = Utc::now();
        step(&db, id, &venue, start).await;
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await;
        let a = load_latest_attempt(&db, id).await.unwrap().unwrap();
        let market:String=sqlx::query_scalar("SELECT e.condition_id FROM leader_events e JOIN copy_intents i ON i.event_id=e.id WHERE i.id=?").bind(id).fetch_one(&db.pool).await.unwrap();
        for state in states {
            let event = UserEvent {
                order_id: a.envelope.expected_taker_order_id.clone(),
                market: market.clone(),
                token: a.envelope.token_id.clone(),
                side: "BUY".into(),
                price: a.envelope.price.parse().unwrap(),
                event: EventKind::Trade {
                    trade_id: "synthetic-cancel-conflict".into(),
                    state: state.clone(),
                    quantity: Decimal::ONE,
                },
            };
            user_feedback::enqueue(&db, 1, &[event]).await.unwrap();
        }
        venue.set_order_status("CANCELED");
        if disjoint_rest_member {
            // A smaller WS fill can be disjoint from a larger REST receipt.
            settlement_observation(
                &db,
                id,
                &venue,
                "CANCELED",
                crate::venue::types::GtdSettlement::ConfirmedMembers(vec![(
                    "different-rest-member".into(),
                    Decimal::from(3),
                )]),
            )
            .await;
        }
        assert_eq!(
            step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
            OrchestrateOutcome::Resting
        );
        assert_eq!(
            venue.submit_count.load(Ordering::SeqCst),
            1,
            "known members must veto replacement before stale zero is trusted"
        );
        let expiry = DateTime::parse_from_rfc3339(a.envelope.expires_at.as_ref().unwrap())
            .unwrap()
            .with_timezone(&Utc);
        assert!(matches!(
            step(&db, id, &venue, expiry + chrono::Duration::minutes(6)).await,
            OrchestrateOutcome::NeedsReconcile(_)
        ));
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn pr43_replacement_marker_rechecks_late_old_order_feedback() {
    use crate::venue::user_stream::{EventKind, TradeState, UserEvent};
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    step(&db, id, &venue, start).await;
    request_cancel(&db, id, &venue, start).await;
    let old = load_latest_attempt(&db, id).await.unwrap().unwrap();
    let market: String = sqlx::query_scalar(
        "SELECT e.condition_id FROM leader_events e JOIN copy_intents i ON i.event_id=e.id WHERE i.id=?",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let event = UserEvent {
        order_id: old.envelope.expected_taker_order_id.clone(),
        market,
        token: old.envelope.token_id.clone(),
        side: old.envelope.side.clone(),
        price: old.envelope.price.parse().unwrap(),
        event: EventKind::Trade {
            trade_id: "late-synthetic-fill".into(),
            state: TradeState::Confirmed,
            quantity: Decimal::ONE,
        },
    };
    let payload = serde_json::to_string(&event).unwrap().replace('\'', "''");
    // Insert the same durable inbox row as enqueue, after the replacement
    // envelope is stored and before either submission marker can run.
    sqlx::query(&format!(
        "CREATE TRIGGER inject_late_fill AFTER INSERT ON order_attempts WHEN NEW.intent_id={id}
         AND NEW.attempt_number=2 BEGIN INSERT INTO user_feedback_inbox
         (account_id,attempt_id,event_key,payload_json) VALUES(1,{},'{payload}','{payload}'); END",
        old.id
    ))
    .execute(&db.pool)
    .await
    .unwrap();
    // The strict REST receipt accounts for two units. A previously unseen
    // one-unit WS member could be disjoint even though 1 <= 2.
    venue.with_size_matched(Decimal::from(2));
    venue.set_order_status("CANCELED");
    assert!(matches!(
        step(&db, id, &venue, start + chrono::Duration::seconds(4)).await,
        OrchestrateOutcome::NeedsReconcile(_)
    ));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        load_latest_attempt(&db, id).await.unwrap().unwrap().status,
        "prepared"
    );
    let attempt: i64 = sqlx::query_scalar(
        "SELECT order_attempt_id FROM reconciliation_cases WHERE intent_id=? AND resolved_at IS NULL",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(attempt, old.id);
}

fn take_eval_lines() -> Vec<String> {
    super::post_only_repricing::EVAL_LINES.with(|lines| std::mem::take(&mut *lines.borrow_mut()))
}

#[tokio::test]
async fn reprice_evaluation_logs_book_and_skip_reason_only_inside_the_window() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    sqlx::query("UPDATE copy_intents SET decision_deadline_at=? WHERE id=?")
        .bind((start + chrono::Duration::seconds(10)).to_rfc3339())
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    take_eval_lines();
    assert_eq!(
        step(&db, id, &venue, start).await,
        OrchestrateOutcome::Resting
    );
    // Too soon after placement: the gate reason is logged, no book read.
    assert_eq!(
        step(&db, id, &venue, Utc::now()).await,
        OrchestrateOutcome::Resting
    );
    let lines = take_eval_lines();
    assert!(
        lines
            .iter()
            .any(|l| l.contains("outcome=skip:min interval") && l.contains("best_ask=none")),
        "{lines:?}"
    );
    // Book unchanged (ask 0.49 -> candidate 0.48 = old price): no improvement.
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Resting
    );
    let lines = take_eval_lines();
    assert!(
        lines.iter().any(|l| l.contains("old_price=0.48")
            && l.contains("best_ask=0.49")
            && l.contains("candidate=0.48")
            && l.contains("outcome=skip:no improvement")),
        "{lines:?}"
    );
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 0);
    // Book moved: the cancellation request is logged with the new candidate.
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(6)).await,
        OrchestrateOutcome::Resting
    );
    let lines = take_eval_lines();
    assert!(
        lines.iter().any(|l| l.contains("best_ask=0.52")
            && l.contains("candidate=0.51")
            && l.contains("outcome=cancel_requested")),
        "{lines:?}"
    );
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn reprice_evaluation_is_silent_after_the_decision_deadline() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    sqlx::query("UPDATE copy_intents SET decision_deadline_at=? WHERE id=?")
        .bind((start + chrono::Duration::seconds(10)).to_rfc3339())
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        step(&db, id, &venue, start).await,
        OrchestrateOutcome::Resting
    );
    take_eval_lines();
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(60)).await,
        OrchestrateOutcome::Resting
    );
    assert!(
        take_eval_lines().is_empty(),
        "no per-poll logging after the window"
    );
    assert_eq!(
        venue.cancel_count.load(Ordering::SeqCst),
        0,
        "decision unchanged"
    );
}

#[tokio::test]
async fn reprice_evaluation_names_the_failing_admission_check() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    sqlx::query("UPDATE copy_intents SET decision_deadline_at=? WHERE id=?")
        .bind((start + chrono::Duration::seconds(30)).to_rfc3339())
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        step(&db, id, &venue, start).await,
        OrchestrateOutcome::Resting
    );
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    // Unenrolled account (the production venue-cash mode): named, no book read.
    let enrolled: Vec<(i64, String)> =
        sqlx::query_as("SELECT account_id, gate FROM shared_funding_accounts")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert!(!enrolled.is_empty(), "fixture is enrolled");
    sqlx::query("PRAGMA foreign_keys=OFF")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("CREATE TEMP TABLE saved_sfa AS SELECT * FROM shared_funding_accounts")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM shared_funding_accounts")
        .execute(&db.pool)
        .await
        .unwrap();
    take_eval_lines();
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(3)).await,
        OrchestrateOutcome::Resting
    );
    let lines = take_eval_lines();
    assert!(
        lines.iter().any(
            |l| l.contains("outcome=skip:not enrolled in shared funding")
                && l.contains("best_ask=none")
        ),
        "{lines:?}"
    );
    sqlx::query("INSERT INTO shared_funding_accounts SELECT * FROM saved_sfa")
        .execute(&db.pool)
        .await
        .unwrap();
    // Enrolled but gate not ready.
    sqlx::query("UPDATE shared_funding_accounts SET gate='maintenance'")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        step(&db, id, &venue, start + chrono::Duration::seconds(6)).await,
        OrchestrateOutcome::Resting
    );
    let lines = take_eval_lines();
    assert!(
        lines
            .iter()
            .any(|l| l.contains("outcome=skip:funding gate not ready")),
        "{lines:?}"
    );
    assert_eq!(
        venue.cancel_count.load(Ordering::SeqCst),
        0,
        "decisions unchanged"
    );
}
