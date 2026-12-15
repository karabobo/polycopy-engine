use super::*;
use crate::copytrading::attempt_eligibility;

async fn delayed_zero_fixture() -> (TestDb, i64, FakeVenue) {
    delayed_zero_fixture_mode(false).await
}
async fn delayed_zero_fixture_mode(enrolled: bool) -> (TestDb, i64, FakeVenue) {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    if enrolled {
        enable_cash_cache(&db, "100").await;
    }
    let id = seed_pending_buy(&db).await;
    set_fixed_share_policy(&db, id).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("pending".into()));
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
            .unwrap(),
    )));
    (db, id, venue)
}

#[tokio::test]
async fn delayed_zero_continues_as_one_gtd_and_replay_does_not_submit_again() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    let replay = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    let row: (String, String) =
        sqlx::query_as("SELECT status,reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        row.0, "in_progress",
        "zero receipt must durably retain a runnable continuation"
    );
    assert!(row.1.parse::<Decimal>().unwrap() > Decimal::ZERO);
    *venue.submit_result.lock().unwrap() =
        Ok(
            OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap(),
        );
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(
        load_latest_attempt(&db, id)
            .await
            .unwrap()
            .unwrap()
            .envelope
            .order_type,
        "GTD"
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    assert_eq!(
        delayed_fak::apply(&db, replay, Utc::now()).await.unwrap(),
        OrchestrateOutcome::NotClaimed
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn continuation_sql_failure_rolls_back_then_reopen_resumes_without_second_fak() {
    let (db, id, venue) = delayed_zero_fixture().await;
    sqlx::raw_sql("CREATE TRIGGER fail_continuation BEFORE UPDATE OF status ON order_attempts WHEN NEW.status='finalized' BEGIN SELECT RAISE(ABORT,'injected continuation failure'); END;").execute(&db.pool).await.unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert!(delayed_fak::apply(&db, fetched, Utc::now()).await.is_err());
    assert!(!continuation::scheduled(&db, id).await.unwrap());
    assert_eq!(attempt_status(&db, id).await, "accepted");
    sqlx::query("DROP TRIGGER fail_continuation")
        .execute(&db.pool)
        .await
        .unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    db.pool.close().await;
    let reopened = open_and_migrate(&db.path).await.unwrap();
    *venue.submit_result.lock().unwrap() =
        Ok(
            OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap(),
        );
    execute_one_intent(
        &reopened,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    assert_eq!(
        load_latest_attempt(&reopened, id)
            .await
            .unwrap()
            .unwrap()
            .envelope
            .order_type,
        "GTD"
    );
    reopened.close().await;
}

#[tokio::test]
async fn continuation_expiry_releases_and_old_zero_receipt_cannot_reopen_it() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let old = load_latest_attempt(&db, id).await.unwrap().unwrap().id;
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    sqlx::query(
        "UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00.000Z',gtd_expires_at='2000-01-01T00:00:00.000Z' WHERE id=?",
    )
    .bind(id)
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        crate::copytrading::execute::sweep_expired_never_submitted_intents(&db, 1)
            .await
            .unwrap(),
        1
    );
    let receipt =
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
            .unwrap()
            .with_executed_principal(Decimal::ZERO)
            .unwrap();
    finalize_receipt(&db, id, old, &receipt).await.unwrap();
    let row: (String, String) =
        sqlx::query_as("SELECT status,reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(row, ("cancelled".into(), "0".into()));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn continuation_late_matched_fact_blocks_submission_and_expiry_release() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    let old = load_latest_attempt(&db, id).await.unwrap().unwrap();
    let event = crate::venue::user_stream::UserEvent {
        order_id: old.envelope.expected_taker_order_id.clone(),
        market: "0xcond".into(),
        token: old.envelope.token_id.clone(),
        side: "BUY".into(),
        price: old.envelope.price.parse().unwrap(),
        event: crate::venue::user_stream::EventKind::Order {
            state: "update".into(),
            matched: Some(Decimal::ONE),
            original: Some(Decimal::from(5)),
        },
    };
    assert_eq!(
        crate::copytrading::user_feedback::enqueue(&db, 1, &[event])
            .await
            .unwrap(),
        1
    );
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(matches!(outcome, OrchestrateOutcome::NeedsReconcile(_)));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let held: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(held.parse::<Decimal>().unwrap() > Decimal::ZERO);
}

#[tokio::test]
async fn zero_continuation_transfers_one_hold_and_one_rolling_budget_in_both_funding_modes() {
    for enrolled in [false, true] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        if enrolled {
            enable_cash_cache(&db, "100").await;
        }
        let id = seed_pending_buy(&db).await;
        set_fixed_share_policy(&db, id).await;
        let cfg =
            PersistentRuntimeConfig::from_values(1, true, "1", "3", "3", 86400, 1, 60).unwrap();
        init_config(&db, &cfg).await.unwrap();
        let marker = PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        };
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("pending".into()));
        execute_one_intent_with_marker(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &EmptyHistory,
            &marker,
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        let receipt =
            OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap()
                .with_executed_principal(Decimal::ZERO)
                .unwrap();
        *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(receipt.clone())));
        sqlx::query(
            "UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00Z' WHERE id=?",
        )
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
        let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
        let old = load_latest_attempt(&db, id).await.unwrap().unwrap().id;
        finalize_receipt(&db, id, old, &receipt).await.unwrap();
        *venue.submit_result.lock().unwrap() = Ok(receipt);
        assert_eq!(
            execute_one_intent_with_marker(
                &db,
                &FixedBalance(Decimal::from(100)),
                &venue,
                &venue,
                &EmptyHistory,
                &marker,
                id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Resting
        );
        let amounts: Vec<String> = sqlx::query_scalar(
            "SELECT amount_usdc FROM persistent_budget_reservations ORDER BY order_attempt_id",
        )
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(amounts.len(), 2);
        assert_eq!(amounts[0].parse::<Decimal>().unwrap(), Decimal::ZERO);
        let gtd = load_latest_attempt(&db, id).await.unwrap().unwrap();
        assert_eq!(gtd.envelope.order_type, "GTD");
        let spent = amounts[1].parse::<Decimal>().unwrap();
        assert!(spent > Decimal::ZERO && spent <= Decimal::from(3));
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn continuation_gtd_too_small_closes_zero_fill_without_increasing_quantity() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    *venue.minimum_order_size_override.lock().unwrap() = Some(Decimal::from(10));
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &EmptyHistory,
            id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Rejected
    );
    let row: (String, String) =
        sqlx::query_as("SELECT status,reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(row, ("rejected".into(), "0".into()));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn continuation_lost_gtd_response_keeps_the_same_envelope_for_recovery() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Transport("response lost".into()));
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    let before = load_latest_attempt(&db, id).await.unwrap().unwrap();
    assert_eq!(before.status, "uncertain");
    *venue.query_receipt_result.lock().unwrap() = Some(Err("lookup offline".into()));
    let _ = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await;
    let after = load_latest_attempt(&db, id).await.unwrap().unwrap();
    assert_eq!(before.id, after.id);
    assert_eq!(
        before.envelope.expected_taker_order_id,
        after.envelope.expected_taker_order_id
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn expired_continuation_releases_shared_hold_before_or_after_zero_commit() {
    for before in [true, false] {
        let (db, id, venue) = delayed_zero_fixture_mode(true).await;
        if !before {
            let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
            delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
        }
        sqlx::query(
            "UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00.000Z',gtd_expires_at='2000-01-01T00:00:00.000Z' WHERE id=?",
        )
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
        if before {
            let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
            assert_eq!(
                delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
                OrchestrateOutcome::Resting
            );
            assert_eq!(
                crate::copytrading::execute::sweep_expired_never_submitted_intents(&db, 1)
                    .await
                    .unwrap(),
                1
            );
        } else {
            assert_eq!(
                crate::copytrading::execute::sweep_expired_never_submitted_intents(&db, 1)
                    .await
                    .unwrap(),
                1
            );
        }
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn venue_cash_cache_keeps_only_gtd_reservation_after_continuation() {
    use crate::copytrading::venue_cash_cache as cash;
    let (db, id, venue) = delayed_zero_fixture().await;
    sqlx::query("UPDATE accounts SET venue_cash_cache_enabled=1 WHERE id=1")
        .execute(&db.pool)
        .await
        .unwrap();
    let request = cash::issue_snapshot_request(&db, 1).await.unwrap();
    cash::adopt_snapshot(
        &db,
        1,
        &request,
        Decimal::from(100),
        Decimal::from(100),
        Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    *venue.submit_result.lock().unwrap() =
        Ok(
            OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap(),
        );
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::ZERO),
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
    let budget = load_latest_attempt(&db, id)
        .await
        .unwrap()
        .unwrap()
        .envelope
        .buy_budget_usdc
        .unwrap()
        .parse::<Decimal>()
        .unwrap();
    let mut tx = db.pool.begin().await.unwrap();
    let availability = cash::admission_with_conn(&mut tx, 1, None, Utc::now().timestamp_millis())
        .await
        .unwrap()
        .unwrap();
    let cash::CacheAdmission::Ready(view) = availability else {
        panic!("fresh cache must stay ready");
    };
    assert_eq!(view.held, budget);
    assert_eq!(view.available, Decimal::from(100) - budget);
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn zero_quantity_with_positive_spend_never_creates_a_continuation() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let receipt =
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
            .unwrap()
            .with_executed_principal(Decimal::ONE)
            .unwrap();
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(receipt)));
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert!(delayed_fak::apply(&db, fetched, Utc::now()).await.is_err());
    assert!(!continuation::scheduled(&db, id).await.unwrap());
    assert_eq!(attempt_status(&db, id).await, "accepted");
}

#[tokio::test]
async fn confirmed_zero_after_signal_deadline_keeps_continuation_and_140_second_gtd() {
    let (db, id, venue) = delayed_zero_fixture().await;
    sqlx::query("UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00Z',config_snapshot_json=json_set(config_snapshot_json,'$.gtd_duration_seconds',140,'$.gtd_expiry_mode','fixed_200s') WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        "in_progress"
    );
    assert_eq!(
        crate::copytrading::execute::sweep_expired_never_submitted_intents(&db, 1)
            .await
            .unwrap(),
        0
    );
    *venue.submit_result.lock().unwrap() =
        Ok(
            OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap(),
        );
    let before = Utc::now();
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    let attempt = load_latest_attempt(&db, id).await.unwrap().unwrap();
    assert_eq!(attempt.envelope.order_type, "GTD");
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    let expires =
        chrono::DateTime::parse_from_rfc3339(attempt.envelope.expires_at.as_deref().unwrap())
            .unwrap();
    assert!((expires.with_timezone(&Utc) - before).num_seconds() >= 199);
    assert!((expires.with_timezone(&Utc) - before).num_seconds() <= 201);
}

/// A two-sided book and a GTD signer for both sides, matching the production
/// factory's SELL fallback path.
struct SellFallbackFactory<'a> {
    venue: &'a FakeVenue,
}
impl EnvelopeFactory for SellFallbackFactory<'_> {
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
        self.venue.prepare_post_only_gtd_buy(d, expiry)
    }
}

#[tokio::test]
async fn delayed_sell_zero_continues_original_leader_position_as_gtd() {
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
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','fak_first_v1','$.gtd_duration_seconds',140) WHERE id=?").bind(id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let factory = SellFallbackFactory { venue: &venue };
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("pending".into()));
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &factory,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(
        OrderReceipt::from_fak_sell_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
            .unwrap(),
    )));
    sqlx::query("UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00Z' WHERE id=?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    *venue.submit_result.lock().unwrap() =
        Ok(
            OrderReceipt::from_fak_sell_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap(),
        );
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &factory,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    let attempt = load_latest_attempt(&db, id).await.unwrap().unwrap();
    assert_eq!(attempt.envelope.order_type, "GTD");
    assert_eq!(attempt.envelope.side, "SELL");
    assert_eq!(
        attempt.envelope.size.parse::<Decimal>().unwrap(),
        Decimal::from(5)
    );
    assert!(attempt.envelope.price.parse::<Decimal>().unwrap() >= Decimal::new(55, 2));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
}

/// 2026-11-20 production: `resolve-isolated-fak` proved 53 DELAYED 9807 FAKs
/// zero-filled 1-50 hours after submission. Each recorded a continuation with
/// no GTD expiry yet, which read as "never expires": the sweep skipped them and
/// a resume would have posted fresh 140-second GTD BUYs for stale signals. A
/// continuation may only start within the Leader's GTD duration counted from
/// the FAK submission.
#[tokio::test]
async fn late_proved_zero_cannot_start_a_continuation_after_the_leader_gtd_window() {
    let (db, id, venue) = delayed_zero_fixture().await;
    sqlx::query("UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00Z',config_snapshot_json=json_set(config_snapshot_json,'$.gtd_duration_seconds',140) WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    let hour_ago = (Utc::now() - chrono::Duration::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    sqlx::query("UPDATE order_attempts SET submission_started_at=? WHERE intent_id=?")
        .bind(&hour_ago)
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    assert_eq!(
        crate::copytrading::execute::sweep_expired_never_submitted_intents(&db, 1)
            .await
            .unwrap(),
        1,
        "a continuation past the Leader GTD window is expired"
    );
    *venue.submit_result.lock().unwrap() =
        Ok(
            OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap(),
        );
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    let row: (String, String) =
        sqlx::query_as("SELECT status,reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(row, ("cancelled".into(), "0".into()));
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        1,
        "no GTD submitted"
    );
}

/// Without an explicit duration the window is the fixed 200-second GTD.
#[tokio::test]
async fn continuation_window_without_duration_uses_the_fixed_gtd_lifetime() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let old = (Utc::now() - chrono::Duration::seconds(201))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    sqlx::query("UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00Z',config_snapshot_json=json_remove(config_snapshot_json,'$.gtd_duration_seconds') WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE order_attempts SET submission_started_at=? WHERE intent_id=?")
        .bind(&old)
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
    assert_eq!(
        crate::copytrading::execute::sweep_expired_never_submitted_intents(&db, 1)
            .await
            .unwrap(),
        1
    );
}

/// The history-only zero (exact order unavailable, empty authenticated
/// history) must still lose to a durable user-channel match for the order.
#[tokio::test]
async fn history_only_zero_is_refused_while_the_user_channel_reports_a_match() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let old = load_latest_attempt(&db, id).await.unwrap().unwrap();
    let event = crate::venue::user_stream::UserEvent {
        order_id: old.envelope.expected_taker_order_id.clone(),
        market: "0xcond".into(),
        token: old.envelope.token_id.clone(),
        side: "BUY".into(),
        price: old.envelope.price.parse().unwrap(),
        event: crate::venue::user_stream::EventKind::Order {
            state: "update".into(),
            matched: Some(Decimal::ONE),
            original: Some(Decimal::from(5)),
        },
    };
    assert_eq!(
        crate::copytrading::user_feedback::enqueue(&db, 1, &[event])
            .await
            .unwrap(),
        1
    );
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    let outcome = delayed_fak::apply(&db, fetched, Utc::now()).await;
    assert!(!matches!(outcome, Ok(OrchestrateOutcome::Filled { .. })));
    let continued: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM fak_gtd_continuations WHERE intent_id=?)")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(
        !continued,
        "a reported match must block the zero continuation"
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

/// Records the history gate the orchestrator hands the venue, and closes a
/// zero only once that gate has opened (the real adapter additionally needs
/// an empty complete authenticated history; see `venue::delayed_fak`).
struct CancellationGated {
    venue: FakeVenue,
    gates: std::sync::Mutex<Vec<Option<DateTime<Utc>>>>,
}
impl CopyExecution for CancellationGated {
    async fn position_for_token_strict(&self, token: &str) -> Result<Decimal, String> {
        self.venue.position_for_token_strict(token).await
    }
    async fn order_for_receipt(&self, id: &OrderId) -> Result<VenueOrderState, String> {
        self.venue.order_for_receipt(id).await
    }
    async fn query_prepared_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        self.venue.query_prepared_envelope(envelope).await
    }
    async fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        self.venue.submit_exact_envelope(envelope).await
    }
    async fn recover_delayed_fak(
        &self,
        _envelope: &PreparedOrderEnvelope,
        _submitted: DateTime<Utc>,
        now: DateTime<Utc>,
        zero_from: Option<DateTime<Utc>>,
    ) -> Result<Option<OrderReceipt>, String> {
        self.gates.lock().unwrap().push(zero_from);
        if zero_from.is_some_and(|gate| now >= gate) {
            return OrderReceipt::from_fak_buy_shares(
                Decimal::from(5),
                Decimal::from(5),
                Decimal::ZERO,
            )
            .map(Some)
            .map_err(|e| e.to_string());
        }
        Ok(None)
    }
}

async fn enqueue_fak_event(db: &TestDb, id: i64, event: crate::venue::user_stream::EventKind) {
    let attempt = load_latest_attempt(db, id).await.unwrap().unwrap();
    let market: String = sqlx::query_scalar(
        "SELECT e.condition_id FROM copy_intents i JOIN leader_events e ON e.id=i.event_id WHERE i.id=?",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let event = crate::venue::user_stream::UserEvent {
        order_id: attempt.envelope.expected_taker_order_id.clone(),
        market,
        token: attempt.envelope.token_id.clone(),
        side: attempt.envelope.side.clone(),
        price: attempt.envelope.price.parse().unwrap(),
        event,
    };
    crate::copytrading::user_feedback::enqueue(db, 1, &[event])
        .await
        .unwrap();
    crate::copytrading::user_feedback::apply_pending(db, 1)
        .await
        .unwrap();
}

fn cancellation_without_quantity() -> crate::venue::user_stream::EventKind {
    crate::venue::user_stream::EventKind::Order {
        state: "cancellation".into(),
        matched: None,
        original: Some(Decimal::from(5)),
    }
}

async fn backdate_inbox(db: &TestDb, seconds: i64) {
    sqlx::query(
        "UPDATE user_feedback_inbox SET received_at=strftime('%Y-%m-%dT%H:%M:%fZ','now',?)",
    )
    .bind(format!("-{seconds} seconds"))
    .execute(&db.pool)
    .await
    .unwrap();
}

/// EXEC-26, 9807 production 2026-11-18..20: DELAYED FAKs got a CANCELLATION
/// without `size_matched` about 1.3 s after submit and no trade; each waited
/// 45 minutes, isolated its token and was operator-proved a zero. Now the
/// zero may be decided 5 s after the cancellation, then continues as one GTD
/// priced from the fresh best ask.
#[tokio::test]
async fn delayed_fak_cancellation_without_quantity_closes_zero_after_five_second_grace() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let gated = CancellationGated {
        venue,
        gates: Default::default(),
    };
    // No cancellation yet: the 30-minute point still governs.
    let fetched = delayed_fak::fetch(&db, &gated, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Resting
    );
    enqueue_fak_event(&db, id, cancellation_without_quantity()).await;
    // Inside the grace nothing settles.
    let fetched = delayed_fak::fetch(&db, &gated, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Resting
    );
    assert_eq!(attempt_status(&db, id).await, "accepted");
    backdate_inbox(&db, 6).await;
    let fetched = delayed_fak::fetch(&db, &gated, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Resting
    );
    assert!(
        continuation::scheduled(&db, id).await.unwrap(),
        "zero recorded as a continuation"
    );
    {
        let gates = gated.gates.lock().unwrap();
        assert_eq!(gates[0], None);
        let (inside, after) = (gates[1].unwrap(), gates[2].unwrap());
        assert!(inside > Utc::now(), "gate is cancellation + 5 s");
        let lag = Utc::now() - after;
        assert!(lag >= chrono::Duration::milliseconds(500) && lag < chrono::Duration::seconds(5));
    }
    let open: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(open, 0, "no token isolation");
    // The continuation rests one GTD one tick under the fresh best ask (0.40).
    *gated.venue.submit_result.lock().unwrap() =
        Ok(
            OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap(),
        );
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &gated,
        &gated.venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    let gtd = load_latest_attempt(&db, id)
        .await
        .unwrap()
        .unwrap()
        .envelope;
    assert_eq!(gtd.order_type, "GTD");
    assert_eq!(gtd.price.parse::<Decimal>().unwrap(), Decimal::new(39, 2));
    assert_eq!(gated.venue.submit_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn delayed_fak_cancellation_gate_stays_closed_with_any_trade_or_positive_quantity() {
    use crate::venue::user_stream::{EventKind, TradeState};
    for case in ["trade", "positive"] {
        let (db, id, venue) = delayed_zero_fixture().await;
        let gated = CancellationGated {
            venue,
            gates: Default::default(),
        };
        if case == "trade" {
            enqueue_fak_event(
                &db,
                id,
                EventKind::Trade {
                    trade_id: "synthetic-delayed-trade".into(),
                    state: TradeState::Matched,
                    quantity: Decimal::from(2),
                },
            )
            .await;
            enqueue_fak_event(&db, id, cancellation_without_quantity()).await;
        } else {
            enqueue_fak_event(&db, id, cancellation_without_quantity()).await;
            enqueue_fak_event(
                &db,
                id,
                EventKind::Order {
                    state: "update".into(),
                    matched: Some(Decimal::ONE),
                    original: Some(Decimal::from(5)),
                },
            )
            .await;
        }
        backdate_inbox(&db, 60).await;
        let fetched = delayed_fak::fetch(&db, &gated, id).await.unwrap().unwrap();
        assert_eq!(
            delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
            OrchestrateOutcome::Resting,
            "{case}"
        );
        assert_eq!(gated.gates.lock().unwrap().as_slice(), &[None], "{case}");
        assert!(!continuation::scheduled(&db, id).await.unwrap(), "{case}");
        assert_eq!(gated.venue.submit_count.load(Ordering::SeqCst), 1, "{case}");
    }
}

struct ExpiringBalanceReader {
    pool: SqlitePool,
    fak_attempt_id: i64,
    late_conflict_event: Option<crate::venue::user_stream::UserEvent>,
    fired: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl StrictTokenBalanceReader for ExpiringBalanceReader {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait]
impl StrictAccountBalanceReader for ExpiringBalanceReader {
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
        if !self.fired.swap(true, Ordering::SeqCst) {
            sqlx::query(
                "UPDATE order_attempts SET submission_started_at='2000-01-01T00:00:00Z' WHERE id=?",
            )
            .bind(self.fak_attempt_id)
            .execute(&self.pool)
            .await
            .unwrap();
            if let Some(event) = &self.late_conflict_event {
                crate::copytrading::user_feedback::enqueue(
                    &self.pool,
                    1,
                    std::slice::from_ref(event),
                )
                .await
                .unwrap();
            }
        }
        Ok(Decimal::from(100))
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(Decimal::from(100))
    }
}

#[tokio::test]
async fn prepare_fallback_gtd_deadline_expiry_cancels_atomically_and_replay_is_idempotent() {
    let (db, id, venue) = delayed_zero_fixture().await;
    let fak = load_latest_attempt(&db, id).await.unwrap().unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();

    let balance = ExpiringBalanceReader {
        pool: db.pool.clone(),
        fak_attempt_id: fak.id,
        late_conflict_event: None,
        fired: std::sync::atomic::AtomicBool::new(false),
    };
    let outcome = execute_one_intent(&db, &balance, &venue, &venue, &EmptyHistory, id, Utc::now())
        .await
        .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Expired);
    assert!(balance.fired.load(Ordering::SeqCst));

    let row: (String, Option<String>, String) = sqlx::query_as(
        "SELECT status, rejection_reason, reserved_qty FROM copy_intents WHERE id=?",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        row.0, "cancelled",
        "prepare_fallback_gtd expiry must atomically cancel copy_intents instead of leaving in_progress"
    );
    assert_eq!(row.1.as_deref(), Some("decision deadline expired"));
    assert_eq!(row.2, "0", "expiry cancellation must release reserved_qty");
    let attempts: i64 = sqlx::query_scalar("SELECT count(*) FROM order_attempts WHERE intent_id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        attempts, 1,
        "expired fallback must not prepare a GTD attempt"
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);

    // Replay must be a clean no-op and never create or submit a GTD attempt.
    let replay = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(replay, OrchestrateOutcome::NotClaimed);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);

    // Durable across reopen.
    db.pool.close().await;
    let reopened = open_and_migrate(&db.path).await.unwrap();
    let persisted: (String, String) =
        sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&reopened)
            .await
            .unwrap();
    assert_eq!(persisted, ("cancelled".to_owned(), "0".to_owned()));
    reopened.close().await;
}

#[tokio::test]
async fn prepare_fallback_gtd_expiry_cancel_rolls_back_on_late_fak_conflict_without_releasing_hold()
{
    let (db, id, venue) = delayed_zero_fixture().await;
    let fak = load_latest_attempt(&db, id).await.unwrap().unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();

    let conflict_event = crate::venue::user_stream::UserEvent {
        order_id: fak.envelope.expected_taker_order_id.clone(),
        market: "0xcond".into(),
        token: fak.envelope.token_id.clone(),
        side: "BUY".into(),
        price: fak.envelope.price.parse().unwrap(),
        event: crate::venue::user_stream::EventKind::Order {
            state: "update".into(),
            matched: Some(Decimal::ONE),
            original: Some(Decimal::from(5)),
        },
    };
    let balance = ExpiringBalanceReader {
        pool: db.pool.clone(),
        fak_attempt_id: fak.id,
        late_conflict_event: Some(conflict_event),
        fired: std::sync::atomic::AtomicBool::new(false),
    };
    let err = execute_one_intent(&db, &balance, &venue, &venue, &EmptyHistory, id, Utc::now())
        .await
        .expect_err("late FAK conflict must abort atomic expiry cancellation");
    assert!(
        err.to_string()
            .contains(attempt_eligibility::CONTINUATION_CONFLICT),
        "unexpected error: {err}"
    );

    let row: (String, String) =
        sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        row.0, "in_progress",
        "rollback must preserve in_progress status"
    );
    assert!(
        row.1.parse::<Decimal>().unwrap() > Decimal::ZERO,
        "rollback must preserve reserved_qty when zero_still_valid fails"
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}
