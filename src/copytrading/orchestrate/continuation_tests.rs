use super::*;

async fn delayed_zero_fixture() -> (TestDb, i64, FakeVenue) {
    delayed_zero_fixture_mode(false).await
}
async fn delayed_zero_fixture_mode(enrolled: bool) -> (TestDb, i64, FakeVenue) {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    if enrolled {
        fallback_pricing_enroll(&db, "100").await;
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
        "UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00.000Z' WHERE id=?",
    )
    .bind(id)
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        super::super::super::execute::sweep_expired_never_submitted_intents(&db, 1)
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
            fallback_pricing_enroll(&db, "100").await;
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
        let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap();
        if enrolled {
            let hold: (String, String) =
                sqlx::query_as("SELECT phase,amount FROM shared_funding_holds WHERE intent_id=?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(hold.0, "reserved");
            assert!(hold.1.parse::<Decimal>().unwrap() > Decimal::ZERO);
        }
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
        if enrolled {
            let holds: Vec<(String, String)> =
                sqlx::query_as("SELECT phase,amount FROM shared_funding_holds WHERE intent_id=?")
                    .bind(id)
                    .fetch_all(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(holds.len(), 1);
            assert_eq!(holds[0].0, "submitting");
            assert_eq!(holds[0].1.parse::<Decimal>().unwrap(), spent);
        }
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
            "UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00.000Z' WHERE id=?",
        )
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
        if before {
            let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
            assert_eq!(
                delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
                OrchestrateOutcome::Expired
            );
        } else {
            assert_eq!(
                crate::copytrading::execute::sweep_expired_never_submitted_intents(&db, 1)
                    .await
                    .unwrap(),
                1
            );
        }
        let hold: (String, String) =
            sqlx::query_as("SELECT phase,amount FROM shared_funding_holds WHERE intent_id=?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(hold, ("released".into(), "0".into()));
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
