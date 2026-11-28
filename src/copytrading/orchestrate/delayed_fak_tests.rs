use super::*;

#[tokio::test]
async fn delayed_fak_polls_without_resubmission_and_finalizes_once() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("accepted pending".into()));
    let first = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(first, OrchestrateOutcome::Resting);
    assert_eq!(attempt_status(&db, intent_id).await, "accepted");
    let (polls, hot) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert_eq!(polls, vec![intent_id]);
    assert!(!hot.contains(&intent_id));
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(reserved.parse::<Decimal>().unwrap() > Decimal::ZERO);
    for result in [Ok(None), Err("temporary lookup failure".into())] {
        *venue.query_receipt_result.lock().unwrap() = Some(result);
        let fetched = delayed_fak::fetch(&db, &venue, intent_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
            OrchestrateOutcome::Resting
        );
        assert_eq!(attempt_status(&db, intent_id).await, "accepted");
        let retained: String =
            sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(retained, reserved);
    }
    let receipt =
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap();
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(receipt)));
    let first = delayed_fak::fetch(&db, &venue, intent_id)
        .await
        .unwrap()
        .unwrap();
    let stale = delayed_fak::fetch(&db, &venue, intent_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        delayed_fak::apply(&db, first, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(2)
        }
    );
    assert_eq!(
        delayed_fak::apply(&db, stale, Utc::now()).await.unwrap(),
        OrchestrateOutcome::NotClaimed
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 1);
    assert_eq!(attempt_status(&db, intent_id).await, "finalized");
}

#[tokio::test]
async fn delayed_fak_deadline_survives_restart_and_keeps_funds_for_reconciliation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::from(5));
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("pending".into()));
    let now = Utc::now();
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        now,
    )
    .await
    .unwrap();
    // A fresh executor sees only the durable accepted attempt, never submits it.
    let restarted = FakeVenue::succeeding(Decimal::from(5));
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &restarted,
        &restarted,
        &EmptyHistory,
        intent_id,
        now + chrono::Duration::minutes(46),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        OrchestrateOutcome::Resting,
        "EVIDENCE-02: isolate the token, no fuse"
    );
    assert_eq!(restarted.submit_count.load(Ordering::SeqCst), 0);
    assert_eq!(attempt_status(&db, intent_id).await, "accepted");
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(reserved.parse::<Decimal>().unwrap() > Decimal::ZERO);
    let cases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(cases, 1);
}

#[tokio::test]
async fn delayed_fak_allows_finality_after_thirty_minute_evidence_window() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::from(5));
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("pending".into()));
    let now = Utc::now();
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &EmptyHistory,
        id,
        now,
    )
    .await
    .unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, now + chrono::Duration::minutes(31))
            .await
            .unwrap(),
        OrchestrateOutcome::Resting
    );
    assert_eq!(attempt_status(&db, id).await, "accepted");
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn delayed_fak_zero_after_signal_expiry_retains_reservation_for_one_gtd() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::from(5));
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
    sqlx::query(
        "UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00.000Z' WHERE id=?",
    )
    .bind(id)
    .execute(&db.pool)
    .await
    .unwrap();
    let result = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    let replay = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, result, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Resting
    );
    assert_eq!(
        delayed_fak::apply(&db, replay, Utc::now()).await.unwrap(),
        OrchestrateOutcome::NotClaimed
    );
    let reserved: Option<String> =
        sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(reserved.unwrap().parse::<Decimal>().unwrap() > Decimal::ZERO);
    assert!(continuation::scheduled(&db, id).await.unwrap());
    assert_eq!(attempt_status(&db, id).await, "finalized");
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn delayed_fak_mature_poll_cooldown_is_durable() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::from(5));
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
    let now = Utc::now();
    sqlx::query(
        "UPDATE order_attempts SET submission_started_at=?,last_polled_at=? WHERE intent_id=?",
    )
    .bind((now - chrono::Duration::minutes(35)).to_rfc3339())
    .bind(now.to_rfc3339())
    .bind(id)
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(delayed_fak::fetch(&db, &venue, id).await.unwrap().is_none());
    sqlx::query("UPDATE order_attempts SET last_polled_at=? WHERE intent_id=?")
        .bind((now - chrono::Duration::seconds(61)).to_rfc3339())
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(delayed_fak::fetch(&db, &venue, id).await.unwrap().is_some());
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}
