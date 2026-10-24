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
    execute_one_intent(db, &FixedBalance(Decimal::from(100)), venue, venue, &EmptyHistory, id, now).await.unwrap()
}

#[tokio::test]
async fn direct_reprice_waits_for_cancel_ack_and_a_later_terminal_query() {
    let (db, id, venue) = fixture().await;
    let start = Utc::now();
    assert_eq!(step(&db, id, &venue, start).await, OrchestrateOutcome::Resting);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
    assert_eq!(step(&db, id, &venue, start + chrono::Duration::seconds(3)).await, OrchestrateOutcome::Resting);
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst), 1, "moving book must request cancellation");
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1, "ack alone cannot authorize replacement");
    assert_eq!(step(&db, id, &venue, start + chrono::Duration::seconds(3)).await, OrchestrateOutcome::Resting);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1, "still LIVE cannot authorize replacement");
    venue.set_order_status("CANCELED");
    assert_eq!(step(&db, id, &venue, start + chrono::Duration::seconds(3)).await, OrchestrateOutcome::Resting);
    let orders = fallback_pricing_orders(&db, id).await;
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].price.parse::<Decimal>().unwrap(), Decimal::new(48, 2));
    assert_eq!(orders[1].price.parse::<Decimal>().unwrap(), Decimal::new(51, 2));
    assert_eq!(orders[1].size, orders[0].size);
    assert_eq!(orders[1].expires_at, orders[0].expires_at, "replacement cannot extend exposure lifetime");
    assert!(orders[1].post_only);
}

#[tokio::test]
async fn direct_reprice_preserves_old_cash_and_wont_cancel_without_replacement_funds() {
    let (db,id,venue)=fixture().await;
    let start=Utc::now(); step(&db,id,&venue,start).await;
    sqlx::query("UPDATE shared_funding_accounts SET baseline='2.50' WHERE account_id=1")
        .execute(&db.pool).await.unwrap();
    *venue.best_ask_override.lock().unwrap()=Some(Ok(Decimal::new(52,2)));
    assert_eq!(step(&db,id,&venue,start+chrono::Duration::seconds(3)).await,OrchestrateOutcome::Resting);
    assert_eq!(venue.cancel_count.load(Ordering::SeqCst),0,"keep viable old order when extra cash cannot cover replacement");
    let held:String=sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?").bind(id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(held.parse::<Decimal>().unwrap(),Decimal::new(240,2));
}
