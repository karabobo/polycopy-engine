async fn waiting_fixture() -> (TestDb, Vec<i64>) {
    let db = TestDb::new().await;
    seed_account_and_leader(&db).await;
    seed_policy(&db, 3600, "1").await;
    let now = chrono::Utc::now().to_rfc3339();
    for _ in 0..3 {
        insert_event(&db, "5", &now).await;
    }
    plan_next_batch(&db, 1).await.unwrap();
    let ids = sqlx::query_scalar("SELECT id FROM copy_intents ORDER BY id")
        .fetch_all(&*db)
        .await
        .unwrap();
    (db, ids)
}

#[tokio::test]
async fn fresh_waiters_reclaim_in_order_and_cannot_be_claimed_before_release() {
    let (db, ids) = waiting_fixture().await;
    let deadline: String =
        sqlx::query_scalar("SELECT decision_deadline_at FROM copy_intents WHERE id=?")
            .bind(ids[1])
            .fetch_one(&*db)
            .await
            .unwrap();
    assert!(
        crate::copytrading::execute::claim_or_resume_intent(&db, ids[1])
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query("UPDATE copy_intents SET status='cancelled' WHERE id=?")
        .bind(ids[0])
        .execute(&*db)
        .await
        .unwrap();
    crate::copytrading::market_slots::refresh_waiters(&db, 1)
        .await
        .unwrap();
    let owner: i64 = sqlx::query_scalar("SELECT intent_id FROM market_direction_order_locks")
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(owner, ids[1]);
    assert!(
        crate::copytrading::execute::claim_or_resume_intent(&db, ids[1])
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        crate::copytrading::execute::claim_or_resume_intent(&db, ids[2])
            .await
            .unwrap()
            .is_none()
    );
    let after: String =
        sqlx::query_scalar("SELECT decision_deadline_at FROM copy_intents WHERE id=?")
            .bind(ids[1])
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(deadline, after);
}

#[tokio::test]
async fn waiting_deadline_expires_without_order_or_reservation() {
    let (db, ids) = waiting_fixture().await;
    sqlx::query(
        "UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00.000Z' WHERE id=?",
    )
    .bind(ids[1])
    .execute(&*db)
    .await
    .unwrap();
    crate::copytrading::market_slots::refresh_waiters(&db, 1)
        .await
        .unwrap();
    let row: (String, String) =
        sqlx::query_as("SELECT status,reserved_qty FROM copy_intents WHERE id=?")
            .bind(ids[1])
            .fetch_one(&*db)
            .await
            .unwrap();
    assert_eq!(row, ("cancelled".into(), "0".into()));
    assert!(
        crate::copytrading::execute::claim_or_resume_intent(&db, ids[1])
            .await
            .unwrap()
            .is_none()
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn confirmed_entry_rejects_waiters_even_after_position_is_sold() {
    let (db, ids) = waiting_fixture().await;
    sqlx::query("INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,accounted_filled_qty,filled_qty) VALUES (?,1,'{}','finalized','1','1','1')").bind(ids[0]).execute(&*db).await.unwrap();
    sqlx::query("UPDATE copy_intents SET status='completed',reserved_qty='0' WHERE id=?")
        .bind(ids[0])
        .execute(&*db)
        .await
        .unwrap();
    crate::copytrading::market_slots::refresh_waiters(&db, 1)
        .await
        .unwrap();
    let reasons: Vec<String> =
        sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE status='rejected'")
            .fetch_all(&*db)
            .await
            .unwrap();
    assert_eq!(
        reasons,
        vec!["market direction already has a confirmed fill for this account"; 2]
    );
    let waits: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM market_entry_waits")
        .fetch_one(&*db)
        .await
        .unwrap();
    assert_eq!(waits, 0);
}

#[tokio::test]
async fn blocked_waiter_batch_does_not_starve_another_market_after_restart() {
    let db = TestDb::new().await;
    seed_account_and_leader(&db).await;
    seed_policy(&db, 3600, "1").await;
    let now = chrono::Utc::now().to_rfc3339();
    let mut last = 0;
    for market in 1..=33 {
        for _ in 0..2 {
            last = insert_event(&db, "5", &now).await;
            sqlx::query("UPDATE leader_events SET token_id=? WHERE id=?")
                .bind(market.to_string())
                .bind(last)
                .execute(&*db)
                .await
                .unwrap();
        }
    }
    plan_next_batch(&db, 1).await.unwrap();
    sqlx::query("UPDATE copy_intents SET status='cancelled' WHERE event_id=?")
        .bind(last - 1)
        .execute(&*db)
        .await
        .unwrap();
    crate::copytrading::market_slots::refresh_waiters(&db, 1)
        .await
        .unwrap();
    db.pool.close().await;
    let reopened = open_and_migrate(&db.path).await.unwrap();
    crate::copytrading::market_slots::refresh_waiters(&reopened, 1)
        .await
        .unwrap();
    let owner:i64=sqlx::query_scalar("SELECT i.event_id FROM market_direction_order_locks l JOIN copy_intents i ON i.id=l.intent_id WHERE l.token_id='33'").fetch_one(&reopened).await.unwrap();
    assert_eq!(owner, last);
    reopened.close().await;
}
