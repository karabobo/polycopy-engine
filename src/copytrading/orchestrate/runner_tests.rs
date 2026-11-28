use super::*;
use crate::copytrading::runner_batch::{hot_then_polls, poll_with_fuse};

struct SlowVenue {
    inner: FakeVenue,
    log: Mutex<Vec<&'static str>>,
    active: std::sync::atomic::AtomicBool,
}
impl SlowVenue {
    async fn delay(&self, label: &'static str) {
        assert!(
            !self.active.swap(true, Ordering::SeqCst),
            "same-token operations interleaved"
        );
        self.log.lock().unwrap().push(label);
        tokio::join!(
            tokio::time::sleep(std::time::Duration::from_millis(200)),
            async {
                tokio::time::advance(std::time::Duration::from_millis(201)).await;
            },
        );
        self.active.store(false, Ordering::SeqCst);
    }
}
impl CopyExecution for SlowVenue {
    async fn position_for_token_strict(&self, token: &str) -> Result<Decimal, String> {
        self.delay("position").await;
        self.inner.position_for_token_strict(token).await
    }
    async fn order_for_receipt(
        &self,
        id: &OrderId,
    ) -> Result<crate::copytrading::reconcile::VenueOrderState, String> {
        self.delay("poll-start").await;
        let result = self.inner.order_for_receipt(id).await;
        self.log.lock().unwrap().push("poll-end");
        result
    }
    async fn query_prepared_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        self.delay("query").await;
        self.inner.query_prepared_envelope(envelope).await
    }
    async fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        self.delay("submit-start").await;
        self.inner.submit_exact_envelope(envelope).await
    }
}

#[tokio::test]
async fn real_orchestration_runs_hot_then_three_same_token_polls_and_latches_errors() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    for index in 0..3 {
        let id = seed_pending_buy_with_event_key(&db, &format!("resting-{index}")).await;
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
    }
    let fresh = seed_pending_buy_with_event_key(&db, "new-hot").await;
    let (polls, work) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert_eq!(polls.len(), 3);
    assert_eq!(work, vec![fresh]);
    let slow = SlowVenue {
        inner: FakeVenue::succeeding(Decimal::new(5, 0)),
        log: Mutex::new(vec![]),
        active: std::sync::atomic::AtomicBool::new(false),
    };
    slow.inner.set_order_status("LIVE");
    tokio::time::pause();
    // SQLite uses a worker thread. Prevent auto-advance from jumping across
    // SQLx maintenance timers while waiting for real database I/O.
    let clock_guard = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    for (poll, id) in hot_then_polls(work, polls.clone()) {
        let outcome = if poll {
            poll_with_fuse(&db, &slow, 1, id, Utc::now()).await.unwrap()
        } else {
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::new(100, 0)),
                &slow,
                &venue,
                &EmptyHistory,
                id,
                Utc::now(),
            )
            .await
            .unwrap()
        };
        if poll {
            assert_eq!(outcome, OrchestrateOutcome::Resting);
        } else {
            assert!(matches!(outcome, OrchestrateOutcome::Filled { .. }));
        }
    }
    let log = slow.log.lock().unwrap().clone();
    assert_eq!(log.iter().filter(|event| **event == "poll-end").count(), 3);
    assert!(
        log.iter().position(|e| *e == "submit-start").unwrap()
            < log.iter().position(|e| *e == "poll-end").unwrap()
    );
    // EVIDENCE-02: an expired lookup failure without venue terminal evidence
    // isolates its token with a visible case; it no longer latches the fuse.
    sqlx::query("UPDATE order_attempts SET envelope_json = json_set(envelope_json, '$.expires_at', '2000-01-01T00:00:00Z') WHERE intent_id = ?")
        .bind(polls[0]).execute(&db.pool).await.unwrap();
    *slow.inner.order_lookup_result.lock().unwrap() =
        Some(Err("injected lookup failure".to_owned()));
    let outcome = poll_with_fuse(&db, &slow, 1, polls[0], Utc::now())
        .await
        .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Resting);
    assert!(crate::copytrading::persistent::ensure_fuse_clear(&db, 1)
        .await
        .is_ok());
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(polls[0])
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open, 1);
    clock_guard.abort();
}
