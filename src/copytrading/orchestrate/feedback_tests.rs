use super::*;
use crate::venue::execution_contract::{Side, SubmissionFeedback};

struct ProvisionalVenue(FakeVenue);
impl CopyExecution for ProvisionalVenue {
    async fn position_for_token_strict(&self, token: &str) -> Result<Decimal, String> {
        self.0.position_for_token_strict(token).await
    }
    async fn order_for_receipt(&self, id: &OrderId) -> Result<VenueOrderState, String> {
        self.0.order_for_receipt(id).await
    }
    async fn query_prepared_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        self.0.query_prepared_envelope(envelope).await
    }
    async fn query_delayed_fak(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        self.0.query_prepared_envelope(envelope).await
    }
    async fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        self.0.submit_exact_envelope(envelope).await
    }
    async fn submit_feedback(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<SubmissionFeedback, SubmitError> {
        self.0
            .submit_exact_envelope(envelope)
            .await
            .map(SubmissionFeedback::Matched)
    }
}

#[tokio::test]
async fn provisional_match_keeps_reservation_and_no_lot_until_rest_confirmation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = ProvisionalVenue(FakeVenue::succeeding(Decimal::from(2)));
    let first = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue.0,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(first, OrchestrateOutcome::Resting);
    let lots: i64 = sqlx::query_scalar("SELECT count(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        lots, 0,
        "execution match must not create confirmed inventory"
    );
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(reserved.parse::<Decimal>().unwrap() > Decimal::ZERO);
    let receipt =
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap();
    *venue.0.query_receipt_result.lock().unwrap() = Some(Ok(Some(receipt)));
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    let replay = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(2)
        }
    );
    assert_eq!(
        delayed_fak::apply(&db, replay, Utc::now()).await.unwrap(),
        OrchestrateOutcome::NotClaimed
    );
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::from(2));
    assert_eq!(venue.0.submit_count.load(Ordering::SeqCst), 1);
}

async fn pending_match_fixture() -> (TestDb, i64, i64, ProvisionalVenue) {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = ProvisionalVenue(FakeVenue::succeeding(Decimal::from(2)));
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue.0,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    let attempt = load_latest_attempt(&db, id).await.unwrap().unwrap().id;
    (db, id, attempt, venue)
}

#[tokio::test]
async fn feedback_pending_state_survives_reopen_without_resubmitting() {
    let (db, id, attempt, venue) = pending_match_fixture().await;
    db.pool.close().await;
    let reopened = open_and_migrate(&db.path).await.unwrap();
    let state = crate::copytrading::feedback::snapshot(&reopened, attempt)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            state.execution_state.as_str(),
            state.settlement_state.as_str()
        ),
        ("matched", "pending")
    );
    assert_eq!(state.confirmed_qty, "0");
    let result = execute_one_intent(
        &reopened,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue.0,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(result, OrchestrateOutcome::Resting);
    assert_eq!(venue.0.submit_count.load(Ordering::SeqCst), 1);
    reopened.close().await;
}

#[tokio::test]
async fn feedback_settlement_failure_rolls_back_lots_obligations_and_journal() {
    let (db, id, attempt, venue) = pending_match_fixture().await;
    let receipt = fake_principal(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap(),
        &load_latest_attempt(&db, id)
            .await
            .unwrap()
            .unwrap()
            .envelope,
    );
    let before = crate::copytrading::feedback::snapshot(&db, attempt)
        .await
        .unwrap();
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM order_feedback_events")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER fail_lot BEFORE INSERT ON position_lots BEGIN SELECT RAISE(ABORT,'injected settlement crash'); END")
        .execute(&db.pool).await.unwrap();
    let (failed, trace) =
        crate::venue::telemetry::capture(finalize_receipt(&db, id, attempt, &receipt)).await;
    assert!(failed.is_err());
    assert!(
        !trace.iter().any(|m| m.operation == "settlement_commit"),
        "rolled back result must not report committed"
    );
    assert_eq!(
        crate::copytrading::feedback::snapshot(&db, attempt)
            .await
            .unwrap(),
        before
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM order_feedback_events")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, events);
    sqlx::query("DROP TRIGGER fail_lot")
        .execute(&db.pool)
        .await
        .unwrap();
    let (result, trace) =
        crate::venue::telemetry::capture(finalize_receipt(&db, id, attempt, &receipt)).await;
    result.unwrap();
    assert!(trace
        .iter()
        .any(|m| m.operation == "settlement_commit" && m.monotonic_ns.is_some()));
    finalize_receipt(&db, id, attempt, &receipt).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM order_feedback_events")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        count,
        events + 1,
        "replayed settlement has one durable evidence event"
    );
    let state = crate::copytrading::feedback::snapshot(&db, attempt)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.settlement_state, "confirmed");
    assert_eq!(state.confirmed_qty, "2");
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(qty, "2");
    assert_eq!(venue.0.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn feedback_execution_event_failure_preserves_submitting_obligation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    sqlx::query("CREATE TRIGGER fail_event BEFORE INSERT ON order_feedback_events WHEN NEW.source='submit' BEGIN SELECT RAISE(ABORT,'injected event crash'); END")
        .execute(&db.pool).await.unwrap();
    let venue = ProvisionalVenue(FakeVenue::succeeding(Decimal::from(2)));
    assert!(execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue.0,
        &EmptyHistory,
        id,
        Utc::now()
    )
    .await
    .is_err());
    assert_eq!(attempt_status(&db, id).await, "submitting");
    let attempt = load_latest_attempt(&db, id).await.unwrap().unwrap();
    assert_eq!(
        crate::copytrading::feedback::snapshot(&db, attempt.id)
            .await
            .unwrap()
            .unwrap()
            .execution_state,
        "submitting"
    );
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(reserved.parse::<Decimal>().unwrap() > Decimal::ZERO);
    assert_eq!(venue.0.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn feedback_zero_confirmation_cannot_erase_a_provisional_match() {
    let (db, id, attempt, _) = pending_match_fixture().await;
    let receipt =
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
            .unwrap();
    let before = crate::copytrading::feedback::snapshot(&db, attempt)
        .await
        .unwrap();
    assert!(finalize_receipt(&db, id, attempt, &receipt).await.is_err());
    assert_eq!(
        crate::copytrading::feedback::snapshot(&db, attempt)
            .await
            .unwrap(),
        before
    );
    assert_eq!(attempt_status(&db, id).await, "accepted");
}

#[test]
fn feedback_fak_sell_order_status_alone_cannot_settle() {
    let envelope = PreparedOrderEnvelope {
        token_id: "900001".into(),
        side: "SELL".into(),
        price: "0.5".into(),
        size: "5".into(),
        buy_budget_usdc: None,
        buy_shares_exact: false,
        salt: 1,
        order_type: "FAK".into(),
        expires_at: None,
        post_only: false,
        expected_taker_order_id: "synthetic-order".into(),
        signed_order_json: "{}".into(),
    };
    let state = VenueOrderState {
        order_id: OrderId("synthetic-order".into()),
        status: "matched".into(),
        size_matched: Decimal::from(2),
        gtd_settlement: crate::venue::types::GtdSettlement::Unverified,
    };
    assert!(receipt_from_terminal_order_state(&envelope, &state).is_err());
}

#[tokio::test]
async fn feedback_migration_preserves_legacy_ledger_without_inventing_confirmation() {
    let temp = TestDb::new().await;
    let path = temp.path.with_extension("schema41.sqlite");
    let pool = crate::copytrading::db::open(&path).await.unwrap();
    let mut migrations = sqlx::migrate!("./migrations");
    migrations.migrations = std::borrow::Cow::Owned(
        migrations
            .iter()
            .filter(|m| m.version <= 41)
            .cloned()
            .collect(),
    );
    migrations.run(&pool).await.unwrap();
    let old = TestDb { pool, path };
    seed_account_and_schedule(&old).await;
    seed_leader(&old, 1).await;
    let id = seed_pending_buy(&old).await;
    let venue = FakeVenue::succeeding(Decimal::from(2));
    let decision = SizedDecision {
        intent_id: id,
        token_id: "900001".into(),
        side: Side::Buy,
        qty: Decimal::from(5),
        limit_price: Decimal::new(5, 1),
        buy_budget: Some(Decimal::new(25, 1)),
        buy_shares_exact: true,
        maker_only: false,
        tick_size: None,
    };
    let envelope = venue.prepare(&decision).await.unwrap();
    load_or_prepare_attempt(&old, id, 1, &envelope)
        .await
        .unwrap();
    let attempt = load_latest_attempt(&old, id).await.unwrap().unwrap().id;
    sqlx::query("UPDATE order_attempts SET status='accepted',accounted_filled_qty='2' WHERE id=?")
        .bind(attempt)
        .execute(&old.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET reserved_qty='5',status='in_progress' WHERE id=?")
        .bind(id)
        .execute(&old.pool)
        .await
        .unwrap();
    sqlx::migrate!("./migrations").run(&old.pool).await.unwrap();
    let snapshot = crate::copytrading::feedback::snapshot(&old, attempt)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            snapshot.execution_state.as_str(),
            snapshot.settlement_state.as_str()
        ),
        ("legacy", "unverified")
    );
    assert_eq!(snapshot.confirmed_qty, "0");
    let values:(String,String)=sqlx::query_as("SELECT a.accounted_filled_qty,i.reserved_qty FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE a.id=?").bind(attempt).fetch_one(&old.pool).await.unwrap();
    assert_eq!(values, ("2".into(), "5".into()));
    assert_eq!(attempt_status(&old, id).await, "accepted");
}

#[tokio::test]
async fn feedback_confirmation_replaces_reservation_with_one_pending_spend() {
    let (db, id, attempt, _) = pending_match_fixture().await;
    sqlx::query("UPDATE accounts SET venue_cash_cache_enabled=1 WHERE id=1")
        .execute(&db.pool)
        .await
        .unwrap();
    let before =
        crate::copytrading::venue_cash_cache::diagnostics(&db, 1, Utc::now().timestamp_millis())
            .await
            .unwrap()
            .unwrap();
    assert!(before.held_usdc > Decimal::ZERO);
    assert_eq!(before.pending_usdc, Decimal::ZERO);
    let envelope = load_latest_attempt(&db, id)
        .await
        .unwrap()
        .unwrap()
        .envelope;
    let receipt = fake_principal(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap(),
        &envelope,
    );
    finalize_receipt(&db, id, attempt, &receipt).await.unwrap();
    let after =
        crate::copytrading::venue_cash_cache::diagnostics(&db, 1, Utc::now().timestamp_millis())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(after.held_usdc, receipt.executed_principal().unwrap());
    assert_eq!(after.held_usdc, after.pending_usdc);
    assert_eq!(after.pending_count, 1);
    finalize_receipt(&db, id, attempt, &receipt).await.unwrap();
    let replay =
        crate::copytrading::venue_cash_cache::diagnostics(&db, 1, Utc::now().timestamp_millis())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(replay.held_usdc, after.held_usdc);
}

async fn stream_event(
    db: &TestDb,
    id: i64,
    state: crate::venue::user_stream::TradeState,
) -> crate::venue::user_stream::UserEvent {
    let attempt = load_latest_attempt(db, id).await.unwrap().unwrap();
    let market:String=sqlx::query_scalar("SELECT e.condition_id FROM copy_intents i JOIN leader_events e ON e.id=i.event_id WHERE i.id=?").bind(id).fetch_one(&db.pool).await.unwrap();
    crate::venue::user_stream::UserEvent {
        order_id: attempt.envelope.expected_taker_order_id,
        market,
        token: attempt.envelope.token_id,
        side: attempt.envelope.side,
        price: Decimal::new(5, 1),
        event: crate::venue::user_stream::EventKind::Trade {
            trade_id: "synthetic-feedback-trade".into(),
            state,
            quantity: Decimal::from(2),
        },
    }
}

#[tokio::test]
async fn user_feedback_confirmed_member_vetoes_stale_rest_zero_fill() {
    use crate::{copytrading::user_feedback as feed, venue::user_stream::TradeState};
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::from(2));
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("accepted".into()));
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
    let event = stream_event(&db, id, TradeState::Confirmed).await;
    feed::enqueue(&db, 1, &[event]).await.unwrap();
    feed::apply_pending(&db, 1).await.unwrap();
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
            .unwrap(),
    )));
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
    assert_eq!(
        attempt_status(&db, id).await,
        "accepted",
        "stale REST cannot erase a confirmed WS member"
    );
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(reserved.parse::<Decimal>().unwrap() > Decimal::ZERO);
}

#[tokio::test]
async fn user_feedback_rest_settlement_is_idempotent_and_respects_submission_ownership() {
    use crate::{copytrading::user_feedback as feed, venue::user_stream::TradeState};
    let (db, id, attempt, venue) = pending_match_fixture().await;
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    let owner = registry.try_claim_intent(id).unwrap();
    let event = stream_event(&db, id, TradeState::Confirmed).await;
    feed::enqueue(&db, 1, std::slice::from_ref(&event))
        .await
        .unwrap();
    feed::apply_pending(&db, 1).await.unwrap();
    let receipt = fake_principal(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap(),
        &load_latest_attempt(&db, id)
            .await
            .unwrap()
            .unwrap()
            .envelope,
    );
    *venue.0.query_receipt_result.lock().unwrap() = Some(Ok(Some(receipt)));
    feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
    assert_eq!(attempt_status(&db, id).await, "accepted");
    drop(owner);
    sqlx::query("UPDATE user_feedback_rechecks SET next_check_ms=0")
        .execute(&db.pool)
        .await
        .unwrap();
    feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
    feed::enqueue(&db, 1, &[event]).await.unwrap();
    feed::schedule_repair(&db, 1).await.unwrap();
    feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
    assert_eq!(attempt_status(&db, id).await, "finalized");
    let row: (i64, String) =
        sqlx::query_as("SELECT count(*),CAST(sum(qty) AS TEXT) FROM position_lots")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(row.0, 1);
    assert_eq!(row.1.parse::<Decimal>().unwrap(), Decimal::from(2));
    let accounted: String =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE id=?")
            .bind(attempt)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(accounted, "2");
    assert_eq!(venue.0.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn user_feedback_after_http_settlement_is_compared_and_late_conflict_is_not_dropped() {
    use crate::{
        copytrading::user_feedback as feed,
        venue::user_stream::{EventKind, TradeState},
    };
    let (db, id, attempt, venue) = pending_match_fixture().await;
    let receipt = fake_principal(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap(),
        &load_latest_attempt(&db, id)
            .await
            .unwrap()
            .unwrap()
            .envelope,
    );
    finalize_receipt(&db, id, attempt, &receipt).await.unwrap();
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    let mut event = stream_event(&db, id, TradeState::Confirmed).await;
    feed::enqueue(&db, 1, std::slice::from_ref(&event))
        .await
        .unwrap();
    feed::apply_pending(&db, 1).await.unwrap();
    feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
    assert_eq!(attempt_status(&db, id).await, "finalized");
    if let EventKind::Trade { quantity, .. } = &mut event.event {
        *quantity = Decimal::from(3);
    }
    feed::enqueue(&db, 1, &[event]).await.unwrap();
    feed::apply_pending(&db, 1).await.unwrap();
    feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
    let cases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(cases, 1);
}

#[tokio::test]
async fn user_feedback_gap_finds_late_rest_fill_without_any_ws_message() {
    use crate::copytrading::user_feedback as feed;
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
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
    assert_eq!(attempt_status(&db, id).await, "finalized");
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap(),
    )));
    feed::schedule_repair(&db, 1).await.unwrap();
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
    let cases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        cases, 1,
        "reconnect must compare REST even when WS event was lost"
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let lots: i64 = sqlx::query_scalar("SELECT count(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        lots, 0,
        "late discrepancy requires reconciliation, not blind re-accounting"
    );
}

/// Regression: a late contradicting report on a terminal FAK must not strand
/// the intent's newer GTD attempt. The case is recorded against the old FAK
/// attempt, the intent stays in_progress, and the GTD remains pollable and
/// repairable by the normal flow.
#[tokio::test]
async fn late_fak_report_after_newer_gtd_keeps_the_gtd_in_normal_reconciliation() {
    use crate::copytrading::user_feedback as feed;
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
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
    assert_eq!(attempt_status(&db, id).await, "finalized");
    let fak = load_latest_attempt(&db, id).await.unwrap().unwrap();
    // A GTD continuation was submitted after the zero-fill FAK.
    let mut gtd: serde_json::Value = serde_json::to_value(&fak.envelope).unwrap();
    gtd["order_type"] = "GTD".into();
    gtd["post_only"] = true.into();
    gtd["expected_taker_order_id"] = "synthetic-gtd-continuation".into();
    gtd["expires_at"] = (Utc::now() + chrono::Duration::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        .into();
    let gtd_attempt: i64 = sqlx::query_scalar(
        "INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,submission_started_at,venue_order_id) \
         VALUES(?,2,?,'accepted','5',strftime('%Y-%m-%dT%H:%M:%fZ','now'),'synthetic-gtd-continuation') RETURNING id",
    )
    .bind(id)
    .bind(gtd.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE copy_intents SET status='in_progress' WHERE id=?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    // REST now reports a late fill for the old FAK.
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap(),
    )));
    feed::schedule_repair(&db, 1).await.unwrap();
    // Serve the old FAK's recheck first.
    sqlx::query("UPDATE user_feedback_rechecks SET next_check_ms=? WHERE attempt_id=?")
        .bind(i64::MAX)
        .bind(gtd_attempt)
        .execute(&db.pool)
        .await
        .unwrap();
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    assert!(feed::repair_one(&db, 1, &registry, &venue).await.unwrap());

    let case_attempt: i64 = sqlx::query_scalar(
        "SELECT order_attempt_id FROM reconciliation_cases WHERE intent_id=? AND resolved_at IS NULL",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        case_attempt, fak.id,
        "the contradiction stays visible on the old FAK"
    );
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        intent_status, "in_progress",
        "the intent must not be stranded"
    );
    let statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM order_attempts WHERE intent_id=? ORDER BY attempt_number",
    )
    .bind(id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        statuses,
        vec!["finalized".to_owned(), "accepted".to_owned()]
    );
    // The GTD is still served by the regular poll and by WS repair.
    let fetched = fetch_accepted_gtd_status(&db, &venue, id).await.unwrap();
    assert_eq!(fetched.map(|f| f.attempt_id), Some(gtd_attempt));
    let (polls, _) = list_runnable_intents_by_phase(&db, 1).await.unwrap();
    assert!(
        polls.contains(&id),
        "the accepted GTD stays in the poll set"
    );
    assert!(
        !token_has_open_reconciliation_lock(&db, id).await.unwrap(),
        "a case on the intent itself does not block its own GTD poll"
    );
    // New work on the token is still blocked by the open case.
    assert!(!list_runnable_intents(&db, 1).await.unwrap().contains(&id));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn user_feedback_before_http_ack_is_durable_but_does_not_double_settle() {
    use crate::{copytrading::user_feedback as feed, venue::user_stream::TradeState};
    struct BeforeAck<'a> {
        db: &'a sqlx::SqlitePool,
        venue: FakeVenue,
    }
    impl CopyExecution for BeforeAck<'_> {
        async fn position_for_token_strict(&self, token: &str) -> Result<Decimal, String> {
            self.venue.position_for_token_strict(token).await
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
        async fn query_delayed_fak(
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
        async fn submit_feedback(
            &self,
            e: &PreparedOrderEnvelope,
        ) -> Result<SubmissionFeedback, SubmitError> {
            let receipt = self.venue.submit_exact_envelope(e).await?;
            let (intent,market):(i64,String)=sqlx::query_as("SELECT i.id,v.condition_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id JOIN leader_events v ON v.id=i.event_id WHERE json_extract(a.envelope_json,'$.expected_taker_order_id')=?")
                .bind(&e.expected_taker_order_id).fetch_one(self.db).await.unwrap();
            let event = crate::venue::user_stream::UserEvent {
                order_id: e.expected_taker_order_id.clone(),
                market,
                token: e.token_id.clone(),
                side: e.side.clone(),
                price: Decimal::new(5, 1),
                event: crate::venue::user_stream::EventKind::Trade {
                    trade_id: "synthetic-early".into(),
                    state: TradeState::Confirmed,
                    quantity: Decimal::from(2),
                },
            };
            feed::enqueue(self.db, 1, &[event]).await.unwrap();
            feed::apply_pending(self.db, 1).await.unwrap();
            let status: String =
                sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id=?")
                    .bind(intent)
                    .fetch_one(self.db)
                    .await
                    .unwrap();
            assert_eq!(status, "submitting");
            let lots: i64 = sqlx::query_scalar("SELECT count(*) FROM position_lots")
                .fetch_one(self.db)
                .await
                .unwrap();
            assert_eq!(lots, 0, "WS receipt before HTTP must not bypass settlement");
            Ok(SubmissionFeedback::Matched(receipt))
        }
    }
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = BeforeAck {
        db: &db,
        venue: FakeVenue::succeeding(Decimal::from(2)),
    };
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue.venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(attempt_status(&db, id).await, "accepted");
    *venue.venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap(),
    )));
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
    assert_eq!(attempt_status(&db, id).await, "finalized");
    let lots: i64 = sqlx::query_scalar("SELECT count(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lots, 1);
    assert_eq!(venue.venue.submit_count.load(Ordering::SeqCst), 1);
}

struct RecoveredSellHistory;
#[async_trait]
impl StrictTradeHistoryReader for RecoveredSellHistory {
    async fn trades_for_token_between(
        &self,
        token: &OutcomeTokenId,
        after: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        let mut rows = RecoveredHistory
            .trades_for_token_between(token, after, before)
            .await?;
        rows[0].side = crate::venue::intl_clob::AccountTradeSide::Sell;
        rows[0].status = crate::venue::intl_clob::AccountTradeStatus::Confirmed;
        Ok(rows)
    }
}

#[tokio::test]
async fn pr43_uncertain_sell_uses_confirmed_receipt_without_gtd_marker_or_resubmit() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query(
        "INSERT INTO position_lots(account_id,leader_id,token_id,qty) VALUES(1,1,'123456','10')",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let id = seed_pending_sell(&db).await;
    let venue = FakeVenue::transport_error();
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
        OrchestrateOutcome::Uncertain
    );
    *venue.order_lookup_result.lock().unwrap() = Some(Ok(VenueOrderState {
        order_id: OrderId("0xdead0".into()),
        status: "MATCHED".into(),
        size_matched: Decimal::from(5),
        gtd_settlement: crate::venue::types::GtdSettlement::Unverified,
    }));
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(
        OrderReceipt::new(
            Decimal::from(5),
            Decimal::from(5),
            Decimal::from(5),
            Decimal::ZERO,
        )
        .unwrap(),
    )));
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &venue,
        &RecoveredSellHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(5)
        }
    );
    let lots: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lots.parse::<Decimal>().unwrap(), Decimal::from(5));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL"
        )
        .fetch_one(&db.pool)
        .await
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn pr43_recovered_sell_without_confirmed_receipt_keeps_inventory_and_reservation() {
    for missing in [
        Ok(None),
        Err("synthetic query failure".to_owned()),
        Ok(Some(
            OrderReceipt::new(
                Decimal::from(5),
                Decimal::from(5),
                Decimal::ZERO,
                Decimal::ZERO,
            )
            .unwrap(),
        )),
        Ok(Some(
            OrderReceipt::new(
                Decimal::from(5),
                Decimal::from(5),
                Decimal::ONE,
                Decimal::ZERO,
            )
            .unwrap(),
        )),
    ] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        sqlx::query("INSERT INTO position_lots(account_id,leader_id,token_id,qty) VALUES(1,1,'123456','10')").execute(&db.pool).await.unwrap();
        let id = seed_pending_sell(&db).await;
        let venue = FakeVenue::transport_error();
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
        *venue.query_receipt_result.lock().unwrap() = Some(missing);
        let result = execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &RecoveredSellHistory,
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        assert!(matches!(result, OrchestrateOutcome::NeedsReconcile(_)));
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT qty FROM position_lots")
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            "10"
        );
        let held: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert!(held.parse::<Decimal>().unwrap() > Decimal::ZERO);
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn pr43_conflicting_fak_receipt_has_a_finite_settlement_wait() {
    use crate::{copytrading::user_feedback as feed, venue::user_stream::TradeState};
    for websocket in [true, false] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_buy(&db).await;
        let venue = FakeVenue::succeeding(Decimal::from(2));
        *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("accepted".into()));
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
        let a = load_latest_attempt(&db, id).await.unwrap().unwrap();
        if websocket {
            feed::enqueue(
                &db,
                1,
                &[stream_event(&db, id, TradeState::Confirmed).await],
            )
            .await
            .unwrap();
        } else {
            use crate::copytrading::feedback::{self, ExecutionState, Feedback};
            let mut tx = db.pool.begin().await.unwrap();
            feedback::record_with_conn(
                &mut tx,
                id,
                a.id,
                "http_ack",
                Feedback {
                    execution: ExecutionState::Matched,
                    matched_qty: Some(Decimal::ONE),
                    confirmed_qty: None,
                    principal: None,
                },
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }
        let zero =
            OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
                .unwrap();
        let fetched = || delayed_fak::FakFetch {
            intent_id: id,
            attempt_id: a.id,
            observation: Ok(Some(zero.clone())),
        };
        assert_eq!(
            delayed_fak::apply(&db, fetched(), Utc::now())
                .await
                .unwrap(),
            OrchestrateOutcome::Resting
        );
        // EVIDENCE-02: a contradictory receipt past the wait isolates the
        // token with one visible case and keeps the hold; no account fuse.
        assert_eq!(
            delayed_fak::apply(&db, fetched(), Utc::now() + chrono::Duration::minutes(46))
                .await
                .unwrap(),
            OrchestrateOutcome::Resting
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL"
            )
            .fetch_one(&db.pool)
            .await
            .unwrap(),
            1
        );
        let held: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert!(held.parse::<Decimal>().unwrap() > Decimal::ZERO);
    }
}

#[tokio::test]
async fn pr43_periodic_sweep_cannot_starve_unvisited_repairs() {
    use crate::copytrading::user_feedback as feed;
    let (db, id, attempt, venue) = pending_match_fixture().await;
    // Terminal attempts with no new fill: all are eligible for the periodic safety sweep.
    sqlx::query("UPDATE order_attempts SET status='finalized',accounted_filled_qty='0' WHERE id=?")
        .bind(attempt)
        .execute(&db.pool)
        .await
        .unwrap();
    let raw: String = sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE id=?")
        .bind(attempt)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    for n in 2..=12 {
        sqlx::query("INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,submission_started_at) VALUES(?,?,?,'finalized','5',strftime('%Y-%m-%dT%H:%M:%fZ','now'))").bind(id).bind(n).bind(&raw).execute(&db.pool).await.unwrap();
    }
    *venue.0.query_receipt_result.lock().unwrap() = Some(Ok(None));
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    for _ in 0..3 {
        feed::schedule_repair(&db, 1).await.unwrap();
        for _ in 0..5 {
            feed::repair_one(&db, 1, &registry, &venue).await.unwrap();
        }
    }
    let visited: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM user_feedback_rechecks WHERE checked_generation>0",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        visited, 12,
        "new sweeps must not promote completed low ids over old pending work"
    );
}

#[tokio::test]
async fn confirmed_stream_interrupts_stalled_rest_before_accounting() {
    use crate::{copytrading::user_feedback as feed, venue::user_stream::TradeState};
    struct HangingRead(tokio::sync::Notify);
    impl CopyExecution for HangingRead {
        async fn position_for_token_strict(&self, _: &str) -> Result<Decimal, String> {
            panic!("no position query")
        }
        async fn order_for_receipt(&self, _: &OrderId) -> Result<VenueOrderState, String> {
            panic!("no order query")
        }
        async fn query_prepared_envelope(
            &self,
            _: &PreparedOrderEnvelope,
        ) -> Result<Option<OrderReceipt>, String> {
            panic!("no envelope query")
        }
        async fn submit_exact_envelope(
            &self,
            _: &PreparedOrderEnvelope,
        ) -> Result<OrderReceipt, SubmitError> {
            panic!("no submission")
        }
        async fn query_delayed_fak(
            &self,
            _: &PreparedOrderEnvelope,
        ) -> Result<Option<OrderReceipt>, String> {
            self.0.notify_one();
            std::future::pending().await
        }
    }
    let (db, id, _, _) = pending_match_fixture().await;
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    feed::schedule_repair(&db, 1).await.unwrap();
    let venue = HangingRead(tokio::sync::Notify::new());
    let repair = feed::repair_one(&db, 1, &registry, &venue);
    tokio::pin!(repair);
    tokio::select! {
        _ = &mut repair => panic!("query should remain in flight"),
        _ = venue.0.notified() => {}
    }
    let event = stream_event(&db, id, TradeState::Confirmed).await;
    feed::enqueue(&db, 1, &[event]).await.unwrap();
    feed::apply_pending(&db, 1).await.unwrap();
    registry.interrupt_feedback_queries();
    tokio::time::timeout(std::time::Duration::from_millis(100), &mut repair)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed::apply_confirmed(&db, 1, &registry).await.unwrap(), 1);
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(qty, "2");
}

async fn ws_events(db: &TestDb, attempt: i64, matched: &str, confirmed: bool) {
    use crate::venue::user_stream::{EventKind, TradeState, UserEvent};
    let (raw, market): (String, String) = sqlx::query_as(
        "SELECT a.envelope_json,e.condition_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id \
         JOIN leader_events e ON e.id=i.event_id WHERE a.id=?",
    )
    .bind(attempt)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
    let base = UserEvent {
        order_id: envelope.expected_taker_order_id.clone(),
        market,
        token: envelope.token_id.clone(),
        side: envelope.side.clone(),
        price: envelope.price.parse().unwrap(),
        event: EventKind::Order {
            state: "cancellation".into(),
            matched: Some(matched.parse().unwrap()),
            original: None,
        },
    };
    let mut events = vec![base.clone()];
    if confirmed {
        let mut trade = base;
        trade.event = EventKind::Trade {
            trade_id: "ws-member".into(),
            state: TradeState::Confirmed,
            quantity: matched.parse().unwrap(),
        };
        events.insert(0, trade);
    }
    crate::copytrading::user_feedback::enqueue(&db.pool, 1, &events)
        .await
        .unwrap();
    crate::copytrading::user_feedback::apply_pending(&db.pool, 1)
        .await
        .unwrap();
}

#[tokio::test]
async fn ws_cancellation_terminal_settles_delayed_fak_without_venue_lookup() {
    let (db, id, attempt, venue) = pending_match_fixture().await;
    *venue.0.query_receipt_result.lock().unwrap() =
        Some(Err("exact order 404 must not be needed".into()));
    ws_events(&db, attempt, "2", true).await;
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(2)
        }
    );
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::from(2));
    assert_eq!(venue.0.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unresolved_delayed_fak_isolates_its_token_then_self_heals_on_venue_terminal() {
    let (db, id, attempt, venue) = pending_match_fixture().await;
    *venue.0.query_receipt_result.lock().unwrap() = Some(Ok(None));
    sqlx::query("UPDATE order_attempts SET submission_started_at=strftime('%Y-%m-%dT%H:%M:%fZ','now','-50 minutes') WHERE id=?")
        .bind(attempt).execute(&db.pool).await.unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Resting,
        "no venue terminal must not latch the account fuse"
    );
    let row: (String, String, String) = sqlx::query_as(
        "SELECT i.status,a.status,i.reserved_qty FROM copy_intents i JOIN order_attempts a ON a.intent_id=i.id WHERE a.id=?",
    )
    .bind(attempt).fetch_one(&db.pool).await.unwrap();
    assert_eq!(
        (row.0.as_str(), row.1.as_str()),
        ("in_progress", "accepted")
    );
    assert!(
        row.2.parse::<Decimal>().unwrap() > Decimal::ZERO,
        "the obligation is retained"
    );
    let open: i64 = sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL AND order_attempt_id=?")
        .bind(attempt).fetch_one(&db.pool).await.unwrap();
    assert_eq!(open, 1, "the token is isolated by one visible case");
    // Repeated polls neither duplicate the case nor fuse.
    sqlx::query("UPDATE order_attempts SET last_polled_at=NULL WHERE id=?")
        .bind(attempt)
        .execute(&db.pool)
        .await
        .unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Resting
    );
    // The venue terminal arrives later on the user channel.
    ws_events(&db, attempt, "2", true).await;
    sqlx::query("UPDATE order_attempts SET last_polled_at=NULL WHERE id=?")
        .bind(attempt)
        .execute(&db.pool)
        .await
        .unwrap();
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(2)
        }
    );
    let open: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        open, 0,
        "the isolation case resolves itself with the venue terminal"
    );
}

struct UnfilteredHistory(Vec<AccountTrade>);
#[async_trait]
impl StrictTradeHistoryReader for UnfilteredHistory {
    async fn trades_for_token_between(
        &self,
        _token: &OutcomeTokenId,
        _after: DateTime<Utc>,
        _before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Err(StrictTradeHistoryError::InvalidWindow)
    }
    async fn trades_between_unfiltered(
        &self,
        _token: &OutcomeTokenId,
        _after: DateTime<Utc>,
        _before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Ok(self.0.clone())
    }
}

/// An accepted delayed FAK that the settlement wait isolated (EVIDENCE-02),
/// optionally with one confirmed WS member of 2 shares at 0.5.
async fn isolated_delayed_fak(confirmed_member: bool) -> (TestDb, i64, i64) {
    use crate::{copytrading::user_feedback as feed, venue::user_stream::TradeState};
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::from(2));
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("accepted".into()));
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
    let attempt = load_latest_attempt(&db, id).await.unwrap().unwrap().id;
    if confirmed_member {
        let event = stream_event(&db, id, TradeState::Confirmed).await;
        feed::enqueue(&db, 1, &[event]).await.unwrap();
        feed::apply_pending(&db, 1).await.unwrap();
    }
    sqlx::query("UPDATE order_attempts SET submission_started_at=strftime('%Y-%m-%dT%H:%M:%fZ','now','-50 minutes') WHERE id=?")
        .bind(attempt).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET decision_deadline_at=strftime('%Y-%m-%dT%H:%M:%fZ','now','-49 minutes') WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(None));
    let fetched = delayed_fak::fetch(&db, &venue, id).await.unwrap().unwrap();
    assert_eq!(
        delayed_fak::apply(&db, fetched, Utc::now()).await.unwrap(),
        OrchestrateOutcome::Resting
    );
    let open: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL AND order_attempt_id=? AND detail=?",
    )
    .bind(attempt)
    .bind(delayed_fak::ISOLATION_DETAIL)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open, 1);
    let auto_recoverable: i64 = sqlx::query_scalar(
        "SELECT auto_recoverable FROM reconciliation_cases WHERE resolved_at IS NULL AND order_attempt_id=? AND detail=?",
    )
    .bind(attempt)
    .bind(delayed_fak::ISOLATION_DETAIL)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        auto_recoverable, 1,
        "token isolation must mark its case auto-recoverable for startup/resume"
    );
    (db, id, attempt)
}

async fn exact_taker_trade(db: &TestDb, attempt: i64, size: Decimal) -> AccountTrade {
    let raw: String = sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE id=?")
        .bind(attempt)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
    AccountTrade {
        trade_id: "synthetic-feedback-trade".into(),
        taker_order_id: envelope.expected_taker_order_id,
        token_id: <OutcomeTokenId as std::str::FromStr>::from_str(&envelope.token_id).unwrap(),
        side: crate::venue::intl_clob::AccountTradeSide::Buy,
        price: Decimal::new(5, 1),
        size,
        match_time: Utc::now() - chrono::Duration::minutes(45),
        role: crate::venue::intl_clob::AccountTradeRole::Taker,
        status: crate::venue::intl_clob::AccountTradeStatus::Confirmed,
        maker_orders: Vec::new(),
    }
}

#[tokio::test]
async fn operator_closes_an_isolated_zero_fak_only_from_empty_exact_order_history() {
    let (db, id, attempt) = isolated_delayed_fak(false).await;
    // Any trade naming this order refuses the zero fill.
    let mut maker = exact_taker_trade(&db, attempt, Decimal::ONE).await;
    maker.maker_orders = vec![crate::venue::intl_clob::AccountTradeMakerFill {
        order_id: maker.taker_order_id.clone(),
        asset_id: maker.token_id.clone(),
        matched_amount: Decimal::ONE,
        price: Decimal::new(5, 1),
        side: crate::venue::intl_clob::AccountTradeSide::Sell,
    }];
    maker.taker_order_id = "0xother".into();
    for history in [
        vec![maker],
        vec![exact_taker_trade(&db, attempt, Decimal::ONE).await],
    ] {
        assert!(delayed_fak::resolve_isolated_fak(
            &db,
            &UnfilteredHistory(history),
            1,
            attempt,
            Utc::now(),
            true
        )
        .await
        .is_err());
    }
    let dry = delayed_fak::resolve_isolated_fak(
        &db,
        &UnfilteredHistory(Vec::new()),
        1,
        attempt,
        Utc::now(),
        false,
    )
    .await
    .unwrap();
    assert_eq!((dry.filled_qty, dry.outcome), (Decimal::ZERO, None));
    assert_eq!(
        attempt_status(&db, id).await,
        "accepted",
        "a dry run writes nothing"
    );
    let done = delayed_fak::resolve_isolated_fak(
        &db,
        &UnfilteredHistory(Vec::new()),
        1,
        attempt,
        Utc::now(),
        true,
    )
    .await
    .unwrap();
    assert!(done.outcome.is_some());
    assert_eq!(attempt_status(&db, id).await, "finalized");
    let (status, reserved): (String, String) =
        sqlx::query_as("SELECT status,reserved_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "in_progress");
    assert!(reserved.parse::<Decimal>().unwrap() > Decimal::ZERO);
    assert!(continuation::scheduled(&db, id).await.unwrap());
    let open: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(open, 0);
    let resolution: String =
        sqlx::query_scalar("SELECT resolution FROM reconciliation_cases WHERE order_attempt_id=?")
            .bind(attempt)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(resolution.starts_with("operator: authenticated trade history"));
}

#[tokio::test]
async fn operator_closes_an_isolated_filled_fak_only_when_history_equals_ws_members() {
    let (db, id, attempt) = isolated_delayed_fak(true).await;
    let mut unconfirmed = exact_taker_trade(&db, attempt, Decimal::from(2)).await;
    unconfirmed.status = crate::venue::intl_clob::AccountTradeStatus::Matched;
    for history in [
        Vec::new(),
        vec![exact_taker_trade(&db, attempt, Decimal::from(3)).await],
        vec![unconfirmed],
    ] {
        assert!(delayed_fak::resolve_isolated_fak(
            &db,
            &UnfilteredHistory(history),
            1,
            attempt,
            Utc::now(),
            true
        )
        .await
        .is_err());
        assert_eq!(attempt_status(&db, id).await, "accepted");
    }
    let done = delayed_fak::resolve_isolated_fak(
        &db,
        &UnfilteredHistory(vec![
            exact_taker_trade(&db, attempt, Decimal::from(2)).await,
        ]),
        1,
        attempt,
        Utc::now(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(
        done.outcome,
        Some(OrchestrateOutcome::Filled {
            filled_qty: Decimal::from(2)
        })
    );
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::from(2));
    let open: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(open, 0);
}

struct GatedEnvelopeVenue {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    receipt: std::sync::Mutex<Option<OrderReceipt>>,
}

impl GatedEnvelopeVenue {
    fn new(receipt: Option<OrderReceipt>) -> Self {
        Self {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            receipt: std::sync::Mutex::new(receipt),
        }
    }
}

impl CopyExecution for GatedEnvelopeVenue {
    async fn position_for_token_strict(&self, _: &str) -> Result<Decimal, String> {
        panic!("no position query")
    }
    async fn order_for_receipt(&self, _: &OrderId) -> Result<VenueOrderState, String> {
        panic!("no order query")
    }
    async fn query_prepared_envelope(
        &self,
        _: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(self.receipt.lock().unwrap().clone())
    }
    async fn submit_exact_envelope(
        &self,
        _: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        panic!("no submission")
    }
    async fn query_delayed_fak(
        &self,
        _: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        panic!("no delayed fak query")
    }
}

async fn superseded_fak_with_live_gtd_fixture() -> (TestDb, i64, i64, i64) {
    use crate::copytrading::user_feedback as feed;
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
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
    let fak = load_latest_attempt(&db, id).await.unwrap().unwrap();
    let mut gtd: serde_json::Value = serde_json::to_value(&fak.envelope).unwrap();
    gtd["order_type"] = "GTD".into();
    gtd["post_only"] = true.into();
    gtd["expected_taker_order_id"] = "synthetic-gtd-live".into();
    gtd["expires_at"] = (Utc::now() + chrono::Duration::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        .into();
    let gtd_attempt: i64 = sqlx::query_scalar(
        "INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,submission_started_at,venue_order_id) \
         VALUES(?,2,?,'accepted','5',strftime('%Y-%m-%dT%H:%M:%fZ','now'),'synthetic-gtd-live') RETURNING id",
    )
    .bind(id)
    .bind(gtd.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE copy_intents SET status='in_progress' WHERE id=?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    feed::schedule_repair(&db, 1).await.unwrap();
    sqlx::query("UPDATE user_feedback_rechecks SET next_check_ms=? WHERE attempt_id=?")
        .bind(i64::MAX)
        .bind(gtd_attempt)
        .execute(&db.pool)
        .await
        .unwrap();
    (db, id, fak.id, gtd_attempt)
}

#[tokio::test]
async fn terminal_recheck_does_not_hold_intent_ownership_across_rest_query() {
    use crate::copytrading::user_feedback as feed;
    let (db, id, fak_attempt, _) = superseded_fak_with_live_gtd_fixture().await;
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    let venue = GatedEnvelopeVenue::new(None);
    let repair = feed::repair_one(&db, 1, &registry, &venue);
    tokio::pin!(repair);
    tokio::select! {
        result = &mut repair => panic!("repair finished before REST released: {result:?}"),
        _ = venue.entered.notified() => {}
    }
    // Live GTD poll/reprice on the same intent must be able to claim ownership
    // while the superseded FAK's REST recheck is in flight.
    let live_owner = registry
        .try_claim_intent(id)
        .expect("superseded terminal recheck must not hold IntentOwner during REST lookup");
    venue.release.notify_one();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut repair)
            .await
            .expect("clean terminal recheck must finish without waiting for IntentOwner")
            .unwrap()
    );
    drop(live_owner);
    let pending: bool = sqlx::query_scalar(
        "SELECT generation>checked_generation FROM user_feedback_rechecks WHERE attempt_id=?",
    )
    .bind(fak_attempt)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(!pending, "clean recheck must advance checked_generation");
    let cases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(cases, 0);
}

#[tokio::test]
async fn terminal_recheck_conflict_waits_for_intent_ownership_and_retries_without_dropping() {
    use crate::copytrading::user_feedback as feed;
    let (db, id, fak_attempt, _) = superseded_fak_with_live_gtd_fixture().await;
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    let conflict =
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::from(2))
            .unwrap();
    let venue = GatedEnvelopeVenue::new(Some(conflict));
    let repair = feed::repair_one(&db, 1, &registry, &venue);
    tokio::pin!(repair);
    tokio::select! {
        result = &mut repair => panic!("repair finished before REST released: {result:?}"),
        _ = venue.entered.notified() => {}
    }
    let live_owner = registry
        .try_claim_intent(id)
        .expect("live attempt must be able to claim ownership during REST lookup");
    venue.release.notify_one();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut repair)
            .await
            .expect("conflict deferral must not block waiting for live owner")
            .unwrap()
    );
    // Deferred because live_owner held the intent: contradiction must remain pending.
    let pending: bool = sqlx::query_scalar(
        "SELECT generation>checked_generation FROM user_feedback_rechecks WHERE attempt_id=?",
    )
    .bind(fak_attempt)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        pending,
        "deferred conflict must keep recheck generation pending"
    );
    let cases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        cases, 0,
        "must not write reconciliation case without IntentOwner"
    );

    // Once the live owner finishes, the retry records the superseded-attempt case.
    drop(live_owner);
    sqlx::query("UPDATE user_feedback_rechecks SET next_check_ms=0 WHERE attempt_id=?")
        .bind(fak_attempt)
        .execute(&db.pool)
        .await
        .unwrap();
    let retry = feed::repair_one(&db, 1, &registry, &venue);
    tokio::pin!(retry);
    tokio::select! {
        result = &mut retry => panic!("retry finished before REST released: {result:?}"),
        _ = venue.entered.notified() => {}
    }
    venue.release.notify_one();
    assert!(retry.await.unwrap());
    let case_attempt: i64 = sqlx::query_scalar(
        "SELECT order_attempt_id FROM reconciliation_cases WHERE intent_id=? AND resolved_at IS NULL",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(case_attempt, fak_attempt);
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(intent_status, "in_progress");
    let pending_after: bool = sqlx::query_scalar(
        "SELECT generation>checked_generation FROM user_feedback_rechecks WHERE attempt_id=?",
    )
    .bind(fak_attempt)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(!pending_after);
}

#[tokio::test]
async fn repair_one_acknowledges_generation_when_fak_ws_terminal_closes_locally() {
    use crate::copytrading::user_feedback as feed;
    let (db, _id, attempt, venue) = pending_match_fixture().await;
    ws_events(&db, attempt, "2", true).await;
    feed::apply_pending(&db, 1).await.unwrap();
    let registry = std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::new());
    assert!(feed::repair_one(&db, 1, &registry, &venue).await.unwrap());
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=?")
        .bind(attempt)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "finalized");
    let pending: bool = sqlx::query_scalar(
        "SELECT generation>checked_generation FROM user_feedback_rechecks WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        !pending,
        "local WS-terminal close in repair_one must acknowledge the recheck generation"
    );
}

/// PERF-11: a repair returns its read-only lookup permit as soon as the venue
/// lookup returns, before it waits for a token that is busy submitting.
#[tokio::test]
async fn repair_returns_its_lookup_permit_before_waiting_for_a_busy_token() {
    use crate::{copytrading::user_feedback as feed, venue::user_stream::TradeState};
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::from(2));
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Delayed("accepted".into()));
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
    let event = stream_event(&db, id, TradeState::Confirmed).await;
    feed::enqueue(&db, 1, &[event]).await.unwrap();
    feed::apply_pending(&db, 1).await.unwrap();
    *venue.query_receipt_result.lock().unwrap() = Some(Ok(Some(
        OrderReceipt::from_fak_buy_shares(Decimal::from(5), Decimal::from(5), Decimal::ZERO)
            .unwrap(),
    )));
    let registry =
        std::sync::Arc::new(crate::copytrading::registry::ExecutionRegistry::with_query_limit(1));
    let token: String = sqlx::query_scalar("SELECT token_id FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let held = registry.token_guard(1, &token).lock_owned().await;
    let repair = feed::repair_one(&db, 1, &registry, &venue);
    tokio::pin!(repair);
    let mut permit_returned = false;
    for _ in 0..400 {
        tokio::select! {
            biased;
            result = &mut repair => panic!("repair finished while its token was held: {result:?}"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
        }
        if let Some(permit) = registry.try_claim_repair_query() {
            drop(permit);
            permit_returned = true;
            break;
        }
    }
    assert!(
        permit_returned,
        "a repair parked on a busy token must not hold the lookup budget"
    );
    drop(held);
    assert!(repair.await.unwrap());
}
