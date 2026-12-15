#![cfg(feature = "persistent")]
mod common;
use common::{seed_account_and_schedule, seed_intent_in_condition};
use polycopy_engine::{
    copytrading::orchestrate::list_runnable_intents_by_phase, venue::execution_contract::Side,
};
use sqlx::SqlitePool;

async fn pair(side: Side, other_market: bool) -> (SqlitePool, i64, i64) {
    let pool = common::open_temp_db("dispatch-dependency").await;
    seed_account_and_schedule(&pool, 1).await;
    sqlx::query("UPDATE leader_policy SET allow_repeated_market_direction=1")
        .execute(&pool)
        .await
        .unwrap();
    let a =
        seed_intent_in_condition(&pool, "900001", Side::Buy, "10", "0.5", "first", "market").await;
    let b = seed_intent_in_condition(
        &pool,
        if other_market { "900002" } else { "900001" },
        side,
        "10",
        "0.5",
        "second",
        "market",
    )
    .await;
    sqlx::query("UPDATE copy_intents SET status='in_progress',reserved_qty='10' WHERE id=?")
        .bind(a)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty,submission_started_at) VALUES(?,1,'{\"order_type\":\"FAK\"}','accepted','10',strftime('%Y-%m-%dT%H:%M:%fZ','now'))").bind(a).execute(&pool).await.unwrap();
    (pool, a, b)
}
async fn matched(pool: &SqlitePool) {
    sqlx::query("INSERT INTO order_execution_state(attempt_id,execution_state,settlement_state,matched_qty,source,updated_at) SELECT id,'matched','pending','10','http',strftime('%Y-%m-%dT%H:%M:%fZ','now') FROM order_attempts").execute(pool).await.unwrap();
}
#[tokio::test]
async fn e_unknown_same_token_waits_but_matched_buy_does_not_wait_for_settlement() {
    let (pool, _, b) = pair(Side::Buy, false).await;
    let (_, hot) = list_runnable_intents_by_phase(&pool, 1).await.unwrap();
    assert!(
        !hot.contains(&b),
        "unknown first execution blocks a new same-token submit"
    );
    matched(&pool).await;
    assert!(list_runnable_intents_by_phase(&pool, 1)
        .await
        .unwrap()
        .1
        .contains(&b));
    let lots: i64 = sqlx::query_scalar("SELECT count(*) FROM position_lots")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        lots, 0,
        "dispatch does not turn matched quantity into inventory"
    );
}
#[tokio::test]
async fn e_sell_waits_for_inventory_but_can_use_already_confirmed_lots() {
    let (pool, _, b) = pair(Side::Sell, false).await;
    matched(&pool).await;
    assert!(!list_runnable_intents_by_phase(&pool, 1)
        .await
        .unwrap()
        .1
        .contains(&b));
    sqlx::query(
        "INSERT INTO position_lots(account_id,leader_id,token_id,qty) VALUES(1,1,'900001','10')",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(list_runnable_intents_by_phase(&pool, 1)
        .await
        .unwrap()
        .1
        .contains(&b));
}
#[tokio::test]
async fn e_unrelated_token_proceeds_but_market_balancing_waits_for_prior_buy() {
    let (pool, _, b) = pair(Side::Buy, true).await;
    assert!(list_runnable_intents_by_phase(&pool, 1)
        .await
        .unwrap()
        .1
        .contains(&b));
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.balance_within_market',json('true')) WHERE id=?").bind(b).execute(&pool).await.unwrap();
    assert!(!list_runnable_intents_by_phase(&pool, 1)
        .await
        .unwrap()
        .1
        .contains(&b));
}

#[tokio::test]
async fn e_cash_wait_keeps_original_deadline_and_does_not_reserve_twice() {
    use common::{dec, FakeVenue, VenueScript};
    use polycopy_engine::copytrading::{
        orchestrate::{execute_one_intent, OrchestrateOutcome},
        venue_cash_cache,
    };
    let pool = common::open_temp_db("pending-cash").await;
    seed_account_and_schedule(&pool, 1).await;
    common::set_fixed_share_policy(&pool, "10").await;
    sqlx::query("UPDATE accounts SET venue_cash_cache_enabled=1 WHERE id=1")
        .execute(&pool)
        .await
        .unwrap();
    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    venue_cash_cache::adopt_snapshot(
        &pool,
        1,
        &request,
        dec("6"),
        dec("6"),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    let a = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.5",
        "cash-a",
        "market-a",
    )
    .await;
    let b = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.5",
        "cash-b",
        "market-b",
    )
    .await;
    let script = VenueScript::new("1000");
    *script.submit_delayed_once.lock().unwrap() = true;
    let (venue, log) = FakeVenue::new(script);
    assert_eq!(
        execute_one_intent(
            &pool,
            venue.as_ref(),
            venue.as_ref(),
            venue.as_ref(),
            venue.as_ref(),
            a,
            chrono::Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    let deadline: String =
        sqlx::query_scalar("SELECT decision_deadline_at FROM copy_intents WHERE id=?")
            .bind(b)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        execute_one_intent(
            &pool,
            venue.as_ref(),
            venue.as_ref(),
            venue.as_ref(),
            venue.as_ref(),
            b,
            chrono::Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::NotAdmitted
    );
    assert_eq!(
        log.submit_arrivals
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    let row: (String, String, String) = sqlx::query_as(
        "SELECT status,reserved_qty,decision_deadline_at FROM copy_intents WHERE id=?",
    )
    .bind(b)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row, ("in_progress".into(), "0".into(), deadline));
    // Waiting never refreshes a signal deadline. A later pass closes it normally.
    sqlx::query("UPDATE copy_intents SET decision_deadline_at='2020-01-01T00:00:00Z' WHERE id=?")
        .bind(b)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        execute_one_intent(
            &pool,
            venue.as_ref(),
            venue.as_ref(),
            venue.as_ref(),
            venue.as_ref(),
            b,
            chrono::Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Expired
    );
    assert_eq!(
        log.submit_arrivals
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn e_runner_and_feedback_repair_each_respect_their_query_budget() {
    use common::{dec, FakeVenue, VenueScript};
    use polycopy_engine::copytrading::{
        runner::{Runner, RunnerSettings},
        user_feedback,
    };
    let pool = common::open_temp_db("shared-query-budget").await;
    seed_account_and_schedule(&pool, 1).await;
    let id =
        seed_intent_in_condition(&pool, "900001", Side::Buy, "10", "0.5", "poll", "market").await;
    common::make_maker_only_and_resting(&pool, id).await;
    sqlx::query("INSERT INTO user_feedback_rechecks(attempt_id) SELECT id FROM order_attempts")
        .execute(&pool)
        .await
        .unwrap();
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let settings = RunnerSettings {
        max_gtd_queries: 1,
        ..RunnerSettings::single_lane(1, dec("100")).with_allowed_leaders(common::allowed_leaders())
    };
    let runner = Runner::new_standard(
        pool.clone(),
        settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let registry = runner.registry();
    // PERF-11: polling and feedback repair have separate budgets; exhaust both.
    let permit = (
        registry.try_claim_query().unwrap(),
        registry.try_claim_repair_query().unwrap(),
    );
    runner.run_round().await.unwrap();
    assert!(
        !user_feedback::repair_one(&pool, 1, &registry, venue.as_ref())
            .await
            .unwrap()
    );
    assert_eq!(
        log.order_lookups.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    drop(permit);
    sqlx::query("CREATE TRIGGER fail_feedback BEFORE INSERT ON order_execution_state BEGIN SELECT RAISE(ABORT,'injected apply failure'); END").execute(&pool).await.unwrap();
    assert!(
        user_feedback::repair_one(&pool, 1, &registry, venue.as_ref())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(20),
            registry.wait_for_commit()
        )
        .await
        .is_err(),
        "rolled-back apply must not wake dispatch"
    );
    sqlx::query("DROP TRIGGER fail_feedback")
        .execute(&pool)
        .await
        .unwrap();
    let next_check: i64 = sqlx::query_scalar("SELECT next_check_ms FROM user_feedback_rechecks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(next_check > chrono::Utc::now().timestamp_millis());
    // Advance the queue clock without waiting for the real retry cooldown.
    sqlx::query("UPDATE user_feedback_rechecks SET next_check_ms=0")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        user_feedback::repair_one(&pool, 1, &registry, venue.as_ref())
            .await
            .unwrap()
    );
    assert_eq!(
        log.order_lookups.load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    // repair_one wakes after the guarded apply, even without an ingest event.
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        registry.wait_for_commit(),
    )
    .await
    .unwrap();
    assert!(!registry.owns_intent(id));
    runner.run_round().await.unwrap();
    assert_eq!(
        log.order_lookups.load(std::sync::atomic::Ordering::SeqCst),
        3
    );
}

#[tokio::test]
async fn e_commit_wakes_idle_dispatch_without_an_ingest_signal() {
    use common::{dec, FakeVenue, VenueScript};
    use polycopy_engine::copytrading::{
        orchestrate::StandardSubmitAttemptMarker,
        runner::{Runner, RunnerSettings, RunnerWakeup, SupervisorGate},
    };
    use std::{sync::Arc, time::Duration};
    struct IdleWakeup(tokio::sync::Notify);
    impl RunnerWakeup for IdleWakeup {
        fn execution_available(&self) -> bool {
            true
        }
        fn ingestion_finished(&self) -> bool {
            false
        }
        fn wait_for_work(
            &self,
            tick: Duration,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                self.0.notify_one();
                tokio::time::sleep(tick).await;
            })
        }
    }
    let pool = common::open_temp_db("idle-commit-wakeup").await;
    seed_account_and_schedule(&pool, 1).await;
    let started = Arc::new(tokio::sync::Notify::new());
    let script = VenueScript::new("1000");
    *script.submit_started_notify.lock().unwrap() = Some(started.clone());
    let (venue, _) = FakeVenue::new(script);
    let wakeup = Arc::new(IdleWakeup(tokio::sync::Notify::new()));
    let gate = Arc::new(SupervisorGate::new());
    let settings = RunnerSettings {
        tick: Duration::from_secs(60),
        ..RunnerSettings::single_lane(1, dec("100")).with_allowed_leaders(common::allowed_leaders())
    };
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        Arc::new(StandardSubmitAttemptMarker {
            gate: Some(gate.clone()),
        }),
        wakeup.clone(),
        gate.clone(),
    );
    let registry = runner.registry();
    let mut task = tokio::spawn(async move { runner.run_with_observer(|_| {}).await });
    tokio::time::timeout(Duration::from_secs(3), wakeup.0.notified())
        .await
        .unwrap();
    seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.5",
        "idle-new",
        "market",
    )
    .await;
    registry.notify_committed();
    let dispatched = tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .is_ok();
    gate.request_stop();
    registry.notify_committed();
    let stopped = tokio::time::timeout(Duration::from_secs(3), &mut task).await;
    task.abort();
    stopped.unwrap().unwrap().unwrap();
    assert!(
        dispatched,
        "committed work must not wait for the 60-second fallback timer"
    );
}

#[tokio::test]
async fn pr43_ws_match_advances_repeated_buy_without_settlement_and_failed_stays_blocked() {
    use polycopy_engine::{
        copytrading::user_feedback,
        venue::user_stream::{EventKind, TradeState, UserEvent},
    };
    for identity_conflict in [false, true] {
        let (pool, a, b) = pair(Side::Buy, false).await;
        let raw=serde_json::json!({"token_id":"900001","side":"BUY","price":"0.5","size":"10","buy_budget_usdc":"5","buy_shares_exact":true,"salt":1,"order_type":"FAK","expected_taker_order_id":"synthetic-ws-order","signed_order_json":"{}"}).to_string();
        sqlx::query("UPDATE order_attempts SET envelope_json=? WHERE intent_id=?")
            .bind(raw)
            .bind(a)
            .execute(&pool)
            .await
            .unwrap();
        assert!(!list_runnable_intents_by_phase(&pool, 1)
            .await
            .unwrap()
            .1
            .contains(&b));
        let mut event = UserEvent {
            order_id: "synthetic-ws-order".into(),
            market: "market".into(),
            token: "900001".into(),
            side: "BUY".into(),
            price: common::dec("0.5"),
            event: EventKind::Trade {
                trade_id: "synthetic-trade".into(),
                state: TradeState::Matched,
                quantity: common::dec("2"),
            },
        };
        user_feedback::enqueue(&pool, 1, &[event.clone()])
            .await
            .unwrap();
        user_feedback::apply_pending(&pool, 1).await.unwrap();
        assert!(
            list_runnable_intents_by_phase(&pool, 1)
                .await
                .unwrap()
                .1
                .contains(&b),
            "validated WS match is execution evidence even while REST settlement is pending"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM position_lots")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        let held: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
            .bind(a)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(held, "10");
        if identity_conflict {
            // A prepared continuation has its own finalized predecessor, which
            // excludes it from fresh-work selection but must not bypass the marker.
            sqlx::query("INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty) VALUES(?,1,'{}','finalized','10')")
                .bind(b)
                .execute(&pool)
                .await
                .unwrap();
        }
        // Simulate preparation after dispatch but before a failed WS delivery.
        let prepared: i64 = sqlx::query_scalar(
            "INSERT INTO order_attempts(intent_id,attempt_number,envelope_json,status,requested_qty)
             VALUES(?,?,'{}','prepared','10') RETURNING id",
        )
        .bind(b)
        .bind(if identity_conflict { 2 } else { 1 })
        .fetch_one(&pool)
        .await
        .unwrap();
        if let EventKind::Trade {
            state, quantity, ..
        } = &mut event.event
        {
            if identity_conflict {
                *state = TradeState::Confirmed;
                *quantity = common::dec("3");
            } else {
                *state = TradeState::Failed;
            }
        }
        user_feedback::enqueue(&pool, 1, &[event]).await.unwrap();
        use polycopy_engine::copytrading::reconcile::{mark_attempt_submitting, ReconcileError};
        assert!(matches!(
            mark_attempt_submitting(&pool, b, prepared, chrono::Utc::now()).await,
            Err(ReconcileError::Database(message)) if message.contains("execution evidence requires a wait")
        ));
        let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=?")
            .bind(prepared)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "prepared");
        user_feedback::apply_pending(&pool, 1).await.unwrap();
        assert!(matches!(
            mark_attempt_submitting(&pool, b, prepared, chrono::Utc::now()).await,
            Err(ReconcileError::Database(message)) if message.contains("execution evidence requires a wait")
        ));
        if !identity_conflict {
            assert!(!list_runnable_intents_by_phase(&pool, 1)
                .await
                .unwrap()
                .1
                .contains(&b));
        }
    }
}
