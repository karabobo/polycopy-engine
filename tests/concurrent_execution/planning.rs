use super::*;
use polycopy_engine::copytrading::{
    orchestrate::StandardSubmitAttemptMarker, runner::SupervisorGate,
};
use sqlx::SqlitePool;
use tokio::sync::Notify;

struct WorkHint(Notify);

impl RunnerWakeup for WorkHint {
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
            tokio::select! {
                _ = self.0.notified() => {},
                _ = tokio::time::sleep(tick) => {},
            }
        })
    }
}

// Persist signals without invoking the planner: the production runner owns it.
async fn signals(pool: &SqlitePool, count: usize, size: &str) {
    let now = chrono::Utc::now().to_rfc3339();
    let mut tx = pool.begin().await.unwrap();
    for index in 0..count {
        sqlx::query("INSERT INTO leader_events (leader_id, canonical_event_key, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) VALUES (1, ?, '0xcond', '980001', 0, 'BUY', ?, '0.50', ?, ?)")
            .bind(format!("planning-signal-{index}"))
            .bind(size).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
}

async fn wait_for_count(pool: &SqlitePool, query: &str, expected: i64) {
    loop {
        let count: i64 = sqlx::query_scalar(query).fetch_one(pool).await.unwrap();
        if count == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn runner_plans_new_signals_while_its_only_lane_is_waiting_for_a_reply() {
    check_busy_planner(true).await;
}

#[tokio::test]
async fn runner_plans_a_lost_hint_via_fallback_while_its_only_lane_is_busy() {
    check_busy_planner(false).await;
}

async fn check_busy_planner(notify: bool) {
    let pool = common::open_temp_db("plan-while-busy").await;
    seed_account_and_schedule(&pool, 1).await;
    sqlx::query("UPDATE leader_policy SET allow_repeated_market_direction=1")
        .execute(&pool)
        .await
        .unwrap();
    seed_intent(&pool, "980001", Side::Buy, "4", "0.50", "planning-first").await;
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut script = VenueScript::new("1000");
    script.submit_started_notify = std::sync::Mutex::new(Some(started.clone()));
    script.submit_park = std::sync::Mutex::new(Some(release.clone()));
    let (venue, log) = FakeVenue::new(script);
    let hint = Arc::new(WorkHint(Notify::new()));
    let gate = Arc::new(SupervisorGate::new());
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        RunnerSettings {
            tick: if notify {
                Duration::from_secs(60)
            } else {
                Duration::from_millis(50)
            },
            ..settings()
        },
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        Arc::new(StandardSubmitAttemptMarker {
            gate: Some(gate.clone()),
        }),
        hint.clone(),
        gate.clone(),
    );
    let task = tokio::spawn(async move { runner.run().await });
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    signals(&pool, 1, "4").await;
    if notify {
        hint.0.notify_one();
    }
    let planned = tokio::time::timeout(
        Duration::from_secs(2),
        wait_for_count(&pool, "SELECT COUNT(*) FROM copy_intents", 2),
    )
    .await;
    let submitted_while_parked = log.live_submits();
    // Drain the already submitted order, but leave the second intent for replay.
    gate.request_stop();
    release.notify_one();
    hint.0.notify_one();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        planned.is_ok(),
        "planning waited for the only lane's HTTP reply or the 60s timer"
    );
    assert_eq!(
        submitted_while_parked, 1,
        "planning must not add same-token submit concurrency"
    );
    *venue.script().submit_park.lock().unwrap() = None;
    let replay = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue,
    );
    replay.run_round().await.unwrap();
    replay.run_round().await.unwrap();
    assert_eq!(
        log.submit_count(),
        2,
        "each durable intent executes once across restart"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM copy_intents WHERE status='completed'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn runner_drains_rejected_planning_backlog_after_one_coalesced_hint() {
    let pool = common::open_temp_db("planning-backlog").await;
    seed_account_and_schedule(&pool, 1).await;
    signals(&pool, 513, "0.1").await;
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let hint = Arc::new(WorkHint(Notify::new()));
    // Repeated hints collapse to one permit. No future notification will arrive.
    for _ in 0..513 {
        hint.0.notify_one();
    }
    let gate = Arc::new(SupervisorGate::new());
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        RunnerSettings {
            tick: Duration::from_secs(60),
            ..settings()
        },
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        Arc::new(StandardSubmitAttemptMarker {
            gate: Some(gate.clone()),
        }),
        hint.clone(),
        gate.clone(),
    );
    let task = tokio::spawn(async move { runner.run().await });
    let drained = tokio::time::timeout(
        Duration::from_secs(4),
        wait_for_count(
            &pool,
            "SELECT COUNT(*) FROM copy_intents WHERE status='rejected'",
            513,
        ),
    )
    .await;
    gate.request_stop();
    hint.0.notify_one();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        drained.is_ok(),
        "durable backlog must continue without more hints or successful executions"
    );
    let (cursor, last): (i64, i64) = sqlx::query_as("SELECT last_event_id, (SELECT MAX(id) FROM leader_events) FROM planner_cursor WHERE account_id=1")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(cursor, last);
    assert_eq!(log.submit_count(), 0);
    let replay = Runner::new_standard(
        pool,
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue,
    );
    replay.run_round().await.unwrap();
    assert_eq!(log.submit_count(), 0);
}

#[tokio::test]
async fn runner_refills_ready_work_before_draining_a_new_signal_burst() {
    let pool = common::open_temp_db("planning-ready-first").await;
    seed_account_and_schedule(&pool, 1).await;
    let first = seed_intent(&pool, "980002", Side::Buy, "4", "0.50", "already-ready").await;
    // Observe how much planning has finished when execution claims the ready intent.
    sqlx::raw_sql(
        "CREATE TABLE planning_at_claim (n INTEGER NOT NULL); \
        CREATE TRIGGER observe_ready_claim AFTER UPDATE OF status ON copy_intents \
        WHEN OLD.status='pending' AND NEW.status='in_progress' \
        BEGIN INSERT INTO planning_at_claim SELECT COUNT(*) FROM copy_intents; END;",
    )
    .execute(&pool)
    .await
    .unwrap();
    signals(&pool, 257, "0.1").await;
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let hint = Arc::new(WorkHint(Notify::new()));
    let gate = Arc::new(SupervisorGate::new());
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        RunnerSettings {
            tick: Duration::from_secs(60),
            ..settings()
        },
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        Arc::new(StandardSubmitAttemptMarker {
            gate: Some(gate.clone()),
        }),
        hint.clone(),
        gate.clone(),
    );
    let task = tokio::spawn(async move { runner.run().await });
    let drained = tokio::time::timeout(Duration::from_secs(4), async {
        wait_for_count(
            &pool,
            "SELECT COUNT(*) FROM copy_intents WHERE status='rejected'",
            257,
        )
        .await;
        wait_for_count(
            &pool,
            "SELECT COUNT(*) FROM copy_intents WHERE status='completed'",
            1,
        )
        .await;
    })
    .await;
    gate.request_stop();
    hint.0.notify_one();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(drained.is_ok());
    let count: i64 = sqlx::query_scalar("SELECT MIN(n) FROM planning_at_claim")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        count <= 17,
        "ready execution was delayed behind {count} planned intents"
    );
    assert_eq!(log.submit_count(), 1);
    assert_eq!(common::intent_row(&pool, first).await.status, "completed");
}

#[tokio::test]
async fn runner_stops_planning_between_slices_and_recovers_the_durable_remainder() {
    let pool = common::open_temp_db("planning-stop-recover").await;
    seed_account_and_schedule(&pool, 1).await;
    signals(&pool, 65, "0.1").await;
    // Fault injection: latch the durable pause during the first event transaction.
    sqlx::raw_sql(
        "CREATE TRIGGER pause_during_planning AFTER INSERT ON copy_intents \
        WHEN NEW.event_id=1 BEGIN INSERT INTO persistent_execution_fuse \
        (account_id, paused_at, reason, actor_source) VALUES (1, \
        strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'synthetic pause', 'test'); END;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    assert!(tokio::time::timeout(Duration::from_secs(3), runner.run())
        .await
        .unwrap()
        .is_err());
    let planned: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        (1..=16).contains(&planned),
        "pause must stop at the slice boundary, got {planned}"
    );
    assert_eq!(log.submit_count(), 0);
    // A new scheduler does not require the lost in-memory backlog flag.
    polycopy_engine::copytrading::persistent::resume_fuse(&pool, 1, "synthetic recovery")
        .await
        .unwrap();
    let replay = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue,
    );
    tokio::time::timeout(Duration::from_secs(3), replay.run_rounds(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM copy_intents WHERE status='rejected'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        65
    );
    assert_eq!(log.submit_count(), 0);
}

#[tokio::test]
async fn runner_drains_an_in_flight_receipt_before_returning_a_planning_error() {
    let pool = common::open_temp_db("planning-error-drain").await;
    seed_account_and_schedule(&pool, 1).await;
    let first = seed_intent(&pool, "980001", Side::Buy, "4", "0.50", "before-plan-error").await;
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut script = VenueScript::new("1000");
    script.submit_started_notify = std::sync::Mutex::new(Some(started.clone()));
    script.submit_park = std::sync::Mutex::new(Some(release.clone()));
    let (venue, log) = FakeVenue::new(script);
    let hint = Arc::new(WorkHint(Notify::new()));
    let gate = Arc::new(SupervisorGate::new());
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue,
        Arc::new(StandardSubmitAttemptMarker {
            gate: Some(gate.clone()),
        }),
        hint.clone(),
        gate.clone(),
    );
    let task = tokio::spawn(async move { runner.run().await });
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    signals(&pool, 1, "invalid-decimal").await;
    hint.0.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while gate.admission_is_open() && !task.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let exited_before_receipt = task.is_finished();
    let closed = !gate.admission_is_open();
    release.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !exited_before_receipt,
        "planner error discarded the in-flight scheduler owner"
    );
    assert!(closed);
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("leader_events.size"));
    assert_eq!(common::intent_row(&pool, first).await.status, "completed");
    assert_eq!(log.submit_count(), 1);
}

#[tokio::test]
async fn runner_discovers_due_gtd_work_even_when_the_hot_lane_remains_full() {
    let pool = common::open_temp_db("planning-gtd-discovery").await;
    seed_account_and_schedule(&pool, 1).await;
    seed_intent(&pool, "980001", Side::Buy, "4", "0.50", "parked-hot").await;
    let resting = common::seed_intent_in_condition(
        &pool,
        "980002",
        Side::Buy,
        "10",
        "0.50",
        "later-resting",
        "other-market",
    )
    .await;
    sqlx::query("UPDATE copy_intents SET status='cancelled' WHERE id=?")
        .bind(resting)
        .execute(&pool)
        .await
        .unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut script = VenueScript::new("1000");
    script.submit_started_notify = std::sync::Mutex::new(Some(started.clone()));
    script.submit_park = std::sync::Mutex::new(Some(release.clone()));
    script.resting_status = "matched".to_owned();
    *script.resting_matched.lock().unwrap() = dec("2");
    let (venue, log) = FakeVenue::new(script);
    let hint = Arc::new(WorkHint(Notify::new()));
    let gate = Arc::new(SupervisorGate::new());
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue,
        Arc::new(StandardSubmitAttemptMarker {
            gate: Some(gate.clone()),
        }),
        hint.clone(),
        gate.clone(),
    );
    let task = tokio::spawn(async move { runner.run().await });
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    // Introduce pollable durable work after the hot lane and first selection are busy.
    common::make_maker_only_and_resting(&pool, resting).await;
    hint.0.notify_one();
    let polled = tokio::time::timeout(
        Duration::from_secs(2),
        wait_for_count(
            &pool,
            "SELECT COUNT(*) FROM copy_intents WHERE status='completed'",
            1,
        ),
    )
    .await;
    let hot_still_in_flight = log.live_submits();
    gate.request_stop();
    release.notify_one();
    hint.0.notify_one();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        polled.is_ok(),
        "GTD discovery incorrectly depended on free hot capacity"
    );
    assert_eq!(hot_still_in_flight, 1);
    assert_eq!(common::intent_row(&pool, resting).await.status, "completed");
    assert_eq!(
        log.submit_count(),
        1,
        "accepted GTD work must not be resubmitted"
    );
}
