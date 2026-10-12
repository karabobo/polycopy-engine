//! Concurrent-execution integration harness (`tests/concurrent_execution.rs`).
//!
//! Every test in this file drives the **production** runner
//! (`polycopy_engine::copytrading::runner`), not a re-implementation of its
//! decision helpers, and every venue call is a synthetic in-process fake
//! (`tests/common/mod.rs`). No test can reach a network or place a real
//! order, and every identifier is synthetic.
//!
//! Tests are grouped by module prefix so a stage can be run on its own:
//!
//! ```text
//! runner_    S1  the extracted runner performs the same work in one lane
//! funds_     S2  atomic funding admission and the balance-snapshot protocol
//! lanes_     S3  shard dispatch, unique ownership, bounded queues
//! lifecycle_ S4  GTD query scheduling, circuit breaker, shutdown, panic
//! timing_    S5  BUY/SELL latency attribution and wait-source breakdown
//! recovery_  S6  crash/restart and replay of in-flight work
//! load_      S6  serial vs parallel comparison under an identical world
//! schedule_  S7  lane-schedule change and rollback gates
//! ```

#![cfg(all(feature = "copy_run", feature = "execute"))]

mod common;

use std::{sync::Arc, time::Duration};

use common::{dec, seed_account_and_schedule, seed_intent, seed_lot, FakeVenue, VenueScript};
use polycopy_engine::{
    copytrading::runner::{Runner, RunnerSettings, RunnerWakeup},
    venue::execution_contract::Side,
};

// ------------------------------------------------------------------- runner --

/// R01: one lane executes every runnable intent in the same order the old
/// sequential loop did (persisted order within a token, earliest deadline
/// between tokens), and produces exactly one submit per intent.
#[tokio::test]
async fn runner_single_lane_executes_every_queued_intent_in_persisted_order() {
    let pool = common::open_temp_db("runner-order").await;
    seed_account_and_schedule(&pool, 1).await;
    let first = seed_intent(&pool, "900001", Side::Buy, "20", "0.50", "runner-a").await;
    let second = seed_intent(&pool, "900002", Side::Buy, "20", "0.50", "runner-b").await;

    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new(
        pool.clone(),
        RunnerSettings::single_lane(1, 100),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let report = runner.run_round().await.expect("round must succeed");
    assert_eq!(report.executed, vec![first, second]);
    assert_eq!(report.remaining_work, 0);
    assert_eq!(log.submit_count(), 2, "one submit per queued intent");
    assert_eq!(
        common::intent_row(&pool, first).await.status,
        "completed",
        "a filled intent reaches its terminal status"
    );
    assert_eq!(common::intent_row(&pool, second).await.status, "completed");
}

/// R02: the durable ledger is the work source. A lost wakeup must not lose
/// work (the rescan still executes it) and a repeated round must not execute
/// it twice.
#[tokio::test]
async fn runner_rescans_a_lost_notification_and_executes_each_intent_once() {
    let pool = common::open_temp_db("runner-rescan").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900003", Side::Buy, "20", "0.50", "rescan-a").await;

    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new(
        pool.clone(),
        RunnerSettings::single_lane(1, 100),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    // No notification is ever delivered: `run_round` is driven directly.
    runner.run_round().await.expect("first round");
    assert_eq!(log.submit_count(), 1, "the queued intent still ran");

    // Repeated rounds with nothing new must not resubmit.
    runner.run_round().await.expect("second round");
    runner.run_round().await.expect("third round");
    assert_eq!(log.submit_count(), 1, "an executed intent is never resubmitted");
    assert_eq!(common::intent_row(&pool, intent).await.status, "completed");
}

/// R01 (SELL): a SELL is sized against its tracked lot, so the runner must
/// carry the sell path through the same lane and reach submit.
#[tokio::test]
async fn runner_executes_a_sell_against_its_tracked_lot() {
    let pool = common::open_temp_db("runner-sell").await;
    seed_account_and_schedule(&pool, 1).await;
    seed_lot(&pool, "900004", "50").await;
    let intent = seed_intent(&pool, "900004", Side::Sell, "20", "0.40", "sell-a").await;

    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new(
        pool.clone(),
        RunnerSettings::single_lane(1, 100),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let report = runner.run_round().await.expect("round");
    assert_eq!(report.executed, vec![intent]);
    assert_eq!(log.submit_count(), 1);
    let row = common::intent_row(&pool, intent).await;
    assert_eq!(row.status, "completed");
    let lot: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '900004'",
    )
    .fetch_one(&pool)
    .await
    .expect("lot row");
    assert!(
        dec(&lot) < dec("50"),
        "a confirmed SELL fill must reduce the attributed lot, got {lot}"
    );
}

/// The runner must ask the wakeup source for the next wait, so a quiescent
/// account does not spin.
#[tokio::test]
async fn runner_waits_on_its_wakeup_source_when_no_work_is_executed() {
    let pool = common::open_temp_db("runner-idle").await;
    seed_account_and_schedule(&pool, 1).await;
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let wakeup = Arc::new(CountingWakeup::default());
    let runner = Runner::with_wakeup(
        pool,
        RunnerSettings::single_lane(1, 100),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        wakeup.clone(),
    );
    let report = runner.run_round().await.expect("round");
    assert!(report.executed.is_empty());
    assert!(!report.skip_wait, "an idle round must wait");
    assert_eq!(log.submit_count(), 0);
    // The round itself never sleeps; the loop does. Drive two loop turns to
    // prove the loop consults the wakeup source exactly once per idle round.
    runner
        .run_rounds(2)
        .await
        .expect("loop turns");
    assert!(
        wakeup.waits.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "each idle round waits on the wakeup source"
    );
}

#[derive(Default)]
struct CountingWakeup {
    waits: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl RunnerWakeup for CountingWakeup {
    fn realtime_connected(&self) -> bool {
        true
    }

    fn realtime_finished(&self) -> bool {
        false
    }

    async fn wait_for_work(&self, _tick: Duration) {
        self.waits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(_tick).await;
    }
}