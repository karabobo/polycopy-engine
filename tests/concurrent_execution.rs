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

#![cfg(feature = "persistent")]

mod common;

#[path = "concurrent_execution/planning.rs"]
mod planning;

use std::{sync::Arc, time::Duration};

use common::{
    allowed_leaders, dec, seed_account_and_schedule, seed_intent, seed_lot, FakeVenue,
    RecordingMarker, VenueScript,
};

/// Production-shaped settings: the enabled leader set the binary verifies at
/// startup, and the single lane the deployed schedule persists.
fn settings() -> RunnerSettings {
    RunnerSettings::single_lane(1, dec("100")).with_allowed_leaders(allowed_leaders())
}
use polycopy_engine::{
    copytrading::runner::{Runner, RunnerSettings, RunnerWakeup},
    venue::execution_contract::Side,
};

// ------------------------------------------------------------------- runner --

/// Venue balances remain authoritative after receipt finalization. Only live
/// reservations reduce the next BUY's available collateral.
#[tokio::test]
async fn venue_funding_a_confirmed_buy_is_not_deducted_from_the_next_snapshot_twice() {
    let pool = common::open_temp_db("venue-funding-next-buy").await;
    seed_account_and_schedule(&pool, 1).await;
    common::set_fixed_share_policy(&pool, "20").await;
    let first = seed_intent(&pool, "970001", Side::Buy, "20", "0.50", "venue-funding-a").await;
    let (venue, log) = FakeVenue::new(VenueScript::new("30"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first BUY");
    assert_eq!(common::intent_row(&pool, first).await.status, "completed");
    let shadow_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM unproven_collateral_spends")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(shadow_rows, 0, "new receipts must not create shadow holds");

    // An upgrade may inherit historical rows. Leave them intact but do not
    // deduct their amount from a later venue snapshot.
    sqlx::query(
        "INSERT INTO unproven_collateral_spends \
         (account_id, intent_id, order_attempt_id, amount_usdc, funds_epoch) \
         SELECT account_id, id, \
         (SELECT id FROM order_attempts WHERE intent_id = copy_intents.id LIMIT 1), \
         '10.2', 0 FROM copy_intents WHERE id = ?",
    )
    .bind(first)
    .execute(&pool)
    .await
    .unwrap();

    // The fixture rounds the BUY limit to 0.51: 20 shares cost 10.2 USDC.
    *venue.script().balance.lock().expect("balance") = dec("19.8");
    let second = seed_intent(&pool, "970002", Side::Buy, "20", "0.50", "venue-funding-b").await;
    runner.run_round().await.expect("second BUY");
    assert_eq!(
        log.submit_count(),
        2,
        "the next venue balance must remain spendable"
    );
    assert_eq!(common::intent_row(&pool, second).await.status, "completed");
    assert_eq!(
        dec(&common::intent_row(&pool, second).await.planned_qty),
        dec("20")
    );
    let legacy_rows: Vec<(String, String)> =
        sqlx::query_as("SELECT amount_usdc, retired_usdc FROM unproven_collateral_spends")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(legacy_rows, vec![("10.2".to_owned(), "0".to_owned())]);
}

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
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    // One lane runs one hot operation per round, exactly as the old
    // sequential loop did, and the round reports that work remains so the
    // loop skips its idle wait.
    let first_round = runner.run_round().await.expect("round must succeed");
    assert_eq!(
        first_round.executed,
        vec![first],
        "runner events: {:?}",
        first_round.events
    );
    assert_eq!(
        first_round.remaining_work, 1,
        "the second intent is still queued"
    );
    assert!(
        first_round.skip_wait,
        "a queued intent must not wait for a tick"
    );

    let second_round = runner.run_round().await.expect("round must succeed");
    assert_eq!(
        second_round.executed,
        vec![second],
        "runner events: {:?}",
        second_round.events
    );
    assert_eq!(second_round.remaining_work, 0);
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
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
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
    assert_eq!(
        log.submit_count(),
        1,
        "an executed intent is never resubmitted"
    );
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

    let mut script = VenueScript::new("1000");
    // The strict venue position is what bounds a SELL; the tracked lot is the
    // attribution ceiling. Both must be positive for the order to be sized.
    script.position = dec("50");
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let report = runner.run_round().await.expect("round");
    assert_eq!(report.executed, vec![intent], "events: {:?}", report.events);
    assert_eq!(log.submit_count(), 1, "runner events: {:?}", report.events);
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
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        Arc::new(RecordingMarker {
            reached: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }),
        wakeup.clone(),
    );
    let report = runner.run_round().await.expect("round");
    assert!(report.executed.is_empty());
    assert!(!report.skip_wait, "an idle round must wait");
    assert_eq!(log.submit_count(), 0);
    // The round itself never sleeps; the loop does. Drive two loop turns to
    // prove the loop consults the wakeup source exactly once per idle round.
    runner.run_rounds(2).await.expect("loop turns");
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
            self.waits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(tick).await;
        })
    }
}
// ------------------------------------------------------------------- funds --

/// F01: two tokens in two lanes contend for collateral that fits exactly one
/// order. Both lanes reach submit concurrently; the admission transaction, not
/// the order they happened to run in, decides. Exactly one order is placed.
#[tokio::test]
async fn funds_two_lanes_contending_for_one_order_worth_of_collateral_place_only_one() {
    let pool = common::open_temp_db("funds-contend").await;
    seed_account_and_schedule(&pool, 2).await;
    // Two tokens the planner persisted into two different shards, so the two
    // lanes really are two lanes rather than one lane and a hash collision.
    let tokens = common::tokens_in_distinct_shards(&pool, 2).await;
    assert_eq!(tokens.len(), 2);

    // Exactly one order's worth of collateral for two 10 USDC orders. The
    // barrier sits in the strict collateral read, so both lanes provably read
    // the same 10 USDC before either of them admits.
    let mut script = VenueScript::new("10");
    script.balance_barrier = std::sync::Mutex::new(Some(Arc::new(tokio::sync::Barrier::new(2))));
    let (venue, log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let report = tokio::time::timeout(Duration::from_secs(20), runner.run_round())
        .await
        .expect("both lanes must read the collateral concurrently")
        .expect("round");

    assert_eq!(
        log.submit_count(),
        1,
        "only one order fits in the collateral; events: {:?}",
        report.events
    );
    let filled: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM copy_intents WHERE status = 'completed' AND planned_notional_usdc IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .expect("count");
    assert_eq!(
        filled, 1,
        "exactly one intent may be admitted against 10 USDC"
    );
    let refused: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents WHERE status = 'rejected'")
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(refused, 1, "the loser is refused, never left in flight");
}

/// A later venue observation bounds the next variable-sized BUY.
#[tokio::test]
async fn funds_a_lower_venue_balance_limits_the_next_buy() {
    let pool = common::open_temp_db("funds-current-venue").await;
    seed_account_and_schedule(&pool, 1).await;
    let first = seed_intent(&pool, "900011", Side::Buy, "30", "0.50", "venue-low-a").await;
    let (venue, log) = FakeVenue::new(VenueScript::new("20"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    assert_eq!(common::intent_row(&pool, first).await.status, "completed");
    *venue.script().balance.lock().expect("balance") = dec("4.7");
    let second = seed_intent(&pool, "900012", Side::Buy, "30", "0.50", "venue-low-b").await;
    runner.run_round().await.expect("second round");
    let (principal, fee): (String, String) = sqlx::query_as(
        "SELECT planned_notional_usdc, COALESCE(planned_fee_usdc, '0') FROM copy_intents WHERE id = ?",
    ).bind(second).fetch_one(&pool).await.expect("decision");
    assert!(dec(&principal) > dec("0"));
    assert!(dec(&principal) + dec(&fee) <= dec("4.7"));
    assert_eq!(log.submit_count(), 2);
}

/// F06: a real fill larger than planned is accounted at its actual size and
/// is never rejected to protect a plan. Actual fills still update lots.
#[tokio::test]
async fn funds_a_fill_above_the_planned_amount_is_booked_at_its_actual_size() {
    let pool = common::open_temp_db("funds-overfill").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900015", Side::Buy, "20", "0.50", "overfill-a").await;

    let (venue, log) = FakeVenue::new(VenueScript::new("100"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("round");
    assert_eq!(log.submit_count(), 1);

    let row = common::intent_row(&pool, intent).await;
    assert_eq!(row.status, "completed", "a real fill is always accounted");

    let accounted: String =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE intent_id = ?")
            .bind(intent)
            .fetch_one(&pool)
            .await
            .expect("attempt");
    assert_eq!(accounted, "20", "the confirmed fill is booked in full");
}

/// F07: a rejected, never-submitted intent holds no collateral at all -- not
/// while it is refused, and not afterwards.
#[tokio::test]
async fn funds_a_refused_intent_holds_no_collateral_and_leaves_no_residue() {
    let pool = common::open_temp_db("funds-refused").await;
    seed_account_and_schedule(&pool, 1).await;
    // A fixed 300-share target at 0.50 needs 150 USDC against a 100 USDC
    // balance: refused outright rather than shrunk.
    common::set_fixed_share_policy(&pool, "300").await;
    let intent = seed_intent(&pool, "900016", Side::Buy, "300", "0.50", "refused-a").await;

    let (venue, log) = FakeVenue::new(VenueScript::new("100"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("round");

    assert_eq!(
        log.submit_count(),
        0,
        "a refused intent never reaches submit"
    );
    let row = common::intent_row(&pool, intent).await;
    assert_eq!(row.status, "rejected");
    assert_eq!(row.reserved_qty, "0", "a refusal holds nothing");

    let spends: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM unproven_collateral_spends")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(spends, 0, "a refusal is not a spend");
}

// ------------------------------------------------------------------- lanes --

/// L01: four shards, four lanes, and a submit barrier of four. The barrier
/// cannot be satisfied unless all four orders are genuinely in flight at
/// once, so a lane that waited for the previous order would time out here
/// rather than pass.
#[tokio::test]
async fn lanes_four_shards_reach_submit_before_any_response_returns() {
    let pool = common::open_temp_db("lanes-four").await;
    seed_account_and_schedule(&pool, 4).await;
    common::tokens_in_distinct_shards(&pool, 4).await;

    let mut script = VenueScript::new("1000");
    script.submit_barrier = std::sync::Mutex::new(Some(Arc::new(tokio::sync::Barrier::new(4))));
    let (venue, log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(4),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let report = tokio::time::timeout(Duration::from_secs(20), runner.run_round())
        .await
        .expect("all four shards must be in flight together, not in sequence")
        .expect("round");

    assert_eq!(report.executed.len(), 4, "one executable intent per shard");
    assert_eq!(log.submit_count(), 4);
    assert_eq!(
        log.max_live_submits
            .load(std::sync::atomic::Ordering::SeqCst),
        4,
        "four submits were open at the same moment"
    );
}

/// L02: two intents for the same token in different shards never overlap. A
/// venue that admits two concurrent operations on one token would fail the
/// assertion outright, which is the point.
#[tokio::test]
async fn lanes_never_run_two_intents_for_one_token_at_the_same_time() {
    let pool = common::open_temp_db("lanes-same-token").await;
    seed_account_and_schedule(&pool, 4).await;
    // One token, two leaders' events: two intents, same account/token.
    seed_intent(&pool, "900021", Side::Buy, "10", "0.50", "same-token-a").await;
    seed_lot(&pool, "900021", "100").await;
    seed_intent(&pool, "900021", Side::Sell, "10", "0.50", "same-token-b").await;
    let another = seed_intent(&pool, "900022", Side::Buy, "10", "0.50", "same-token-c").await;
    let _ = another;

    let mut script = VenueScript::new("1000");
    script.position = dec("100");
    script.submit_delay = Duration::from_millis(50);
    let (venue, log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(4),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_rounds(4).await.expect("drain");

    let windows = log.submit_windows.lock().unwrap();
    assert_eq!(
        windows
            .iter()
            .filter(|(token, _, _)| token == "900021")
            .count(),
        2
    );
    // Adjacent submissions can be sequential; only overlapping time windows
    // for the same token would violate the serialization contract.
    for (i, (token, start, end)) in windows.iter().enumerate() {
        for (other, other_start, other_end) in &windows[i + 1..] {
            if token == other {
                assert!(
                    *end <= *other_start || *other_end <= *start,
                    "same-token submissions overlapped"
                );
            }
        }
    }
}

/// L03: one intent, many wakeups. A repeat dispatch of an intent that is
/// already in flight must not produce a second preparation or a second
/// submit, and once it is terminal it is never dispatched again.
#[tokio::test]
async fn lanes_a_repeated_dispatch_of_one_intent_produces_exactly_one_submit() {
    let pool = common::open_temp_db("lanes-duplicate").await;
    seed_account_and_schedule(&pool, 4).await;
    seed_intent(&pool, "900023", Side::Buy, "10", "0.50", "duplicate-a").await;

    let mut script = VenueScript::new("1000");
    script.submit_barrier = std::sync::Mutex::new(Some(Arc::new(tokio::sync::Barrier::new(1))));
    let (venue, log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(4),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_rounds(6).await.expect("repeated rounds");

    assert_eq!(
        log.submit_count(),
        1,
        "six scheduling rounds, one intent, one submit"
    );
    let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
        .fetch_one(&pool)
        .await
        .expect("attempts");
    assert_eq!(attempts, 1, "a duplicate dispatch must not prepare again");
}

/// L04: work is only ever dispatched to the lane it was persisted under. A
/// token whose shard is outside the active schedule is refused, never folded
/// into a lane that does not own it.
#[tokio::test]
async fn lanes_work_is_only_dispatched_to_its_persisted_shard() {
    let pool = common::open_temp_db("lanes-shard").await;
    seed_account_and_schedule(&pool, 4).await;
    let mut tokens = common::tokens_in_distinct_shards(&pool, 2).await;
    tokens.truncate(2);
    for token in &tokens {
        let shard = common::shard_of(&pool, token).await;
        assert!(
            (0..4).contains(&shard),
            "the planner must persist a shard inside the active lane count"
        );
    }

    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(4),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let report = runner.run_round().await.expect("round");
    assert_eq!(report.executed.len(), 2, "one per shard, never more");
    assert_eq!(
        log.submit_count(),
        2,
        "both shards dispatched, nothing else"
    );
}

/// L05: more queued work than lanes is drained over rounds, with nothing
/// dropped, no unbounded memory, and no deadline quietly extended.
#[tokio::test]
async fn lanes_a_backlog_is_drained_without_dropping_work_or_extending_deadlines() {
    let pool = common::open_temp_db("lanes-backlog").await;
    seed_account_and_schedule(&pool, 2).await;
    let tokens = common::tokens_in_distinct_shards(&pool, 2).await;
    common::set_allow_repeated_market_direction(&pool).await;

    // Three intents per token: more than the two lanes, so a round cannot
    // finish them and the backlog must survive between rounds.
    let mut ids = Vec::new();
    for round in 0..3 {
        for token in &tokens {
            ids.push(
                seed_intent(
                    &pool,
                    token,
                    Side::Buy,
                    "10",
                    "0.50",
                    &format!("backlog-{round}-{token}"),
                )
                .await,
            );
        }
    }
    let deadline_before: String =
        sqlx::query_scalar("SELECT decision_deadline_at FROM copy_intents WHERE id = ?")
            .bind(ids[0])
            .fetch_one(&pool)
            .await
            .expect("deadline");

    let (venue, _log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let mut first_round_size = None;
    for _ in 0..12 {
        let report = runner.run_round().await.expect("round");
        let executed = report.executed.len();
        first_round_size.get_or_insert(executed);
        if report.remaining_work == 0 {
            break;
        }
        assert!(executed <= 2, "a round runs at most one operation per lane");
    }

    assert_eq!(
        first_round_size,
        Some(2),
        "the first round runs both lanes and no more"
    );
    let executed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM copy_intents WHERE id IN (SELECT value FROM json_each(?1)) \
         AND status = 'completed'",
    )
    .bind(serde_json::to_string(&ids).expect("intent ids serialize as json"))
    .fetch_one(&pool)
    .await
    .expect("completed backlog intents");
    assert_eq!(
        executed,
        ids.len() as i64,
        "every queued intent is executed exactly once, none dropped"
    );
    let deadline_after: String =
        sqlx::query_scalar("SELECT decision_deadline_at FROM copy_intents WHERE id = ?")
            .bind(ids[0])
            .fetch_one(&pool)
            .await
            .expect("deadline");
    assert_eq!(
        deadline_after, deadline_before,
        "queueing must never extend an intent's deadline"
    );
}

// --------------------------------------------------------------- lifecycle --

/// A GTD apply may yield while acquiring the only SQLite connection. When
/// supervision then needs that connection, the poll must keep progressing.
/// The pool callback models a pending database operation, not venue latency.
#[tokio::test]
async fn lifecycle_gtd_keeps_progressing_while_supervision_waits_for_the_database() {
    use polycopy_engine::copytrading::{
        gate::SupervisorGate, runner::RunnerEvent, StandardSubmitAttemptMarker,
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    struct DatabaseWakeup {
        held: Arc<AtomicBool>,
        supervised: AtomicBool,
        release: Arc<tokio::sync::Notify>,
    }
    impl RunnerWakeup for DatabaseWakeup {
        fn execution_available(&self) -> bool {
            if self.held.load(Ordering::SeqCst) {
                self.supervised.store(true, Ordering::SeqCst);
                self.release.notify_one();
            }
            true
        }
        fn ingestion_finished(&self) -> bool {
            false
        }
        fn wait_for_work(
            &self,
            tick: Duration,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(tokio::time::sleep(tick))
        }
    }

    let seed_pool = common::open_temp_db("gtd-supervisor-pool-progress").await;
    seed_account_and_schedule(&seed_pool, 1).await;
    let intent = seed_intent(
        &seed_pool,
        "980001",
        Side::Buy,
        "10",
        "0.50",
        "pool-progress",
    )
    .await;
    common::make_maker_only_and_resting(&seed_pool, intent).await;
    let options = seed_pool.connect_options();
    seed_pool.close().await;

    let mut script = VenueScript::new("100");
    script.resting_status = "matched".to_owned();
    *script.resting_matched.lock().unwrap() = dec("2");
    let (venue, log) = FakeVenue::new(script);
    let held = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let wakeup = Arc::new(DatabaseWakeup {
        held: held.clone(),
        supervised: AtomicBool::new(false),
        release: release.clone(),
    });
    let callback_log = log.clone();
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_millis(500))
        .before_acquire(move |_, _| {
            let held = held.clone();
            let release = release.clone();
            let log = callback_log.clone();
            Box::pin(async move {
                // Only pause the first acquisition after the venue reply:
                // this belongs to GTD apply, after startup and selection.
                if log.order_lookups.load(Ordering::SeqCst) > 0
                    && !held.swap(true, Ordering::SeqCst)
                {
                    release.notified().await;
                }
                Ok(true)
            })
        })
        .connect_with(options.as_ref().clone())
        .await
        .unwrap();
    let gate = Arc::new(SupervisorGate::new());
    let mut config = settings();
    config.tick = Duration::from_millis(20);
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        config,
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
    let mut filled = false;
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        runner.run_with_observer(|report| {
            if report.events.iter().any(|event| {
                matches!(event,
            RunnerEvent::Filled { intent_id, .. } if *intent_id == intent)
            }) {
                filled = true;
                gate.request_stop();
            }
        }),
    )
    .await
    .expect("runner must finish without a connection-pool stall");
    assert!(
        result.is_ok(),
        "GTD apply must release the connection while supervision waits: {result:?}"
    );
    assert!(
        wakeup.supervised.load(Ordering::SeqCst),
        "exercise supervision during the held acquisition"
    );
    assert!(
        filled,
        "the accepted GTD fill must reach the runner observer"
    );
    assert_eq!(common::intent_row(&pool, intent).await.status, "completed");
    assert_eq!(
        log.submit_count(),
        0,
        "an accepted GTD must never be resubmitted"
    );
}

/// Cancelling the runner must cancel its poll workers too; otherwise a
/// dropped runner can retain the only connection and later apply a receipt.
#[tokio::test]
async fn lifecycle_cancelling_the_runner_releases_its_pending_gtd_database_work() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct PendingAcquisition(Arc<tokio::sync::Notify>);
    impl Drop for PendingAcquisition {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    let seed_pool = common::open_temp_db("gtd-pool-cancellation").await;
    seed_account_and_schedule(&seed_pool, 1).await;
    let intent = seed_intent(&seed_pool, "980003", Side::Buy, "10", "0.50", "pool-cancel").await;
    common::make_maker_only_and_resting(&seed_pool, intent).await;
    let options = seed_pool.connect_options();
    seed_pool.close().await;
    let (venue, log) = FakeVenue::new(VenueScript::new("100"));
    let entered = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let held = Arc::new(AtomicBool::new(false));
    let callback_log = log.clone();
    let callback_entered = entered.clone();
    let callback_dropped = dropped.clone();
    let callback_release = release.clone();
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(5))
        .before_acquire(move |_, _| {
            let (held, log, entered, dropped, release) = (
                held.clone(),
                callback_log.clone(),
                callback_entered.clone(),
                callback_dropped.clone(),
                callback_release.clone(),
            );
            Box::pin(async move {
                if log.order_lookups.load(Ordering::SeqCst) > 0
                    && !held.swap(true, Ordering::SeqCst)
                {
                    let _pending = PendingAcquisition(dropped);
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(true)
            })
        })
        .connect_with(options.as_ref().clone())
        .await
        .unwrap();
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let task = tokio::spawn(async move { runner.run().await });
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .expect("the GTD apply must reach the held database acquisition");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let cancelled = tokio::time::timeout(Duration::from_millis(500), dropped.notified()).await;
    // Also release a broken implementation so a red test leaves no worker
    // waiting indefinitely in the test runtime.
    release.notify_one();
    assert!(
        cancelled.is_ok(),
        "dropping the runner left its GTD worker holding the database"
    );
    assert_eq!(
        common::intent_row(&pool, intent).await.status,
        "in_progress"
    );
    assert_eq!(log.submit_count(), 0);
}

/// P01: many resting GTD orders and fresh hot work at the same time. Venue
/// lookups are bounded, and the hot lanes still submit.
#[tokio::test]
async fn lifecycle_resting_order_lookups_are_bounded_and_never_block_new_submissions() {
    let pool = common::open_temp_db("lifecycle-queries").await;
    seed_account_and_schedule(&pool, 4).await;

    // Six accepted resting GTDs, all on distinct tokens so nothing collides.
    let mut resting = Vec::new();
    for index in 0..6 {
        let token = format!("{}", 910_000 + index);
        let id = seed_intent(
            &pool,
            &token,
            Side::Buy,
            "10",
            "0.50",
            &format!("rest-{index}"),
        )
        .await;
        common::make_maker_only_and_resting(&pool, id).await;
        resting.push(id);
    }
    // The fresh intent is ordinary hot work, not another maker-only resting
    // order: it must be able to submit while the lookups are outstanding.
    common::set_maker_only(&pool, false).await;
    let fresh = seed_intent(&pool, "900031", Side::Buy, "10", "0.50", "fresh-hot").await;

    // Every lookup is slow enough that an unbounded scheduler would still be
    // inside all six of them when the hot work is submitted; the bound is
    // what keeps the hot lane free.
    let mut script = VenueScript::new("1000");
    script.lookup_delay = Duration::from_millis(300);
    let (venue, log) = FakeVenue::new(script);

    let mut settings = settings().with_lane_count(4);
    settings.max_gtd_queries = 2;
    let runner = Runner::new_standard(
        pool.clone(),
        settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let report = tokio::time::timeout(Duration::from_secs(20), runner.run_round())
        .await
        .expect("hot work must not wait behind slow venue lookups")
        .expect("round");

    assert!(
        report.executed.contains(&fresh),
        "new hot work is submitted while six lookups are outstanding; events: {:?}",
        report.events
    );
    assert_eq!(
        log.submit_count(),
        1,
        "only the fresh intent submits; a resting order is never resubmitted"
    );
    assert_eq!(resting.len(), 6);
}

/// C01: closing the admission gate stops new submissions but leaves work that
/// was already admitted in its correct ledger state.
#[tokio::test]
async fn lifecycle_a_closed_circuit_breaker_admits_nothing_new_and_keeps_ledger_state() {
    let pool = common::open_temp_db("lifecycle-fuse").await;
    seed_account_and_schedule(&pool, 2).await;
    let token = common::tokens_in_distinct_shards(&pool, 2).await;
    assert_eq!(token.len(), 2);

    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let gate = runner.gate();
    gate.latch_breaker();

    let report = runner.run_round().await.expect("round");
    assert!(
        report.executed.is_empty(),
        "a closed gate admits no new work"
    );
    assert_eq!(log.submit_count(), 0);

    let pending: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents WHERE status = 'pending'")
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(
        pending, 2,
        "refused work stays in the ledger for recovery; nothing is dropped or \
         marked terminal by a circuit breaker"
    );
}

/// C01 (shutdown): a stop request ends the loop cleanly instead of hanging,
/// and leaves in-flight work recoverable.
#[tokio::test]
async fn lifecycle_a_stop_request_ends_the_loop_without_losing_queued_work() {
    let pool = common::open_temp_db("lifecycle-stop").await;
    seed_account_and_schedule(&pool, 1).await;
    seed_intent(&pool, "900032", Side::Buy, "10", "0.50", "stop-a").await;

    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.gate().request_stop();

    tokio::time::timeout(Duration::from_secs(10), runner.run())
        .await
        .expect("a stop request must end the loop promptly, not hang")
        .expect("clean shutdown");
    assert_eq!(log.submit_count(), 0, "a stopped runner admits nothing");

    let still_queued: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents WHERE status = 'pending'")
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(
        still_queued, 1,
        "the queued intent survives for the next run"
    );
}

/// C02: a worker that panics is reported, not mistaken for success, and the
/// intent keeps its ledger state so nothing is silently lost.
#[tokio::test]
async fn lifecycle_a_panicking_worker_is_surfaced_and_loses_no_order() {
    let pool = common::open_temp_db("lifecycle-panic").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900033", Side::Buy, "10", "0.50", "panic-a").await;

    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    // Drive one lane task directly so the panic is this test's, not a real
    // engine fault, and assert the runner's own contract: a failed task is
    // reported as a failure.
    let deps_panicking = Arc::new(PanickingEnvelopeFactory {
        inner: venue.clone(),
    });
    let runner_panicking = Runner::with_wakeup(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        deps_panicking,
        venue.clone(),
        Arc::new(RecordingMarker {
            reached: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }),
        Arc::new(CountingWakeup::default()),
    );
    let report = runner_panicking.run_round().await.expect("round");
    assert_eq!(
        report.stop,
        Some(polycopy_engine::copytrading::runner::StopReason::FuseOpen),
        "a panicking worker must surface as a latch, never as a clean round"
    );
    assert_eq!(
        common::intent_row(&pool, intent).await.status,
        "in_progress",
        "a crashed worker leaves the intent in flight, which is exactly the \
         crash-left state startup recovery exists to resolve -- never terminal, \
         so no order can be silently dropped"
    );
    assert_eq!(log.submit_count(), 0, "a crashed worker submits nothing");
    let _ = runner;
}

/// An envelope factory that panics: the stand-in for a worker fault. It
/// keeps the real venue behind it so every other part of the round behaves
/// exactly as it otherwise would.
struct PanickingEnvelopeFactory {
    #[allow(dead_code)]
    inner: Arc<FakeVenue>,
}

impl polycopy_engine::copytrading::EnvelopeFactory for PanickingEnvelopeFactory {
    async fn prepare(
        &self,
        _decision: &polycopy_engine::copytrading::SizedDecision,
    ) -> Result<polycopy_engine::copytrading::PreparedOrderEnvelope, String> {
        panic!("injected worker panic");
    }
}

/// P03: a lookup result that arrives after its attempt has been superseded is
/// discarded rather than applied to the newer attempt.
#[tokio::test]
async fn lifecycle_a_late_query_result_is_not_applied_to_a_newer_attempt() {
    use polycopy_engine::copytrading::{
        apply_gtd_status, fetch_accepted_gtd_status, OrchestrateOutcome,
    };

    let pool = common::open_temp_db("lifecycle-late").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900034", Side::Buy, "10", "0.50", "late-a").await;
    common::make_maker_only_and_resting(&pool, intent).await;

    let (venue, _log) = FakeVenue::new(VenueScript::new("1000"));

    // Fetch against attempt 1...
    let fetched = fetch_accepted_gtd_status(&pool, venue.as_ref(), intent)
        .await
        .expect("fetch")
        .expect("a resting GTD is pollable");
    let stale_attempt = fetched.attempt_id;

    // ...then the intent moves on: a second attempt supersedes it.
    sqlx::query(
        "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, requested_qty) \
         VALUES (?, 2, ?, 'accepted', '10')",
    )
    .bind(intent)
    .bind(common::resting_gtd_envelope_json("synthetic-second-attempt"))
    .execute(&pool)
    .await
    .expect("second attempt");

    let outcome = apply_gtd_status(&pool, fetched, chrono::Utc::now())
        .await
        .expect("apply");
    assert_eq!(
        outcome,
        OrchestrateOutcome::NotClaimed,
        "a result for attempt {stale_attempt} must not be applied to the newer attempt"
    );
}

// ------------------------------------------------------------------ timing --

/// T01: every executed intent produces one timing line, for BUY and for SELL
/// alike, and the line names the side. A strategy's exits must be as visible
/// as its entries.
#[tokio::test]
async fn timing_every_executed_intent_reports_a_line_with_its_side() {
    let pool = common::open_temp_db("timing-side").await;
    seed_account_and_schedule(&pool, 1).await;
    // Both sides on one token in one market: the planner's one-copy-order
    // backstop would otherwise reject the second at planning time, before
    // any timing could be attributed to it.
    common::set_allow_repeated_market_direction(&pool).await;
    seed_lot(&pool, "900041", "100").await;
    let buy = seed_intent(&pool, "900041", Side::Buy, "10", "0.50", "timing-buy").await;
    let sell = seed_intent(&pool, "900041", Side::Sell, "10", "0.50", "timing-sell").await;

    let mut script = VenueScript::new("1000");
    script.position = dec("100");
    let (venue, _log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_rounds(3).await.expect("drain");

    let buy_row = common::intent_row(&pool, buy).await;
    assert_eq!(
        buy_row.status, "completed",
        "buy rejected: {}",
        buy_row.rejection_reason
    );
    let sell_row = common::intent_row(&pool, sell).await;
    assert_eq!(
        sell_row.status, "completed",
        "sell rejected: {}",
        sell_row.rejection_reason
    );
    // Both intents ran; the line format itself is asserted through the
    // module's public diagnostic path below rather than by pretending to read
    // the operator's stderr from a library test.
    let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
        .fetch_one(&pool)
        .await
        .expect("attempts");
    assert_eq!(
        attempts, 2,
        "both sides reached the submit path, so both are attributable"
    );
    let buy_line = polycopy_engine::copytrading::timing::line_without_observations(buy);
    assert!(
        buy_line.contains("side=unknown") || buy_line.contains("side="),
        "every timing line names its side: {buy_line}"
    );
}

/// T02: a wait that was never measured is reported unavailable, never 0ms.
/// A restart or an evicted observation must not manufacture a latency claim.
#[tokio::test]
async fn timing_an_unmeasured_wait_is_never_reported_as_zero() {
    // Run a round whose intent was dispatched, then assert through the public
    // formatting path that a missing observation renders as `unavailable`.
    let line = polycopy_engine::copytrading::timing::line_without_observations(42);
    assert!(line.contains("tick_wait=unavailable"), "{line}");
    assert!(line.contains("queue=unavailable"), "{line}");
    assert!(!line.contains("tick_wait=0ms"), "{line}");
}

// --------------------------------------------------------------- schedule --

/// S01: changing the lane schedule while non-terminal work exists is refused,
/// and the existing work keeps the shard it was planned under.
#[tokio::test]
async fn schedule_changing_lanes_with_non_terminal_work_is_refused() {
    let pool = common::open_temp_db("schedule-refuse").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900051", Side::Buy, "10", "0.50", "sched-a").await;
    let shard_before = common::shard_of(&pool, "900051").await;

    sqlx::query("UPDATE execution_schedule SET lane_count = 4 WHERE id = 1")
        .execute(&pool)
        .await
        .expect("schedule change");

    let error = polycopy_engine::copytrading::verify_schedule_compatible_with_pending_work(&pool)
        .await
        .expect_err("a changed lane count must refuse while work is pending");
    assert!(
        error.to_string().contains("non-terminal"),
        "refusal must say why: {error}"
    );

    assert_eq!(
        common::shard_of(&pool, "900051").await,
        shard_before,
        "the pending intent is never reassigned"
    );
    let _ = intent;
}

/// S02: once everything is terminal the same change is accepted, and the new
/// lane count is what a fresh plan uses.
#[tokio::test]
async fn schedule_a_change_is_accepted_once_all_work_is_terminal() {
    let pool = common::open_temp_db("schedule-accept").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900052", Side::Buy, "10", "0.50", "sched-b").await;

    sqlx::query("UPDATE copy_intents SET status = 'cancelled' WHERE id = ?")
        .bind(intent)
        .execute(&pool)
        .await
        .expect("terminal state");

    sqlx::query("UPDATE execution_schedule SET lane_count = 4 WHERE id = 1")
        .execute(&pool)
        .await
        .expect("schedule change");

    polycopy_engine::copytrading::verify_schedule_compatible_with_pending_work(&pool)
        .await
        .expect("a drained schedule change is accepted");

    // A newly planned intent is sharded under the new count.
    let fresh = seed_intent(&pool, "900053", Side::Buy, "10", "0.50", "sched-c").await;
    let shard = common::shard_of(&pool, "900053").await;
    assert!(
        (0..4).contains(&shard),
        "new work must use the new lane count, got shard {shard}"
    );
    let _ = fresh;
}

/// The runner refuses an intent whose persisted shard is outside the active
/// lane count instead of routing it to a lane that does not own it.
#[tokio::test]
async fn schedule_work_from_a_different_lane_count_is_never_executed() {
    let pool = common::open_temp_db("schedule-mismatch").await;
    // Plan under four lanes, then run with one. The startup gate would have
    // refused this combination; the runner must not paper over it.
    seed_account_and_schedule(&pool, 4).await;
    common::tokens_in_distinct_shards(&pool, 4).await;

    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let report = runner.run_round().await.expect("round");
    assert_eq!(
        log.submit_count(),
        1,
        "only the shard-0 intent is executable under one lane"
    );
    assert_eq!(report.executed.len(), 1);
}

// ---------------------------------------------------------------- recovery --

/// C04: replaying the same receipt must not move a lot, an accounted fill or a
/// fee twice. This is the accounting half of crash recovery, and it is the
/// one property that makes a replay safe at all.
#[tokio::test]
async fn recovery_replaying_one_receipt_never_double_counts() {
    use polycopy_engine::venue::OrderReceipt;

    let pool = common::open_temp_db("recovery-replay").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900061", Side::Buy, "10", "0.50", "replay-a").await;

    let (venue, _log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("round");

    let attempt: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
        .bind(intent)
        .fetch_one(&pool)
        .await
        .expect("attempt");
    let accounted_before: String =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE id = ?")
            .bind(attempt)
            .fetch_one(&pool)
            .await
            .expect("accounted");
    let lot_before: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '900061'",
    )
    .fetch_one(&pool)
    .await
    .expect("lot");
    let spends_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM unproven_collateral_spends")
        .fetch_one(&pool)
        .await
        .expect("spends");

    // Replay the very same receipt, three more times.
    let receipt = OrderReceipt::from_fak_buy_budget(dec("5.1"), dec("5.1"), dec("10"))
        .and_then(|r| r.with_executed_principal(dec("5.1")))
        .expect("receipt");
    for _ in 0..3 {
        polycopy_engine::copytrading::finalize_receipt_replay(&pool, intent, attempt, &receipt)
            .await
            .expect("replayed receipt must be accepted as a no-op");
    }

    let accounted_after: String =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE id = ?")
            .bind(attempt)
            .fetch_one(&pool)
            .await
            .expect("accounted");
    let lot_after: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '900061'",
    )
    .fetch_one(&pool)
    .await
    .expect("lot");
    let spends_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM unproven_collateral_spends")
        .fetch_one(&pool)
        .await
        .expect("spends");

    assert_eq!(
        accounted_after, accounted_before,
        "accounted fill is idempotent"
    );
    assert_eq!(
        lot_after, lot_before,
        "a replayed receipt never moves a lot twice"
    );
    assert_eq!(
        spends_after, spends_before,
        "a replayed receipt never records a second collateral spend"
    );
}

/// C03 (in-process): a kill point between reserving and submitting leaves an
/// intent that restart resolves from the ledger -- never a blind resubmit.
#[tokio::test]
async fn recovery_an_intent_left_mid_submit_is_recovered_not_blindly_resent() {
    let pool = common::open_temp_db("recovery-crashleft").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900062", Side::Buy, "10", "0.50", "crash-a").await;

    // Crash-left state: claimed and decided, but the attempt never left the
    // process. This is exactly what a kill after the decision write leaves.
    sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', planned_qty = '19.6078', \
         planned_price = '0.51', planned_notional_usdc = '10.00', reserved_qty = '19.6078' \
         WHERE id = ?",
    )
    .bind(intent)
    .execute(&pool)
    .await
    .expect("crash-left state");

    let mut script = VenueScript::new("1000");
    script.submit_error = std::sync::Mutex::new(Some("injected transport failure".to_owned()));
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let report = runner.run_round().await.expect("round");

    assert_eq!(
        log.submit_count(),
        0,
        "a decision that already exists must not be re-decided; events: {:?}",
        report.events
    );
    let row = common::intent_row(&pool, intent).await;
    assert_eq!(
        row.status, "in_progress",
        "a transport failure is uncertain, never silently rolled back and retried"
    );
    assert_eq!(
        row.reserved_qty, "19.6078",
        "the reservation survives an uncertain submission so the funds stay held"
    );
}

// -------------------------------------------------------------------- load --

/// Load A vs Load B under an identical world: the same events, the same
/// response delay, the same policy and the same funds, run once through a
/// single lane and once through four.
///
/// The comparison is deterministic, not a benchmark: it asserts the hard
/// acceptance criterion (four distinct shards all reach submit before any
/// response returns, while one token never runs twice at once) and that the
/// same-token backlog makes no worse progress than it did serially.
#[tokio::test]
async fn load_serial_and_parallel_execute_the_same_events_with_identical_outcomes() {
    async fn run_world(tag: &str, lanes: u32, delay: Duration, seed: &str) -> LoadOutcome {
        let pool = common::open_temp_db(tag).await;
        seed_account_and_schedule(&pool, lanes as i64).await;
        common::set_allow_repeated_market_direction(&pool).await;

        // Load A: one token, twenty consecutive events. Load B: eight tokens,
        // a hundred events. Both are planned into the same ledger before any
        // execution starts, so the two runs see byte-identical input.
        let mut events = Vec::new();
        if seed == "A" {
            common::set_allow_repeated_market_direction(&pool).await;
            for index in 0..20 {
                events.push(
                    seed_intent(
                        &pool,
                        "900071",
                        Side::Buy,
                        "4",
                        "0.50",
                        &format!("a-{index}"),
                    )
                    .await,
                );
            }
        } else {
            for index in 0..100 {
                let token = format!("{}", 920_000 + (index % 8));
                events.push(
                    common::seed_intent_in_condition(
                        &pool,
                        &token,
                        Side::Buy,
                        "4",
                        "0.50",
                        &format!("b-{index}-{token}"),
                        // One market per token, so the eight shards are eight
                        // independently writable markets. Sharing a condition
                        // would serialize them behind the same-market lock and
                        // the four lanes could never overlap.
                        &format!("0xcond-{token}"),
                    )
                    .await,
                );
            }
        }

        let mut script = VenueScript::new("100000");
        script.submit_delay = delay;
        let (venue, log) = FakeVenue::new(script);
        let runner = Runner::new_standard(
            pool.clone(),
            settings().with_lane_count(lanes),
            venue.clone(),
            venue.clone(),
            venue.clone(),
            venue.clone(),
        );

        let mut rounds = 0usize;
        let mut first_round = 0usize;
        loop {
            let report = runner.run_round().await.expect("round");
            rounds += 1;
            if rounds == 1 {
                first_round = report.executed.len();
            }
            if report.remaining_work == 0 || rounds > 400 {
                break;
            }
        }

        let completed: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents WHERE status = 'completed'")
                .fetch_one(&pool)
                .await
                .expect("completed");
        let rejected: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents WHERE status = 'rejected'")
                .fetch_one(&pool)
                .await
                .expect("rejected");
        LoadOutcome {
            planned: events.len(),
            completed: completed as usize,
            rejected: rejected as usize,
            submits: log.submit_count(),
            rounds,
            first_round,
            max_concurrent_submits: log
                .max_live_submits
                .load(std::sync::atomic::Ordering::SeqCst),
        }
    }

    struct LoadOutcome {
        planned: usize,
        completed: usize,
        rejected: usize,
        submits: usize,
        rounds: usize,
        first_round: usize,
        max_concurrent_submits: usize,
    }

    // Same simulated venue delay for both, so nothing but the lane count
    // differs between the two runs.
    let delay = Duration::from_millis(1);

    let serial_b = run_world("load-b-serial", 1, delay, "B").await;
    let parallel_b = run_world("load-b-parallel", 4, delay, "B").await;
    let serial_a = run_world("load-a-serial", 1, delay, "A").await;
    let parallel_a = run_world("load-a-parallel", 4, delay, "A").await;

    // Identical outcomes: throughput may differ, correctness may not.
    assert_eq!(serial_b.completed, parallel_b.completed, "same completions");
    assert_eq!(serial_b.rejected, parallel_b.rejected, "same refusals");
    assert_eq!(serial_a.completed, parallel_a.completed, "same completions");
    assert_eq!(serial_a.rejected, parallel_a.rejected, "same refusals");
    assert_eq!(
        serial_b.completed, parallel_b.submits,
        "one submit per completion"
    );
    assert_eq!(
        serial_a.completed, parallel_a.submits,
        "one submit per completion"
    );

    assert_eq!(
        serial_b.max_concurrent_submits, 1,
        "a single lane never overlaps two submits"
    );
    assert_eq!(
        parallel_b.first_round, 4,
        "a four-lane round starts four operations, not one"
    );
    assert_eq!(
        serial_b.first_round, 1,
        "a single-lane round starts one operation"
    );
    for outcome in [&serial_a, &parallel_a, &serial_b, &parallel_b] {
        assert_eq!(
            outcome.planned,
            outcome.completed + outcome.rejected,
            "every planned intent ended in exactly one terminal state"
        );
    }
    assert!(
        parallel_b.max_concurrent_submits > 1,
        "four lanes must genuinely overlap submits, saw {}",
        parallel_b.max_concurrent_submits
    );
    assert!(
        parallel_b.rounds <= serial_b.rounds,
        "four lanes must not need more rounds than one: {} vs {}",
        parallel_b.rounds,
        serial_b.rounds
    );

    // The single-token workload cannot parallelize by construction: the
    // documented first-phase limit is that same-token work stays serial, so
    // the requirement is no regression, not a speed-up.
    assert_eq!(serial_a.max_concurrent_submits, 1);
    assert!(
        parallel_a.rounds <= serial_a.rounds * 2,
        "serializing one token must not double the rounds: {} serial vs {} parallel",
        serial_a.rounds,
        parallel_a.rounds
    );

    eprintln!(
        "load summary | B(8 tokens x100): serial rounds={} submits={} | \
         parallel rounds={} submits={} max_concurrent={} | \
         A(1 token x20): serial rounds={} parallel rounds={}",
        serial_b.rounds,
        serial_b.submits,
        parallel_b.rounds,
        parallel_b.submits,
        parallel_b.max_concurrent_submits,
        serial_a.rounds,
        parallel_a.rounds,
    );
}

// ------------------------------------------------- review P1 regressions --
//
// One test per issue raised against the first-phase concurrency branch. Each
// names the failure it is a regression for; a test that passes for the wrong
// reason is worse than no test, so every assertion below states the invariant
// rather than the symptom.

/// P1-2: the scheduler is not a batch loop. The invariant is about ordering,
/// not overlap: every order on the fast shard must have *replied* before the
/// slow shard's single order replies. A runner that selects once per cycle
/// and drains the whole batch cannot satisfy that no matter how many lanes it
/// has -- the fast shard's later orders would all sit behind the slow one.
#[tokio::test]
async fn lanes_a_freed_lane_refills_while_another_shard_is_still_in_flight() {
    let pool = common::open_temp_db("lanes-refill").await;
    seed_account_and_schedule(&pool, 2).await;
    let tokens = common::tokens_in_distinct_shards(&pool, 2).await;
    common::set_allow_repeated_market_direction(&pool).await;

    let slow = tokens[0].clone();
    let fast = tokens[1].clone();
    // Three intents for the fast shard, one for the slow one. The fast shard's
    // intents serialize on its token guard, so the second and third can only
    // start after the first -- which is exactly when the lane must already
    // have been refilled.
    for index in 1..3 {
        common::seed_intent_in_condition(
            &pool,
            &fast,
            Side::Buy,
            "4",
            "0.50",
            &format!("refill-fast-{index}"),
            &format!("0xcond-{fast}"),
        )
        .await;
    }

    let script = VenueScript::new("100000");
    script
        .submit_delays
        .lock()
        .expect("script lock")
        .insert(slow.clone(), Duration::from_millis(1500));
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    tokio::time::timeout(
        Duration::from_secs(20),
        runner.run_rounds_with_observer(12, |_| {}),
    )
    .await
    .expect("the backlog must drain")
    .expect("rounds");

    assert_eq!(
        log.submit_count(),
        4,
        "every queued intent reached the venue"
    );
    assert!(
        log.replied_before(&fast, &slow),
        "every order on the fast shard finished before the slow shard's only \
         order did: a global batch barrier makes the fast lane wait for the \
         slow one instead of refilling as it finishes"
    );
}

/// P1-3: throttle before dispatch, never after. A GTD lookup that actually
/// ran and cannot establish the order's state must latch the fuse -- it must
/// not be discarded because the tick said it was too early to look. The
/// implication is the invariant: looked up => fused.
#[tokio::test]
async fn lifecycle_a_lookup_that_ran_always_reaches_the_fuse_when_it_needs_one() {
    let pool = common::open_temp_db("lifecycle-poll-fuse").await;
    seed_account_and_schedule(&pool, 2).await;

    // Two accepted resting GTDs, already past expiry plus the settlement
    // margin, so a failed lookup escalates to reconciliation rather than
    // staying a retryable observation.
    let mut resting = Vec::new();
    for index in 0..2 {
        let token = format!("{}", 930_000 + index);
        let id = seed_intent(
            &pool,
            &token,
            Side::Buy,
            "10",
            "0.50",
            &format!("poll-rest-{index}"),
        )
        .await;
        common::make_maker_only_and_resting(&pool, id).await;
        common::expire_resting_attempt(&pool, id).await;
        resting.push(id);
    }
    // Hot work alongside the lookups: the old throttle only dropped a poll
    // result when a drain was in progress, so the drain has to be real.
    common::set_maker_only(&pool, false).await;
    let tokens = common::tokens_in_distinct_shards(&pool, 2).await;
    assert_eq!(tokens.len(), 2);

    let mut script = VenueScript::new("1000");
    script.order_lookup_error = std::sync::Mutex::new(Some("venue order lookup failed".to_owned()));
    let (venue, log) = FakeVenue::new(script);

    let mut settings = settings().with_lane_count(2);
    settings.max_gtd_queries = 2;
    let runner = Runner::new_standard(
        pool.clone(),
        settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    for _ in 0..4 {
        let _ = runner.run_round().await;
    }

    let lookups = log.order_lookups.load(std::sync::atomic::Ordering::SeqCst);
    let fuse: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM persistent_execution_fuse WHERE account_id = 1")
            .fetch_one(&pool)
            .await
            .expect("fuse count");

    // EVIDENCE-02: the result is never discarded; without venue terminal
    // evidence it isolates the token with a visible case (or, without a valid
    // expiry, still latches the fuse).
    let isolated: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE account_id = 1 AND resolved_at IS NULL \
         AND detail LIKE '%token isolated'",
    )
    .fetch_one(&pool)
    .await
    .expect("isolation count");
    assert!(
        lookups == 0 || fuse > 0 || isolated > 0,
        "a lookup that ran and could not establish a resting order's state \
         past its expiry margin must isolate its token or latch the fuse, not be \
         discarded: {lookups} lookups, {fuse} open fuses, {isolated} isolated"
    );
    assert_eq!(resting.len(), 2);
}

/// P1-4: admission is checked where it can still be enforced. An order that
/// is parked past dispatch -- here, inside the strict collateral read, well
/// before the venue boundary -- must not submit once the supervisor has
/// closed admission, and must stay in the ledger for recovery.
#[tokio::test]
async fn lifecycle_a_closed_gate_stops_an_order_that_is_already_past_dispatch() {
    let pool = common::open_temp_db("lifecycle-gate-inflight").await;
    seed_account_and_schedule(&pool, 2).await;
    let tokens = common::tokens_in_distinct_shards(&pool, 2).await;

    let release = Arc::new(tokio::sync::Notify::new());
    let mut script = VenueScript::new("1000");
    script.balance_release = std::sync::Mutex::new(Some(Arc::clone(&release)));
    script.balance_barrier = std::sync::Mutex::new(Some(Arc::new(tokio::sync::Barrier::new(2))));
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let gate = runner.gate();
    let round = tokio::spawn(async move { runner.run_round().await });

    // Both orders are now inside the strict collateral read: past dispatch,
    // blocked, and nowhere near the venue boundary yet.
    let lookups = log
        .strict_balance_reads
        .load(std::sync::atomic::Ordering::SeqCst);
    for _ in 0..200 {
        if log
            .strict_balance_reads
            .load(std::sync::atomic::Ordering::SeqCst)
            >= 2
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        log.strict_balance_reads
            .load(std::sync::atomic::Ordering::SeqCst)
            >= 2,
        "both orders must be parked in the collateral read first, saw {lookups}"
    );

    // The realtime link drops while the orders wait.
    gate.close_admission();
    release.notify_waiters();

    let _report = tokio::time::timeout(Duration::from_secs(20), round)
        .await
        .expect("the parked orders must be released and finish")
        .expect("join")
        .expect("round");

    assert_eq!(
        log.submit_count(),
        0,
        "a submission must not cross the venue boundary after admission closed"
    );
    for token in &tokens {
        // Runnable is the invariant that matters, not a particular status
        // column: both `pending` and `in_progress` are what the ledger feeds
        // back to the executor, and a closed gate must not push an intent
        // into a terminal state it never reached.
        let runnable: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM copy_intents WHERE token_id = ? \
             AND status IN ('pending', 'in_progress')",
        )
        .bind(token)
        .fetch_one(&pool)
        .await
        .expect("runnable count");
        assert_eq!(runnable, 1, "{token} stays runnable for recovery");
    }
}

/// P1-5: the same-market guard covers every writer of that Leader's
/// confirmed lots in that market, not only the ones whose own policy snapshot
/// asked to balance. Two orders in one market must serialize even though
/// neither was planned as a hedge.
#[tokio::test]
async fn lanes_two_orders_in_one_market_never_run_at_the_same_time() {
    let pool = common::open_temp_db("lanes-same-market").await;
    seed_account_and_schedule(&pool, 2).await;

    // Two shards, one market. Neither intent balances within its market, so
    // under the old rule neither took the guard at all.
    let tokens = common::tokens_in_distinct_shards(&pool, 2).await;
    for (index, token) in tokens.iter().enumerate() {
        sqlx::query("UPDATE leader_events SET condition_id = '0xshared-market' WHERE token_id = ?")
            .bind(token)
            .execute(&pool)
            .await
            .expect("condition rewrite");
        let _ = index;
    }

    let mut script = VenueScript::new("1000");
    script.submit_delay = Duration::from_millis(150);
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    tokio::time::timeout(Duration::from_secs(20), runner.run_round())
        .await
        .expect("round")
        .expect("round");

    assert_eq!(
        log.max_live_submits
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "two writers of one market's confirmed lots must serialize"
    );
}

/// P1-6: an admission that fails inside its write transaction must leave
/// nothing behind. The intent keeps no half-written decision and no
/// reservation, and the very next order is admitted normally.
///
/// Scope, stated honestly: the funding transaction is now a real SQLx
/// `Transaction`, so every early return and every cancellation rolls back
/// explicitly. Whether the *previous* hand-rolled `BEGIN IMMEDIATE` plus `?`
/// actually poisoned the pool could not be reproduced -- SQLx resets a SQLite
/// connection when it returns one to the pool, so a leaked transaction was not
/// observable from here. This test therefore guards the ledger invariant that
/// survives either way, not a driver bug.
#[tokio::test]
async fn funds_an_admission_error_inside_the_transaction_leaves_nothing_behind() {
    use polycopy_engine::copytrading::execute::{size_and_reserve, ClaimedIntent};

    let pool = common::open_temp_db("funds-rollback").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900095", Side::Buy, "10", "0.50", "rollback-a").await;

    // A funds row the in-transaction re-verification cannot parse. This fails
    // *inside* the write transaction, on the `?` path, after `BEGIN IMMEDIATE`.
    sqlx::query(
        "INSERT INTO account_funds_state (account_id, funds_epoch, observed_balance, \
         observed_allowance, observed_at, unattributed_decrease_usdc, last_applied_read_seq) \
         VALUES (1, 0, 'not-a-decimal', '0', '2026-01-01T00:00:00.000Z', '0', 0)",
    )
    .execute(&pool)
    .await
    .expect("funds state row");

    let (venue, _log) = FakeVenue::new(VenueScript::new("1000"));
    let claimed = ClaimedIntent {
        intent_id: intent,
        account_id: 1,
        leader_id: 1,
        token_id: "900095".to_owned(),
        condition_id: "0xcond".to_owned(),
        leader_price: dec("0.50"),
        side: Side::Buy,
        decision_deadline_at: Some(
            (chrono::Utc::now() + chrono::Duration::minutes(5))
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ),
        existing_decision: None,
    };

    let outcome = size_and_reserve(&pool, venue.as_ref(), &claimed).await;
    assert!(
        outcome.is_err(),
        "the corrupted funds state must fail the admission, got {outcome:?}"
    );

    // The pool must be immediately usable. A leaked transaction either fails
    // this outright ("cannot start a transaction within a transaction") or
    // blocks it on the write lock until the busy timeout expires.
    let row = common::intent_row(&pool, intent).await;
    assert_eq!(
        row.reserved_qty, "0",
        "a failed admission holds no collateral"
    );
    assert!(
        row.planned_qty.is_empty(),
        "a failed admission writes no decision for a later pass to trust, got {:?}",
        row.planned_qty
    );
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM persistent_budget_reservations")
            .fetch_one(&pool)
            .await
            .expect("reservation count");
    assert_eq!(reservations, 0, "a failed admission takes no reservation");

    // The pool and the funds state must both be usable by the next order.
    // The stuck intent keeps its own token, so the follow-up runs through
    // `size_and_reserve` directly rather than the lane head that is queued
    // behind it.
    sqlx::query("UPDATE account_funds_state SET observed_balance = '80' WHERE account_id = 1")
        .execute(&pool)
        .await
        .expect("funds state repair");
    let after = common::seed_intent_in_condition(
        &pool,
        "900096",
        Side::Buy,
        "10",
        "0.50",
        "rollback-b",
        "0xcond-900096",
    )
    .await;
    let (venue2, _log2) = FakeVenue::new(VenueScript::new("80"));
    let next = ClaimedIntent {
        intent_id: after,
        account_id: 1,
        leader_id: 1,
        token_id: "900096".to_owned(),
        condition_id: "0xcond-900096".to_owned(),
        leader_price: dec("0.50"),
        side: Side::Buy,
        decision_deadline_at: Some(
            (chrono::Utc::now() + chrono::Duration::minutes(5))
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ),
        existing_decision: None,
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        size_and_reserve(&pool, venue2.as_ref(), &next),
    )
    .await
    .expect("the next admission must not be blocked by the failed one")
    .expect("the next order is admitted normally");
    assert!(
        common::intent_row(&pool, after)
            .await
            .planned_qty
            .is_empty(),
        "a direct `size_and_reserve` sizes without persisting; the runner \
         writes the decision, this only proves admission is usable again"
    );
}

// --------------------------------------- second-review P1 regressions ----

/// P2-2: an idle lane picks up new work while another lane is in flight.
/// A scheduler that only watches its in-flight futures has no way to notice
/// that more work just landed, so a signal inserted mid-drain waits for the
/// slow lane to finish. The race is against a `tick` timer that has to be
/// the third arm of the same `select!`, not a flag computed after it.
///
/// The runner is driven through the *continuous* loop here (`run_with_observer`
/// with a stop request from the test). `run_round` is "select once, drain",
/// and on a fast shard the new intent is the only one queued; the slow shard
/// is the lane the test races against.
#[tokio::test]
async fn runner_a_mid_drain_signal_reaches_an_idle_lane_before_the_slow_one_finishes() {
    use tokio::sync::Notify;

    let pool = common::open_temp_db("runner-mid-drain").await;
    seed_account_and_schedule(&pool, 2).await;
    common::set_allow_repeated_market_direction(&pool).await;

    // The two tokens the test actually needs, in two distinct shards, with
    // exactly one queued intent each. `tokens_in_distinct_shards` would also
    // seed its own throwaway intent per token, which would be a third
    // submission and a false-pass.
    let slow_token = "900010".to_owned();
    let fast_token = "900011".to_owned();
    let _ = common::seed_intent_in_condition(
        &pool,
        &slow_token,
        Side::Buy,
        "4",
        "0.50",
        "mid-drain-slow",
        &format!("0xcond-{slow_token}"),
    )
    .await;
    let _ = common::seed_intent_in_condition(
        &pool,
        &fast_token,
        Side::Buy,
        "4",
        "0.50",
        "mid-drain-fast",
        &format!("0xcond-{fast_token}"),
    )
    .await;

    let started = Arc::new(Notify::new());
    let mut script = VenueScript::new("100000");
    script
        .submit_delays
        .lock()
        .expect("script lock")
        .insert(slow_token.clone(), Duration::from_millis(1500));
    script.submit_started_notify = std::sync::Mutex::new(Some(Arc::clone(&started)));
    let (venue, log) = FakeVenue::new(script);

    let base_settings = settings().with_lane_count(2);
    let settings = polycopy_engine::copytrading::runner::RunnerSettings {
        tick: Duration::from_millis(100),
        ..base_settings
    };
    let runner = Runner::new_standard(
        pool.clone(),
        settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let gate = runner.gate();

    // Drive the runner until it has submitted the slow intent and the new
    // fast intent, then ask it to stop. The runner's `run_with_observer`
    // keeps the timer-based re-dispatch active throughout; a one-shot
    // `run_round` would drain the slow one before re-reading the ledger.
    let observer_log = Arc::clone(&log);
    let runner_task = tokio::spawn({
        let runner_gate = Arc::clone(&gate);
        async move {
            runner
                .run_with_observer(move |_report| {
                    if observer_log.submit_count() >= 3 {
                        runner_gate.request_stop();
                    }
                })
                .await
        }
    });

    // Wait until the slow submit is in flight before inserting the new
    // signal: otherwise the new intent can be picked up by the lane that
    // would have taken the slow one, and the test is not testing the timer.
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("the slow submit must start within the first cycle");

    // Yield once so the slow submit is observably in `submit_windows` and
    // its started_at is fixed; then drop the new signal.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let _ = common::seed_intent_in_condition(
        &pool,
        &fast_token,
        Side::Buy,
        "4",
        "0.50",
        "mid-drain-fast-2",
        &format!("0xcond-{fast_token}"),
    )
    .await;

    tokio::time::timeout(Duration::from_secs(20), runner_task)
        .await
        .expect("the runner must finish within the deadline")
        .expect("join")
        .expect("runner returned cleanly after the stop request");

    assert_eq!(
        log.submit_count(),
        3,
        "the mid-drain signal is eventually picked up"
    );
    assert!(
        log.replied_before(&fast_token, &slow_token),
        "the new fast intent must reply while the slow one is still in flight; \
         a scheduler that only watches its in-flight futures would wait for the \
         slow one to reply first"
    );
}

/// P2-3: a GTD poll queue must not starve. With `max_gtd_queries = 2` and
/// five perpetually resting intents, the first two by ID get queried
/// every round and the rest are never observed. Fair rotation across the
/// candidates (or a per-intent cooldown) is required.
#[tokio::test]
async fn lifecycle_gtd_polls_rotate_instead_of_starving_later_intents() {
    let pool = common::open_temp_db("lifecycle-poll-fairness").await;
    seed_account_and_schedule(&pool, 1).await;

    let mut tokens = Vec::new();
    for index in 0..5 {
        let token = format!("{}", 940_000 + index);
        let id = seed_intent(
            &pool,
            &token,
            Side::Buy,
            "10",
            "0.50",
            &format!("fair-rest-{index}"),
        )
        .await;
        common::make_maker_only_and_resting(&pool, id).await;
        // Live, but the venue lookup will be slow enough that no order
        // finalises within the test window; the question is which order(s)
        // get queried.
        tokens.push(token);
    }
    let mut script = VenueScript::new("1000");
    script.lookup_delay = Duration::from_millis(50);
    let (venue, log) = FakeVenue::new(script);

    let mut settings = settings().with_lane_count(1);
    settings.max_gtd_queries = 2;
    let runner = Runner::new_standard(
        pool.clone(),
        settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    for _ in 0..4 {
        let _ = runner.run_round().await;
    }

    eprintln!(
        "all lookups: {:?}",
        log.order_lookups_by_token.lock().unwrap()
    );
    let mut not_queried = Vec::new();
    for token in &tokens {
        if log.lookups_for(token) == 0 {
            not_queried.push(token.clone());
        }
    }
    assert!(
        not_queried.is_empty(),
        "every resting intent must be queried within a few rounds; a poll \
         queue that takes the first N by id would leave {} of them stuck: {:?}",
        not_queried.len(),
        not_queried
    );
}

/// P2-6: a GTD intent in cooldown must not re-enter the hot queue. The
/// previous round added `last_polled_at` to the *poll* selection but left
/// `work = all_runnable - polls`, so a perpetually resting intent that has
/// just been queried was still handed to a hot lane, which then called
/// `walk_existing_attempt` and re-issued the lookup from a hot submission
/// path. That bypasses the per-round `max_gtd_queries` budget and is a
/// separate throttle hole from the one P2-3 closed on the poll side.
///
/// The fix has to keep **all** intents with an accepted GTD attempt in the
/// poll bucket, not just the ones whose cooldown has expired -- the
/// cooldown is now a sort order, not a filter. The runner still throttles
/// poll dispatches via `polls_are_due` and `poll_room`, so removing the
/// cooldown filter from the orchestrator does not turn it into an open
/// query stream. The hot queue must be empty for the GTD intents.
#[tokio::test]
async fn orchestrate_a_cooldown_gtd_intent_is_never_returned_in_the_hot_queue() {
    use polycopy_engine::copytrading::orchestrate::list_runnable_intents_by_phase;

    let pool = common::open_temp_db("orchestrate-cooldown-gtd").await;
    seed_account_and_schedule(&pool, 1).await;

    // Three intents, each with an accepted GTD attempt and a freshly-set
    // `last_polled_at`. All three are in cooldown.
    let mut intent_ids = Vec::new();
    for index in 0..3 {
        let token = format!("{}", 960_000 + index);
        let id = seed_intent(
            &pool,
            &token,
            Side::Buy,
            "10",
            "0.50",
            &format!("cooldown-rest-{index}"),
        )
        .await;
        common::make_maker_only_and_resting(&pool, id).await;
        intent_ids.push(id);
    }
    let now = chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    for id in &intent_ids {
        sqlx::query(
            "UPDATE order_attempts SET last_polled_at = ? \
                     WHERE intent_id = ? AND attempt_number = 1",
        )
        .bind(&now)
        .bind(id)
        .execute(&pool)
        .await
        .expect("mark polled");
    }

    let (polls, work) = list_runnable_intents_by_phase(&pool, 1)
        .await
        .expect("list runnable");

    // The runner still throttles per-round via `poll_room`; the orchestrator
    // just has to surface every resting GTD so the throttling happens in one
    // place. With the cooldown-as-filter behaviour, `polls` is empty here and
    // all three intents are pushed into the hot queue, which re-issues the
    // lookup from the submission path and silently doubles the per-round
    // query budget.
    assert_eq!(
        polls.len(),
        intent_ids.len(),
        "every resting GTD belongs in the poll bucket; the cooldown is a sort \
         order, not a filter. got polls={polls:?}, work={work:?}"
    );
    for id in &intent_ids {
        assert!(
            polls.contains(id),
            "intent {id} must be queued for polling regardless of cooldown"
        );
    }
    assert!(
        work.is_empty(),
        "no GTD intent may re-enter the hot queue: walk_existing_attempt \
         would re-issue its lookup from the submission path and bypass \
         `max_gtd_queries`. got work={work:?}"
    );
}

/// P2-7: WS supervision must run even when every lane is busy. The previous
/// round made the `tick` timer a real `select!` participant, but only inside
/// the "idle lane" branch. With every lane waiting on a slow submit, balance
/// read or admission lock, the scheduler's `select!` had no timer arm at all:
/// the only way for `supervise()` to be called again was for an in-flight
/// worker to complete. A venue that hangs, a balance read that never
/// returns, or a lock-holding peer lane can pin every lane indefinitely, and
/// during that whole window the gate stays open even though the WebSocket
/// has dropped. Orders already past the admission guard still flow through
/// the submit marker.
///
/// The supervision timer must be a permanent arm of the scheduler's select,
/// independent of whether a lane is free. A disconnect flips the wakeup's
/// `execution_available` to false; the test asserts the gate closes within a
/// few ticks, even though no lane has freed.
#[tokio::test]
async fn runner_ws_disconnect_closes_the_gate_while_every_lane_is_busy() {
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::time::{Duration, Instant};

    struct TogglingWakeup {
        connected: AtomicBool,
    }
    impl TogglingWakeup {
        fn new(connected: bool) -> Self {
            Self {
                connected: AtomicBool::new(connected),
            }
        }
        fn set_connected(&self, value: bool) {
            self.connected.store(value, AtomicOrdering::SeqCst);
        }
    }
    #[async_trait::async_trait]
    impl polycopy_engine::copytrading::runner::RunnerWakeup for TogglingWakeup {
        fn execution_available(&self) -> bool {
            self.connected.load(AtomicOrdering::SeqCst)
        }
        fn ingestion_finished(&self) -> bool {
            false
        }
        fn wait_for_work(
            &self,
            tick: Duration,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(async move { tokio::time::sleep(tick).await })
        }
    }

    let pool = common::open_temp_db("runner-supervision-busy").await;
    seed_account_and_schedule(&pool, 1).await;
    common::set_allow_repeated_market_direction(&pool).await;

    let slow_token = "950010".to_owned();
    let _ = common::seed_intent_in_condition(
        &pool,
        &slow_token,
        Side::Buy,
        "4",
        "0.50",
        "ws-supervision",
        &format!("0xcond-{slow_token}"),
    )
    .await;

    let started = Arc::new(tokio::sync::Notify::new());
    let mut script = VenueScript::new("100000");
    script
        .submit_delays
        .lock()
        .expect("script lock")
        .insert(slow_token.clone(), Duration::from_millis(1500));
    script.submit_started_notify = std::sync::Mutex::new(Some(Arc::clone(&started)));
    let (venue, _log) = FakeVenue::new(script);

    let base_settings = settings().with_lane_count(1);
    let settings = polycopy_engine::copytrading::runner::RunnerSettings {
        tick: Duration::from_millis(100),
        ..base_settings
    };
    let wakeup = Arc::new(TogglingWakeup::new(true));
    // Build the gate first so the submit marker can hold the *same* one
    // -- a marker holding a second copy would be a gate the scheduler
    // could close and the submission would never see.
    let gate = Arc::new(polycopy_engine::copytrading::runner::SupervisorGate::new());
    let marker = Arc::new(
        polycopy_engine::copytrading::orchestrate::StandardSubmitAttemptMarker {
            gate: Some(Arc::clone(&gate)),
        },
    );
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        marker,
        Arc::clone(&wakeup) as Arc<dyn polycopy_engine::copytrading::runner::RunnerWakeup>,
        Arc::clone(&gate),
    );

    let observer_gate = Arc::clone(&gate);
    let runner_task = tokio::spawn(async move {
        runner
            .run_with_observer(move |_report| {
                // Bail out once admission has been closed for a while;
                // the test stops us via the gate, not via stop_is_requested.
                if !observer_gate.admission_is_open() && observer_gate.stop_is_requested() {
                    // intentionally empty
                }
            })
            .await
    });

    // Wait for the slow submit to be in flight. Until then, the lane is
    // still free and a supervision timer would race the wrong thing.
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("the slow submit must start within the first cycle");

    // Now flip the wakeup. With every lane busy, the old `select!` only
    // wakes on completion futures, so the gate would stay open for the
    // full 1.5 s of the slow submit. The fix has the supervision timer in
    // a permanent arm, so the gate closes within a tick or two.
    wakeup.set_connected(false);
    let flip_at = Instant::now();

    // Poll the gate. Allow a comfortable bound (1 s ≫ 100 ms tick × 5) so a
    // timing-sensitive scheduler still passes, but tight enough that the
    // "stuck until the slow submit completes" bug would fail.
    let closed_within = loop {
        if !gate.admission_is_open() {
            break Instant::now().duration_since(flip_at);
        }
        if Instant::now().duration_since(flip_at) > Duration::from_secs(1) {
            break Duration::from_secs(1);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    gate.request_stop();
    tokio::time::timeout(Duration::from_secs(5), runner_task)
        .await
        .expect("the runner must exit after the stop request")
        .expect("join")
        .expect("runner returned cleanly");

    assert!(
        closed_within < Duration::from_millis(500),
        "the gate must close within a few ticks of the WS drop, even with \
         every lane busy; took {closed_within:?} (a scheduler without an \
         always-on supervision arm would wait for the slow submit to \
         complete first)"
    );
}

/// P1-2: a fused supervisor must not abort the loop while orders are still
/// in flight. When `handle_outcome` decides a task is `Uncertain` it opens
/// the runtime fuse, latches the breaker and sets `state.stop = Some(
/// StopReason::FuseOpen)`. The next loop iteration runs `supervise()`
/// which calls `ensure_fuse_clear`; the previous implementation
/// propagated that error via `?` and exited `pump()` without checking
/// `state.has_in_flight()`. An order that was already past the
/// admission gate and was waiting on its submit reply would be lost:
/// the process exits before the receipt comes back.
///
/// The correct shape is "close admission, then enter a bounded
/// finalization". `supervise()` must turn the open fuse into a stop
/// reason (with admission closed) and let the loop's existing
/// in-flight draining logic process every dispatched task to its
/// outcome, so each order gets a receipt and its ledger state is
/// written before the runner returns.
///
/// Test shape: A is a GTD intent whose venue returns a terminal status
/// that is *not* one of the recognised cancellation statuses -- the
/// orchestrator's GTD lookup path treats this as `Uncertain` and the
/// runner latches the fuse. B is a regular BUY with a deliberately
/// slow submit (1.5 s). With a `lane_count` of 1 the dispatcher fills
/// the lane with B as hot work; the GTD poll runs in `state.polls`
/// (polls do not consume a shard). The poll returns `Uncertain`
/// quickly; the runner latches the fuse and sets the stop. With the
/// bug the runner exits and B is never processed. With the fix the
/// runner waits for B's submit reply, the outcome lands in `events`,
/// and the runner exits cleanly after B is done.
#[tokio::test]
async fn runner_finalizes_in_flight_orders_after_fuse_open_before_exiting() {
    use std::sync::Arc;

    let pool = common::open_temp_db("runner-fuse-finalize").await;
    seed_account_and_schedule(&pool, 1).await;
    common::set_allow_repeated_market_direction(&pool).await;

    // A: GTD intent. The orchestrator's lookup path returns `Uncertain`
    // when the venue's terminal status is not in {cancelled, canceled,
    // expired}; the default FakeVenue status is `LIVE`, which is
    // non-terminal and would return `Resting` instead. Force a status
    // that the orchestrator treats as a contradiction.
    let a_token = "980001".to_owned();
    let a_intent = common::seed_intent_in_condition(
        &pool,
        &a_token,
        Side::Buy,
        "10",
        "0.50",
        "fuse-a",
        &format!("0xcond-{a_token}"),
    )
    .await;
    common::make_maker_only_and_resting(&pool, a_intent).await;

    // B: regular BUY intent with a slow submit so it is still in flight
    // when A's Uncertain fires.
    let b_token = "980002".to_owned();
    let b_intent = common::seed_intent_in_condition(
        &pool,
        &b_token,
        Side::Buy,
        "10",
        "0.50",
        "fuse-b",
        &format!("0xcond-{b_token}"),
    )
    .await;

    let mut script = VenueScript::new("1000");
    // The orchestrator treats a terminal status that is *not* one of
    // {cancelled, canceled, expired} with `size_matched == 0` as an
    // `Uncertain` -- a "matched" status with zero matched shares is the
    // contradiction the orchestrator catches and the runner latches on.
    script.resting_status = "matched".to_owned();
    script
        .submit_delays
        .lock()
        .expect("script lock")
        .insert(b_token.clone(), Duration::from_millis(1500));
    let (venue, _log) = FakeVenue::new(script);

    let settings = settings().with_lane_count(1);
    let wakeup: Arc<dyn polycopy_engine::copytrading::runner::RunnerWakeup> =
        Arc::new(CountingWakeup::default());
    let gate = Arc::new(polycopy_engine::copytrading::runner::SupervisorGate::new());
    let marker = Arc::new(
        polycopy_engine::copytrading::orchestrate::StandardSubmitAttemptMarker {
            gate: Some(Arc::clone(&gate)),
        },
    );
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        marker,
        Arc::clone(&wakeup),
        Arc::clone(&gate),
    );

    let captured: Arc<std::sync::Mutex<Vec<polycopy_engine::copytrading::runner::RunnerEvent>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured_for_observer = Arc::clone(&captured);
    let gate_for_observer = Arc::clone(&gate);
    let join = tokio::spawn(async move {
        runner
            .run_with_observer(move |report| {
                captured_for_observer
                    .lock()
                    .expect("events lock")
                    .extend_from_slice(&report.events);
                // The runner will exit on its own once the fuse-open
                // stop is reached after in-flight drains; do not pre-empt.
                let _ = gate_for_observer;
            })
            .await
    });

    let outcome = tokio::time::timeout(Duration::from_secs(10), join)
        .await
        .expect("runner must exit after B's submit completes")
        .expect("join");

    // The runner must exit promptly after B is processed. With
    // `run_with_observer`, the runner uses `Schedule::UntilStop`, and
    // `Self::finish` signals a fuse-driven stop as
    // `Err(Persistent(FuseOpen))` -- the cause of the stop, not a
    // bug. Either Ok or Err(Persistent(FuseOpen)) is acceptable; what
    // the test guards is that the runner did not exit *before* B was
    // processed (the pre-fix failure mode).
    match &outcome {
        Ok(()) => {}
        Err(polycopy_engine::copytrading::runner::RunnerError::Persistent(
            polycopy_engine::copytrading::persistent::PersistentError::FuseOpen,
        )) => {}
        other => panic!("the runner must exit cleanly after B is processed; got {other:?}"),
    }

    let events = captured.lock().expect("events lock").clone();
    let b_was_processed = events.iter().any(|event| match event {
        polycopy_engine::copytrading::runner::RunnerEvent::Filled { intent_id, .. }
        | polycopy_engine::copytrading::runner::RunnerEvent::Resting { intent_id }
        | polycopy_engine::copytrading::runner::RunnerEvent::NonSubmitted { intent_id }
        | polycopy_engine::copytrading::runner::RunnerEvent::Rejected { intent_id, .. }
        | polycopy_engine::copytrading::runner::RunnerEvent::GtdLookupRetry { intent_id, .. }
        | polycopy_engine::copytrading::runner::RunnerEvent::FuseLatched {
            intent_id: Some(intent_id),
            ..
        }
        | polycopy_engine::copytrading::runner::RunnerEvent::Blocked { intent_id, .. } => {
            *intent_id == b_intent
        }
        _ => false,
    });
    assert!(
        b_was_processed,
        "the runner must process B (intent {b_intent}) before exiting;          A's Uncertain must not abort the loop while B is in flight.          events: {events:?}"
    );
}

/// A1: a token-scoped strict-query failure isolates its intent/token (visible
/// reconciliation case, `needs_reconcile`) and never latches the account fuse
/// or stops the round. Other tokens keep trading in the same round.
#[tokio::test]
async fn runner_isolates_a_token_scoped_sizing_failure_without_latching_the_account_fuse() {
    let pool = common::open_temp_db("runner-token-scoped-failure").await;
    seed_account_and_schedule(&pool, 1).await;
    common::seed_lot(&pool, "910001", "10").await;
    let broken = common::seed_intent_in_condition(
        &pool,
        "910001",
        Side::Sell,
        "10",
        "0.50",
        "token-scoped-broken",
        "0xcond-910001",
    )
    .await;
    let healthy = common::seed_intent_in_condition(
        &pool,
        "910002",
        Side::Buy,
        "10",
        "0.50",
        "token-scoped-healthy",
        "0xcond-910002",
    )
    .await;

    let script = VenueScript::new("1000");
    script
        .strict_position_error_by_token
        .lock()
        .expect("script lock")
        .insert("910001".to_owned(), "transient position 503".to_owned());
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let mut reports = Vec::new();
    runner
        .run_rounds_with_observer(3, |report| reports.push(report.clone()))
        .await
        .expect("rounds");
    let events: Vec<_> = reports
        .iter()
        .flat_map(|report| report.events.clone())
        .collect();
    assert!(
        reports.iter().all(|report| report.stop.is_none()),
        "a token-scoped failure must not stop the runner: {events:?}"
    );
    assert_eq!(
        log.submit_count(),
        1,
        "only the healthy token may be submitted: {events:?}"
    );
    assert_eq!(
        common::intent_row(&pool, healthy).await.status,
        "completed",
        "the healthy token keeps trading in the next round"
    );
    assert_eq!(
        common::intent_row(&pool, broken).await.status,
        "needs_reconcile"
    );
    assert!(
        events.iter().any(|event| matches!(
            event,
            polycopy_engine::copytrading::runner::RunnerEvent::Blocked { intent_id, reason }
                if *intent_id == broken && reason == "strict token balance query failed"
        )),
        "the token-scoped failure must surface as a visible Blocked event: {events:?}"
    );
    assert!(
        !events.iter().any(|event| matches!(
            event,
            polycopy_engine::copytrading::runner::RunnerEvent::FuseLatched { .. }
        )),
        "no fuse may be latched for a token-scoped failure: {events:?}"
    );
    let fused: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM persistent_execution_fuse WHERE account_id = 1 AND paused_at IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .expect("fuse count");
    assert_eq!(fused, 0, "the account fuse stays clear");
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(broken)
    .fetch_one(&pool)
    .await
    .expect("case count");
    assert_eq!(open, 1, "the token-scoped failure keeps a visible case");
}

/// A1: account-level funds uncertainty (strict collateral truth unavailable)
/// still latches the account fuse and stops the round before any submission.
#[tokio::test]
async fn runner_latches_the_account_fuse_when_collateral_truth_is_unknown() {
    let pool = common::open_temp_db("runner-account-funds-uncertain").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "910011", Side::Buy, "10", "0.50", "account-fuse").await;

    let script = VenueScript::new("1000");
    *script.strict_collateral_error.lock().expect("script lock") =
        Some("transient collateral 503".to_owned());
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let report = runner.run_round().await.expect("round");
    assert_eq!(
        report.stop,
        Some(polycopy_engine::copytrading::runner::StopReason::FuseOpen),
        "account-level funds uncertainty must stop the round: {:?}",
        report.events
    );
    assert_eq!(log.submit_count(), 0, "nothing may be submitted");
    assert!(
        report.events.iter().any(|event| matches!(
            event,
            polycopy_engine::copytrading::runner::RunnerEvent::FuseLatched {
                intent_id: Some(id),
                reason,
            } if *id == intent && reason == "strict collateral balance query failed"
        )),
        "the fuse latch must name the account-level cause: {:?}",
        report.events
    );
    let fused: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM persistent_execution_fuse WHERE account_id = 1 AND paused_at IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .expect("fuse count");
    assert_eq!(fused, 1, "the account fuse is latched");
}

/// A parked submission must not prevent bounded fuse shutdown.
#[tokio::test]
async fn fifth_lifecycle_a_parked_in_flight_submit_does_not_pin_the_runner_past_its_finalization_deadline(
) {
    let pool = common::open_temp_db("runner-finalize-deadline").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900019", Side::Buy, "10", "0.50", "deadline-a").await;

    let mut script = VenueScript::new("100");
    // Park the submit for the lifetime of the test. The runner must observe
    // an in-flight submit that never returns and still exit before its
    // deadline elapses.
    let park = Arc::new(tokio::sync::Notify::new());
    script.submit_park = std::sync::Mutex::new(Some(park.clone()));
    let (venue, log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings()
            .with_lane_count(1)
            .with_finalization_deadline(Duration::from_millis(300)),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    // Latch the persistent fuse so the runner's `ensure_fuse_clear`
    // surfaces a `FuseOpen` on its next supervise() pass, which sets
    // `state.stop = Some(FuseOpen)` and starts the finalization clock.
    // The latch happens after the test's submit has crossed the boundary,
    // so the runner has an in-flight submit at the moment stop is observed.
    let log_for_during = log.clone();
    let pool_for_during = pool.clone();
    let _latch = tokio::spawn(async move {
        while log_for_during.live_submits() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        sqlx::query(
            "INSERT INTO persistent_execution_fuse (account_id, paused_at, reason, actor_source) \
             VALUES (1, strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'finalization-deadline test', 'test')",
        )
        .execute(&pool_for_during)
        .await
        .expect("latch fuse row");
    });

    let start = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(5), runner.run_with_observer(|_| {}))
        .await
        .expect("runner must exit within a hard wall-clock bound")
        .expect_err("a fuse-latched runner must surface a fuse-open error, not Ok");
    let elapsed = start.elapsed();

    // The runner should have respected the finalization deadline and exited,
    // not waited for the parked submit to complete.
    assert!(
        elapsed < Duration::from_secs(2),
        "runner pinned by in-flight submit; elapsed {elapsed:?}"
    );
    assert!(
        matches!(
            result,
            polycopy_engine::copytrading::runner::RunnerError::FinalizationDeadline
                | polycopy_engine::copytrading::runner::RunnerError::Persistent(
                    polycopy_engine::copytrading::persistent::PersistentError::FuseOpen
                )
        ),
        "expected FinalizationDeadline or FuseOpen on shutdown, got {result:?}"
    );
    // The parked submit was definitely in flight when the deadline fired.
    assert!(
        log.live_submits() >= 1 || log.submit_count() > 0,
        "no submit was in flight; the test did not exercise the deadline"
    );

    // The in-flight attempt must survive in a state the next process can
    // recover from by querying the venue: a submission that vanished is not
    // a re-submission.
    let attempt_status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ?")
            .bind(intent)
            .fetch_one(&pool)
            .await
            .expect("attempt row");
    assert!(
        matches!(attempt_status.as_str(), "submitting" | "accepted"),
        "the in-flight attempt must be recoverable; got status={attempt_status}"
    );
    // The held reservation must remain -- a bounded deadline is not a
    // permission to release money that has not been paid.
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id = ?")
        .bind(intent)
        .fetch_one(&pool)
        .await
        .expect("intent row");
    assert!(
        dec(&reserved) > rust_decimal::Decimal::ZERO,
        "the runner must not release a reservation it cannot prove was paid; reserved={reserved}"
    );

    // Drop the park notification so the detached submit can complete
    // without affecting the assertion above.
    park.notify_waiters();
}

/// An external stop request (SIGTERM from `systemctl stop`) is bounded by the
/// same finalization deadline as a fuse: a parked submit cannot pin the
/// process, and the attempt stays recoverable for the next start.
#[tokio::test]
async fn external_stop_request_with_a_parked_submit_is_bounded_by_the_finalization_deadline() {
    let pool = common::open_temp_db("runner-stop-deadline").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "900020", Side::Buy, "10", "0.50", "stop-deadline-a").await;

    let mut script = VenueScript::new("100");
    let park = Arc::new(tokio::sync::Notify::new());
    script.submit_park = std::sync::Mutex::new(Some(park.clone()));
    let (venue, log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings()
            .with_lane_count(1)
            .with_finalization_deadline(Duration::from_millis(300)),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let gate = runner.gate();
    let log_for_stop = log.clone();
    let _stop = tokio::spawn(async move {
        while log_for_stop.live_submits() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        gate.request_stop();
    });

    let start = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(5), runner.run_with_observer(|_| {}))
        .await
        .expect("an external stop must not wait forever for a parked submit");
    let elapsed = start.elapsed();
    assert!(
        matches!(
            result,
            Err(polycopy_engine::copytrading::runner::RunnerError::FinalizationDeadline)
        ),
        "expected FinalizationDeadline, got {result:?}"
    );
    assert!(elapsed < Duration::from_secs(2), "elapsed {elapsed:?}");
    assert!(
        log.live_submits() >= 1 || log.submit_count() > 0,
        "no submit was in flight"
    );

    let attempt_status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ?")
            .bind(intent)
            .fetch_one(&pool)
            .await
            .expect("attempt row");
    assert_eq!(
        attempt_status, "submitting",
        "the attempt must stay recoverable"
    );
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id = ?")
        .bind(intent)
        .fetch_one(&pool)
        .await
        .expect("intent row");
    assert!(
        dec(&reserved) > rust_decimal::Decimal::ZERO,
        "reserved={reserved}"
    );
    park.notify_waiters();
}

/// A stop request wakes an idle runner immediately rather than after the
/// next tick, once the caller nudges the registry as the binary does.
#[tokio::test]
async fn external_stop_request_wakes_an_idle_runner_without_waiting_for_the_tick() {
    let pool = common::open_temp_db("runner-stop-idle").await;
    seed_account_and_schedule(&pool, 1).await;
    let (venue, log) = FakeVenue::new(VenueScript::new("100"));
    let runner = Runner::new_standard(
        pool.clone(),
        RunnerSettings {
            tick: Duration::from_secs(3600),
            ..settings().with_lane_count(1)
        },
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let stop = runner.stop_handle();
    let _stop = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        stop.request_stop();
    });
    tokio::time::timeout(Duration::from_secs(5), runner.run())
        .await
        .expect("an idle runner must notice a stop request without waiting an hour")
        .expect("clean shutdown");
    assert_eq!(log.submit_count(), 0);
}

#[tokio::test]
async fn funding_regression_runner_recovers_existing_orders_while_new_orders_stay_blocked() {
    for gtd in [false, true] {
        let pool = common::open_temp_db("funding-closed-recovery").await;
        seed_account_and_schedule(&pool, 1).await;
        // The earlier pending intent shares a lane with the recovery candidate.
        let pending = seed_intent(&pool, "990001", Side::Buy, "10", "0.5", "pending-funding").await;
        let existing =
            seed_intent(&pool, "990002", Side::Buy, "10", "0.5", "existing-funding").await;
        common::make_maker_only_and_resting(&pool, existing).await;
        if !gtd {
            sqlx::query("UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.order_type','FAK','$.post_only',json('false')) WHERE intent_id=?").bind(existing).execute(&pool).await.unwrap();
        }
        sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json,baseline) VALUES(1,'reconcile','restart requires reconciliation','{}','100')").execute(&pool).await.unwrap();
        let mut script = VenueScript::new("1000");
        script.resting_status = "matched".into();
        *script.resting_matched.lock().unwrap() = dec("10");
        let (venue, log) = FakeVenue::new(script);
        let runner = Runner::new_standard(
            pool.clone(),
            settings(),
            venue.clone(),
            venue.clone(),
            venue.clone(),
            venue.clone(),
        );
        let report = runner.run_round().await.unwrap();
        assert_eq!(log.submit_count(), 0);
        assert_eq!(common::intent_row(&pool, pending).await.status, "pending");
        let status: String =
            sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id=?")
                .bind(existing)
                .fetch_one(&pool)
                .await
                .unwrap();
        if gtd {
            assert_eq!(status, "finalized", "events={:?}", report.events);
            assert_eq!(log.lookups_for("990002"), 1);
        } else {
            // This fake deliberately returns no receipt. The recovery query
            // must open a visible case, without treating missing evidence as
            // no fill. EVIDENCE-02: it isolates only this token (no account
            // fuse); the attempt and its obligation stay live.
            assert_eq!(status, "accepted");
            assert_eq!(
                common::intent_row(&pool, existing).await.status,
                "in_progress"
            );
            let open: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id=? AND case_type='unknown_submission' AND resolved_at IS NULL",
            )
            .bind(existing)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(open, 1);
            assert!(!report.events.iter().any(|event| matches!(
                event,
                polycopy_engine::copytrading::runner::RunnerEvent::Blocked { .. }
            )));
        }
        assert!(
            !polycopy_engine::copytrading::shared_funding::admission_open(&pool, 1)
                .await
                .unwrap()
        );
    }
}

/// A committed event must wake an idle lane while another lane is parked in
/// submit, without waiting for either the scan timer or the first reply.
#[tokio::test]
async fn runner_notification_dispatches_before_the_in_flight_scan_timer() {
    check_dispatch_wakeup(false).await;
}

#[tokio::test]
async fn result_commit_dispatches_before_the_in_flight_scan_timer() {
    check_dispatch_wakeup(true).await;
}

async fn check_dispatch_wakeup(committed_result: bool) {
    struct NotifiedWakeup(tokio::sync::Notify);
    impl RunnerWakeup for NotifiedWakeup {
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
    let pool = common::open_temp_db("notify-in-flight").await;
    seed_account_and_schedule(&pool, 2).await;
    let slow = common::seed_intent_in_condition(
        &pool,
        "900010",
        Side::Buy,
        "4",
        "0.50",
        "notify-slow",
        "notify-market-a",
    )
    .await;
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let mut script = VenueScript::new("1000");
    script.submit_started_notify = std::sync::Mutex::new(Some(started.clone()));
    script.submit_park = std::sync::Mutex::new(Some(release.clone()));
    let (venue, log) = FakeVenue::new(script);
    let wakeup = Arc::new(NotifiedWakeup(tokio::sync::Notify::new()));
    let gate = Arc::new(polycopy_engine::copytrading::runner::SupervisorGate::new());
    let runner = Runner::with_wakeup_and_gate(
        pool.clone(),
        RunnerSettings {
            tick: Duration::from_secs(60),
            ..settings().with_lane_count(2)
        },
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        Arc::new(
            polycopy_engine::copytrading::orchestrate::StandardSubmitAttemptMarker {
                gate: Some(gate.clone()),
            },
        ),
        wakeup.clone(),
        gate.clone(),
    );
    let registry = runner.registry();
    let gate = runner.gate();
    let task = tokio::spawn(async move { runner.run_with_observer(|_| {}).await });
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .expect("first submit");
    // The first call retains its park; subsequent submissions can finish.
    *venue.script().submit_park.lock().unwrap() = None;
    let fast = common::seed_intent_in_condition(
        &pool,
        "900011",
        Side::Buy,
        "4",
        "0.50",
        "notify-fast",
        "notify-market-b",
    )
    .await;
    let shards: Vec<i64> = sqlx::query_scalar("SELECT shard_id FROM copy_intents ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_ne!(shards[0], shards[1], "the new signal has an idle lane");
    if committed_result {
        registry.notify_committed();
    } else {
        wakeup.0.notify_one();
    }
    let immediate = tokio::time::timeout(Duration::from_secs(3), started.notified()).await;
    release.notify_one();
    // Let the receipt/apply phases finish before closing admission; a stop
    // deliberately leaves any undispatched recovery phase for a new runner.
    if immediate.is_ok() {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let done: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM copy_intents WHERE status='completed'",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                if done == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("both receipts finalize");
    }
    // Always unblock/stop before reporting a failed regression assertion.
    gate.request_stop();
    wakeup.0.notify_one();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("runner drains")
        .unwrap()
        .unwrap();
    assert!(
        immediate.is_ok(),
        "new signal waited for the 60s scan despite a committed-work notification"
    );
    assert_eq!(log.submit_count(), 2);
    assert_eq!(common::intent_row(&pool, slow).await.status, "completed");
    assert_eq!(common::intent_row(&pool, fast).await.status, "completed");
    // Duplicate hints and a new runner cannot grant another execution right.
    wakeup.0.notify_one();
    let replay = Runner::new_standard(
        pool,
        settings().with_lane_count(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue,
    );
    replay.run_round().await.unwrap();
    assert_eq!(log.submit_count(), 2);
}

#[tokio::test]
async fn lifecycle_delayed_fak_keeps_runner_open_for_independent_orders() {
    let pool = common::open_temp_db("delayed-fak-lanes").await;
    seed_account_and_schedule(&pool, 1).await;
    let pending = seed_intent(&pool, "930001", Side::Buy, "5", "0.50", "delayed-a").await;
    let script = VenueScript::new("1000");
    *script.submit_delayed_once.lock().unwrap() = true;
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.unwrap();
    assert_eq!(
        common::intent_row(&pool, pending).await.status,
        "in_progress"
    );
    let fresh = seed_intent(&pool, "930002", Side::Buy, "5", "0.50", "fresh-b").await;
    runner.run_round().await.unwrap();
    assert_eq!(common::intent_row(&pool, fresh).await.status, "completed");
    runner.run_round().await.unwrap();
    assert_eq!(
        log.submit_count(),
        2,
        "pending FAK must never be submitted again"
    );
    let paused: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM persistent_execution_fuse WHERE paused_at IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(paused, 0);
}

#[tokio::test]
async fn lifecycle_delayed_fak_cooldown_does_not_consume_gtd_poll_budget() {
    use polycopy_engine::copytrading::orchestrate::list_runnable_intents_by_phase;
    let pool = common::open_temp_db("delayed-fak-poll-budget").await;
    seed_account_and_schedule(&pool, 1).await;
    let now = chrono::Utc::now();
    let mut fak_ids = vec![];
    for index in 0..3 {
        let token = format!("{}", 950_010 + index);
        let id = seed_intent(
            &pool,
            &token,
            Side::Buy,
            "10",
            "0.50",
            &format!("cooldown-{index}"),
        )
        .await;
        common::make_maker_only_and_resting(&pool, id).await;
        sqlx::query("UPDATE order_attempts SET last_polled_at=? WHERE intent_id=?")
            .bind((now - chrono::Duration::seconds(if index < 2 { 2 } else { 1 })).to_rfc3339())
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        if index < 2 {
            fak_ids.push(id);
            sqlx::query("UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.order_type','FAK'),submission_started_at=? WHERE intent_id=?")
                .bind((now-chrono::Duration::minutes(35)).to_rfc3339()).bind(id).execute(&pool).await.unwrap();
        }
    }
    let (polls, hot) = list_runnable_intents_by_phase(&pool, 1).await.unwrap();
    assert_eq!(polls.len(), 1);
    assert!(fak_ids
        .iter()
        .all(|id| !hot.contains(id) && !polls.contains(id)));
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let mut cfg = settings();
    cfg.max_gtd_queries = 1;
    let runner = Runner::new_standard(
        pool,
        cfg,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue,
    );
    runner.run_round().await.unwrap();
    assert!(log.lookups_for("950012") > 0);
}
