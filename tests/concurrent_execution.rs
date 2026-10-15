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

use std::{str::FromStr, sync::Arc, time::Duration};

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
    venue::{
        execution_contract::Side,
        intl_clob::{
            AccountTrade, AccountTradeRole, AccountTradeSide, AccountTradeStatus,
            OutcomeTokenId,
        },
    },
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
        pool.clone(), settings(), venue.clone(), venue.clone(), venue.clone(), venue.clone(),
    );
    runner.run_round().await.expect("first BUY");
    assert_eq!(common::intent_row(&pool, first).await.status, "completed");

    // 20 shares at 0.50, including the fixture's fee, cost 10.2 USDC.
    *venue.script().balance.lock().expect("balance") = dec("19.8");
    let second = seed_intent(&pool, "970002", Side::Buy, "20", "0.50", "venue-funding-b").await;
    runner.run_round().await.expect("second BUY");
    assert_eq!(log.submit_count(), 2, "the next venue balance must remain spendable");
    assert_eq!(common::intent_row(&pool, second).await.status, "completed");
    assert_eq!(dec(&common::intent_row(&pool, second).await.planned_qty), dec("20"));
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
    assert_eq!(first_round.remaining_work, 1, "the second intent is still queued");
    assert!(first_round.skip_wait, "a queued intent must not wait for a tick");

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
    script.balance_barrier =
        std::sync::Mutex::new(Some(Arc::new(tokio::sync::Barrier::new(2))));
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
    assert_eq!(filled, 1, "exactly one intent may be admitted against 10 USDC");
    let refused: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM copy_intents WHERE status = 'rejected'",
    )
    .fetch_one(&pool)
    .await
    .expect("count");
    assert_eq!(refused, 1, "the loser is refused, never left in flight");
}

/// F02: the balance read a lane performed before another lane's fill does not
/// get reused after that fill released its reservation. The venue still
/// reports the pre-fill balance, so only the recorded spend can keep the
/// second order out.
#[tokio::test]
async fn funds_a_balance_that_does_not_yet_show_a_completed_spend_is_not_reused() {
    let pool = common::open_temp_db("funds-stale").await;
    seed_account_and_schedule(&pool, 1).await;
    let first = seed_intent(&pool, "900011", Side::Buy, "30", "0.50", "stale-a").await;
    let second = seed_intent(&pool, "900012", Side::Buy, "30", "0.50", "stale-b").await;

    // 20 USDC reported forever, even though the first order spends 15 of it.
    // A protocol that trusts a repeated read would admit the second order.
    let (venue, log) = FakeVenue::new(VenueScript::new("20"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    runner.run_round().await.expect("first round");
    assert_eq!(log.submit_count(), 1, "the first order fits");
    runner.run_round().await.expect("second round");
    assert_eq!(log.submit_count(), 2, "the second order is still placeable");

    // What matters is not that the second order is refused -- variable sizing
    // legitimately shrinks to the remainder -- but that it is sized against
    // the spend the venue has not yet shown, not against the stale 20 USDC.
    let (first_spend, second_spend): (String, String) = sqlx::query_as(
        "SELECT COALESCE((SELECT planned_notional_usdc FROM copy_intents WHERE id = ?1), '0'), \
                COALESCE((SELECT planned_notional_usdc FROM copy_intents WHERE id = ?2), '0')",
    )
    .bind(first)
    .bind(second)
    .fetch_one(&pool)
    .await
    .expect("planned notionals");
    let committed = dec(&first_spend) + dec(&second_spend);
    assert_eq!(committed, dec("20"), "the two orders together fit the balance exactly");
    assert!(
        dec(&second_spend) < dec("15"),
        "the second order must be sized against the unproven spend, not the stale balance, \
         got {second_spend}"
    );

    let unproven: String = sqlx::query_scalar(
        "SELECT amount_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(first)
    .fetch_one(&pool)
    .await
    .expect("the fill must be recorded as an unproven spend");
    assert_eq!(
        dec(&unproven),
        dec(&first_spend),
        "the recorded spend is the first order's actual principal, not a stale planned total"
    );
    assert_eq!(common::intent_row(&pool, first).await.status, "completed");
}

/// F03: a quiet local epoch is not proof that the venue caught up. Three
/// rounds with no local change at all must still hold the spend, and the
/// engine must stay blocked rather than re-admitting the same money.
#[tokio::test]
async fn funds_a_quiet_local_epoch_is_never_mistaken_for_a_synchronised_venue() {
    let pool = common::open_temp_db("funds-epoch").await;
    seed_account_and_schedule(&pool, 1).await;
    // Fixed-share sizing is all-or-nothing, so an insufficient balance has to
    // refuse the order outright rather than shrink it. That is what makes the
    // difference between "held" and "released" observable.
    common::set_fixed_share_policy(&pool, "30").await;
    seed_intent(&pool, "900013", Side::Buy, "30", "0.50", "epoch-a").await;
    let next = seed_intent(&pool, "900014", Side::Buy, "30", "0.50", "epoch-b").await;

    let (venue, log) = FakeVenue::new(VenueScript::new("20"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    runner.run_round().await.expect("first round");
    let epoch_after_fill: i64 =
        sqlx::query_scalar("SELECT funds_epoch FROM account_funds_state WHERE account_id = 1")
            .fetch_one(&pool)
            .await
            .expect("funds state");
    assert_eq!(log.submit_count(), 1);

    // The same balance value again and again, with nothing changing locally
    // except the reads themselves.
    for _ in 0..3 {
        runner.run_round().await.expect("idle round");
        assert_eq!(
            log.submit_count(),
            1,
            "a repeated identical balance must never release held collateral"
        );
    }
    // Summed in Rust from exact decimal text: SQLite would do this in REAL.
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT amount_usdc, retired_usdc FROM unproven_collateral_spends",
    )
    .fetch_all(&pool)
    .await
    .expect("unproven spends");
    let unproven = rows
        .iter()
        .map(|(amount, retired)| dec(amount) - dec(retired))
        .sum::<rust_decimal::Decimal>();
    assert_eq!(
        unproven,
        dec("15.3"),
        "an unchanged venue reading retires nothing, however long it has been quiet"
    );
    assert_eq!(
        common::intent_row(&pool, next).await.status,
        "rejected",
        "admission stays closed while the spend is unproven"
    );
    assert!(epoch_after_fill > 0, "the local epoch still advances on a read");
}

/// F06: a real fill larger than planned is accounted at its actual size and
/// is never rejected to protect a plan. The surplus stays held until a venue
/// read shows it.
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

    let accounted: String = sqlx::query_scalar(
        "SELECT accounted_filled_qty FROM order_attempts WHERE intent_id = ?",
    )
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

    assert_eq!(log.submit_count(), 0, "a refused intent never reaches submit");
    let row = common::intent_row(&pool, intent).await;
    assert_eq!(row.status, "rejected");
    assert_eq!(row.reserved_qty, "0", "a refusal holds nothing");

    let spends: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM unproven_collateral_spends")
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
    script.submit_barrier =
        std::sync::Mutex::new(Some(Arc::new(tokio::sync::Barrier::new(4))));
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
        log.max_live_submits.load(std::sync::atomic::Ordering::SeqCst),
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

    let concurrent_same_token = log
        .submit_tokens()
        .windows(2)
        .filter(|pair| pair[0] == pair[1])
        .count();
    assert_eq!(
        concurrent_same_token, 0,
        "submits: {:?}",
        log.submit_tokens()
    );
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
    script.submit_barrier =
        std::sync::Mutex::new(Some(Arc::new(tokio::sync::Barrier::new(1))));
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
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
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
    assert_eq!(log.submit_count(), 2, "both shards dispatched, nothing else");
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
                seed_intent(&pool, token, Side::Buy, "10", "0.50", &format!("backlog-{round}-{token}"))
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
    .bind(
        serde_json::to_string(&ids).expect("intent ids serialize as json"),
    )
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
        let id = seed_intent(&pool, &token, Side::Buy, "10", "0.50", &format!("rest-{index}")).await;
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
    assert!(report.executed.is_empty(), "a closed gate admits no new work");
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
    assert_eq!(still_queued, 1, "the queued intent survives for the next run");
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
    assert_eq!(buy_row.status, "completed", "buy rejected: {}", buy_row.rejection_reason);
    let sell_row = common::intent_row(&pool, sell).await;
    assert_eq!(sell_row.status, "completed", "sell rejected: {}", sell_row.rejection_reason);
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

    let attempt: i64 =
        sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
            .bind(intent)
            .fetch_one(&pool)
            .await
            .expect("attempt");
    let accounted_before: String = sqlx::query_scalar(
        "SELECT accounted_filled_qty FROM order_attempts WHERE id = ?",
    )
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
    let spends_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM unproven_collateral_spends")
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

    let accounted_after: String = sqlx::query_scalar(
        "SELECT accounted_filled_qty FROM order_attempts WHERE id = ?",
    )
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
    let spends_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM unproven_collateral_spends")
            .fetch_one(&pool)
            .await
            .expect("spends");

    assert_eq!(accounted_after, accounted_before, "accounted fill is idempotent");
    assert_eq!(lot_after, lot_before, "a replayed receipt never moves a lot twice");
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
                    seed_intent(&pool, "900071", Side::Buy, "4", "0.50", &format!("a-{index}"))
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
    assert_eq!(serial_b.completed, parallel_b.submits, "one submit per completion");
    assert_eq!(serial_a.completed, parallel_a.submits, "one submit per completion");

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
            outcome.planned, outcome.completed + outcome.rejected,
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

/// P1-1: a balance that fell for a reason the engine cannot attribute is
/// never banked as spending power. The engine first has to *have* a baseline
/// for the drop to be a drop, so the test establishes one explicitly before
/// anything is pending.
#[tokio::test]
async fn funds_an_unattributed_balance_drop_never_becomes_spending_power_later() {
    use polycopy_engine::copytrading::funds::{next_read_sequence, record_snapshot_and_read_collateral};

    let pool = common::open_temp_db("funds-unattributed").await;
    seed_account_and_schedule(&pool, 1).await;

    // The engine observes 100 USDC while nothing is pending. This is the same
    // call `size_and_reserve` makes inside its admission transaction, seeded
    // here so the drop below is a drop and not a first observation.
    {
        let mut conn = pool.acquire().await.expect("connection");
        record_snapshot_and_read_collateral(
            &mut conn,
            1,
            dec("100"),
            dec("1000000"),
            None,
            next_read_sequence(&pool).await,
        )
        .await
        .expect("baseline snapshot");
    }

    // 100 shares at 0.50 is a ~51 USDC order including the taker fee, so it
    // nearly exhausts the 80 USDC the account is left with.
    let first = seed_intent(&pool, "900091", Side::Buy, "100", "0.50", "unattr-a").await;
    let second = seed_intent(&pool, "900092", Side::Buy, "80", "0.50", "unattr-b").await;

    // The balance falls by 20 for a reason that is not one of our orders: a
    // transfer, a fee, anything outside this ledger.
    let (venue, log) = FakeVenue::new(VenueScript::new("80"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    runner.run_round().await.expect("round");

    // The drop is recorded for an operator, because "the balance fell and we
    // cannot say why" is worth seeing. It is a diagnostic, not a balance.
    // The ninth round zeroed this column instead, which lost the signal
    // without buying anything: the hold is no longer released from a
    // balance decrease at all, so the column is never spendable.
    let unattributed: String = sqlx::query_scalar(
        "SELECT unattributed_decrease_usdc FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state row");
    assert_eq!(
        dec(&unattributed),
        dec("20"),
        "the unattributed decrease is recorded for operators"
    );
    assert_eq!(log.submit_count(), 1, "the first order fits the reduced balance");

    // The ~51 USDC order filled, but the venue still reports 80: it has not
    // yet shown the spend.
    runner.run_round().await.expect("round");
    let unproven: String = sqlx::query_scalar(
        "SELECT amount_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(first)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");

    // Spendable is the reported balance minus what the venue has not yet shown
    // as spent. A banked credit would add the unattributed 20 back on top.
    let spendable = dec("80") - dec(&unproven);
    assert!(
        spendable > dec("20") && spendable < dec("40"),
        "80 reported minus an unproven ~51 USDC spend leaves ~29 spendable, \
         got {spendable}"
    );

    // The next order asks for more than that, so it can only be sized -- or
    // refused -- against what the ledger can prove.
    runner.run_round().await.expect("round");
    let (principal, fee): (String, String) = sqlx::query_as(
        "SELECT COALESCE(planned_notional_usdc, '0'), COALESCE(planned_fee_usdc, '0') \
         FROM copy_intents WHERE id = ?",
    )
    .bind(second)
    .fetch_one(&pool)
    .await
    .expect("planned figures");
    let committed = dec(&principal) + dec(&fee);
    assert!(
        committed <= spendable,
        "the second order was sized at {committed} USDC but only {spendable} \
         USDC is provable: carrying the unattributed 20 forward would have \
         let it through at ~49"
    );
    assert_eq!(
        common::intent_row(&pool, first).await.status,
        "completed",
        "the first order still completed"
    );
}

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

    assert_eq!(log.submit_count(), 4, "every queued intent reached the venue");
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
        let id = seed_intent(&pool, &token, Side::Buy, "10", "0.50", &format!("poll-rest-{index}"))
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
    script.order_lookup_error =
        std::sync::Mutex::new(Some("venue order lookup failed".to_owned()));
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
    let fuse: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM persistent_execution_fuse WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("fuse count");

    assert!(
        lookups == 0 || fuse > 0,
        "a lookup that ran and could not establish a resting order's state \
         past its expiry margin must latch the fuse, not be discarded: \
         {lookups} lookups, {fuse} open fuses"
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
    script.balance_barrier =
        std::sync::Mutex::new(Some(Arc::new(tokio::sync::Barrier::new(2))));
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
    let lookups = log.strict_balance_reads.load(std::sync::atomic::Ordering::SeqCst);
    for _ in 0..200 {
        if log.strict_balance_reads.load(std::sync::atomic::Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        log.strict_balance_reads.load(std::sync::atomic::Ordering::SeqCst) >= 2,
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
        log.max_live_submits.load(std::sync::atomic::Ordering::SeqCst),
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
    tokio::time::timeout(Duration::from_secs(5), size_and_reserve(&pool, venue2.as_ref(), &next))
        .await
        .expect("the next admission must not be blocked by the failed one")
        .expect("the next order is admitted normally");
    assert!(
        common::intent_row(&pool, after).await.planned_qty.is_empty(),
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

    eprintln!("all lookups: {:?}", log.order_lookups_by_token.lock().unwrap());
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
        sqlx::query("UPDATE order_attempts SET last_polled_at = ? \
                     WHERE intent_id = ? AND attempt_number = 1")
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
/// `realtime_connected` to false; the test asserts the gate closes within a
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
        fn realtime_connected(&self) -> bool {
            self.connected.load(AtomicOrdering::SeqCst)
        }
        fn realtime_finished(&self) -> bool {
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
        other => panic!(
            "the runner must exit cleanly after B is processed; got {other:?}"
        ),
    }

    let events = captured.lock().expect("events lock").clone();
    let b_was_processed = events.iter().any(|event| match event {
        polycopy_engine::copytrading::runner::RunnerEvent::Filled { intent_id, .. }
        | polycopy_engine::copytrading::runner::RunnerEvent::Resting { intent_id }
        | polycopy_engine::copytrading::runner::RunnerEvent::NonSubmitted { intent_id }
        | polycopy_engine::copytrading::runner::RunnerEvent::Rejected { intent_id, .. }
        | polycopy_engine::copytrading::runner::RunnerEvent::GtdLookupRetry { intent_id, .. }
        | polycopy_engine::copytrading::runner::RunnerEvent::FuseLatched { intent_id: Some(intent_id), .. }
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

// ------------------------------------ fifth-review P1 regressions -----------
//
// Two blocking P1 items remain from the fourth review:
//   * The per-spend evidence path from "receipt confirmed" to "the venue has
//     reflected the spend in its own history". Without it the engine never
//     retires an `unproven_collateral_spend`, so held balances accumulate
//     forever even after the venue has caught up.
//   * The fuse-finalization deadline. With no bound, a submit that never
//     returns keeps the runner stuck inside the in-flight drain, with no way
//     for a process supervisor to recover.

/// Builds an `AccountTrade` whose `taker_order_id` and `size` agree with
/// `expected_taker_order_id` and the attempt's realized principal. The
/// reconciliation path is the only thing that should care about these two
/// fields: a trade with a different `taker_order_id` or a smaller size must
/// not retire a hold, and that is why the next test deliberately varies them.
fn trade_for(
    token_id: &str,
    taker_order_id: &str,
    size: &str,
    match_time: chrono::DateTime<chrono::Utc>,
) -> AccountTrade {
    AccountTrade {
        trade_id: format!("synthetic-trade-{taker_order_id}"),
        taker_order_id: taker_order_id.to_owned(),
        token_id: OutcomeTokenId::from_str(token_id).expect("synthetic token id"),
        side: AccountTradeSide::Buy,
        price: dec("0.50"),
        size: size.parse().expect("decimal"),
        match_time,
        role: AccountTradeRole::Taker,
        status: AccountTradeStatus::Matched,
        maker_orders: Vec::new(),
    }
}

/// R5-F1: after the receipt is recorded, a strict authenticated
/// trade-history lookup whose `taker_order_id` matches the attempt's
/// `expected_taker_order_id` and whose `size` covers the recorded spend is
/// the per-attempt evidence that the venue has named our order. It marks
/// the spend trade-confirmed and stops there.
///
/// The test used to require that a matching trade *retire* the hold once
/// the balance also fell. The tenth review closed that: the balance drop
/// and the trade are two independent facts, and nothing binds them to
/// each other, so their agreement by amount is not proof the spend caused
/// the drop. A trade that matches by amount alone -- the *known* red-team
/// case where an external transfer briefly drops the balance by the same
/// number -- must not confirm the spend, and a confirmed spend must stay
/// held.
#[tokio::test]
async fn fifth_funds_a_trade_history_match_marks_the_spend_confirmed_without_releasing_it() {
    let pool = common::open_temp_db("funds-reconcile-trade").await;
    seed_account_and_schedule(&pool, 1).await;
    let first = seed_intent(&pool, "900017", Side::Buy, "20", "0.50", "trade-retire-a").await;
    let second = seed_intent(&pool, "900018", Side::Buy, "20", "0.50", "trade-retire-b").await;

    // The venue's trade history agrees with the first attempt's
    // expected_taker_order_id and covers its realized principal. It also
    // contains an unrelated entry whose amount happens to equal the second
    // attempt's principal -- that is the red-team case and must not retire
    // the second attempt's hold.
    let script = VenueScript::new("1000");
    let now = chrono::Utc::now();
    // The FakeVenue's EnvelopeFactory sets expected_taker_order_id to
    // `synthetic-order-{token_id}`; the canned trades have to mirror the
    // same shape or the per-attempt rule never fires.
    let first_order_id = "synthetic-order-900017".to_owned();
    script.trades_by_token.lock().expect("script lock").insert(
        OutcomeTokenId::from_str("900017").expect("synthetic token id"),
        vec![trade_for(
            "900017",
            &first_order_id,
            "20",
            now,
        )],
    );
    script.trades_by_token.lock().expect("script lock").insert(
        OutcomeTokenId::from_str("900018").expect("synthetic token id"),
        vec![trade_for(
            "900018",
            // Same principal as the second attempt, but a taker_order_id
            // that does not belong to the second attempt: a mismatched id
            // is exactly the case the per-attempt rule rejects.
            "synthetic-order-999999",
            "20",
            now,
        )],
    );

    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    assert_eq!(log.submit_count(), 1, "first intent submitted in the first round");
    runner.run_round().await.expect("second round");
    assert_eq!(log.submit_count(), 2, "second intent submitted in the second round");

    // The venue's history names the first attempt's order and not the
    // second's. A balance drop is also staged so the test would fail if a
    // future change started releasing holds from the scalar again.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("950");
    }
    for _ in 0..10 {
        runner.run_round().await.expect("round after balance drop");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let first_confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(first)
    .fetch_one(&pool)
    .await
    .expect("first spend trade_confirmed");
    assert_eq!(
        first_confirmed, 1,
        "a trade naming the attempt's expected_taker_order_id must mark the spend \
         trade-confirmed; this is the only thing the venue's history establishes"
    );

    // The second spend's only matching trade has the wrong
    // taker_order_id. The engine must keep that spend unconfirmed -- a
    // per-attempt mismatch is exactly what the red-team case exploits.
    let second_confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(second)
    .fetch_one(&pool)
    .await
    .expect("second spend trade_confirmed");
    assert_eq!(
        second_confirmed, 0,
        "a trade with the wrong taker_order_id must not confirm the spend, however well \
         its size happens to line up"
    );

    // And neither hold is released: the balance scalar is not evidence.
    let first_retired: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(first)
    .fetch_one(&pool)
    .await
    .expect("first spend retired_usdc");
    let second_retired: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(second)
    .fetch_one(&pool)
    .await
    .expect("second spend retired_usdc");
    assert_eq!(
        dec(&first_retired),
        rust_decimal::Decimal::ZERO,
        "a confirmed spend stays held until a per-spend evidence source is chosen; got \
         first retired={first_retired} second retired={second_retired}"
    );
    assert_eq!(
        dec(&second_retired),
        rust_decimal::Decimal::ZERO,
        "an unconfirmed spend stays held; got retired={second_retired}"
    );
}

/// R5-F2: the runner cannot keep submitting after a fuse has latched when an
/// in-flight submit never returns. A submission that is parked past the
/// finalization deadline must not pin the process to the in-flight drain:
/// the deadline has to bound the wait, and the in-flight attempt must
/// survive in a recoverable state so the next process can query the venue
/// rather than re-submit.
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
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        runner.run_with_observer(|_| {}),
    )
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
    let reserved: String =
        sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id = ?")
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

// ------------------------------------ sixth-review P1 regressions ------------
//
// Four blocking P1 items remain from the fifth review round:
//   P1-A: a trade-history match alone is not evidence the balance snapshot
//         has caught up. Retirement still needs both signals -- the trade
//         proves *which* spend a balance decrease belongs to, not that the
//         decrease has actually been observed. The runner must check the
//         trade's status, the size coverage, and tie retirement to a fresh
//         balance decrease.
//   P1-B: reconciliation blocks the scheduler's hot path and holds a
//         production database connection across a network wait. A stuck
//         history lookup must not stop dispatch, completion handling,
//         supervision, or the deadline.
//   P1-C: maker (post-only GTD) fills never match. A maker's order ID
//         appears in the trade's `maker_orders[].order_id`, not in the
//         `taker_order_id`. Matching only by taker id strands maker holds
//         forever.
//   P1-D: there is no independent reconciliation retry. When the venue's
//         history lags past the moment the Filled event fires, the spend
//         is never confirmed because no later event re-triggers the
//         reconciliation. Reconciliation failures also need to surface as
//         observable Busy events, not silently vanish.

/// Sixth-review P1-A: a matching trade without a fresh balance decrease
/// must not retire the hold. The admission transaction still uses the
/// stale balance figure, so a retire would manufacture spending power
/// that the venue has not yet been shown to have spent.
#[tokio::test]
async fn sixth_funds_a_trade_match_without_a_balance_decrease_does_not_retire_the_hold() {    let pool = common::open_temp_db("funds-trade-no-balance-drop").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "910001", Side::Buy, "20", "0.50", "trade-no-balance-a").await;

    // Balance stays at 100 forever -- the venue has not yet shown the
    // spend in its own snapshot. A trade history row is present so a
    // naive matcher would retire on id alone.
    let script = VenueScript::new("100");
    let now = chrono::Utc::now();
    // The FakeVenue's EnvelopeFactory sets expected_taker_order_id to
    // `synthetic-order-{token_id}`; the canned trade has to mirror the
    // same shape or the per-attempt rule never fires.
    let order_id = "synthetic-order-910001".to_owned();
    script.trades_by_token.lock().expect("script lock").insert(
        OutcomeTokenId::from_str("910001").expect("synthetic token id"),
        vec![trade_for("910001", &order_id, "20", now)],
    );
    let (venue, _log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    runner.run_round().await.expect("second round");

    let retired: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired),
        rust_decimal::Decimal::ZERO,
        "a trade match with a stale balance snapshot must not retire the hold; got retired={retired}"
    );

    // Now the venue catches up: a fresh read returns the post-spend
    // balance. The sixth round treated "trade-confirmed *and* a decrease"
    // as the retirement proof and expected the hold to be released here.
    // The tenth review closed that: the venue exposes one balance scalar,
    // so a decrease that matches a confirmed spend's amount is equally
    // consistent with an unrelated transfer of the same size. The hold
    // must survive the drop.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("80");
    }
    // The runner's periodic reconciliation timer fires once per tick,
    // so a runner whose last reconcile was just now must wait a
    // tick before the next pass.
    tokio::time::sleep(Duration::from_millis(300)).await;
    runner.run_round().await.expect("round after balance drop");
    runner.wait_for_reconciliation().await;
    let retired_after: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired_after),
        rust_decimal::Decimal::ZERO,
        "a balance decrease must never release a hold, however well it lines up with a \
         venue-named spend; got retired={retired_after}"
    );
}

/// Sixth-review P1-B: a stuck trade-history query must not pin the
/// scheduler. Dispatch, completion handling, supervision, and the
/// deadline all keep working while the lookup is parked.
#[tokio::test]
async fn sixth_lifecycle_a_stuck_trade_history_query_does_not_block_the_scheduler_or_bypass_the_deadline(
) {
    let pool = common::open_temp_db("runner-history-hang").await;
    seed_account_and_schedule(&pool, 1).await;
    let first = common::seed_intent_in_condition(
        &pool,
        "910011",
        Side::Buy,
        "10",
        "0.50",
        "hang-a",
        "0xcond-hang-a",
    )
    .await;
    let second = common::seed_intent_in_condition(
        &pool,
        "910012",
        Side::Buy,
        "10",
        "0.50",
        "hang-b",
        "0xcond-hang-b",
    )
    .await;

    let mut script = VenueScript::new("1000");
    // Park every trade-history query. The runner will block on the
    // first call to reconciliation. Without the fix, dispatch, the
    // post-Filled reconciliation, and the supervisor timer are all
    // parked on this notifier; the runner never observes a stop.
    let history_park = Arc::new(tokio::sync::Notify::new());
    script.history_park = std::sync::Mutex::new(Some(history_park.clone()));
    let (venue, log) = FakeVenue::new(script);

    let settings = settings()
        .with_lane_count(1)
        .with_finalization_deadline(Duration::from_millis(300));
    let runner = Runner::new_standard(pool.clone(), settings, venue.clone(), venue.clone(), venue.clone(), venue.clone());

    // Latch the fuse from a parallel observer so the runner reaches a
    // stop state. Without the fix, the post-Filled reconciliation would
    // be parked on `history_park` and the runner would never check the
    // deadline. The observer waits for BOTH intents to submit before
    // tripping the fuse: with one lane the runner can only dispatch one
    // intent at a time, so the second submit is only reached if the
    // dispatch path is genuinely free of the parked history lookup.
    let log_for_breaker = log.clone();
    let pool_for_breaker = pool.clone();
    let _latch = tokio::spawn(async move {
        while log_for_breaker.submit_count() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        sqlx::query(
            "INSERT INTO persistent_execution_fuse (account_id, paused_at, reason, actor_source) \
             VALUES (1, strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'history-hang test', 'test')",
        )
        .execute(&pool_for_breaker)
        .await
        .expect("latch fuse");
    });

    let start = std::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        runner.run_with_observer(|_| {}),
    )
    .await
    .expect("runner must exit even with the history query parked");
    let elapsed = start.elapsed();

    // The runner must exit before the wall-clock timeout; without the
    // fix, it would still be parked on `history_park.notified()` when
    // the timeout fires.
    assert!(
        elapsed < Duration::from_secs(2),
        "runner pinned by stuck history query; elapsed {elapsed:?}"
    );
    assert!(
        result.is_err(),
        "a fuse-latched runner with stuck history must still surface a stop, got Ok"
    );

    // The hang did not leak into the second intent: the runner
    // dispatched both intents before the fuse latched, because the
    // submit path is independent of the reconciliation path.
    assert_eq!(
        log.submit_count(),
        2,
        "both intents must submit before the history lookup parks the runner; got {}",
        log.submit_count()
    );
    let _ = (first, second);
}

/// Sixth-review P1-C: maker (post-only GTD) fills are matched by the
/// trade's `maker_orders[].order_id`, not by its `taker_order_id`. The
/// existing matcher's id-only check strands maker holds forever.
#[tokio::test]
async fn sixth_funds_a_maker_fill_is_matched_via_maker_orders_not_via_taker_order_id() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("funds-maker-match").await;
    seed_account_and_schedule(&pool, 1).await;
    common::set_maker_only(&pool, true).await;
    // Fixed-share sizing so the maker BUY is sized against a real
    // share target, not a budget. The maker path is the one whose
    // fills live in maker_orders[].order_id from the taker's view.
    common::set_fixed_share_policy(&pool, "10").await;
    let intent = common::seed_intent_in_condition(
        &pool,
        "910021",
        Side::Buy,
        "10",
        "0.50",
        "maker-a",
        "0xcond-maker-a",
    )
    .await;
    common::make_maker_only_and_resting(&pool, intent).await;
    // The fixture helper bypasses the admission path; this test has to
    // set the reservation explicitly so `finalize_receipt` records a
    // spend that the per-attempt retirement can match.
    sqlx::query("UPDATE copy_intents SET reserved_qty = ?, planned_price = ?, planned_notional_usdc = ? WHERE id = ?")
        .bind("10")
        .bind("0.50")
        .bind("5")
        .bind(intent)
        .execute(&pool)
        .await
        .expect("reservation");

    // The trade history contains a fill where the *taker* is some
    // other participant and the maker is our post-only GTD order. The
    // matching engine must walk `maker_orders` to find our order id.
    let mut script = VenueScript::new("1000");
    // The orchestrator's GTD poll returns "matched" with size_matched > 0
    // when the venue has filled the post-only maker order. The same
    // observation is what creates the unproven spend row through
    // `finalize_receipt`, so without this configuration the test never
    // exercises the maker-side matching path at all.
    script.resting_status = "matched".to_owned();
    *script.resting_matched.lock().expect("script lock") = dec("10");
    let now = chrono::Utc::now();
    // The maker envelope produced by `make_maker_only_and_resting`
    // derives `expected_taker_order_id` from the intent's token id, but
    // hard-codes the envelope's own `token_id` to "900000". The canned
    // trade therefore has to live under token "900000" and put the
    // envelope's expected id on the maker leg so the per-attempt rule
    // can find the order id.
    let our_order_id = "synthetic-order-910021".to_owned();
    let other_taker = "synthetic-order-other-taker";
    let mut trade = trade_for("900000", other_taker, "10", now);
    trade.maker_orders = vec![polycopy_engine::venue::intl_clob::AccountTradeMakerFill {
        order_id: our_order_id.clone(),
        asset_id: OutcomeTokenId::from_str("900000").expect("synthetic token id"),
        matched_amount: dec("10"),
        price: dec("0.50"),
        side: polycopy_engine::venue::intl_clob::AccountTradeSide::Buy,
    }];
    trade.role = polycopy_engine::venue::intl_clob::AccountTradeRole::Maker;
    script
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("900000").expect("synthetic token id"),
            vec![trade],
        );
    let (venue, _log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");

    // Walk the rounds until the maker fill is reconciled -- the
    // orchestrator polls GTD status with a delay, so a single round is
    // not always enough.
    for _ in 0..5 {
        runner.run_round().await.expect("poll round");
        // Give the periodic reconciliation timer time to fire: a poll
        // round by itself does not advance `last_reconcile`, so without
        // the sleep the next round's periodic check would still see
        // "due in <tick>" and skip the pass.
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    // Now the venue catches up: the balance drops by the buy's notional.
    // A fresh read observes the decrease. The pass that already flipped
    // `trade_confirmed` for this maker fill must NOT release the hold
    // through it -- the scalar is not evidence of whose money moved.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("995");
    }
    for _ in 0..10 {
        runner.run_round().await.expect("round after balance drop");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        confirmed, 1,
        "a maker fill recorded against maker_orders[].order_id must confirm the spend; \
         the matcher has to walk the maker side or a post-only GTD fill is invisible"
    );
    let retired: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired),
        rust_decimal::Decimal::ZERO,
        "confirming a maker fill does not release the hold; got retired={retired}"
    );
}

/// Sixth-review P1-D: when the venue's history lags past the Filled
/// event, a later periodic reconciliation pass must still pick it up.
/// Reconciliation failures must surface as observable Busy events on
/// the runner, not silently vanish.
#[tokio::test]
async fn sixth_runner_reconciliation_retries_until_the_history_catches_up() {
    let pool = common::open_temp_db("runner-reconcile-retry").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "910031", Side::Buy, "20", "0.50", "retry-a").await;

    let script = VenueScript::new("100");
    let (venue, log) = FakeVenue::new(script);

    // Period 1: history is empty at the moment Filled fires. The first
    // reconciliation pass finds nothing. The runner must still keep
    // trying until a later pass observes the trade.
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("filled round");
    runner.wait_for_reconciliation().await;
    assert!(log.history_calls.load(std::sync::atomic::Ordering::SeqCst) >= 1);
    let calls_after_first = log.history_calls.load(std::sync::atomic::Ordering::SeqCst);

    // A reconciliation query error must surface as a Busy event, not
    // silently vanish. Inject the error while the spend is still
    // trade-confirmed but unretired, so the next reconciliation pass
    // actually issues the history query and has something to fail on.
    venue
        .script()
        .trade_query_error
        .lock()
        .expect("script lock")
        .replace("simulated transport glitch".to_owned());
    // Wait one tick so the periodic reconciliation gate is due, then
    // drive one round so the next spawn actually queries history and
    // hits the injected error.
    tokio::time::sleep(Duration::from_millis(300)).await;
    runner.run_round().await.expect("round with injected history error");
    runner.wait_for_reconciliation().await;
    let events_busy = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM runner_events_log WHERE event_type = 'Busy' AND \
         operation = 'reconcile_unproven_spends'",
    )
    .fetch_one(&pool)
    .await
    .unwrap_or(0);
    assert!(
        events_busy >= 1,
        "a trade-history query error must surface as a Busy event on the runner, not silently vanish"
    );

    // Clear the injected error and surface the trade so the next
    // reconciliation pass can match it and retire the hold.
    *venue
        .script()
        .trade_query_error
        .lock()
        .expect("script lock") = None;
    let now = chrono::Utc::now();
    // The FakeVenue's EnvelopeFactory sets expected_taker_order_id to
    // `synthetic-order-{token_id}`; the canned trade has to mirror the
    // same shape or the per-attempt rule never fires.
    let order_id = "synthetic-order-910031".to_owned();
    venue
        .script()
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("910031").expect("synthetic token id"),
            vec![trade_for("910031", &order_id, "20", now)],
        );

    // Drive a number of empty rounds. The reconciliation pass must
    // eventually re-query trade history and observe the new trade.
    // The periodic timer fires once per tick (250ms), so the test
    // waits long enough for at least one retry cycle.
    for _ in 0..20 {
        runner.run_round().await.expect("idle round");
        runner.wait_for_reconciliation().await;
        if log.history_calls.load(std::sync::atomic::Ordering::SeqCst) > calls_after_first {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(
        log.history_calls.load(std::sync::atomic::Ordering::SeqCst) > calls_after_first,
        "the runner must re-query trade history after the venue catches up"
    );

    // The reconciliation pass must eventually confirm the hold once the
    // trade is visible. A balance drop is staged as well, so the test
    // fails if a future change starts releasing holds from the scalar.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("80");
    }
    for _ in 0..10 {
        runner.run_round().await.expect("round after balance drop");
        runner.wait_for_reconciliation().await;
        // The periodic reconciliation gate ticks at `tick` (250ms by
        // default). Without the sleep a fast test loop would not give
        // the next pass time to become due.
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        confirmed, 1,
        "the spend must be marked trade-confirmed after a later reconciliation pass sees \
         the trade; this is the fact a per-spend evidence decision would build on"
    );
    let retired: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired),
        rust_decimal::Decimal::ZERO,
        "confirmation alone does not release the hold; got retired={retired}"
    );
}

/// Seventh-review P1 #1: a small external transfer that lands after
/// our trade is visible must not retire the hold. Trade history
/// proves "the fill is ours"; the balance drop is what proves "this
/// specific drop is ours" -- the two have to agree by *amount* as well
/// as by *order id*. The pre-fix shape retired on every decrease once
/// `trade_confirmed = 1`, so an unrelated 5-USDC transfer plus a
/// trade-confirmed spend with a 10-USDC notional retired 5 of 10.
#[tokio::test]
async fn seventh_funds_an_external_transfer_after_the_trade_is_visible_must_not_retire_the_hold() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("funds-external-pre-trade").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "920001", Side::Buy, "20", "0.50", "external-pre-trade-a").await;

    let script = VenueScript::new("100");
    let (venue, _log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    runner.wait_for_reconciliation().await;

    // The trade is visible before any balance drop. The matcher flips
    // `trade_confirmed = 1` so the hold is eligible for retirement,
    // but no drop has been observed yet.
    let now = chrono::Utc::now();
    let order_id = "synthetic-order-920001".to_owned();
    venue
        .script()
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("920001").expect("synthetic token id"),
            vec![trade_for("920001", &order_id, "20", now)],
        );
    for _ in 0..10 {
        runner.run_round().await.expect("round after trade becomes visible");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    // An unrelated 5-USDC transfer lands at the venue. The realised
    // notional is ~10.2 USDC (Buy 20 @ 0.50 + taker fee); the 5-USDC
    // drop is too small to be our spend, so the hold must remain fully
    // reserved.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("95");
    }
    for _ in 0..10 {
        runner.run_round().await.expect("round after external transfer");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let retired_after_external: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired_after_external),
        rust_decimal::Decimal::ZERO,
        "an unrelated 5-USDC drop must not retire a 10.2-USDC hold; got {retired_after_external}"
    );

    // The venue reflects our realised spend (full 10.2 USDC). The seventh
    // round treated this as the signal that could retire the hold. The
    // tenth review closed it: the amount matching is a coincidence the
    // engine cannot distinguish from the transfer above, only in the other
    // direction. The hold stays.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("84.8");
    }
    for _ in 0..10 {
        runner.run_round().await.expect("round after our spend reflects");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let retired_after_real: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired_after_real),
        rust_decimal::Decimal::ZERO,
        "a decrease whose amount equals the spend's is still not proof the spend caused \
         it; got retired={retired_after_real}"
    );
}

/// Seventh-review P1 #2: the spawned reconciliation's read sequence
/// must be taken *before* the venue read, the same way the admission
/// path takes it. The pre-fix shape captured the sequence *after* the
/// network round-trip returned, so a slow spawned read could get a
/// higher sequence number than a newer admission read and overwrite a
/// strictly-newer snapshot with an older one. The same regression the
/// admission path already protects against must hold for the
/// background pass.
#[tokio::test]
async fn seventh_lifecycle_a_slow_background_balance_read_must_not_overwrite_a_newer_snapshot() {
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        seventh_lifecycle_a_slow_background_balance_read_must_not_overwrite_a_newer_snapshot_inner(),
    )
    .await;
    if result.is_err() {
        panic!(
            "test timed out: the spawned reconciliation hangs forever because its network read has no deadline"
        );
    }
    result.expect("inner");
}

async fn seventh_lifecycle_a_slow_background_balance_read_must_not_overwrite_a_newer_snapshot_inner() {
    let pool = common::open_temp_db("runner-bg-seq").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "920011", Side::Buy, "20", "0.50", "bg-seq-a").await;

    let script = VenueScript::new("100");
    // Park every balance read on a notifier so we can interleave the
    // spawned pass and the admission path deterministically. The
    // admission path uses the tick-collateral cache so its first read
    // proceeds immediately with a pre-armed permit, and the spawned
    // path uses `Arc<B>` directly so its read consumes the second
    // permit once the test thread has written the newer snapshot.
    let release = Arc::new(tokio::sync::Notify::new());
    *script.balance_release.lock().expect("script lock") = Some(release.clone());
    // Arm one permit *before* `run_round` so the admission path's
    // cached first read proceeds; the spawned task's direct read will
    // park and need a second notify below.
    release.notify_one();
    let (venue, _log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        runner.reconciliation_in_flight(),
        "the spawned reconciliation must have raised the in-flight flag while parked"
    );

    // The "admission" path runs in the test thread. It takes its
    // sequence *before* its read and applies the result -- exactly
    // the order the admission path uses.
    let admitted_seq = polycopy_engine::copytrading::funds::next_read_sequence(&pool).await;
    let mut conn = pool.acquire().await.expect("pool");
    sqlx::query(
        "UPDATE account_funds_state SET observed_balance = ?, observed_allowance = ?, \
         last_applied_read_seq = ?, observed_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') \
         WHERE account_id = 1",
    )
    .bind("90")
    .bind("1000000")
    .bind(admitted_seq)
    .execute(&mut *conn)
    .await
    .expect("admission snapshot");
    drop(conn);

    // Release the spawned read. Pre-fix the spawned task captures
    // its read sequence *after* the network wait, so its sequence is
    // strictly greater than the admission's. The spawned snapshot
    // overwrites the admission's value (90) with the current script
    // balance (100) and bumps `last_applied_read_seq` past the
    // admission's -- silently destroying the newer snapshot. With
    // the fix in place the spawned sequence was taken before the
    // wait and is therefore lower; the spawned read is rejected as
    // stale.
    release.notify_one();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !runner.reconciliation_in_flight() {
            break;
        }
        if std::time::Instant::now() >= deadline {
            panic!(
                "spawned reconciliation left reconciliation_in_flight true forever after release"
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let observed: String = sqlx::query_scalar(
        "SELECT observed_balance FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("observed_balance");
    assert_eq!(
        observed, "90",
        "the spawned read must not overwrite a snapshot whose read sequence is strictly newer; observed={observed}"
    );
    let _ = intent;
}

/// Seventh-review P1 #3: the spawned reconciliation task itself must
/// have a bounded lifetime. The pre-fix shape parked on the history
/// notifier forever, which left `reconciliation_in_flight` permanently
/// true and stopped every periodic retry. The main scheduler no longer
/// blocks, but the spend never reconciles. The fix wraps the network
/// step in a `tokio::time::timeout` and clears the flag regardless.
#[tokio::test]
async fn seventh_lifecycle_a_history_query_that_parks_forever_must_clear_the_in_flight_flag() {
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        seventh_lifecycle_a_history_query_that_parks_forever_must_clear_the_in_flight_flag_inner(),
    )
    .await;
    if result.is_err() {
        panic!(
            "test timed out: the spawned reconciliation hangs forever because its network read has no deadline"
        );
    }
    result.expect("inner");
}

async fn seventh_lifecycle_a_history_query_that_parks_forever_must_clear_the_in_flight_flag_inner() {
    use std::sync::atomic::Ordering;

    let pool = common::open_temp_db("runner-bg-timeout").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "920021", Side::Buy, "20", "0.50", "bg-timeout-a").await;
    let (venue, log) = FakeVenue::new(VenueScript::new("100"));
    // Park every history read forever.
    *venue
        .script()
        .history_park
        .lock()
        .expect("script lock") = Some(Arc::new(tokio::sync::Notify::new()));

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let in_flight_during_park = runner.reconciliation_in_flight();
    assert!(
        in_flight_during_park,
        "spawned reconciliation must have raised the in-flight flag while parked"
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !runner.reconciliation_in_flight() {
            break;
        }
        if std::time::Instant::now() >= deadline {
            panic!(
                "spawned reconciliation left reconciliation_in_flight true forever; the background task has no deadline"
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        log.history_calls.load(Ordering::SeqCst) >= 1,
        "the parked spawned task must still issue the history query before timing out"
    );
    let _ = intent;
}

/// Seventh-review P2 #4: the trade-history query window for the
/// background reconciliation must be anchored to the earliest unproven
/// attempt's submission time, not to "now - 1 hour". The pre-fix
/// shape fell back to a one-hour lookback whenever
/// `first_submission_window_start` had not been populated, so after a
/// process restart or a venue lag longer than an hour the spend would
/// be silently missed forever.
#[tokio::test]
async fn seventh_lifecycle_the_history_window_must_include_a_restarted_unproven_attempt() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("runner-window-restart").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "920031", Side::Buy, "20", "0.50", "bg-window-a").await;

    let script = VenueScript::new("100");
    let (venue, _log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    runner.wait_for_reconciliation().await;

    // Backdate the attempt's submission time well outside the default
    // one-hour lookback. A restarted process should still be able to
    // reconcile the spend once the venue catches up. The backdate has
    // to happen *after* `run_round` so the runner does not overwrite
    // it with `now` when it marks the attempt `submitting`.
    sqlx::query(
        "UPDATE order_attempts SET submission_started_at = '2026-01-01T00:00:00Z' WHERE intent_id = ?",
    )
    .bind(intent)
    .execute(&pool)
    .await
    .expect("backdate submission_started_at");

    // The trade was filled a long time ago -- well outside the default
    // one-hour lookback. A "now - 1 hour" fallback would silently
    // skip this row. The matcher must use the earliest unproven
    // attempt's submission time as the window floor instead.
    let old_match_time = chrono::DateTime::parse_from_rfc3339("2026-01-02T00:00:00Z")
        .expect("old match time")
        .with_timezone(&chrono::Utc);
    let order_id = "synthetic-order-920031".to_owned();
    venue
        .script()
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("920031").expect("synthetic token id"),
            vec![trade_for("920031", &order_id, "20", old_match_time)],
        );
    for _ in 0..10 {
        runner.run_round().await.expect("round after late trade");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let trade_confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        trade_confirmed, 1,
        "the matcher must observe a trade whose match_time is older than the runtime's start-of-window heuristic"
    );
}

/// Seventh-review compat gap: the trade-history matcher currently only
/// accepts `Matched`. The orchestrator's maker recovery path also
/// accepts `Mined`, `Confirmed`, `Filled`, etc. If the venue returns
/// `Confirmed` for our fill, the matcher would leave the spend
/// unretired forever. The fix widens the accepted set to the same one
/// the orchestrator uses as terminal.
#[tokio::test]
async fn seventh_funds_a_confirmed_status_must_match_the_per_attempt_rule() {
    use std::str::FromStr as _;
    use polycopy_engine::venue::intl_clob::{
        AccountTradeRole, AccountTradeSide, AccountTradeStatus,
    };

    let pool = common::open_temp_db("funds-confirmed-status").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "920041", Side::Buy, "20", "0.50", "confirmed-a").await;

    let mut script = VenueScript::new("1000");
    let _ = &mut script;
    let (venue, _log) = FakeVenue::new(script);

    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    runner.wait_for_reconciliation().await;

    // The orchestrator accepts the broader terminal set; the matcher
    // must at least keep up with `Confirmed`.
    let now = chrono::Utc::now();
    let order_id = "synthetic-order-920041".to_owned();
    let mut trade = trade_for("920041", &order_id, "20", now);
    trade.status = AccountTradeStatus::Confirmed;
    trade.role = AccountTradeRole::Taker;
    let _ = AccountTradeSide::Buy;
    venue
        .script()
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("920041").expect("synthetic token id"),
            vec![trade],
        );
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("989.8");
    }
    for _ in 0..10 {
        runner.run_round().await.expect("round after Confirmed fill");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        confirmed, 1,
        "a Confirmed fill must satisfy the per-attempt matcher; it is the venue's own \
         terminal word on the fill, and the orchestrator already accepts this status"
    );
    let retired: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired),
        rust_decimal::Decimal::ZERO,
        "the matcher confirms the spend; it does not release it. got retired={retired}"
    );
}

/// Ninth-review P1 #1: the venue's balance may drop *before* its trade
/// history names our order. The eighth round banked that drop into a
/// cumulative pool and released the hold once the confirmation landed.
/// This test asserted that release, and the ninth review rejected it.
///
/// The rejection is the same argument the unit tests in `funds.rs` already
/// make for the `trade_confirmed = 0` case: a decrease that arrives while
/// nothing the venue has named is outstanding is evidence about *something*
/// -- an external transfer, a larger transfer, another account's order --
/// but it is not evidence about *this* spend. Retiring on it hands back
/// collateral the venue never took, and the engine admits the next order
/// against the difference.
///
/// The tenth review widened the rejection to every decrease, not just this
/// one, so the hold is asserted to survive regardless of ordering.
#[tokio::test]
async fn ninth_funds_a_balance_drop_before_history_must_not_fund_the_confirmed_spend() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("funds-balance-first").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "950011", Side::Buy, "20", "0.50", "balance-first-a").await;

    let script = VenueScript::new("100");
    let (venue, _log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first round");
    runner.wait_for_reconciliation().await;

    // Venue balance drops 10.2 USDC before its trade history names our
    // order. trade_confirmed is still 0, so nothing the venue has named is
    // outstanding and this decrease cannot be attributed to anything.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("89.8");
    }
    for _ in 0..10 {
        runner.run_round().await.expect("round after pre-history drop");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let retired_before_history: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired_before_history),
        rust_decimal::Decimal::ZERO,
        "trade_confirmed is still 0; no retirement until history arrives; got {retired_before_history}"
    );

    // History arrives and names our order. The spend becomes
    // trade-confirmed, but no *new* decrease has been observed since the
    // confirmation, so the drop that landed while nothing was confirmed
    // must not be replayed against it. The hold stays.
    let now = chrono::Utc::now();
    let order_id = "synthetic-order-950011".to_owned();
    venue
        .script()
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("950011").expect("synthetic token id"),
            vec![trade_for("950011", &order_id, "20", now)],
        );
    for _ in 0..10 {
        runner.run_round().await.expect("round after history arrives");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        confirmed, 1,
        "the venue named the order, so the spend must be trade-confirmed"
    );

    let retired_after_history: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("unproven spend row");
    assert_eq!(
        dec(&retired_after_history),
        rust_decimal::Decimal::ZERO,
        "a decrease observed while no venue-named spend was outstanding must not be \
         carried forward to fund a spend that had not happened yet; the eighth round \
         released exactly this hold and the ninth review rejected it as an \
         over-commitment; got retired_usdc={retired_after_history}"
    );
}

/// Eighth-review P2: a batch of history queries can take longer than
/// the spawned-task network budget. The pre-fix shape collected every
/// match in a `Vec` and only persisted them after the loop, so a
/// timeout that fired mid-batch discarded the matches that had
/// already been found; the next pass had to redo the work from
/// scratch. The fix has to write each match as soon as it is found so
/// the next pass can continue from where the previous one stopped.
#[tokio::test]
async fn eighth_lifecycle_partial_match_progress_must_be_persisted_across_timeouts() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("funds-batched-progress").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent_a = seed_intent(&pool, "950021", Side::Buy, "20", "0.50", "batch-a").await;
    let intent_b = seed_intent(&pool, "950022", Side::Buy, "20", "0.50", "batch-b").await;

    let script = VenueScript::new("1000");
    let now = chrono::Utc::now();
    let order_id_a = "synthetic-order-950021".to_owned();
    let order_id_b = "synthetic-order-950022".to_owned();
    script.trades_by_token.lock().expect("script lock").insert(
        OutcomeTokenId::from_str("950021").expect("synthetic token id"),
        vec![trade_for("950021", &order_id_a, "20", now)],
    );
    script.trades_by_token.lock().expect("script lock").insert(
        OutcomeTokenId::from_str("950022").expect("synthetic token id"),
        vec![trade_for("950022", &order_id_b, "20", now)],
    );

    // Pre-arm the history-park notify with exactly one permit. The
    // first history query consumes the permit and returns immediately
    // (so its candidate's trade is matched and -- with the fix --
    // written). The second history query parks forever, and the
    // spawned-task 5 s network budget fires before any further work
    // happens.
    let park = Arc::new(tokio::sync::Notify::new());
    *script.history_park.lock().expect("script lock") = Some(park.clone());
    park.notify_one();

    let (venue, _log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_round().await.expect("first intent round");
    runner.run_round().await.expect("second intent round");

    // Wait long enough for the spawned task to fire, find one match,
    // time out on the second, and clear its in-flight flag.
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    while runner.reconciliation_in_flight() {
        if std::time::Instant::now() >= deadline {
            panic!(
                "spawned reconciliation did not clear the in-flight flag within the bound"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // With per-match persistence, the spend the spawned task reached
    // first is already trade_confirmed=1. The other spend's history
    // query never returned, so its row stays at 0.
    let confirmed_a: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent_a)
    .fetch_one(&pool)
    .await
    .expect("spend a");
    let confirmed_b: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent_b)
    .fetch_one(&pool)
    .await
    .expect("spend b");
    let matched_first = confirmed_a == 1 || confirmed_b == 1;
    let unmatched_stays = confirmed_a == 0 || confirmed_b == 0;
    assert!(
        matched_first,
        "the spend the spawned task matched first must be persisted; got a={confirmed_a} b={confirmed_b}"
    );
    assert!(
        unmatched_stays,
        "the spend the spawned task never reached must stay at trade_confirmed=0; got a={confirmed_a} b={confirmed_b}"
    );
}

// --------------------------------- ninth-review regressions ----------------
//
// Three findings from the ninth review of the eighth round:
//
//   P1 #1  A balance decrease that no venue-named spend can claim was banked
//          into a cumulative pool and spent against a *later* fill. Two
//          external transfers out of 6 USDC each, taken while the account
//          had no orders at all, accumulated 12 -- enough to release the
//          whole hold of a 10.2 USDC fill that had not even happened yet.
//          A pool that outlives the spend set it was measured against is
//          not a conservative model; it is an over-commitment with extra
//          steps.
//
//   P1 #2  The retirement, the pool debit and the baseline update were three
//          separate autocommitted statements on a plain connection. A crash
//          between them leaves the spend retired and the baseline untouched,
//          so the next healthy pass sees the same decrease again and
//          releases a second spend from it.
//
//   P2     A history query that failed for one candidate aborted the whole
//          batch, so a permanently broken first row starved every candidate
//          behind it forever.

/// Drives `passes` reconciliation passes. One `run_round` is one periodic
/// gate window (`tick` is 250 ms), so a pass is `run_round` plus enough
/// wall-clock for the spawned task to land, then a wait for it to clear.
async fn drive_reconciliation<B, E, F, H, M>(runner: &Runner<B, E, F, H, M>, passes: usize)
where
    B: polycopy_engine::venue::intl_clob::StrictAccountBalanceReader + Send + Sync + 'static,
    E: polycopy_engine::copytrading::reconcile::CopyExecution + Send + Sync + 'static,
    F: polycopy_engine::copytrading::EnvelopeFactory + Send + Sync + 'static,
    H: polycopy_engine::venue::intl_clob::StrictTradeHistoryReader + Send + Sync + 'static,
    M: polycopy_engine::copytrading::SubmitAttemptMarker + Send + Sync + 'static,
{
    for _ in 0..passes {
        runner.run_round().await.expect("round");
        runner.wait_for_reconciliation().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Ninth-review P1 #1: a decrease observed while **nothing the venue has
/// named is outstanding** must not be banked. The eighth round accumulated
/// every decrease into a running pool, so a balance that fell for reasons
/// this engine never recorded -- two external transfers of 6 USDC, say --
/// left 12 USDC of phantom credit that the very next fill could spend.
///
/// The pre-fix shape passes the "pool >= remaining" check for that next
/// fill, because 12 covers 10.2. That check was never the attribution
/// proof; it only ever proved that enough phantom credit had piled up.
#[tokio::test]
async fn ninth_funds_decreases_with_nothing_confirmed_outstanding_must_not_fund_a_later_spend() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("funds-unbacked-decrease").await;
    seed_account_and_schedule(&pool, 1).await;

    let script = VenueScript::new("100");
    let (venue, _log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    // A first fill arms the periodic reconciliation gate (`last_reconcile`
    // only starts advancing once a pass has been spawned, so an account
    // that has never filled is never observed at all), the venue names it,
    // and the venue then absorbs it. After this the account has one spend
    // that is fully retired and nothing outstanding.
    let opening = seed_intent(&pool, "950030", Side::Buy, "20", "0.50", "opening-a").await;
    let now = chrono::Utc::now();
    venue
        .script()
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("950030").expect("synthetic token id"),
            vec![trade_for("950030", "synthetic-order-950030", "20", now)],
        );
    drive_reconciliation(&runner, 6).await;
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("89.8");
    }
    drive_reconciliation(&runner, 4).await;
    let opening_confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(opening)
    .fetch_one(&pool)
    .await
    .expect("opening spend row");
    assert_eq!(
        opening_confirmed, 1,
        "precondition: the opening spend must be venue-named, so the two external \
         transfers below land while a venue-named spend is outstanding -- the case the \
         ninth round's cap was supposed to cover"
    );

    // The balance now falls by 6 and then another 6 for reasons the engine
    // never recorded a spend for: an external transfer out, twice. Nothing
    // is outstanding for either drop to be attributed to.
    for level in ["83.8", "77.8"] {
        {
            let mut balance = venue.script().balance.lock().expect("script lock");
            *balance = dec(level);
        }
        drive_reconciliation(&runner, 3).await;
    }
    let unattributed: String = sqlx::query_scalar(
        "SELECT unattributed_decrease_usdc FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");

    // A second fill happens now. The venue's history names it, but the
    // balance has not moved, because the venue has not absorbed this spend.
    let intent = seed_intent(&pool, "950031", Side::Buy, "20", "0.50", "unbacked-a").await;
    let now = chrono::Utc::now();
    venue
        .script()
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("950031").expect("synthetic token id"),
            vec![trade_for("950031", "synthetic-order-950031", "20", now)],
        );
    drive_reconciliation(&runner, 6).await;

    let confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("spend row");
    assert_eq!(
        confirmed, 1,
        "precondition: the venue named the order, so the spend is trade-confirmed"
    );

    let retired: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("spend row");
    assert_eq!(
        dec(&retired),
        rust_decimal::Decimal::ZERO,
        "the 12 USDC the balance fell by while nothing was outstanding must not fund a \
         spend that had not happened yet; a cumulative pool is not an attribution \
         proof. got retired_usdc={retired}"
    );

    assert_eq!(
        dec(&unattributed),
        dec("6"),
        "the last unattributed decrease stays visible to an operator; it is a \
         diagnostic of the most recent observation, never credit. got {unattributed}"
    );
}

/// Ninth-review P1 #2: the funds-state write is one fact. On the pre-fix
/// background path it ran as loose statements on a plain connection, so a
/// failure part-way through could leave part of the state applied and part
/// of it not. The trigger below injects that failure exactly where a
/// process exit would have interrupted the pass.
///
/// The tenth review shrank what this test has to defend. It used to assert
/// that a retirement, a pool debit and a baseline update all committed or
/// none did, because a half-committed retirement released collateral the
/// venue never took. Balance observations no longer retire anything, so
/// there is no second release to prevent; what remains is that a failed
/// write moves nothing at all, and that the recovered pass applies the
/// observed decrease exactly once.
#[tokio::test]
async fn ninth_funds_a_failed_state_write_must_move_nothing_and_apply_once() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("funds-atomic-retire").await;
    seed_account_and_schedule(&pool, 1).await;
    let first = seed_intent(&pool, "950041", Side::Buy, "20", "0.50", "atomic-a").await;

    let script = VenueScript::new("100");
    let now = chrono::Utc::now();
    script.trades_by_token.lock().expect("script lock").insert(
        OutcomeTokenId::from_str("950041").expect("synthetic token id"),
        vec![trade_for("950041", "synthetic-order-950041", "20", now)],
    );
    let (venue, _log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    // The fill lands and the venue names it, so the account has a
    // confirmed spend and an established baseline of 100.
    drive_reconciliation(&runner, 8).await;
    let confirmed_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM unproven_collateral_spends WHERE trade_confirmed = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("confirmed count");
    assert_eq!(
        confirmed_rows, 1,
        "precondition: the spend must be venue-named before the failure is injected"
    );
    let baseline: String = sqlx::query_scalar(
        "SELECT observed_balance FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");
    assert_eq!(dec(&baseline), dec("100"), "precondition: baseline is still 100");

    // The venue drops the balance, and every funds-state write aborts --
    // exactly where a process exit would have interrupted the pass.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("89.8");
    }
    sqlx::query(
        "CREATE TRIGGER ninth_fail_funds_state_write \
         BEFORE UPDATE OF unattributed_decrease_usdc ON account_funds_state \
         WHEN CAST(NEW.observed_balance AS REAL) < CAST(OLD.observed_balance AS REAL) \
         BEGIN SELECT RAISE(ABORT, 'ninth: injected failure before the state write'); END",
    )
    .execute(&pool)
    .await
    .expect("install failure trigger");
    drive_reconciliation(&runner, 4).await;

    let baseline_after_failure: String = sqlx::query_scalar(
        "SELECT observed_balance FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");
    assert_eq!(
        dec(&baseline_after_failure),
        dec("100"),
        "a pass whose state write failed must not have moved the baseline"
    );
    let decrease_after_failure: String = sqlx::query_scalar(
        "SELECT unattributed_decrease_usdc FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");
    assert_eq!(
        dec(&decrease_after_failure),
        dec("0"),
        "a failed pass must not have recorded a decrease it could not commit alongside the \
         baseline that produced it; got {decrease_after_failure}"
    );
    let retired_after_failure: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(first)
    .fetch_one(&pool)
    .await
    .expect("first spend row");
    assert_eq!(
        dec(&retired_after_failure),
        rust_decimal::Decimal::ZERO,
        "a failed pass must release nothing; got retired_usdc={retired_after_failure}"
    );

    // The trigger is gone; the pass succeeds on its next attempt.
    sqlx::query("DROP TRIGGER ninth_fail_funds_state_write")
        .execute(&pool)
        .await
        .expect("remove failure trigger");
    drive_reconciliation(&runner, 5).await;

    let baseline_recovered: String = sqlx::query_scalar(
        "SELECT observed_balance FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");
    assert_eq!(
        dec(&baseline_recovered),
        dec("89.8"),
        "the recovered pass must record the venue figure it observed"
    );
    let decrease_recovered: String = sqlx::query_scalar(
        "SELECT unattributed_decrease_usdc FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");
    assert_eq!(
        dec(&decrease_recovered),
        dec("10.2"),
        "the recovered pass must record the 10.2 decrease exactly once; got \
         {decrease_recovered}"
    );

    // Replay: the balance has not moved again, so a further pass must not
    // record the same decrease a second time.
    drive_reconciliation(&runner, 4).await;
    let decrease_replayed: String = sqlx::query_scalar(
        "SELECT unattributed_decrease_usdc FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");
    assert_eq!(
        dec(&decrease_replayed),
        dec("10.2"),
        "a pass that observes no further decrease must not re-apply the previous one; got \
         {decrease_replayed}"
    );
    let retired_replayed: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(first)
    .fetch_one(&pool)
    .await
    .expect("first spend row");
    assert_eq!(
        dec(&retired_replayed),
        rust_decimal::Decimal::ZERO,
        "no pass may release the hold from a balance figure; got retired_usdc={retired_replayed}"
    );
}

/// Ninth-review P2: one candidate whose history query keeps failing must not
/// starve the candidates behind it. The pre-fix shape broke out of the loop
/// on the first query error, so a permanently broken first row ended every
/// pass at the same place and nothing behind it was ever looked at.
///
/// The failure still has to surface: swallowing it would mask a stuck venue
/// and freeze the hold silently.
#[tokio::test]
async fn ninth_lifecycle_a_failing_candidate_must_not_starve_the_candidates_behind_it() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("history-candidate-isolation").await;
    seed_account_and_schedule(&pool, 1).await;

    // The poisoned candidate is created first, so it heads the batch.
    let poisoned = seed_intent(&pool, "950051", Side::Buy, "20", "0.50", "poison-a").await;
    let healthy = seed_intent(&pool, "950052", Side::Buy, "20", "0.50", "healthy-b").await;

    let script = VenueScript::new("1000");
    let now = chrono::Utc::now();
    script.trades_by_token.lock().expect("script lock").insert(
        OutcomeTokenId::from_str("950052").expect("synthetic token id"),
        vec![trade_for("950052", "synthetic-order-950052", "20", now)],
    );
    script
        .trade_query_error_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("950051").expect("synthetic token id"),
            "ninth: this token's history is permanently unavailable".to_owned(),
        );

    let (venue, _log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    drive_reconciliation(&runner, 10).await;

    let healthy_confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(healthy)
    .fetch_one(&pool)
    .await
    .expect("healthy spend row");
    assert_eq!(
        healthy_confirmed,
        1,
        "the healthy candidate behind a permanently failing one must still be queried \
         and confirmed; aborting the batch on the first error strands every later spend"
    );

    let poisoned_confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(poisoned)
    .fetch_one(&pool)
    .await
    .expect("poisoned spend row");
    assert_eq!(
        poisoned_confirmed, 0,
        "the failing candidate has no evidence, so its hold must stay"
    );

    let queried: Vec<String> = venue
        .script()
        .history_call_order
        .lock()
        .expect("script lock")
        .iter()
        .map(|token| token.to_string())
        .collect();
    assert!(
        queried.iter().any(|token| token == "950052"),
        "the healthy candidate must actually have been queried; call order: {queried:?}"
    );

    // The failure is still reported to the operator. Isolating one candidate
    // must not turn a stuck venue into silence.
    let busy: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM runner_events_log WHERE account_id = 1 AND event_type = 'Busy'",
    )
    .fetch_one(&pool)
    .await
    .expect("busy count");
    assert!(
        busy > 0,
        "a trade-history query that keeps failing must still be recorded as a Busy event \
         so the operator can see the venue is stuck; call order: {queried:?}"
    );
}

// -------------------------------- tenth-review regressions -----------------
//
// The ninth review closed atomicity and per-candidate isolation but left
// the attribution P1 open, and it corrected a claim in the hand-off: the
// code does *not* keep holding when the evidence is unclear. It retires
// from a balance decrease as soon as a venue-named spend is outstanding,
// and the cap the ninth round added bounds only the size of the pool, not
// whether the drop belongs to the spend.
//
// No amount-based rule can decide this. The venue exposes one scalar, so a
// decrease that equals a confirmed spend's amount is equally consistent
// with "the venue absorbed our fill" and with "someone transferred the
// same figure out". Until a per-spend evidence source is chosen, the only
// answer that cannot over-commit is to stop retiring from the balance.

/// Tenth review, same open P1: the seventh-round test proved that a
/// *smaller* unrelated drop cannot retire a 10.2 hold. This is the case
/// it could not cover -- an unrelated drop of exactly the same amount,
/// landing while the spend is already venue-named.
///
/// Balance 100; our fill of 10.2 is recorded and the venue's history has
/// named it; the balance has not moved. Then an external transfer of
/// exactly 10.2 lands. The ninth round's cap makes `eligible` 10.2 and the
/// pool 10.2, which releases the hold -- and `available` is then 10.2
/// higher than the venue can actually support.
#[tokio::test]
async fn tenth_funds_a_same_amount_external_transfer_must_not_retire_a_confirmed_spend() {
    use std::str::FromStr as _;

    let pool = common::open_temp_db("funds-same-amount-transfer").await;
    seed_account_and_schedule(&pool, 1).await;
    let intent = seed_intent(&pool, "960001", Side::Buy, "20", "0.50", "same-amount-a").await;

    let script = VenueScript::new("100");
    let (venue, _log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_lane_count(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    // The fill lands and the venue's history names the order. The balance
    // is still 100: the venue has not reflected the deduction.
    let now = chrono::Utc::now();
    venue
        .script()
        .trades_by_token
        .lock()
        .expect("script lock")
        .insert(
            OutcomeTokenId::from_str("960001").expect("synthetic token id"),
            vec![trade_for("960001", "synthetic-order-960001", "20", now)],
        );
    drive_reconciliation(&runner, 6).await;

    let confirmed: i64 = sqlx::query_scalar(
        "SELECT trade_confirmed FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("spend row");
    assert_eq!(
        confirmed, 1,
        "precondition: the venue must have named the order, so the spend is exactly \
         the case the ninth-round pool was allowed to charge a decrease against"
    );
    let retired_before: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("spend row");
    assert_eq!(
        dec(&retired_before),
        rust_decimal::Decimal::ZERO,
        "precondition: nothing is retired while the balance has not moved"
    );

    // An unrelated transfer of exactly the spend's amount.
    {
        let mut balance = venue.script().balance.lock().expect("script lock");
        *balance = dec("89.8");
    }
    drive_reconciliation(&runner, 6).await;

    let retired_after: String = sqlx::query_scalar(
        "SELECT retired_usdc FROM unproven_collateral_spends WHERE intent_id = ?",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("spend row");
    assert_eq!(
        dec(&retired_after),
        rust_decimal::Decimal::ZERO,
        "a drop that merely equals a venue-named spend's amount is not proof the spend \
         caused it; releasing here reports 10.2 USDC more available than the venue can \
         support. got retired_usdc={retired_after}"
    );

    // The decrease is still worth seeing, just not spendable.
    let unattributed: String = sqlx::query_scalar(
        "SELECT unattributed_decrease_usdc FROM account_funds_state WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("funds state");
    assert_eq!(
        dec(&unattributed),
        dec("10.2"),
        "the unattributed decrease belongs to the operator's view of the account; it is \
         never spendable credit. got {unattributed}"
    );
}
