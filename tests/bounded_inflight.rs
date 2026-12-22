//! PERF-03 bounded independent execution acceptance regressions
//! (`tests/bounded_inflight.rs`).
//!
//! Every test here drives the **production** runner
//! (`polycopy_engine::copytrading::runner`) against the synthetic in-process
//! venue in `tests/common/mod.rs`. No test can reach a network or place a real
//! order, and every identifier is synthetic.
//!
//! The subject is the head-of-line defect: with one persisted shard, a slow
//! venue response for intent A used to keep intent B -- a different token
//! under a different same-market guard -- waiting for A's response to return.
//! The bounded enhanced scheduler is supposed to start B while A is still in
//! flight, without ever letting dependent work (same token, or same
//! same-market lot group) overlap.
//!
//! Enhanced mode requires atomic cash admission. The original PERF-03 tests
//! enable the venue cash cache, the single funding authority.
//! Accounts with neither authority keep legacy lane scheduling.
//!
//! Test groups:
//!
//! ```text
//! a01_  independent work must not wait for an unrelated response
//! a02_  the hot-operation capacity is a hard bound
//! a03_  dependent work must never overlap; independent work still runs
//! a04_  selection order, no starvation, persisted shard validation
//! a05_  shared cash cannot be spent twice
//! a06_  out-of-order and duplicated responses are attributed exactly once
//! a07_  a failure after the submit marker keeps the obligation
//! a08_  a reopened database recovers instead of re-sending
//! a09_  a due GTD poll still gets its bounded opportunity
//! a10_  a closed gate or a stale deadline stops the send
//! a13_  queueing and round-trip time are reported separately
//! ```

#![cfg(feature = "persistent")]

mod common;
#[path = "bounded_inflight/funding_exhaustion.rs"]
mod funding_exhaustion;

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use common::{dec, seed_account_and_schedule, seed_intent_in_condition, FakeVenue, VenueScript};
use polycopy_engine::{
    copytrading::runner::{Runner, RunnerSettings},
    venue::execution_contract::Side,
};

/// Production-shaped settings: the enabled leader set the binary verifies at
/// startup, and the single lane the deployed schedule persists.
fn settings() -> RunnerSettings {
    RunnerSettings::single_lane(1, dec("100")).with_allowed_leaders(common::allowed_leaders())
}

/// A venue whose submits are held open per token.
///
/// The gate is deterministic: the token's submit is provably still open, and
/// the test -- not a timer -- decides when it closes.
fn gated_venue(
    tokens: &[&str],
) -> (
    Arc<FakeVenue>,
    Arc<common::VenueLog>,
    HashMap<String, Arc<tokio::sync::Semaphore>>,
) {
    let mut script = VenueScript::new("1000");
    let mut gates = HashMap::new();
    for token in tokens {
        gates.insert(token.to_string(), common::gate_submits(&mut script, token));
    }
    let (venue, log) = FakeVenue::new(script);
    (venue, log, gates)
}

/// Waits until the venue has seen `count` submit arrivals, or fails.
async fn wait_for_submit_arrivals(log: &common::VenueLog, count: usize, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if log.submit_arrivals.load(Ordering::SeqCst) >= count {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what}: only {} of {count} submits reached the venue",
            log.submit_arrivals.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until the venue has seen `count` order lookups, or fails.
async fn wait_for_order_lookups(log: &common::VenueLog, count: usize, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if log.order_lookups.load(Ordering::SeqCst) >= count {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what}: only {} of {count} lookups reached the venue",
            log.order_lookups.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The submit window of one token: when it reached the venue and when the
/// venue answered. Only a submit that already got its answer has a window.
fn window_of(log: &common::VenueLog, token: &str) -> (Instant, Instant) {
    let windows = log.submit_windows.lock().expect("log lock").clone();
    windows
        .iter()
        .find(|entry| entry.0 == token)
        .map(|entry| (entry.1, entry.2))
        .unwrap_or_else(|| panic!("no submit window for token {token}"))
}

/// When the submit of a token reached the venue. This works for a submit
/// that is still open, which is exactly the case an overlap assertion needs.
fn arrival_of(log: &common::VenueLog, token: &str) -> Instant {
    let arrivals = log.submit_arrival_times.lock().expect("log lock").clone();
    arrivals
        .iter()
        .find(|entry| entry.0 == token)
        .map(|entry| entry.1)
        .unwrap_or_else(|| panic!("no submit arrival for token {token}"))
}

/// Every arrival of a token, in order. A token may be submitted more than
/// once when it has several queued intents.
fn arrivals_of(log: &common::VenueLog, token: &str) -> Vec<Instant> {
    let arrivals = log.submit_arrival_times.lock().expect("log lock").clone();
    arrivals
        .iter()
        .filter(|entry| entry.0 == token)
        .map(|entry| entry.1)
        .collect()
}

// ---------------------------------------------------------------------- a01 --

/// A01: one persisted shard, two intents with distinct tokens and distinct
/// same-market guards, and A's response held open.
///
/// The enhanced scheduler must let B reach the venue while A is still in
/// flight. Before the enhanced scheduler existed, one shard meant one hot
/// operation at a time, so B waited for A's response: the head-of-line defect
/// this regression pins down.
#[tokio::test]
async fn a01_enhanced_scheduling_starts_independent_work_before_the_held_response() {
    let pool = common::open_temp_db("a01-enhanced").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    let first = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a01-enhanced-a",
        "0xcond-a",
    )
    .await;
    let second = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a01-enhanced-b",
        "0xcond-b",
    )
    .await;

    let (venue, log, gates) = gated_venue(&["900001"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let handle = tokio::spawn(async move { runner.run_rounds(8).await });

    // Both intents must be at the venue at the same time. A barrier of two is
    // not used here: the assertion is that the *second* intent reached the
    // venue while the first was still waiting for its response.
    wait_for_submit_arrivals(
        &log,
        2,
        "independent work must not queue behind a held response",
    )
    .await;
    assert_eq!(
        log.max_live_submits.load(Ordering::SeqCst),
        2,
        "both submits must have been open at the same moment"
    );

    gates["900001"].add_permits(1);
    handle.await.expect("runner task").expect("runner");
    assert_eq!(log.submit_count(), 2, "one submit per intent");
    let (_, first_reply) = window_of(&log, "900001");
    let second_submit = arrival_of(&log, "900002");
    assert!(
        second_submit < first_reply,
        "the second intent must reach the venue before the held response returns"
    );
    assert_eq!(common::intent_row(&pool, first).await.status, "completed");
    assert_eq!(common::intent_row(&pool, second).await.status, "completed");
}

/// A01 (legacy half): without the opt-in, one persisted shard still runs one
/// hot operation at a time. The legacy behaviour must not change.
#[tokio::test]
async fn a01_legacy_single_shard_keeps_one_hot_operation_at_a_time() {
    let pool = common::open_temp_db("a01-legacy").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a01-legacy-a",
        "0xcond-a",
    )
    .await;
    seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a01-legacy-b",
        "0xcond-b",
    )
    .await;

    let mut script = VenueScript::new("1000");
    script.submit_delays = std::sync::Mutex::new(HashMap::from([(
        "900001".to_owned(),
        Duration::from_millis(200),
    )]));
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_rounds(8).await.expect("runner");

    assert_eq!(
        log.max_live_submits.load(Ordering::SeqCst),
        1,
        "the legacy scheduler runs one hot operation per shard"
    );
    assert_eq!(
        log.submit_count(),
        2,
        "both intents still run, one after the other"
    );
    let (_, first_reply) = window_of(&log, "900001");
    let (second_submit, _) = window_of(&log, "900002");
    assert!(
        second_submit >= first_reply,
        "the legacy scheduler waits for the first response before starting the second"
    );
}

/// A01 (authority half): the enhanced scheduler is a property of venue cash
/// cache authority. An account that has no cash cache keeps the legacy
/// schedule even when a capacity is configured, because the venue snapshot is
/// what makes several independent operations safe to fund at once.
#[tokio::test]
async fn a01_an_account_without_venue_cash_authority_keeps_the_legacy_schedule() {
    let pool = common::open_temp_db("a01-no-authority").await;
    seed_account_and_schedule(&pool, 1).await;
    // Deliberately *not* using the venue cash cache.
    seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a01-no-authority-a",
        "0xcond-a",
    )
    .await;
    seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a01-no-authority-b",
        "0xcond-b",
    )
    .await;

    let mut script = VenueScript::new("1000");
    script.submit_delays = std::sync::Mutex::new(HashMap::from([(
        "900001".to_owned(),
        Duration::from_millis(200),
    )]));
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_rounds(8).await.expect("runner");

    assert_eq!(
        log.max_live_submits.load(Ordering::SeqCst),
        1,
        "an account without a cash cache keeps one operation per shard"
    );
}

// ---------------------------------------------------------------------- a02 --

/// A02: the capacity is a hard bound on hot operations.
///
/// Three independent eligible heads with capacity two: at most two hot
/// operations run at once, and the third starts only after one of the first
/// two has *completed* -- not merely after a shard was freed.
#[tokio::test]
async fn a02_the_hot_capacity_is_a_hard_bound() {
    let pool = common::open_temp_db("a02-capacity").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    for (index, token) in ["900001", "900002", "900003"].iter().enumerate() {
        seed_intent_in_condition(
            &pool,
            token,
            Side::Buy,
            "10",
            "0.50",
            &format!("a02-{index}"),
            &format!("0xcond-a02-{index}"),
        )
        .await;
    }

    let (venue, log, gates) = gated_venue(&["900001"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let handle = tokio::spawn(async move { runner.run_rounds(8).await });

    wait_for_submit_arrivals(&log, 2, "two operations fit in the capacity").await;
    assert_eq!(
        log.max_live_submits.load(Ordering::SeqCst),
        2,
        "never more than the capacity may be in flight"
    );

    // The first is held open, so the third can only start after the *second*
    // finished.
    wait_for_submit_arrivals(&log, 3, "the third starts after a completion").await;

    gates["900001"].add_permits(1);
    handle.await.expect("runner task").expect("runner");

    let (_, second_reply) = window_of(&log, "900002");
    let third_submit = arrival_of(&log, "900003");
    let (_, first_reply) = window_of(&log, "900001");
    assert!(
        third_submit >= second_reply,
        "the third must start after one of the first two completed"
    );
    assert!(
        third_submit < first_reply,
        "the third started while the held operation was still open"
    );
    assert_eq!(
        log.max_live_submits.load(Ordering::SeqCst),
        2,
        "the capacity is a bound on the whole run, not only at the start"
    );
    assert_eq!(log.submit_count(), 3, "no intent is lost");
    for token in ["900001", "900002", "900003"] {
        let intent: i64 = sqlx::query_scalar("SELECT id FROM copy_intents WHERE token_id = ?")
            .bind(token)
            .fetch_one(&pool)
            .await
            .expect("intent");
        assert_eq!(
            common::intent_row(&pool, intent).await.status,
            "completed",
            "{token} must finish"
        );
    }
}

// ---------------------------------------------------------------------- a03 --

/// A03: dependent work never overlaps, and unrelated work still runs.
///
/// Two intents for the same token -- from two different leaders -- must never
/// run at the same time, and the later one must never overtake the earlier
/// one. Two *different* tokens that share one same-market lot group may overlap
/// when neither balances within the market (PERF-11: each writes only its own
/// token's lots), and the contention must not stop unrelated work.
#[tokio::test]
async fn a03_dependent_work_never_overlaps_and_independent_work_still_runs() {
    let pool = common::open_temp_db("a03-dependent").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    common::add_second_leader(&pool).await;
    common::set_allow_repeated_market_direction(&pool).await;

    // The same token, two leaders. The token guard is keyed by the token, not
    // by the leader, so their work must serialize.
    let same_token_first = common::seed_intent_for_leader(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a03-token-a",
        ("0xcond-token", 1),
    )
    .await;
    let same_token_second = common::seed_intent_for_leader(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a03-token-b",
        ("0xcond-token", 2),
    )
    .await;
    assert_ne!(same_token_first, same_token_second);

    // Two different tokens that share one market, plus an unrelated one.
    let shared_market_first = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a03-market-a",
        "0xcond-shared",
    )
    .await;
    let shared_market_second = seed_intent_in_condition(
        &pool,
        "900003",
        Side::Buy,
        "10",
        "0.50",
        "a03-market-b",
        "0xcond-shared",
    )
    .await;
    let unrelated = seed_intent_in_condition(
        &pool,
        "900004",
        Side::Buy,
        "10",
        "0.50",
        "a03-unrelated",
        "0xcond-unrelated",
    )
    .await;

    let mut script = VenueScript::new("1000");
    // A deterministic hold on the two contended tokens. The delays are long
    // enough that an overlap would be unmistakable and short enough that the
    // test stays quick.
    script.submit_delays = std::sync::Mutex::new(HashMap::from([
        ("900001".to_owned(), Duration::from_millis(300)),
        ("900002".to_owned(), Duration::from_millis(300)),
    ]));
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings()
            .with_max_inflight_orders(3)
            .with_allowed_leaders([1, 2].into_iter().collect()),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    tokio::time::timeout(Duration::from_secs(30), runner.run_rounds(8))
        .await
        .expect("round")
        .expect("round");

    // Every intent ran: the same token twice, the shared market twice and the
    // unrelated one once.
    assert_eq!(log.submit_count(), 5, "every intent runs exactly once");
    let token_arrivals = arrivals_of(&log, "900001");
    assert_eq!(
        token_arrivals.len(),
        2,
        "the two intents for one token both run"
    );
    let (_, first_token_reply) = window_of(&log, "900001");
    assert!(
        token_arrivals[1] >= first_token_reply,
        "two intents for one token must serialize: the later one may not overtake"
    );
    let (_, market_first_reply) = window_of(&log, "900002");
    let market_second_arrival = arrival_of(&log, "900003");
    assert!(
        market_second_arrival < market_first_reply,
        "non-balancing writers of two tokens in one market run concurrently"
    );
    assert!(
        arrival_of(&log, "900004") < first_token_reply,
        "unrelated work runs while the contended work waits"
    );
    for intent in [
        same_token_first,
        same_token_second,
        shared_market_first,
        shared_market_second,
        unrelated,
    ] {
        assert_eq!(
            common::intent_row(&pool, intent).await.status,
            "completed",
            "intent {intent} must finish"
        );
    }
}

/// PERF-11: a `balance_within_market` BUY sizes from both tokens' lots, so it
/// holds the same-market guard exclusively and never overlaps another writer
/// of that market, while unrelated work still runs.
#[tokio::test]
async fn a03_balancing_buy_excludes_other_writers_of_its_market() {
    let pool = common::open_temp_db("a03-balancing").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    common::set_allow_repeated_market_direction(&pool).await;
    let writer = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a03b-writer",
        "0xcond-shared",
    )
    .await;
    let balancing = seed_intent_in_condition(
        &pool,
        "900003",
        Side::Buy,
        "10",
        "0.50",
        "a03b-balancing",
        "0xcond-shared",
    )
    .await;
    sqlx::query(
        "UPDATE copy_intents SET config_snapshot_json = \
         json_set(config_snapshot_json, '$.balance_within_market', json('true')) WHERE id = ?",
    )
    .bind(balancing)
    .execute(&pool)
    .await
    .unwrap();
    let unrelated = seed_intent_in_condition(
        &pool,
        "900004",
        Side::Buy,
        "10",
        "0.50",
        "a03b-unrelated",
        "0xcond-unrelated",
    )
    .await;

    let mut script = VenueScript::new("1000");
    script.submit_delays = std::sync::Mutex::new(HashMap::from([(
        "900002".to_owned(),
        Duration::from_millis(300),
    )]));
    let (venue, log) = FakeVenue::new(script);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(3),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    tokio::time::timeout(Duration::from_secs(30), runner.run_rounds(8))
        .await
        .expect("round")
        .expect("round");

    assert_eq!(log.submit_count(), 3, "every intent runs exactly once");
    let (_, writer_reply) = window_of(&log, "900002");
    assert!(
        arrival_of(&log, "900003") >= writer_reply,
        "a balancing BUY waits for the other writer of its market"
    );
    assert!(
        arrival_of(&log, "900004") < writer_reply,
        "unrelated work runs while the balancing BUY waits"
    );
    for intent in [writer, balancing, unrelated] {
        assert_eq!(
            common::intent_row(&pool, intent).await.status,
            "completed",
            "intent {intent} must finish"
        );
    }
}

// ---------------------------------------------------------------------- a04 --

/// A04: the earliest eligible heads start first, and a busy head does not
/// starve the rest.
#[tokio::test]
async fn a04_the_earliest_eligible_heads_start_first() {
    let pool = common::open_temp_db("a04-order").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    for (index, token) in ["900001", "900002", "900003"].iter().enumerate() {
        seed_intent_in_condition(
            &pool,
            token,
            Side::Buy,
            "10",
            "0.50",
            &format!("a04-{index}"),
            &format!("0xcond-a04-{index}"),
        )
        .await;
    }
    // Give the third intent the earliest deadline, the second the next one
    // and the first the latest. The selection must follow the deadline, not
    // the persisted id.
    let now = chrono::Utc::now();
    for (token, offset) in [("900001", 300i64), ("900002", 200), ("900003", 100)] {
        sqlx::query("UPDATE copy_intents SET decision_deadline_at = ? WHERE token_id = ?")
            .bind((now + chrono::Duration::seconds(offset)).to_rfc3339())
            .bind(token)
            .execute(&pool)
            .await
            .expect("deadline update");
    }

    let (venue, log, _gates) = gated_venue(&[]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_rounds(8).await.expect("runner");

    let windows = log.submit_windows.lock().expect("log lock").clone();
    let order: Vec<String> = windows.iter().map(|entry| entry.0.clone()).collect();
    assert_eq!(order.len(), 3, "every eligible head runs");
    assert_eq!(
        &order[0..2],
        &["900003", "900002"],
        "the two earliest deadlines start first"
    );
}

/// A04 (schedule half): an intent persisted under a shard outside the active
/// lane count is never executed -- not by the legacy cut and not by the
/// enhanced one.
#[tokio::test]
async fn a04_an_intent_persisted_outside_the_schedule_is_never_executed() {
    let pool = common::open_temp_db("a04-shard").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    let inside = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a04-inside",
        "0xcond-a04-inside",
    )
    .await;
    let outside = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a04-outside",
        "0xcond-a04-outside",
    )
    .await;
    sqlx::query("UPDATE copy_intents SET shard_id = 7 WHERE id = ?")
        .bind(outside)
        .execute(&pool)
        .await
        .expect("shard rewrite");

    let (venue, log, _gates) = gated_venue(&[]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(4),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_rounds(8).await.expect("runner");

    assert_eq!(log.submit_count(), 1, "only the in-schedule intent may run");
    assert_eq!(
        log.submit_tokens(),
        vec!["900001".to_owned()],
        "the out-of-schedule intent must never reach the venue"
    );
    assert_eq!(common::intent_row(&pool, inside).await.status, "completed");
    assert_ne!(
        common::intent_row(&pool, outside).await.status,
        "completed",
        "the out-of-schedule intent stays runnable, it is never executed"
    );
}

// ---------------------------------------------------------------------- a05 --

/// A05: the shared ledger funds exactly one of two simultaneous BUYs.
///
/// The loser must be refused gracefully: it never reaches the venue, it does
/// not overspend the shared cash, and it must not latch the runtime fuse --
/// a refusal is the limit working, not a fault.
#[tokio::test]
async fn a05_shared_cash_cannot_be_spent_twice() {
    let pool = common::open_temp_db("a05-funds").await;
    seed_account_and_schedule(&pool, 1).await;
    // Exactly one order's worth of shared cash: 10 shares at 0.50 is 5 USDC.
    common::enable_venue_cash_cache(&pool, 1, "5").await;
    let first = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a05-a",
        "0xcond-a05-a",
    )
    .await;
    let second = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a05-b",
        "0xcond-a05-b",
    )
    .await;

    let (venue, log, _gates) = gated_venue(&[]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let report = tokio::time::timeout(Duration::from_secs(20), runner.run_round())
        .await
        .expect("round")
        .expect("round");

    assert_eq!(
        log.submit_count(),
        1,
        "only the funded order may cross the venue boundary; events: {:?}",
        report.events
    );
    let statuses = [
        common::intent_row(&pool, first).await.status,
        common::intent_row(&pool, second).await.status,
    ];
    assert!(
        statuses
            .iter()
            .filter(|status| *status == "completed")
            .count()
            == 1,
        "exactly one intent may be funded: {statuses:?}"
    );
    assert!(
        statuses.iter().any(|status| status == "rejected"),
        "the loser is refused, not left in flight: {statuses:?}"
    );

    // The shared cash is spent exactly once.
    let spend: String = sqlx::query_scalar(
        "SELECT CAST(COALESCE(SUM(CAST(principal_usdc AS NUMERIC)),0) AS TEXT) \
         FROM venue_cash_pending_spends WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("pending spend row");
    assert!(
        dec(&spend) > dec("0") && dec(&spend) <= dec("5"),
        "only funded cash is spent: {spend}"
    );
    let spends: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM venue_cash_pending_spends WHERE account_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(spends, 1, "one funded order, one pending spend");
    let live: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE status != 'rejected'")
            .fetch_one(&pool)
            .await
            .expect("attempts");
    assert!(
        live <= 1,
        "a refused reservation leaves no live attempt behind"
    );

    // A refusal is the limit working. It must not latch the runtime fuse.
    assert!(
        !report.events.iter().any(|event| matches!(
            event,
            polycopy_engine::copytrading::runner::RunnerEvent::FuseLatched { .. }
        )),
        "a refused reservation must not latch the fuse: {:?}",
        report.events
    );
}

// ---------------------------------------------------------------------- a06 --

/// A06: a response that arrives before another one is attributed to its own
/// attempt, exactly once, and it must not release another operation's hold.
#[tokio::test]
async fn a06_out_of_order_responses_are_attributed_exactly_once() {
    let pool = common::open_temp_db("a06-order").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    let held = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a06-held",
        "0xcond-a06-held",
    )
    .await;
    let early = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a06-early",
        "0xcond-a06-early",
    )
    .await;

    let (venue, log, gates) = gated_venue(&["900001"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let handle = tokio::spawn(async move { runner.run_rounds(8).await });

    // The early intent answers while the other one is still open.
    wait_for_submit_arrivals(&log, 2, "both intents reach the venue").await;
    wait_for_submit_arrivals(&log, 2, "both intents reach the venue").await;
    for _ in 0..200 {
        if common::intent_row(&pool, early).await.status == "completed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        common::intent_row(&pool, early).await.status,
        "completed",
        "the early response must complete its own intent"
    );
    assert_ne!(
        common::intent_row(&pool, held).await.status,
        "completed",
        "the held intent is still in flight"
    );

    // The early receipt must not release the other operation's reservation.
    let (held_status, held_notional): (String, Option<String>) =
        sqlx::query_as("SELECT status, planned_notional_usdc FROM copy_intents WHERE id = ?")
            .bind(held)
            .fetch_one(&pool)
            .await
            .expect("the held operation's reservation");
    assert_ne!(
        held_status, "completed",
        "another operation's receipt must not complete this intent"
    );
    assert_eq!(
        dec(held_notional.as_deref().unwrap_or("0")),
        dec("5.00"),
        "the held reservation keeps its amount"
    );
    let booked: String = sqlx::query_scalar(
        "SELECT CAST(COALESCE(SUM(CAST(principal_usdc AS NUMERIC)),0) AS TEXT) \
         FROM venue_cash_pending_spends WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("pending spend row");
    assert_eq!(
        dec(&booked),
        dec("5.00"),
        "only the early receipt is booked so far"
    );

    gates["900001"].add_permits(1);
    handle.await.expect("runner task").expect("runner");

    // Replay confirmed receipts through the real atomic finalization API.
    let receipt = polycopy_engine::venue::OrderReceipt::from_fak_buy_budget(
        dec("5.0"),
        dec("5.0"),
        dec("10"),
    )
    .and_then(|r| r.with_executed_principal(dec("5.0")))
    .unwrap();
    for intent in [held, early] {
        let attempt: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id=?")
            .bind(intent)
            .fetch_one(&pool)
            .await
            .unwrap();
        for _ in 0..3 {
            polycopy_engine::copytrading::finalize_receipt_replay(&pool, intent, attempt, &receipt)
                .await
                .unwrap();
        }
    }
    let lots: Vec<String> = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(
        lots.iter().map(|v| dec(v)).sum::<rust_decimal::Decimal>(),
        dec("20")
    );

    // Exactly one attempt and one receipt per intent: a late or repeated
    // response must not book a second time.
    let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
        .fetch_one(&pool)
        .await
        .expect("attempts");
    assert_eq!(attempts, 2, "one envelope per intent, never a second one");
    let spends: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM venue_cash_pending_spends WHERE account_id = 1")
            .fetch_one(&pool)
            .await
            .expect("pending spends");
    assert_eq!(spends, 2, "one pending spend per intent");
    let booked: String = sqlx::query_scalar(
        "SELECT CAST(COALESCE(SUM(CAST(principal_usdc AS NUMERIC)),0) AS TEXT) \
         FROM venue_cash_pending_spends WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("pending spend row");
    assert_eq!(
        dec(&booked),
        dec("10.00"),
        "the shared cash is spent exactly once per intent"
    );
}

// ---------------------------------------------------------------------- a07 --

/// A07: a submit that never returns must not produce a second envelope.
///
/// The durable submit marker stays in place, the obligation stays recoverable
/// and the runner gives up on its own deadline instead of pinning the
/// process.
#[tokio::test]
async fn a07_a_failure_after_the_submit_marker_keeps_the_obligation() {
    let pool = common::open_temp_db("a07-marker").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    let parked = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a07-parked",
        "0xcond-a07-parked",
    )
    .await;

    let mut script = VenueScript::new("1000");
    script.submit_park = std::sync::Mutex::new(Some(Arc::new(tokio::sync::Notify::new())));
    let (venue, log) = FakeVenue::new(script);
    let mut runner_settings = settings().with_max_inflight_orders(2);
    runner_settings.finalization_deadline = Duration::from_millis(800);
    let runner = Runner::new_standard(
        pool.clone(),
        runner_settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let task = tokio::spawn(async move { runner.run_with_observer(|_| {}).await });
    wait_for_submit_arrivals(&log, 1, "submission crosses durable marker").await;
    sqlx::query("INSERT INTO persistent_execution_fuse(account_id,paused_at,reason,actor_source) VALUES(1,datetime('now'),'synthetic shutdown','test')")
        .execute(&pool).await.unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("bounded shutdown")
        .expect("runner task");
    assert!(
        outcome.is_err(),
        "a submit that never returns must not pin the runner"
    );

    assert_eq!(
        log.submit_arrivals.load(Ordering::SeqCst),
        1,
        "no second envelope is sent"
    );
    let attempt_status: String = sqlx::query_scalar(
        "SELECT status FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number DESC LIMIT 1",
    )
    .bind(parked)
    .fetch_one(&pool)
    .await
    .expect("attempt row");
    assert_eq!(
        attempt_status, "submitting",
        "the durable submit marker is kept, so the next process queries the venue"
    );
    let intent_status = common::intent_row(&pool, parked).await.status;
    assert!(
        intent_status != "completed" && intent_status != "rejected",
        "the obligation stays recoverable, not terminal: {intent_status}"
    );
    let notional: Option<String> =
        sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id = ?")
            .bind(parked)
            .fetch_one(&pool)
            .await
            .expect("the reservation of the unfinished attempt");
    assert_eq!(
        dec(notional.as_deref().unwrap_or("0")),
        dec("5.00"),
        "an unfinished attempt keeps its reservation"
    );
}

// ---------------------------------------------------------------------- a08 --

/// A08: a database reopened after a submit keeps its durable state.
///
/// The attempt that was in flight stays `submitting`, its reservation stays
/// held and startup still refuses uncertain work: a restart must
/// recover, not re-send and not double-account.
#[tokio::test]
async fn a08_a_reopened_database_keeps_its_durable_state() {
    let path = std::env::temp_dir().join(format!(
        "polycopy-perf03-a08-{}-{}.sqlite",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let pool = polycopy_engine::copytrading::open_and_migrate(&path)
        .await
        .expect("migrations must apply");
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    let intent = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a08-reopen",
        "0xcond-a08",
    )
    .await;

    let mut script = VenueScript::new("1000");
    script.submit_park = std::sync::Mutex::new(Some(Arc::new(tokio::sync::Notify::new())));
    let (venue, log) = FakeVenue::new(script);
    let mut runner_settings = settings().with_max_inflight_orders(2);
    runner_settings.finalization_deadline = Duration::from_millis(800);
    let runner = Runner::new_standard(
        pool.clone(),
        runner_settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let task = tokio::spawn(async move { runner.run_with_observer(|_| {}).await });
    wait_for_submit_arrivals(&log, 1, "submit before restart").await;
    sqlx::query("INSERT INTO persistent_execution_fuse(account_id,paused_at,reason,actor_source) VALUES(1,datetime('now'),'synthetic shutdown','test')")
        .execute(&pool).await.unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("bounded shutdown")
        .unwrap();
    assert!(outcome.is_err());

    assert_eq!(
        log.submit_arrivals.load(Ordering::SeqCst),
        1,
        "one envelope was sent"
    );
    let attempt_status: String = sqlx::query_scalar(
        "SELECT status FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number DESC LIMIT 1",
    )
    .bind(intent)
    .fetch_one(&pool)
    .await
    .expect("attempt row");
    assert_eq!(attempt_status, "submitting");

    // Close the database and open it again, exactly as a restart would.
    pool.close().await;
    let reopened = polycopy_engine::copytrading::open_and_migrate(&path)
        .await
        .expect("the database must reopen");

    let reopened_attempt: String = sqlx::query_scalar(
        "SELECT status FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number DESC LIMIT 1",
    )
    .bind(intent)
    .fetch_one(&reopened)
    .await
    .expect("attempt row");
    assert_eq!(
        reopened_attempt, "submitting",
        "the durable marker survives the restart"
    );
    let notional: Option<String> =
        sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&reopened)
            .await
            .expect("reservation row");
    assert_eq!(
        dec(notional.as_deref().unwrap_or("0")),
        dec("5.00"),
        "the reservation is not released by a restart"
    );
    let spends: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM venue_cash_pending_spends WHERE account_id = 1")
            .fetch_one(&reopened)
            .await
            .expect("pending spends");
    assert_eq!(
        spends, 0,
        "a restart must not book a spend that never happened"
    );
    let intents: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents")
        .fetch_one(&reopened)
        .await
        .expect("intents");
    assert_eq!(intents, 1, "the restart does not duplicate the intent");
    assert!(
        polycopy_engine::copytrading::persistent::assert_startup_clear(&reopened, 1)
            .await
            .is_err(),
        "uncertain submissions must still block normal startup"
    );
    reopened.close().await;
}

// ---------------------------------------------------------------------- a09 --

/// A09: a due GTD lookup still gets its bounded opportunity while the hot
/// capacity is saturated, and the lookup budget is its own.
#[tokio::test]
async fn a09_a_due_poll_still_gets_its_bounded_opportunity() {
    let pool = common::open_temp_db("a09-poll").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;

    // Two hot intents that saturate the capacity, and one resting GTD whose
    // lookup is due.
    for (index, token) in ["900001", "900002"].iter().enumerate() {
        seed_intent_in_condition(
            &pool,
            token,
            Side::Buy,
            "10",
            "0.50",
            &format!("a09-hot-{index}"),
            &format!("0xcond-a09-hot-{index}"),
        )
        .await;
    }
    let resting = seed_intent_in_condition(
        &pool,
        "900003",
        Side::Buy,
        "10",
        "0.50",
        "a09-resting",
        "0xcond-a09-resting",
    )
    .await;
    common::make_maker_only_and_resting(&pool, resting).await;
    common::set_maker_only(&pool, false).await;

    let (venue, log, gates) = gated_venue(&["900001", "900002"]);
    let mut runner_settings = settings().with_max_inflight_orders(2);
    runner_settings.max_gtd_queries = 2;
    let runner = Runner::new_standard(
        pool.clone(),
        runner_settings,
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let handle = tokio::spawn(async move { runner.run_rounds(8).await });

    wait_for_submit_arrivals(&log, 2, "the hot capacity is saturated").await;
    wait_for_order_lookups(&log, 1, "a due lookup must not wait for hot capacity").await;
    assert!(
        log.max_concurrent_lookups.load(Ordering::SeqCst) <= 2,
        "the lookup budget is its own bound"
    );

    gates["900001"].add_permits(1);
    gates["900002"].add_permits(1);
    handle.await.expect("runner task").expect("runner");
    assert_eq!(
        log.submit_count(),
        2,
        "a resting order is never resubmitted, and the hot work is not lost"
    );
}

// ---------------------------------------------------------------------- a10 --

/// A10: work that waited for capacity must not cross the venue boundary once
/// admission has closed.
#[tokio::test]
async fn a10_a_closed_gate_stops_the_work_that_waited_for_capacity() {
    let pool = common::open_temp_db("a10-gate").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    let first = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a10-first",
        "0xcond-a10-first",
    )
    .await;
    let waiting = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a10-waiting",
        "0xcond-a10-waiting",
    )
    .await;

    let (venue, log, gates) = gated_venue(&["900001"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let gate = runner.gate();
    let handle = tokio::spawn(async move { runner.run_rounds(8).await });

    wait_for_submit_arrivals(&log, 1, "the first operation holds the capacity").await;

    // Admission closes while the second intent waits for capacity.
    gate.latch_breaker();
    gates["900001"].add_permits(1);

    // The runner stops because admission closed, so its own result is not
    // the subject here: the venue log and the ledger are.
    let _ = handle.await.expect("runner task");
    assert_eq!(
        log.submit_count(),
        1,
        "work that waited for capacity must not submit after admission closed"
    );
    assert_eq!(
        common::intent_row(&pool, first).await.status,
        "completed",
        "the operation that was already admitted still finishes"
    );
    let waiting_status = common::intent_row(&pool, waiting).await.status;
    assert!(
        waiting_status == "pending" || waiting_status == "in_progress",
        "the waiting intent stays runnable for recovery: {waiting_status}"
    );
}

/// A10 (deadline half): work that waited for capacity must not cross the
/// venue boundary once its decision deadline has passed.
#[tokio::test]
async fn a10_a_stale_deadline_stops_the_work_that_waited_for_capacity() {
    let pool = common::open_temp_db("a10-deadline").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "a10-deadline-first",
        "0xcond-a10-deadline-first",
    )
    .await;
    let waiting = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "a10-deadline-waiting",
        "0xcond-a10-deadline-waiting",
    )
    .await;
    let (venue, log, gates) = gated_venue(&["900001"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(1),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let handle = tokio::spawn(async move { runner.run_rounds(8).await });

    wait_for_submit_arrivals(&log, 1, "the first operation holds the capacity").await;
    // The waiting intent's decision expires while it waits.
    sqlx::query("UPDATE copy_intents SET decision_deadline_at = ? WHERE id = ?")
        .bind((chrono::Utc::now() + chrono::Duration::milliseconds(400)).to_rfc3339())
        .bind(waiting)
        .execute(&pool)
        .await
        .expect("deadline update");

    tokio::time::sleep(Duration::from_millis(600)).await;
    gates["900001"].add_permits(1);

    let _ = handle.await.expect("runner task");
    assert_eq!(
        log.submit_count(),
        1,
        "an expired decision must not reach the venue"
    );
    assert!(
        !log.submit_tokens().contains(&"900002".to_owned()),
        "the expired intent must never be submitted"
    );
}

// ---------------------------------------------------------------------- a13 --

/// A13: the same workload under the legacy schedule and under the enhanced
/// one, with an identical venue script.
///
/// The enhanced schedule starts the independent intent earlier. The queue
/// wait and the venue round-trip time are reported separately, because they
/// are different things: the round trip is the venue's, the queue wait is
/// the scheduler's.
///
/// This is a controlled, synthetic measurement. It is **not** a live latency
/// claim: the venue is an in-process fake and the numbers say nothing about
/// production latency.
#[tokio::test]
async fn a13_the_enhanced_schedule_starts_independent_work_earlier() {
    /// Runs the same workload and reports when each submit reached the venue
    /// and when the venue answered.
    async fn run(capacity: Option<u32>) -> (Vec<(String, Instant, Instant)>, usize) {
        let pool = common::open_temp_db(&format!("a13-{}", capacity.unwrap_or(0))).await;
        seed_account_and_schedule(&pool, 1).await;
        common::enable_venue_cash_cache(&pool, 1, "1000").await;
        seed_intent_in_condition(
            &pool,
            "900001",
            Side::Buy,
            "10",
            "0.50",
            "a13-a",
            "0xcond-a13-a",
        )
        .await;
        seed_intent_in_condition(
            &pool,
            "900002",
            Side::Buy,
            "10",
            "0.50",
            "a13-b",
            "0xcond-a13-b",
        )
        .await;

        let mut script = VenueScript::new("1000");
        // The first intent's response takes 300 ms. The second answers at
        // once, so the round-trip time of the second intent is the same in
        // both runs and only the queueing differs.
        script.submit_delays = std::sync::Mutex::new(HashMap::from([(
            "900001".to_owned(),
            Duration::from_millis(300),
        )]));
        let (venue, log) = FakeVenue::new(script);
        let mut runner_settings = settings();
        runner_settings.max_inflight_orders = capacity;
        let runner = Runner::new_standard(
            pool.clone(),
            runner_settings,
            venue.clone(),
            venue.clone(),
            venue.clone(),
            venue.clone(),
        );
        let started = Instant::now();
        runner.run_rounds(8).await.expect("runner");
        let windows = log.submit_windows.lock().expect("log lock").clone();
        let _ = started;
        (windows, log.submit_count())
    }

    let (legacy_windows, legacy_submits) = run(None).await;
    let (enhanced_windows, enhanced_submits) = run(Some(2)).await;

    assert_eq!(legacy_submits, 2, "the legacy run sends both envelopes");
    assert_eq!(
        enhanced_submits, 2,
        "the enhanced run sends the same envelopes, not more"
    );

    let legacy = legacy_windows
        .iter()
        .find(|entry| entry.0 == "900002")
        .expect("the second intent ran in the legacy run");
    let enhanced = enhanced_windows
        .iter()
        .find(|entry| entry.0 == "900002")
        .expect("the second intent ran in the enhanced run");

    // The queue wait: from the start of the run to the submit reaching the
    // venue.
    let legacy_queue = legacy.1.duration_since(legacy_windows[0].1);
    let enhanced_queue = enhanced.1.duration_since(enhanced_windows[0].1);
    // The round trip: from the submit reaching the venue to the answer.
    let legacy_rtt = legacy.2.duration_since(legacy.1);
    let enhanced_rtt = enhanced.2.duration_since(enhanced.1);

    assert!(
        enhanced_queue < legacy_queue,
        "the enhanced schedule starts the independent intent earlier \
         (queue: enhanced {enhanced_queue:?}, legacy {legacy_queue:?})"
    );
    eprintln!("controlled submit RTT (not an improvement assertion): legacy {legacy_rtt:?}, enhanced {enhanced_rtt:?}");
}

// ------------------------------------------------------------------ harness --

/// The harness's own counters must be able to tell overlap from sequence.
#[tokio::test]
async fn harness_the_submit_log_can_tell_overlap_from_sequence() {
    let pool = common::open_temp_db("harness-overlap").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "harness-a",
        "0xcond-harness-a",
    )
    .await;
    seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "harness-b",
        "0xcond-harness-b",
    )
    .await;
    let (venue, log, gates) = gated_venue(&["900001"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let handle = tokio::spawn(async move { runner.run_rounds(8).await });
    wait_for_submit_arrivals(&log, 2, "both submits overlap").await;
    assert_eq!(log.max_live_submits.load(Ordering::SeqCst), 2);
    gates["900001"].add_permits(1);
    handle.await.expect("runner task").expect("runner");
    assert!(log.overlapped_a_slow_submit("900001"));
}

/// The counters the capacity assertions rely on must be meaningful: a run
/// that submits nothing reports zero live submits, not an accidental one.
#[tokio::test]
async fn harness_an_idle_run_reports_no_submits() {
    let pool = common::open_temp_db("harness-idle").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "1000").await;
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    runner.run_rounds(2).await.expect("runner");
    assert_eq!(log.max_live_submits.load(Ordering::SeqCst), 0);
    assert_eq!(log.submit_count(), 0);
    let counter: AtomicUsize = AtomicUsize::new(0);
    assert_eq!(counter.load(Ordering::SeqCst), 0);
}

// Cash-cache authority uses the configured cap without changing persisted lanes.
#[tokio::test]
async fn e_cash_cache_independent_submissions_use_configured_capacity() {
    use polycopy_engine::copytrading::venue_cash_cache;
    let pool = common::open_temp_db("e-cache-capacity").await;
    seed_account_and_schedule(&pool, 1).await;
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
        dec("1000"),
        dec("1000"),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    for (token, condition) in [
        ("900001", "market-a"),
        ("900002", "market-b"),
        ("900003", "market-c"),
    ] {
        seed_intent_in_condition(&pool, token, Side::Buy, "10", "0.50", token, condition).await;
    }
    let (venue, log, gates) = gated_venue(&["900001", "900002", "900003"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let handle = tokio::spawn(async move { runner.run_rounds(4).await });
    let overlapping = tokio::time::timeout(Duration::from_secs(3), async {
        while log.submit_arrivals.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let before_release = log.submit_arrivals.load(Ordering::SeqCst);
    for gate in gates.values() {
        gate.add_permits(10);
    }
    handle.await.unwrap().unwrap();
    assert!(
        overlapping,
        "cash cache must admit two independent submissions before either reply"
    );
    assert_eq!(before_release, 2, "third submission must wait for capacity");
    assert_eq!(log.max_live_submits.load(Ordering::SeqCst), 2);
    assert_eq!(log.strict_balance_reads.load(Ordering::SeqCst), 0);
    let lanes: i64 = sqlx::query_scalar("SELECT lane_count FROM execution_schedule WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(lanes, 1);
}

#[tokio::test]
async fn e_cash_cache_concurrent_fixed_buys_cannot_spend_the_same_balance() {
    use polycopy_engine::copytrading::venue_cash_cache;
    let pool = common::open_temp_db("e-cache-race").await;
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
    for (token, condition) in [("900001", "market-a"), ("900002", "market-b")] {
        seed_intent_in_condition(&pool, token, Side::Buy, "10", "0.50", token, condition).await;
    }
    let (venue, log, gates) = gated_venue(&["900001", "900002"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let handle = tokio::spawn(async move { runner.run_rounds(4).await });
    let started = tokio::time::timeout(Duration::from_secs(3), async {
        while log.submit_arrivals.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let concurrent_arrivals = log.submit_arrivals.load(Ordering::SeqCst);
    for gate in gates.values() {
        gate.add_permits(10);
    }
    handle.await.unwrap().unwrap();
    assert!(started.is_ok());
    assert_eq!(concurrent_arrivals, 1);
    assert_eq!(log.submit_arrivals.load(Ordering::SeqCst), 1);
    assert_eq!(log.strict_balance_reads.load(Ordering::SeqCst), 0);
    let reservations: Vec<String> = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(reservations.iter().all(|q| dec(q) == dec("0")));
}

/// PERF-13: an intent refused only because an earlier order still holds the
/// cash stays runnable. While that order waits on the venue, the scheduler
/// must recheck it at a bounded pace instead of re-running the whole admission
/// path back to back, and must still settle it once the cash question is
/// answered.
#[tokio::test]
async fn e_cash_wait_is_rechecked_at_a_bounded_pace_and_resolves_after_release() {
    use polycopy_engine::copytrading::{runner::RunnerEvent, venue_cash_cache};
    const HELD: Duration = Duration::from_millis(800);
    let pool = common::open_temp_db("e-cash-wait-pace").await;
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
    seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "900001",
        "market-a",
    )
    .await;
    let (venue, log, gates) = gated_venue(&["900001", "900002"]);
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );
    let refusals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = refusals.clone();
    let handle = tokio::spawn(async move {
        runner
            .run_rounds_with_observer(8, |report| {
                let count = report
                    .events
                    .iter()
                    .filter(|event| matches!(event, RunnerEvent::NonSubmitted { .. }))
                    .count();
                seen.fetch_add(count, Ordering::SeqCst);
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while log.submit_arrivals.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first BUY reaches the venue");
    // Only a submitted predecessor makes the shortage temporary.
    let waiting = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "900002",
        "market-b",
    )
    .await;
    tokio::time::sleep(HELD).await;
    assert_eq!(log.submit_arrivals.load(Ordering::SeqCst), 1);
    for gate in gates.values() {
        gate.add_permits(10);
    }
    handle.await.unwrap().unwrap();

    let refusals = refusals.load(Ordering::SeqCst);
    assert!(refusals >= 1, "the second BUY must have waited for cash");
    // The second BUY is found within one 250 ms scan; 25 ms pacing then allows
    // about 22 rechecks. Unpaced, the same window ran hundreds.
    assert!(
        refusals <= 40,
        "cash wait was re-run {refusals} times in {HELD:?}"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
        .bind(waiting)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        status, "rejected",
        "the fill consumed the cash, so the waiting BUY must be decided"
    );
}
