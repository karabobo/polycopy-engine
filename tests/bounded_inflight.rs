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
//! Test groups:
//!
//! ```text
//! a01_  independent work must not wait for an unrelated response
//! a02_  the hot-operation capacity is a hard bound
//! a03_  dependent work must never overlap; independent work still runs
//! a04_  selection order, no starvation, persisted shard validation
//! a05_  shared cash cannot be spent twice
//! a06_  out-of-order and duplicated responses are attributed exactly once
//! a07_  a panic or timeout after the submit marker keeps the obligation
//! a08_  a reopened database recovers instead of re-sending
//! a09_  a due GTD poll still gets its bounded opportunity
//! a10_  a closed gate or a stale deadline stops the send
//! a13_  queueing and round-trip time are reported separately
//! ```

#![cfg(all(feature = "copy_run", feature = "execute"))]

mod common;

use std::{collections::HashMap, sync::atomic::Ordering, sync::Arc, time::Duration};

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

/// A venue that answers token `slow` only after `delay`, and every other
/// token immediately.
fn venue_with_one_slow_token(slow: &str, delay: Duration) -> (Arc<FakeVenue>, Arc<common::VenueLog>) {
    let mut script = VenueScript::new("1000");
    script.submit_delays = std::sync::Mutex::new(HashMap::from([(slow.to_owned(), delay)]));
    FakeVenue::new(script)
}

/// Waits until the venue has seen `count` submit arrivals, or fails.
async fn wait_for_submit_arrivals(log: &common::VenueLog, count: usize, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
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
    common::enroll_shared_funding(&pool, 1, "1000").await;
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

    let (venue, log) = venue_with_one_slow_token("900001", Duration::from_secs(3));
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue.clone(),
    );

    let handle = tokio::spawn(async move { runner.run_rounds(8).await });

    // Both intents must be at the venue at the same time. A barrier of two
    // is not used here: the assertion is that the *second* intent reached the
    // venue while the first was still waiting for its response.
    wait_for_submit_arrivals(&log, 2, "independent work must not queue behind a held response").await;
    assert_eq!(
        log.max_live_submits.load(Ordering::SeqCst),
        2,
        "both submits must have been open at the same moment"
    );

    handle.await.expect("runner task").expect("runner");
    assert_eq!(log.submit_count(), 2, "one submit per intent");
    assert_eq!(
        common::intent_row(&pool, first).await.status,
        "completed",
        "the held intent still finishes"
    );
    assert_eq!(common::intent_row(&pool, second).await.status, "completed");
}

/// A01 (legacy half): without the opt-in, one persisted shard still runs one
/// hot operation at a time. The legacy behaviour must not change.
#[tokio::test]
async fn a01_legacy_single_shard_keeps_one_hot_operation_at_a_time() {
    let pool = common::open_temp_db("a01-legacy").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enroll_shared_funding(&pool, 1, "1000").await;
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

    let (venue, log) = venue_with_one_slow_token("900001", Duration::from_millis(200));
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
    assert_eq!(log.submit_count(), 2, "both intents still run, one after the other");
}
