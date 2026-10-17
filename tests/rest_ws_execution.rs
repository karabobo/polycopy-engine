//! Synthetic dual-source ingestion through the production planner and runner.
#![cfg(all(feature = "copy_run", feature = "execute", feature = "ingest"))]
mod common;
use common::{allowed_leaders, dec, seed_account_and_schedule, FakeVenue, VenueScript};
use polycopy_engine::copytrading::{
    ingest::{apply_trade, AddressResolver, NormalizedTrade, ProcessOutcome, TradeSide},
    plan_next_batch,
    runner::{Runner, RunnerSettings},
};
use sqlx::SqlitePool;

async fn fixture(tag: &str) -> (SqlitePool, AddressResolver, NormalizedTrade) {
    let pool = common::open_temp_db(tag).await;
    seed_account_and_schedule(&pool, 1).await;
    let resolver = AddressResolver::new();
    resolver.reload([("0xleader".to_owned(), 1)]);
    let trade = NormalizedTrade {
        trader_address: "0xleader".into(),
        token_id: "980001".into(),
        condition_id: "0xcond".into(),
        outcome_index: 0,
        side: TradeSide::Buy,
        size: "20".into(),
        price: "0.50".into(),
        occurred_at_utc: chrono::Utc::now().to_rfc3339(),
        transaction_hash: "0xsynthetic-dual".into(),
    };
    (pool, resolver, trade)
}
async fn observe(
    pool: &SqlitePool,
    resolver: &AddressResolver,
    trade: &NormalizedTrade,
    source: &str,
) {
    assert!(matches!(
        apply_trade(pool, resolver, trade, source, &trade.transaction_hash, "{}").await,
        ProcessOutcome::Ingested { .. }
    ));
}
async fn submit_once(pool: &SqlitePool) -> usize {
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));
    let runner = Runner::new_standard(
        pool.clone(),
        RunnerSettings::single_lane(1, dec("100")).with_allowed_leaders(allowed_leaders()),
        venue.clone(),
        venue.clone(),
        venue.clone(),
        venue,
    );
    runner.run_round().await.unwrap();
    log.submit_count()
}
#[tokio::test]
async fn rest_only_signal_can_reach_the_real_execution_path() {
    let (pool, resolver, trade) = fixture("rest-only").await;
    observe(&pool, &resolver, &trade, "activity_backfill").await;
    assert_eq!(submit_once(&pool).await, 1);
    let state: (String, String) = sqlx::query_as("SELECT status,reserved_qty FROM copy_intents")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state.0, "completed");
    let ws: i64 = sqlx::query_scalar("SELECT realtime_observed FROM leader_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(ws, 0, "REST execution must not falsify WS provenance");
}
#[tokio::test]
async fn either_arrival_order_and_replays_create_one_intent_and_one_submission() {
    for sources in [
        ["activity_backfill", "activity_ws"],
        ["activity_ws", "activity_backfill"],
    ] {
        let (pool, resolver, trade) = fixture("dual-replay").await;
        observe(&pool, &resolver, &trade, sources[0]).await;
        assert_eq!(plan_next_batch(&pool, 1).await.unwrap().pending, 1);
        let before: String = sqlx::query_scalar("SELECT observed_at FROM leader_events")
            .fetch_one(&pool)
            .await
            .unwrap();
        for source in [sources[1], sources[0], sources[1]] {
            observe(&pool, &resolver, &trade, source).await;
        }
        assert_eq!(submit_once(&pool).await, 1);
        assert_eq!(submit_once(&pool).await, 0);
        let counts: (i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM leader_events),(SELECT count(*) FROM copy_intents),(SELECT count(*) FROM leader_event_observations)").fetch_one(&pool).await.unwrap();
        assert_eq!(counts, (1, 1, 2));
        let after: String = sqlx::query_scalar("SELECT observed_at FROM leader_events")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            before, after,
            "late confirmation cannot extend the first observation"
        );
    }
}
#[tokio::test]
async fn rest_repairs_a_legacy_event_already_behind_the_planner_cursor() {
    let (pool, resolver, trade) = fixture("dual-cursor").await;
    observe(&pool, &resolver, &trade, "activity_backfill").await;
    // Reproduce the durable state left by the audit-only planner before rollout.
    sqlx::query("DELETE FROM leader_event_execution_queue")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO planner_cursor(account_id,last_event_id) VALUES (1,100)")
        .execute(&pool)
        .await
        .unwrap();
    observe(&pool, &resolver, &trade, "activity_ws").await;
    assert_eq!(
        submit_once(&pool).await,
        1,
        "promotion must survive an advanced cursor"
    );
    let cursor: i64 =
        sqlx::query_scalar("SELECT last_event_id FROM planner_cursor WHERE account_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        cursor, 100,
        "planning an older queued row cannot rewind the cursor"
    );
}
#[tokio::test]
async fn stale_rest_trade_is_rejected_without_an_order() {
    let (pool, resolver, mut trade) = fixture("rest-stale").await;
    sqlx::query("UPDATE leader_policy SET max_signal_age_seconds=3")
        .execute(&pool)
        .await
        .unwrap();
    trade.occurred_at_utc = (chrono::Utc::now() - chrono::Duration::seconds(60)).to_rfc3339();
    observe(&pool, &resolver, &trade, "activity_backfill").await;
    let planned = plan_next_batch(&pool, 1).await.unwrap();
    assert_eq!(planned.rejected, 1);
    assert_eq!(submit_once(&pool).await, 0);
}
#[tokio::test]
async fn observation_failure_rolls_back_then_replay_executes_once() {
    let (pool, resolver, trade) = fixture("rest-rollback").await;
    sqlx::query("CREATE TRIGGER fail_observation BEFORE INSERT ON leader_event_observations BEGIN SELECT RAISE(ABORT,'injected observation failure'); END").execute(&pool).await.unwrap();
    assert!(matches!(
        apply_trade(
            &pool,
            &resolver,
            &trade,
            "activity_backfill",
            "synthetic-failure",
            "{}"
        )
        .await,
        ProcessOutcome::DatabaseError(_)
    ));
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM leader_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0);
    sqlx::query("DROP TRIGGER fail_observation")
        .execute(&pool)
        .await
        .unwrap();
    observe(&pool, &resolver, &trade, "activity_backfill").await;
    assert_eq!(submit_once(&pool).await, 1);
    observe(&pool, &resolver, &trade, "activity_ws").await;
    assert_eq!(submit_once(&pool).await, 0);
}
#[tokio::test]
async fn separate_fills_in_one_transaction_keep_both_source_observations() {
    let (pool, resolver, mut trade) = fixture("dual-levels").await;
    for price in ["0.50", "0.51"] {
        trade.price = price.into();
        for source in ["activity_ws", "activity_backfill"] {
            observe(&pool, &resolver, &trade, source).await;
        }
    }
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM leader_event_observations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 4, "each fill needs an observation from each source");
}

async fn rest_fixture_response(status: u16, body: &str) -> polymarket_client_sdk_v2::data::Client {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let body = body.to_owned();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut request = [0; 8192];
        let mut used = 0;
        loop {
            let n = stream.read(&mut request[used..]).unwrap();
            assert!(n > 0, "fixture request closed before headers");
            used += n;
            if request[..used].windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                break;
            }
            assert!(used < request.len(), "fixture request headers too large");
        }
        write!(stream,"HTTP/1.1 {status} fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
    });
    polymarket_client_sdk_v2::data::Client::new(&url).unwrap()
}
#[tokio::test]
async fn rest_cursor_advances_only_after_a_complete_successful_poll() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    let (pool, resolver, _) = fixture("rest-cursor").await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let bad = rest_fixture_response(500, "{}").await;
    assert!(backfill_leader(&pool, &resolver, &bad, 1, address)
        .await
        .is_err());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM activity_rest_cursors")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    let good = rest_fixture_response(200, "[]").await;
    backfill_leader(&pool, &resolver, &good, 1, address)
        .await
        .unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM activity_rest_cursors WHERE leader_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn late_confirmation_does_not_refresh_an_expired_decision_window() {
    let (pool, resolver, trade) = fixture("rest-expired-window").await;
    sqlx::query("UPDATE leader_policy SET decision_window_seconds=3")
        .execute(&pool)
        .await
        .unwrap();
    observe(&pool, &resolver, &trade, "activity_backfill").await;
    let earlier = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
    sqlx::query("UPDATE leader_events SET observed_at=?")
        .bind(earlier)
        .execute(&pool)
        .await
        .unwrap();
    observe(&pool, &resolver, &trade, "activity_ws").await;
    assert_eq!(submit_once(&pool).await, 0);
    let state: String = sqlx::query_scalar("SELECT status FROM copy_intents")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, "cancelled");
}
#[tokio::test]
async fn planner_failure_keeps_the_queue_for_restart_replay() {
    let (pool, resolver, trade) = fixture("rest-planner-rollback").await;
    observe(&pool, &resolver, &trade, "activity_backfill").await;
    sqlx::query("CREATE TRIGGER fail_intent BEFORE INSERT ON copy_intents BEGIN SELECT RAISE(ABORT,'injected planning failure'); END").execute(&pool).await.unwrap();
    assert!(plan_next_batch(&pool, 1).await.is_err());
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM leader_event_execution_queue")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(queued, 1);
    sqlx::query("DROP TRIGGER fail_intent")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(submit_once(&pool).await, 1);
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM leader_event_execution_queue")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(queued, 0);
}
