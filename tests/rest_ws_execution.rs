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
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM signal_group_observations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 4, "each fill needs an observation from each source");
}

async fn rest_fixture_response(status: u16, body: &str) -> polymarket_client_sdk_v2::data::Client {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let value: serde_json::Value = serde_json::from_str(body).unwrap();
    let body = if status == 200 && value.is_array() {
        v2_page(value, None).to_string()
    } else {
        body.to_owned()
    };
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
    sqlx::query("INSERT INTO activity_rest_cursors(leader_id,address,complete_through) VALUES (1,?,'2020-01-01T00:00:00.000Z')")
        .bind(address).execute(&pool).await.unwrap();
    let bad = rest_fixture_response(500, "{}").await;
    assert!(backfill_leader(&pool, &resolver, &bad, 1, address)
        .await
        .is_err());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM activity_rest_cursors")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    let complete: String = sqlx::query_scalar("SELECT complete_through FROM activity_rest_cursors")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        complete, "2020-01-01T00:00:00.000Z",
        "failure cannot advance completion"
    );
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
async fn unresolved_rest_outcome_cannot_create_a_second_executable_copy() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    for rest_first in [false, true] {
        let (pool, resolver, mut trade) = fixture("invalid-rest-outcome").await;
        common::set_allow_repeated_market_direction(&pool).await;
        let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        resolver.reload([(address.into(), 1)]);
        trade.trader_address = address.into();
        trade.condition_id = format!("0x{}", "11".repeat(32));
        trade.transaction_hash = format!("0x{}", "22".repeat(32));
        trade.outcome_index = 1;
        if !rest_first {
            observe(&pool, &resolver, &trade, "activity_ws").await;
            assert_eq!(submit_once(&pool).await, 1);
        }
        let mut activity = activity_json(chrono::Utc::now().timestamp());
        activity["asset"] = trade.token_id.clone().into();
        activity["size"] = serde_json::json!(20);
        activity["usdcSize"] = serde_json::json!(10);
        activity["outcomeIndex"] = serde_json::json!(999);
        let client = rest_fixture_response(200, &serde_json::json!([activity]).to_string()).await;
        let summary = backfill_leader(&pool, &resolver, &client, 1, address)
            .await
            .unwrap();
        assert_eq!(
            submit_once(&pool).await,
            0,
            "an unresolved REST index must not place a second order; rest_first={rest_first}"
        );
        assert_eq!(summary.rejected, 1);
        if rest_first {
            observe(&pool, &resolver, &trade, "activity_ws").await;
            assert_eq!(submit_once(&pool).await, 1);
        }
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leader_events")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 1, "invalid input must not pollute the event ledger");
        let mut corrected = activity_json(chrono::Utc::now().timestamp());
        corrected["asset"] = trade.token_id.clone().into();
        corrected["size"] = serde_json::json!(20);
        corrected["usdcSize"] = serde_json::json!(10);
        corrected["outcomeIndex"] = serde_json::json!(1);
        let client = rest_fixture_response(200, &serde_json::json!([corrected]).to_string()).await;
        backfill_leader(&pool, &resolver, &client, 1, address)
            .await
            .unwrap();
        assert_eq!(
            submit_once(&pool).await,
            0,
            "corrected replay must reuse the valid identity"
        );
        let observations: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM leader_event_observations")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(observations, 2, "valid WS and REST provenance is retained");
    }
}

#[tokio::test]
async fn invalid_outcome_indices_leave_no_executable_or_accounting_residue() {
    let (pool, resolver, mut trade) = fixture("invalid-outcome-boundary").await;
    for source in ["activity_ws", "activity_backfill"] {
        for index in [-1, 2, 999, i64::MAX] {
            trade.outcome_index = index;
            assert!(
                matches!(
                    apply_trade(
                        &pool,
                        &resolver,
                        &trade,
                        source,
                        "synthetic-invalid-index",
                        "{}"
                    )
                    .await,
                    ProcessOutcome::Rejected("invalid binary outcome index")
                ),
                "source={source} index={index}"
            );
        }
    }
    assert_eq!(submit_once(&pool).await, 0);
    for table in [
        "leader_events",
        "leader_event_observations",
        "leader_event_execution_queue",
        "copy_intents",
        "order_attempts",
        "position_lots",
        "persistent_budget_reservations",
    ] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0, "invalid input left rows in {table}");
    }
    // Rejection must not claim a dedup key or poison a later valid REST row.
    trade.outcome_index = 0;
    observe(&pool, &resolver, &trade, "activity_backfill").await;
    assert_eq!(submit_once(&pool).await, 1);
    observe(&pool, &resolver, &trade, "activity_backfill").await;
    assert_eq!(submit_once(&pool).await, 0);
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

#[tokio::test]
async fn upgrade_replay_keeps_one_observation_for_the_same_source_and_fill() {
    let (pool, resolver, trade) = fixture("rest-legacy-source-key").await;
    observe(&pool, &resolver, &trade, "activity_ws").await;
    sqlx::query("UPDATE leader_event_observations SET source_identifier=?")
        .bind(&trade.transaction_hash)
        .execute(&pool)
        .await
        .unwrap();
    observe(&pool, &resolver, &trade, "activity_ws").await;
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM leader_event_observations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 1);
}

fn v2_page(rows: serde_json::Value, cursor: Option<&str>) -> serde_json::Value {
    serde_json::json!({"data": rows,"pagination":{"has_more":cursor.is_some(),"next_cursor":cursor}})
}

fn activity_json(timestamp: i64) -> serde_json::Value {
    serde_json::json!({"proxyWallet":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","timestamp":timestamp,"conditionId":format!("0x{}","11".repeat(32)),"type":"TRADE","size":5,"usdcSize":2.5,"transactionHash":format!("0x{}","22".repeat(32)),"price":0.5,"asset":"980002","side":"BUY","outcomeIndex":0})
}
async fn paged_rest_fixture(
    delay: std::time::Duration,
) -> (
    polymarket_client_sdk_v2::data::Client,
    tokio::sync::oneshot::Receiver<chrono::DateTime<chrono::Utc>>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = polymarket_client_sdk_v2::data::Client::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let (sent, received) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut sent = Some(sent);
        let now = chrono::Utc::now().timestamp();
        for (index, count) in [(0, 500), (1, 0)] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 8192];
            let _len = socket.read(&mut request).await.unwrap();
            if index == 1 {
                tokio::time::sleep(delay).await;
            }
            let body = v2_page(
                serde_json::json!(vec![activity_json(now); count]),
                if index == 0 { Some("next-page") } else { None },
            )
            .to_string();
            let response=format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
            let _ = socket.write_all(response.as_bytes()).await;
            if index == 0 {
                let _ = sent.take().unwrap().send(chrono::Utc::now());
            }
        }
    });
    (client, received)
}
#[tokio::test]
async fn later_pages_do_not_refresh_the_first_rest_response_deadline() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    let (pool, resolver, _) = fixture("rest-page-time").await;
    resolver.reload([("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(), 1)]);
    sqlx::query("UPDATE leader_policy SET decision_window_seconds=1")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE leader_config SET activation_at=?")
        .bind((chrono::Utc::now() - chrono::Duration::seconds(1)).to_rfc3339())
        .execute(&pool)
        .await
        .unwrap();
    let (client, first) = paged_rest_fixture(std::time::Duration::from_millis(1200)).await;
    backfill_leader(
        &pool,
        &resolver,
        &client,
        1,
        "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    )
    .await
    .unwrap();
    let first = first.await.unwrap();
    let observed: String =
        sqlx::query_scalar("SELECT observed_at FROM leader_events WHERE token_id='980002'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let observed = chrono::DateTime::parse_from_rfc3339(&observed).unwrap();
    assert!(
        (observed.with_timezone(&chrono::Utc) - first).num_milliseconds() < 500,
        "first response must precede later-page wait"
    );
    assert_eq!(
        submit_once(&pool).await,
        0,
        "the original one-second decision window has expired"
    );
}

#[tokio::test]
async fn saturated_rest_ranges_split_and_checkpoint_instead_of_stalling_forever() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (pool, resolver, _) = fixture("rest-overflow").await;
    resolver.reload([("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(), 1)]);
    let activation = (chrono::Utc::now() - chrono::Duration::seconds(90)).to_rfc3339();
    sqlx::query("UPDATE leader_config SET activation_at=?")
        .bind(&activation)
        .execute(&pool)
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = polymarket_client_sdk_v2::data::Client::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 8192];
            let n = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..n]);
            let target = request.split_whitespace().nth(1).unwrap();
            let params: std::collections::HashMap<_, _> = target
                .split('?')
                .nth(1)
                .unwrap()
                .split('&')
                .filter_map(|p| p.split_once('='))
                .collect();
            let start = params["start"].parse::<i64>().unwrap();
            let end = params["end"].parse::<i64>().unwrap();
            let count = if end - start > 2 { 500 } else { 1 };
            let body = v2_page(
                serde_json::json!(vec![activity_json(end); count]),
                if count == 500 {
                    Some(if params.contains_key("cursor") {
                        "third"
                    } else {
                        "second"
                    })
                } else {
                    None
                },
            )
            .to_string();
            let response=format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        backfill_leader(
            &pool,
            &resolver,
            &client,
            1,
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ),
    )
    .await
    .unwrap();
    assert!(
        result.is_ok(),
        "a saturated broad range must be split into a bounded successful subwindow: {result:?}"
    );
    let resumed: Option<String> =
        sqlx::query_scalar("SELECT resume_from FROM activity_rest_cursors WHERE leader_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        resumed.is_some(),
        "checkpoint the unfinished pass rather than resetting the overlap"
    );
    let prior = resumed.unwrap();
    backfill_leader(
        &pool,
        &resolver,
        &client,
        1,
        "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    )
    .await
    .unwrap();
    let after: Option<String> =
        sqlx::query_scalar("SELECT resume_from FROM activity_rest_cursors WHERE leader_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        after.as_ref().is_some_and(|after| after > &prior),
        "a second poll must advance beyond its checkpoint"
    );
    server.abort();
}

#[tokio::test]
async fn cancelled_rest_pass_keeps_first_observation_without_executing_a_partial_page() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    let (pool, resolver, _) = fixture("rest-page-cancel").await;
    let resolver = std::sync::Arc::new(resolver);
    resolver.reload([("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(), 1)]);
    let (client, first) = paged_rest_fixture(std::time::Duration::from_secs(2)).await;
    let (task_pool, task_resolver) = (pool.clone(), resolver.clone());
    let task = tokio::spawn(async move {
        backfill_leader(
            &task_pool,
            &task_resolver,
            &client,
            1,
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        )
        .await
    });
    first.await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            let n: i64 = sqlx::query_scalar("SELECT count(*) FROM leader_events")
                .fetch_one(&pool)
                .await
                .unwrap();
            if n > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
    let before: String = sqlx::query_scalar("SELECT observed_at FROM leader_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM leader_event_execution_queue")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(queued, 0, "an incomplete REST window must remain staged");
    let body = serde_json::to_string(&vec![activity_json(chrono::Utc::now().timestamp())]).unwrap();
    let retry = rest_fixture_response(200, &body).await;
    backfill_leader(
        &pool,
        &resolver,
        &retry,
        1,
        "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    )
    .await
    .unwrap();
    let after: String = sqlx::query_scalar("SELECT observed_at FROM leader_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before, after, "retry cannot grant a new observation window");
    assert_eq!(submit_once(&pool).await, 1);
}

#[tokio::test]
async fn a_subsequent_rest_pass_is_pinned_before_its_first_request() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    let (pool, resolver, _) = fixture("rest-next-pass-pinned").await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let good = rest_fixture_response(200, "[]").await;
    backfill_leader(&pool, &resolver, &good, 1, address)
        .await
        .unwrap();
    let bad = rest_fixture_response(500, "{}").await;
    assert!(backfill_leader(&pool, &resolver, &bad, 1, address)
        .await
        .is_err());
    let state: (Option<String>, Option<String>) =
        sqlx::query_as("SELECT resume_from,pass_end FROM activity_rest_cursors")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        state.0.is_some() && state.1.is_some(),
        "existing idle cursor must pin the new pass before fetching"
    );
}
#[tokio::test]
async fn interrupted_distinct_page_tail_keeps_the_conservative_pass_time() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    let (pool, resolver, mut ws_tail) = fixture("rest-distinct-tail").await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    resolver.reload([(address.to_owned(), 1)]);
    let first = activity_json(chrono::Utc::now().timestamp());
    let mut second = first.clone();
    second["asset"] = serde_json::json!("980003");
    let body = serde_json::to_string(&vec![first, second]).unwrap();
    sqlx::query("CREATE TRIGGER fail_page_tail BEFORE INSERT ON leader_events WHEN NEW.token_id='980003' BEGIN SELECT RAISE(ABORT,'injected distinct tail failure'); END").execute(&pool).await.unwrap();
    let interrupted = rest_fixture_response(200, &body).await;
    assert!(backfill_leader(&pool, &resolver, &interrupted, 1, address)
        .await
        .is_err());
    let earlier: String =
        sqlx::query_scalar("SELECT observed_at FROM leader_events WHERE token_id='980002'")
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("DROP TRIGGER fail_page_tail")
        .execute(&pool)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    ws_tail.trader_address = address.to_owned();
    ws_tail.token_id = "980003".into();
    ws_tail.condition_id = format!("0x{}", "11".repeat(32));
    ws_tail.transaction_hash = format!("0x{}", "22".repeat(32));
    ws_tail.size = "5".into();
    observe(&pool, &resolver, &ws_tail, "activity_ws").await;
    let ws_time: String =
        sqlx::query_scalar("SELECT observed_at FROM leader_events WHERE token_id='980003'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        ws_time, earlier,
        "a WS arrival cannot bypass the durable REST pass bound for the received tail"
    );
    let source_time: String = sqlx::query_scalar(
        "SELECT observed_at FROM leader_event_observations WHERE source='activity_ws'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        source_time > earlier,
        "actual WS receipt metadata must remain distinct from the conservative decision bound"
    );
    let retry = rest_fixture_response(200, &body).await;
    backfill_leader(&pool, &resolver, &retry, 1, address)
        .await
        .unwrap();
    let tail: String =
        sqlx::query_scalar("SELECT observed_at FROM leader_events WHERE token_id='980003'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        tail, earlier,
        "a received but unstaged tail cannot receive a fresh decision window on retry"
    );
}

#[tokio::test]
async fn v2_activity_snake_case_and_envelope_are_ingested() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    let (pool, resolver, _) = fixture("v2-fields").await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    resolver.reload([(address.into(), 1)]);
    let mut row = activity_json(chrono::Utc::now().timestamp());
    for (old, new) in [
        ("proxyWallet", "proxy_wallet"),
        ("conditionId", "condition_id"),
        ("transactionHash", "transaction_hash"),
        ("usdcSize", "usdc_size"),
        ("outcomeIndex", "outcome_index"),
        ("asset", "token_id"),
    ] {
        let v = row.as_object_mut().unwrap().remove(old).unwrap();
        row[new] = v;
    }
    let client =
        rest_fixture_response(200, &v2_page(serde_json::json!([row]), None).to_string()).await;
    let summary = backfill_leader(&pool, &resolver, &client, 1, address)
        .await
        .unwrap();
    assert_eq!(summary.ingested, 1);
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM leader_event_execution_queue")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(queued, 1);
}

#[tokio::test]
async fn v2_short_page_continues_with_same_filters_and_encoded_cursor() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (pool, resolver, _) = fixture("v2-short-page").await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    resolver.reload([(address.into(), 1)]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = polymarket_client_sdk_v2::data::Client::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let server = tokio::spawn(async move {
        let mut first_filters = None;
        for index in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 8192];
            let n = socket.read(&mut request).await.unwrap();
            let text = String::from_utf8_lossy(&request[..n]);
            let target = text.split_whitespace().nth(1).unwrap();
            assert!(target.starts_with("/v2/activity?"));
            assert!(!target.contains("offset="));
            let filters: Vec<_> = target
                .split('?')
                .nth(1)
                .unwrap()
                .split('&')
                .filter(|p| !p.starts_with("cursor="))
                .map(str::to_owned)
                .collect();
            if index == 0 {
                first_filters = Some(filters);
            } else {
                assert_eq!(Some(filters), first_filters);
                assert!(target.contains("cursor=opaque%2B%2F%3D"));
            }
            let rows = if index == 0 {
                serde_json::json!([activity_json(chrono::Utc::now().timestamp())])
            } else {
                serde_json::json!([])
            };
            let body = v2_page(rows, if index == 0 { Some("opaque+/=") } else { None }).to_string();
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    let summary = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        backfill_leader(&pool, &resolver, &client, 1, address),
    )
    .await
    .unwrap()
    .unwrap();
    server.await.unwrap();
    assert_eq!(summary.ingested, 1);
}

#[tokio::test]
async fn v2_malformed_pagination_never_advances_completion() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    for pagination in [
        serde_json::json!({"has_more":true,"next_cursor":null}),
        serde_json::json!({"has_more":false,"next_cursor":""}),
        serde_json::json!({"has_more":false,"next_cursor":"next"}),
    ] {
        let (pool, resolver, _) = fixture("v2-invalid-page").await;
        let client = rest_fixture_response(
            200,
            &serde_json::json!({"data":[],"pagination":pagination}).to_string(),
        )
        .await;
        let result = backfill_leader(
            &pool,
            &resolver,
            &client,
            1,
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        )
        .await;
        assert!(result.is_err());
        let pinned: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM activity_rest_cursors WHERE resume_from IS NOT NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(pinned, 1);
    }
}

#[tokio::test]
async fn v2_repeated_cursor_in_single_second_window_keeps_watermark() {
    use polycopy_engine::copytrading::ingest::backfill_leader;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (pool, resolver, _) = fixture("v2-repeated-cursor").await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let stamp = chrono::Utc::now().to_rfc3339();
    sqlx::query("INSERT INTO activity_rest_cursors(leader_id,address,complete_through,resume_from,pass_end,pass_observed_at) VALUES(1,?,'2020-01-01T00:00:00Z',?,?,?)")
        .bind(address).bind(&stamp).bind(&stamp).bind(&stamp).execute(&pool).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = polymarket_client_sdk_v2::data::Client::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 8192];
            let received = socket.read(&mut request).await.unwrap();
            assert!(received > 0);
            let body = v2_page(serde_json::json!([]), Some("same-cursor")).to_string();
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        backfill_leader(&pool, &resolver, &client, 1, address),
    )
    .await
    .unwrap()
    .unwrap_err();
    server.await.unwrap();
    assert!(error.to_string().contains("repeated activity cursor"));
    let completed: String =
        sqlx::query_scalar("SELECT complete_through FROM activity_rest_cursors")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(completed, "2020-01-01T00:00:00Z");
}
