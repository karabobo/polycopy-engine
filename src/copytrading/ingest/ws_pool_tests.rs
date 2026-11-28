use super::*;
use crate::copytrading::{db, plan_next_batch};
use tokio::net::{TcpListener, TcpStream};
type Socket = tokio_tungstenite::WebSocketStream<TcpStream>;

async fn venue() -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<Socket>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (send, receive) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            if send.send(socket).is_err() {
                break;
            }
        }
    });
    (url, receive, task)
}
async fn next(receive: &mut tokio::sync::mpsc::UnboundedReceiver<Socket>) -> Socket {
    tokio::time::timeout(Duration::from_secs(8), receive.recv())
        .await
        .unwrap()
        .unwrap()
}
async fn until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(8), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
async fn wait_observations(pool: &SqlitePool, expected: i64) {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let n: i64 = sqlx::query_scalar("SELECT count(*) FROM signal_group_observations")
                .fetch_one(pool)
                .await
                .unwrap();
            if n >= expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn live_pool_duplicates_disconnect_reconnect_and_restart_keep_one_intent() {
    let path = std::env::temp_dir().join(format!(
        "ws-pool-{}-{}.sqlite",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    let mut db = db::open_and_migrate(&path).await.unwrap();
    sqlx::raw_sql("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'synthetic','0xsynthetic-account','eoa');
        INSERT INTO leader_config(id,label,enabled,activation_at) VALUES(1,'synthetic',1,'2020-01-01T00:00:00Z');
        INSERT INTO execution_schedule(id,shard_scheme_version,shard_algorithm,lane_count) VALUES(1,1,'hash_mod_lane_count',1);
        INSERT INTO leader_policy(leader_id,max_signal_age_seconds,decision_window_seconds,price_tolerance_bps,tick_size,max_order_notional,min_leader_trade_size,allow_repeated_market_direction) VALUES(1,300,300,100,'0.01','100','1',1);")
        .execute(&db).await.unwrap();
    let resolver = Arc::new(AddressResolver::new());
    resolver.reload([("0xsynthetic-leader".into(), 1)]);
    let frame = serde_json::json!({"topic":"activity","type":"trades","payload":{
        "asset":"980001","conditionId":"0xsynthetic-condition","outcomeIndex":0,"side":"BUY",
        "price":"0.50","size":"20","timestamp":Utc::now().timestamp(),
        "transactionHash":"0xsynthetic-transaction","trader":{"address":"0xsynthetic-leader"}}})
    .to_string();
    let mut previous_session = String::new();
    for restart in 0..2 {
        let (url, mut sockets, server) = venue().await;
        let gate = WsExecutionGate::default();
        let (p, r, g) = (db.clone(), resolver.clone(), gate.clone());
        let runner = tokio::spawn(async move {
            pool::run_at(p, &r, g, WsPoolConfig::new(2).unwrap(), &url, None, None).await
        });
        let mut first = next(&mut sockets).await;
        let mut second = next(&mut sockets).await;
        until(|| gate.connected_count() == 2).await;
        first.send(Message::Text(frame.clone())).await.unwrap();
        second.send(Message::Text(frame.clone())).await.unwrap();
        wait_observations(&db, restart * 3 + 2).await;
        first.close(None).await.unwrap();
        until(|| gate.connected_count() == 1).await;
        assert!(
            gate.is_connected(),
            "closing one socket must leave the sibling available"
        );
        let mut reconnected = next(&mut sockets).await;
        reconnected
            .send(Message::Text(frame.clone()))
            .await
            .unwrap();
        wait_observations(&db, restart * 3 + 3).await;
        plan_next_batch(&db, 1).await.unwrap();
        let intents: i64 = sqlx::query_scalar("SELECT count(*) FROM copy_intents")
            .fetch_one(&db)
            .await
            .unwrap();
        let claims: i64 = sqlx::query_scalar("SELECT count(*) FROM signal_group_claims")
            .fetch_one(&db)
            .await
            .unwrap();
        assert_eq!((intents, claims), (1, 1));
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT source_identifier FROM signal_group_observations ORDER BY id DESC LIMIT 3",
        )
        .fetch_all(&db)
        .await
        .unwrap();
        let records: Vec<serde_json::Value> = ids
            .iter()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        let session = records[0]["session_id"].as_str().unwrap();
        assert_ne!(session, previous_session);
        previous_session = session.into();
        assert_eq!(records[0]["generation"], 2);
        assert_ne!(records[1]["connection_id"], records[2]["connection_id"]);
        runner.abort();
        let _ = runner.await;
        assert!(
            !gate.is_connected(),
            "task abort must clear every reader lease"
        );
        server.abort();
        let _ = server.await;
        db.close().await;
        db = db::open_and_migrate(&path).await.unwrap();
    }
    db.close().await;
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn stalled_database_does_not_hide_socket_close_or_extend_received_time() {
    let path = std::env::temp_dir().join(format!(
        "ws-delay-{}-{}.sqlite",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()
    ));
    let db = db::open_and_migrate(&path).await.unwrap();
    sqlx::query("INSERT INTO leader_config(id,label,enabled,activation_at) VALUES(1,'synthetic',1,'2020-01-01T00:00:00Z')").execute(&db).await.unwrap();
    let resolver = Arc::new(AddressResolver::new());
    resolver.reload([("0xsynthetic-leader".into(), 1)]);
    let (url, mut sockets, server) = venue().await;
    let gate = WsExecutionGate::default();
    let (p, r, g) = (db.clone(), resolver.clone(), gate.clone());
    let runner = tokio::spawn(async move {
        pool::run_at(p, &r, g, WsPoolConfig::new(2).unwrap(), &url, None, None).await
    });
    let mut first = next(&mut sockets).await;
    let _second = next(&mut sockets).await;
    until(|| gate.connected_count() == 2).await;
    let mut lock = db.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("UPDATE leader_config SET label='synthetic-locked' WHERE id=1")
        .execute(&mut *lock)
        .await
        .unwrap();
    let frame=serde_json::json!({"topic":"activity","type":"trades","payload":{
        "asset":"980001","conditionId":"0xsynthetic-condition","outcomeIndex":0,"side":"BUY","price":"0.5","size":"20",
        "timestamp":Utc::now().timestamp(),"transactionHash":"0xsynthetic-delay","trader":{"address":"0xsynthetic-leader"}}}).to_string();
    first.send(Message::Text(frame)).await.unwrap();
    first.close(None).await.unwrap();
    // The close is behind the frame on the same socket. Seeing it while the
    // writer lock is held proves the receiver progressed independently of SQL.
    until(|| gate.connected_count() == 1).await;
    let before_release = now_utc();
    tokio::time::sleep(Duration::from_millis(30)).await;
    lock.commit().await.unwrap();
    wait_observations(&db, 1).await;
    let (decision,observation,metadata):(String,String,String)=sqlx::query_as(
        "SELECT e.observed_at,o.observed_at,o.source_identifier FROM leader_events e JOIN signal_group_observations o ON o.group_id=(SELECT id FROM signal_groups LIMIT 1)")
        .fetch_one(&db).await.unwrap();
    assert!(
        decision <= before_release,
        "database waiting must not create a new signal deadline"
    );
    assert_eq!(decision, observation);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&metadata).unwrap()["received_at"],
        observation
    );
    runner.abort();
    let _ = runner.await;
    server.abort();
    let _ = server.await;
    db.close().await;
    let _ = std::fs::remove_file(path);
}
