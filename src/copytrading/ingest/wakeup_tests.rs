use super::*;

#[tokio::test(start_paused = true)]
async fn notification_interrupts_tick_without_leaving_extra_permits() {
    let wakeup = Arc::new(tokio::sync::Notify::new());
    let sender = wakeup.clone();
    let start = tokio::time::Instant::now();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        sender.notify_one();
    });
    wait_for_notification(&wakeup, Duration::from_secs(1)).await;
    assert_eq!(start.elapsed(), Duration::from_millis(200));
    wait_for_notification(&wakeup, Duration::from_secs(1)).await;
    assert_eq!(start.elapsed(), Duration::from_millis(1200));
}

#[tokio::test(start_paused = true)]
async fn event_before_wait_retains_one_wakeup_permit() {
    let wakeup = tokio::sync::Notify::new();
    wakeup.notify_one();
    let start = tokio::time::Instant::now();
    wait_for_notification(&wakeup, Duration::from_secs(1)).await;
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test]
async fn a_stopped_ws_worker_does_not_kill_an_independent_rest_worker() {
    let realtime = tokio::spawn(async {});
    while !realtime.is_finished() {
        tokio::task::yield_now().await;
    }
    let supervisor = IngestSupervisor {
        #[cfg(feature = "execute")]
        groups: None,
        realtime,
        rest: tokio::spawn(std::future::pending()),
        chain: None,
        execution_gate: WsExecutionGate::default(),
        rest_health: RestHealth::default(),
        rest_max_age: Duration::from_secs(9),
        wakeup: Arc::new(tokio::sync::Notify::new()),
    };
    assert!(
        !supervisor.ingestion_finished(),
        "REST must remain usable after WS stops"
    );
}

#[tokio::test(start_paused = true)]
async fn rest_health_expires_and_one_failed_alias_does_not_mask_another() {
    let health = RestHealth::default();
    let first = (1, "synthetic-first".into());
    let second = (2, "synthetic-second".into());
    let supervisor = IngestSupervisor {
        #[cfg(feature = "execute")]
        groups: None,
        realtime: tokio::spawn(std::future::pending()),
        rest: tokio::spawn(std::future::pending()),
        chain: None,
        execution_gate: WsExecutionGate::default(),
        rest_health: health.clone(),
        rest_max_age: Duration::from_secs(9),
        wakeup: Arc::new(tokio::sync::Notify::new()),
    };
    assert!(!supervisor.execution_available());
    health.register(&first);
    health.register(&second);
    health.success(&first);
    health.success(&second);
    health.unavailable(&first);
    assert!(
        supervisor.execution_available(),
        "healthy REST must admit work while WS is down"
    );
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(
        !supervisor.execution_available(),
        "a prior success must expire"
    );
    health.success(&second);
    assert!(supervisor.execution_available());
    supervisor.rest.abort();
    while !supervisor.rest.is_finished() {
        tokio::task::yield_now().await;
    }
    assert!(
        !supervisor.execution_available(),
        "a dead REST supervisor cannot claim past health"
    );
}

#[tokio::test]
async fn slow_rest_leader_does_not_delay_another_leaders_poll() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "polycopy-dual-rest-parallel-{}-{nonce}.sqlite",
        std::process::id()
    ));
    let pool = crate::copytrading::open_and_migrate(&path).await.unwrap();
    let a = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let b = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    for (id, address) in [(1, a), (2, b)] {
        sqlx::query(
            "INSERT INTO leader_config(id,label,activation_at) VALUES (?,?,'2026-01-01T00:00:00Z')",
        )
        .bind(id)
        .bind(format!("synthetic-{id}"))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO leader_wallet_aliases(leader_id,address,enabled) VALUES (?,?,1)")
            .bind(id)
            .bind(address)
            .execute(&pool)
            .await
            .unwrap();
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = polymarket_client_sdk_v2::data::Client::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let (release, blocked) = tokio::sync::oneshot::channel::<()>();
    let blocked = Arc::new(tokio::sync::Mutex::new(Some(blocked)));
    let first_started = Arc::new(tokio::sync::Notify::new());
    let server = tokio::spawn(async move {
        let mut responses = tokio::task::JoinSet::new();
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let blocked = blocked.clone();
            let first_started = first_started.clone();
            responses.spawn(async move {
                let mut request=[0;8192]; let len=socket.read(&mut request).await.unwrap();
                if String::from_utf8_lossy(&request[..len]).contains(a) {
                    first_started.notify_one();
                    blocked.lock().await.take().unwrap().await.unwrap();
                } else {
                    first_started.notified().await;
                }
                let body = r#"{"data":[],"pagination":{"has_more":false,"next_cursor":null}}"#;
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
            });
        }
        while responses.join_next().await.is_some() {}
    });
    let health = RestHealth::default();
    let wakeup = Arc::new(tokio::sync::Notify::new());
    let worker = tokio::spawn(run_rest_feeds(
        pool.clone(),
        Arc::new(AddressResolver::new()),
        client,
        Duration::from_secs(2),
        health.clone(),
        wakeup.clone(),
        None,
    ));
    tokio::time::timeout(Duration::from_secs(2), wakeup.notified())
        .await
        .expect("second leader completes before first is released");
    assert!(health.available(Duration::from_secs(9)));
    let leaders: Vec<i64> =
        sqlx::query_scalar("SELECT leader_id FROM activity_rest_cursors WHERE resume_from IS NULL")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(leaders, vec![2]);
    release.send(()).unwrap();
    server.await.unwrap();
    worker.abort();
    let _ = worker.await;
    pool.close().await;
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn rest_failure_cannot_pause_a_healthy_ws_or_clear_a_breaker() {
    let health = RestHealth::default();
    let gate = WsExecutionGate::default();
    gate.mark_connected();
    let supervisor = IngestSupervisor {
        #[cfg(feature = "execute")]
        groups: None,
        realtime: tokio::spawn(std::future::pending()),
        rest: tokio::spawn(std::future::pending()),
        chain: None,
        execution_gate: gate,
        rest_health: health.clone(),
        rest_max_age: Duration::from_secs(9),
        wakeup: Arc::new(tokio::sync::Notify::new()),
    };
    health.unavailable(&(1, "synthetic-alias".into()));
    assert!(supervisor.execution_available());
    // Standalone ingest has source health, but deliberately no financial gate.
    // The full-feature gate still exercises the breaker invariant below.
    #[cfg(feature = "execute")]
    {
        let submission_gate = crate::copytrading::gate::SupervisorGate::new();
        submission_gate.latch_breaker();
        if supervisor.execution_available() {
            submission_gate.open_admission();
        }
        assert!(!submission_gate.admission_is_open());
    }
}
