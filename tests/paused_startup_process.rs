//! Real process acceptance: synthetic account, isolated SQLite and loopback CLOB.
#![cfg(all(feature = "persistent", debug_assertions))]
use polycopy_engine::{
    copytrading::{
        open_and_migrate,
        persistent::{init_config, pause_fuse},
        PersistentRuntimeConfig,
    },
    EngineLock,
};
use polymarket_client_sdk_v2::auth::LocalSigner;
use std::{
    process::{Child, Command, Stdio},
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
struct Server(tokio::task::JoinHandle<()>);
impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Fixture {
    dir: std::path::PathBuf,
    db: std::path::PathBuf,
    pool: sqlx::SqlitePool,
    key: String,
    host: String,
    requests: Arc<Mutex<Vec<String>>>,
    _server: Server,
    command: Box<dyn Fn(&str) -> Command>,
}

impl Fixture {
    fn spawn(&self, log: std::fs::File) -> Process {
        Process(
            (self.command)(&self.host)
                .env("POLYCOPY_CLOB_PRIVATE_KEY", &self.key)
                .env(
                    "POLYCOPY_CLOB_L2_API_KEY",
                    "00000000-0000-0000-0000-000000000001",
                )
                .env("POLYCOPY_CLOB_L2_API_SECRET", "c3ludGhldGlj")
                .env("POLYCOPY_CLOB_L2_API_PASSPHRASE", "synthetic")
                .stdout(Stdio::null())
                .stderr(log)
                .spawn()
                .unwrap(),
        )
    }
}

/// Synthetic paused account, isolated ledger and loopback CLOB stub.
async fn paused_fixture(name: &str) -> Fixture {
    let dir = std::env::temp_dir().join(format!(
        "polycopy-process-{}-{}-{}",
        name,
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir(&dir).unwrap();
    let db = dir.join("ledger.sqlite");
    let pool = open_and_migrate(&db).await.unwrap();
    let key = "01".repeat(32); // Generated synthetic key; never a real credential.
    let signer = LocalSigner::from_str(&key).unwrap();
    sqlx::query("INSERT INTO accounts(id,label,signing_address,signature_type,venue_cash_cache_enabled,venue_cash_cache_refresh_interval_ms,venue_cash_cache_max_age_ms) VALUES(1,'synthetic',?,'eoa',1,100,10000)")
        .bind(signer.address().to_string().to_lowercase()).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO leader_config(id,label,enabled) VALUES(1,'synthetic',1)")
        .execute(&pool)
        .await
        .unwrap();
    let config =
        PersistentRuntimeConfig::from_values(1, true, "1", "10", "100", 86400, 1, 2).unwrap();
    init_config(&pool, &config).await.unwrap();
    pause_fuse(&pool, 1, "synthetic pause", "test")
        .await
        .unwrap();
    // No pending work, so the scheduler only needs a valid persisted lane count.
    sqlx::query("INSERT INTO execution_schedule(id,shard_scheme_version,shard_algorithm,lane_count) VALUES(1,1,'fnv1a64',1)").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO leader_events(id,leader_id,canonical_event_key,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) VALUES(1,1,'synthetic-process','synthetic-market','900001',0,'BUY','10','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO copy_intents(event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status,decision_deadline_at) VALUES(1,1,1,'900001','BUY','{}','synthetic',1,1,0,'pending','2099-01-01T00:00:00Z')").execute(&pool).await.unwrap();
    let command_dir = dir.clone();
    let command_db = db.clone();
    let command = move |host: &str| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_copy_persistent"));
        cmd.env_clear()
            .current_dir(&command_dir)
            .env("POLYCOPY_DB_PATH", &command_db)
            .env("POLYCOPY_ENGINE_EXECUTE", "yes")
            .env("POLYCOPY_PERSISTENT_EXECUTE", "yes")
            .env("POLYCOPY_PERSISTENT_ACCOUNT_ID", "1")
            .env("POLYCOPY_PERSISTENT_ALLOWED_LEADER_IDS", "1")
            .env("POLYCOPY_PERSISTENT_MAX_ORDER_NOTIONAL", "10")
            .env("POLYCOPY_PERSISTENT_ROLLING_BUDGET_USDC", "100")
            .env("POLYCOPY_PERSISTENT_BUDGET_WINDOW_SECONDS", "86400")
            .env("POLYCOPY_PERSISTENT_TICK_SECONDS", "1")
            .env("POLYCOPY_DEBUG_CLOB_HOST", host)
            .env("HTTP_PROXY", "http://127.0.0.1:9")
            .env("HTTPS_PROXY", "http://127.0.0.1:9")
            .env("NO_PROXY", "127.0.0.1,::1");
        cmd
    };
    // Fail safely before giving the child credentials: on the old binary this
    // fails with MissingPrivateKey, without attempting any venue request.
    let output = command("https://example.invalid").output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("debug CLOB endpoint must be HTTP loopback"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let _server = Server(tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = vec![0; 16384];
            let mut used = 0;
            loop {
                let n = stream.read(&mut buffer[used..]).await.unwrap();
                if n == 0 {
                    break;
                }
                used += n;
                if buffer[..used].windows(4).any(|v| v == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8_lossy(&buffer[..used]);
            let line = request.lines().next().unwrap_or("").to_owned();
            recorded.lock().unwrap().push(line.clone());
            let (status, body) = if line.starts_with("GET /balance-allowance?") {
                (
                    "200 OK",
                    r#"{"balance":"100000000","allowance":"100000000"}"#,
                )
            } else {
                ("400 Bad Request", "{}")
            };
            let reply=format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    }));
    Fixture {
        dir,
        db,
        pool,
        key,
        host,
        requests,
        _server,
        command: Box::new(command),
    }
}

#[tokio::test]
async fn real_paused_process_warms_cache_without_orders_and_releases_lock_on_stop() {
    let fixture = paused_fixture("warmup").await;
    let (dir, db, pool, requests) = (
        fixture.dir.clone(),
        fixture.db.clone(),
        fixture.pool.clone(),
        fixture.requests.clone(),
    );
    let log_path = dir.join("engine.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut child = fixture.spawn(log);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "{}",
                std::fs::read_to_string(&log_path).unwrap()
            );
            let seq: Option<i64> = sqlx::query_scalar(
                "SELECT last_applied_seq FROM venue_cash_cache_state WHERE account_id=1",
            )
            .fetch_optional(&pool)
            .await
            .unwrap();
            if seq.unwrap_or(0) >= 1 && !requests.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("real process must warm the cache on demand");
    assert!(
        EngineLock::acquire_for_database(&db).is_err(),
        "child must own engine lock"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM persistent_execution_fuse")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM order_attempts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM copy_intents WHERE event_id=1")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "pending"
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT observed_balance FROM venue_cash_cache_state WHERE account_id=1"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        "100"
    );
    assert!(std::fs::read_to_string(&log_path)
        .unwrap()
        .contains("ingestion and execution wait for explicit resume"));
    let calls = requests.lock().unwrap().clone();
    assert!(!calls.is_empty());
    assert!(
        calls
            .iter()
            .all(|r| r.starts_with("GET /balance-allowance?")),
        "unexpected requests: {calls:?}"
    );
    drop(child);
    let lock = EngineLock::acquire_for_database(&db).expect("OS must release lock on process exit");
    drop(lock);
    pool.close().await;
    std::fs::remove_dir_all(dir).unwrap();
}

/// `systemctl stop` sends SIGTERM. The engine must exit cleanly (status 0,
/// lock released, nothing submitted) rather than die from the signal.
#[tokio::test]
async fn real_process_exits_cleanly_on_sigterm() {
    let fixture = paused_fixture("sigterm").await;
    let log_path = fixture.dir.join("engine.log");
    let mut child = fixture.spawn(std::fs::File::create(&log_path).unwrap());
    tokio::time::timeout(Duration::from_secs(10), async {
        while !std::fs::read_to_string(&log_path)
            .unwrap()
            .contains("wait for explicit resume")
        {
            assert!(child.0.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("engine must reach the paused warmup");

    let sent = Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
    let status = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("engine must exit promptly after SIGTERM");
    let log = std::fs::read_to_string(&log_path).unwrap();
    assert!(status.success(), "exit status {status:?}; log: {log}");
    assert!(log.contains("received SIGTERM during startup"), "{log}");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM order_attempts")
            .fetch_one(&fixture.pool)
            .await
            .unwrap(),
        0
    );
    drop(EngineLock::acquire_for_database(&fixture.db).expect("lock released on exit"));
    fixture.pool.close().await;
    std::fs::remove_dir_all(&fixture.dir).unwrap();
}
