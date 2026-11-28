#![cfg(feature = "execute")]

use polycopy_engine::{copytrading::open_and_migrate, engine_lock::EngineLock};
use sqlx::SqlitePool;
use std::{path::PathBuf, process::Command};

async fn fixture() -> (SqlitePool, PathBuf) {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "funding-diagnostics-{}-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let pool = open_and_migrate(&path).await.unwrap();
    sqlx::raw_sql("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES
        (1,'test','synthetic-signer','eoa'),(2,'other','synthetic-other','eoa');
        INSERT INTO leader_config(id,label) VALUES(1,'test');
        INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json,baseline,health_until_ms,process_session)
        VALUES(1,'ready','synthetic fixture','{}','100',0,'synthetic-engine-session'),
              (2,'ready','other fixture','{}','100',0,'synthetic-other-session');")
        .execute(&pool).await.unwrap();
    for id in 1..=4i64 {
        sqlx::query("INSERT INTO leader_events(id,leader_id,canonical_event_key,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at)
            VALUES(?,1,?,'synthetic-condition','900001',0,'BUY','60','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')")
            .bind(id).bind(format!("synthetic-{id}")).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status)
            VALUES(?,?,?,1,'900001','BUY','{}','test',1,1,0,'in_progress')")
            .bind(id).bind(id).bind(if id == 4 {2} else {1}).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty) VALUES(?,?,1,'{}','60')")
            .bind(id).bind(id).execute(&pool).await.unwrap();
    }
    sqlx::raw_sql("INSERT INTO shared_funding_holds(intent_id,account_id,epoch,amount,phase) VALUES(1,1,0,'30','submitting'),(3,1,0,'99','retired');
        INSERT INTO post_only_cancel_holds(attempt_id,intent_id,account_id,amount,retired) VALUES
        (2,2,1,'20.000001',0),(3,3,1,'99',1),(4,4,2,'90',0);")
        .execute(&pool).await.unwrap();
    (pool, path)
}

fn command(path: &std::path::Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_funding_control"))
        .env("POLYCOPY_DB_PATH", path)
        .env_remove("POLYCOPY_FUNDING_RPC_URLS")
        .args(args)
        .output()
        .unwrap()
}

#[tokio::test]
async fn status_includes_only_unretired_cancel_holds_for_each_account() {
    let (pool, path) = fixture().await;
    // A diagnostic must work while the engine owns the lock, without migration.
    sqlx::query("UPDATE _sqlx_migrations SET checksum=X'00'")
        .execute(&pool)
        .await
        .unwrap();
    let before: Vec<u8> = std::fs::read(&path).unwrap();
    let lock = EngineLock::acquire_for_database(&path).unwrap();
    let output = command(&path, &["status"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let account = stdout.split("account 2:").next().unwrap();
    assert!(
        account.contains("held=50.000001 available=49.999999"),
        "{stdout}"
    );
    assert!(account.contains("active_holds=2"), "{stdout}");
    assert!(stdout.contains("held=90 available=10"), "{stdout}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    drop(lock);
    pool.close().await;
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn health_dry_run_crosses_process_boundary_without_taking_authority() {
    let (pool, path) = fixture().await;
    let binding = serde_json::json!({"chain_id":137,"signer":format!("0x{}", "1".repeat(40)),
        "holder":format!("0x{}", "1".repeat(40)),"signature_type":"eoa",
        "collateral":format!("0x{}", "2".repeat(40)),"history_start_block":1});
    let proof = serde_json::json!({"anchor":{"number":10,"hash":format!("0x{}", "a".repeat(64)),"timestamp_ms":1000}});
    sqlx::query("UPDATE shared_funding_accounts SET binding_json=?,epoch=1,health_until_ms=? WHERE account_id=1")
        .bind(binding.to_string()).bind(chrono::Utc::now().timestamp_millis()+60_000).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO shared_funding_epochs(account_id,epoch,block_number,block_hash,baseline,proof_json) VALUES(1,1,10,?,'100',?)")
        .bind(format!("0x{}", "a".repeat(64))).bind(proof.to_string()).execute(&pool).await.unwrap();
    sqlx::query("UPDATE _sqlx_migrations SET checksum=X'00'")
        .execute(&pool)
        .await
        .unwrap();
    let before: String = sqlx::query_scalar("SELECT json_object('gate',gate,'revision',revision,'session',process_session,'until',health_until_ms,'baseline',baseline,'epoch',epoch,'maintenance',operator_maintenance) FROM shared_funding_accounts WHERE account_id=1")
        .fetch_one(&pool).await.unwrap();
    let lock = EngineLock::acquire_for_database(&path).unwrap();
    let output = command(&path, &["health", "1"]);
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    // Stop at missing network configuration: reaching this boundary proves
    // capture worked in an actual foreign process, without sending any request.
    assert!(
        error.contains("missing POLYCOPY_FUNDING_RPC_URLS"),
        "{error}"
    );
    let write = command(&path, &["health", "1", "--apply"]);
    assert!(!write.status.success());
    assert!(String::from_utf8_lossy(&write.stderr).contains("lock"));
    let after: String = sqlx::query_scalar("SELECT json_object('gate',gate,'revision',revision,'session',process_session,'until',health_until_ms,'baseline',baseline,'epoch',epoch,'maintenance',operator_maintenance) FROM shared_funding_accounts WHERE account_id=1")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(after, before);
    drop(lock);
    pool.close().await;
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn history_collection_requires_the_engine_lock_and_cannot_also_apply() {
    let (pool, path) = fixture().await;
    let lock = EngineLock::acquire_for_database(&path).unwrap();
    let output = command(&path, &["rebase", "1", "--collect"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("lock"),
        "collection writes only progress but must own the engine lock: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = command(&path, &["rebase", "1", "--collect", "--apply"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("mutually exclusive"));
    drop(lock);
    pool.close().await;
    std::fs::remove_file(path).unwrap();
}
