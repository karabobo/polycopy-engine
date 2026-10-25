#![cfg(feature = "execute")]

use polycopy_engine::{copytrading::open_and_migrate, engine_lock::EngineLock};
use sqlx::SqlitePool;
use std::{path::PathBuf, process::Command};

async fn fixture() -> (SqlitePool, PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "funding-diagnostics-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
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
        .args(args).output().unwrap()
}

#[tokio::test]
async fn status_includes_only_unretired_cancel_holds_for_each_account() {
    let (pool, path) = fixture().await;
    // A diagnostic must work while the engine owns the lock, without migration.
    sqlx::query("UPDATE _sqlx_migrations SET checksum=X'00'").execute(&pool).await.unwrap();
    let before: Vec<u8> = std::fs::read(&path).unwrap();
    let lock = EngineLock::acquire_for_database(&path).unwrap();
    let output = command(&path, &["status"]);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    let account = stdout.split("account 2:").next().unwrap();
    assert!(account.contains("held=50.000001 available=49.999999"), "{stdout}");
    assert!(account.contains("active_holds=2"), "{stdout}");
    assert!(stdout.contains("held=90 available=10"), "{stdout}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    drop(lock);
    pool.close().await;
    std::fs::remove_file(path).unwrap();
}
