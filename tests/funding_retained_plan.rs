#![cfg(feature = "execute")]
use polycopy_engine::{copytrading::open_and_migrate, EngineLock};
use serde_json::json;
use std::process::Command;

#[tokio::test]
async fn retained_plan_keeps_all_old_buy_principal_and_never_writes_or_grants_cash() {
    let path = std::env::temp_dir().join(format!(
        "retained-plan-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db = open_and_migrate(&path).await.unwrap();
    sqlx::raw_sql("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'synthetic','synthetic','eoa'),(2,'other','synthetic-other','eoa'); INSERT INTO leader_config(id,label) VALUES(1,'synthetic'); INSERT INTO position_lots(account_id,leader_id,token_id,qty) VALUES(1,1,'900001','99');").execute(&db).await.unwrap();
    for id in 1..=4i64 {
        sqlx::query("INSERT INTO leader_events(id,leader_id,canonical_event_key,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) VALUES(?,1,?,'synthetic','900001',0,'BUY','100','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')").bind(id).bind(format!("synthetic-{id}")).execute(&db).await.unwrap();
        sqlx::query("INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status) VALUES(?,?,?,1,'900001',?,'{}','synthetic',1,1,0,'completed')").bind(id).bind(id).bind(if id==4 {2}else{1}).bind(if id==3 {"SELL"}else{"BUY"}).execute(&db).await.unwrap();
        // Two partials of an identical signed envelope must not double its maximum debit.
        let side = if id == 3 { "SELL" } else { "BUY" };
        let hash = format!("0x{:064x}", if id == 2 { 1 } else { id });
        let env = json!({"side":side,"token_id":"900001","expected_taker_order_id":hash,"signed_order_json":json!({"order":{"side":side,"tokenId":"900001","makerAmount":"50000000","takerAmount":"100000000"}}).to_string()});
        sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty,accounted_filled_qty,status,submission_started_at) VALUES(?,?,1,?,'100','10','finalized','2026-01-01T00:00:00Z')").bind(id).bind(id).bind(env.to_string()).execute(&db).await.unwrap();
    }
    // No migration or engine lock is permitted for the diagnostic.
    sqlx::query("UPDATE _sqlx_migrations SET checksum=X'00'")
        .execute(&db)
        .await
        .unwrap();
    db.close().await;
    let before = std::fs::read(&path).unwrap();
    let lock = EngineLock::acquire_for_database(&path).unwrap();
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_funding_control"))
            .env("POLYCOPY_DB_PATH", &path)
            .env_remove("POLYCOPY_FUNDING_RPC_URLS")
            .args(["retained-plan", "1", "--observed-balance", "20"])
            .output()
            .unwrap()
    };
    for _ in 0..2 {
        let out = run();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["historical_attempts"], 3);
        assert_eq!(v["unique_buy_envelopes"], 1);
        assert_eq!(v["unverified_buy_signed_principal"], "50");
        assert_eq!(v["signed_principal_only_headroom"], "0");
        assert_eq!(v["authorizes_baseline"], false);
        assert_eq!(v["fees_proven"], false);
    }
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let db = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status='pending' WHERE id=1")
        .execute(&db)
        .await
        .unwrap();
    let out = run();
    assert!(out.status.success());
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        v["signed_principal_only_headroom"].is_null(),
        "pending work must prevent even a provisional headroom report"
    );
    sqlx::query("UPDATE copy_intents SET status='completed' WHERE id=1")
        .execute(&db)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET status='cancelled' WHERE id=3")
        .execute(&db)
        .await
        .unwrap();
    let out = run();
    assert!(out.status.success());
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        v["unfinished_intents"], 0,
        "cancelled intents are terminal; their cash still remains unresolved"
    );
    assert_eq!(v["signed_principal_only_headroom"], "0");
    sqlx::query("UPDATE order_attempts SET envelope_json='{}' WHERE id=1")
        .execute(&db)
        .await
        .unwrap();
    let out = run();
    assert!(out.status.success());
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["unparsed_buy_attempts"], 1);
    assert!(v["signed_principal_only_headroom"].is_null());
    let out = Command::new(env!("CARGO_BIN_EXE_funding_control"))
        .env("POLYCOPY_DB_PATH", &path)
        .args(["retained-plan", "1", "--observed-balance", "20", "--apply"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("read-only"));
    db.close().await;
    drop(lock);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn cash_audit_cli_rejects_apply_before_opening_any_database() {
    let out = Command::new(env!("CARGO_BIN_EXE_funding_control"))
        .env_remove("POLYCOPY_DB_PATH")
        .env_remove("POLYCOPY_FUNDING_RPC_URLS")
        .args(["cash-audit", "1", "--apply"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("cash-audit is read-only"));
}
