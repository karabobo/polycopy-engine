#![cfg(feature = "execute")]

use polycopy_engine::{copytrading::open_and_migrate, engine_lock::EngineLock};
use std::process::Command;

fn path() -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "polycopy-control-{}.sqlite",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn command(path: &std::path::Path, name: &str) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_persistent_control"))
        .env("POLYCOPY_DB_PATH", path)
        .env("POLYCOPY_PERSISTENT_ACCOUNT_ID", "1")
        .arg(name)
        .arg("test-reason")
        .output()
        .unwrap()
}

#[test]
fn status_missing_database_never_creates_it() {
    let path = path();
    let result = command(&path, "status");
    assert!(!result.status.success());
    assert!(!path.exists(), "status created a missing database");
}

#[tokio::test]
async fn pause_with_pending_migration_and_engine_lock_still_works() {
    let path = path();
    let pool = open_and_migrate(&path).await.unwrap();
    sqlx::query("INSERT INTO accounts (id, label, signing_address, signature_type) VALUES (1, 'test', 'synthetic-signer', 'eoa')")
        .execute(&pool).await.unwrap();
    // Force a migration validation failure if the command attempts migration.
    sqlx::query("UPDATE _sqlx_migrations SET checksum = X'00'")
        .execute(&pool)
        .await
        .unwrap();
    let _lock = EngineLock::acquire_for_database(&path).unwrap();
    let result = command(&path, "pause");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let paused: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM persistent_execution_fuse WHERE account_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(paused, 1);
    let result = command(&path, "reconcile-preflight");
    assert!(!result.status.success());
    assert!(
        String::from_utf8_lossy(&result.stderr).contains("lock"),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    pool.close().await;
    let _ = std::fs::remove_file(path);
}
