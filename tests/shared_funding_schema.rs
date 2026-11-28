#![cfg(feature = "execute")]

use polycopy_engine::copytrading::open_and_migrate;

#[tokio::test]
async fn shared_funding_is_durable_but_never_enabled_by_migration() {
    let path = std::env::temp_dir().join(format!(
        "shared-funding-schema-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let pool = open_and_migrate(&path).await.unwrap();
    let accounts: i64 = sqlx::query_scalar("SELECT count(*) FROM shared_funding_accounts")
        .fetch_one(&pool)
        .await
        .expect("shared funding migration must exist");
    assert_eq!(
        accounts, 0,
        "upgrading must leave the current funding authority unchanged"
    );
    pool.close().await;
    std::fs::remove_file(path).unwrap();
}
