//! Synthetic Activity group regressions. No live API or real identifiers.
#![cfg(all(feature = "copy_run", feature = "execute", feature = "ingest"))]
mod common;
use polycopy_engine::copytrading::{
    ingest::{apply_trade, AddressResolver, NormalizedTrade, ProcessOutcome, TradeSide},
    plan_next_batch,
};

#[tokio::test]
async fn price_disagreement_across_sources_does_not_mint_another_execution_right() {
    let pool = common::open_temp_db("group-price").await;
    common::seed_account_and_schedule(&pool, 1).await;
    sqlx::query("UPDATE leader_policy SET allow_repeated_market_direction=1")
        .execute(&pool)
        .await
        .unwrap();
    let resolver = AddressResolver::new();
    resolver.reload([("0xleader".into(), 1)]);
    let mut trade = NormalizedTrade {
        trader_address: "0xleader".into(),
        token_id: "980001".into(),
        condition_id: "0xcond".into(),
        outcome_index: 0,
        side: TradeSide::Buy,
        size: "20".into(),
        price: "0.50".into(),
        occurred_at_utc: chrono::Utc::now().to_rfc3339(),
        transaction_hash: "0xsynthetic-group".into(),
    };
    for (source, price) in [
        ("activity_ws", "0.50"),
        ("activity_backfill", "0.50002"),
        ("activity_ws", "0.50"),
    ] {
        trade.price = price.into();
        assert!(matches!(
            apply_trade(&pool, &resolver, &trade, source, "frame", "{}").await,
            ProcessOutcome::Ingested { .. }
        ));
        plan_next_batch(&pool, 1).await.unwrap();
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM copy_intents")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1, "display price is not a fill identity");
    let price: String = sqlx::query_scalar("SELECT price FROM leader_events ORDER BY id LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(price, "0.50", "the original price constraint is immutable");
}
