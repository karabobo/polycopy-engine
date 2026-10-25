use super::*;
use crate::{copytrading::{db, ingest::{apply_trade, AddressResolver, ProcessOutcome}, plan_next_batch},
    venue::signal_evidence::{SignalGroupProof, SignalMember}};
use sqlx::SqlitePool;

async fn fixture() -> (SqlitePool, AddressResolver, NormalizedTrade, SignalGroupProof) {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!("signal-groups-{}.sqlite", format!("{}-{}-{}", std::process::id(), COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos())));
    let pool = db::open_and_migrate(path).await.unwrap();
    sqlx::raw_sql("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'synthetic','0xaccount','eoa');
        INSERT INTO leader_config(id,label,enabled,activation_at) VALUES(1,'synthetic',1,'2020-01-01T00:00:00Z');
        INSERT INTO execution_schedule(id,shard_scheme_version,shard_algorithm,lane_count) VALUES(1,1,'hash_mod_lane_count',1);
        INSERT INTO leader_policy(leader_id,max_signal_age_seconds,decision_window_seconds,price_tolerance_bps,tick_size,max_order_notional,min_leader_trade_size,allow_repeated_market_direction) VALUES(1,300,300,100,'0.01','100','1',1);").execute(&pool).await.unwrap();
    let resolver = AddressResolver::new(); resolver.reload([("0xleader".into(),1)]);
    let t = NormalizedTrade { trader_address:"0xleader".into(), token_id:"980001".into(),condition_id:"0xcond".into(),outcome_index:0,
        side:TradeSide::Buy,size:"20".into(),price:"0.50".into(),occurred_at_utc:chrono::Utc::now().to_rfc3339(),transaction_hash:"0xsynthetic-tx-a".into() };
    let p = SignalGroupProof { tx_hash:t.transaction_hash.clone(),wallet:t.trader_address.clone(),token:t.token_id.clone(),side:"BUY".into(),block_hash:"0xsynthetic-block".into(),
        members:(0..2).map(|i|SignalMember {exchange:"0xsynthetic-exchange".into(),log_index:i,order_hash:format!("0xsynthetic-order-{i}"),shares:"20".into(),principal:"10".into(),fee:"0.1".into()}).collect() };
    (pool,resolver,t,p)
}
async fn observe(pool:&SqlitePool,r:&AddressResolver,t:&NormalizedTrade) {
    assert!(matches!(apply_trade(pool,r,t,"activity_ws","synthetic-frame","{}").await,ProcessOutcome::Ingested{..}));
}
async fn snapshot(pool:&SqlitePool,t:&NormalizedTrade,n:usize) {
    save_completed_snapshot(pool,1,&vec![(t.clone(),"10.1".to_string());n]).await.unwrap();
}
async fn count(pool:&SqlitePool,table:&str)->i64 { sqlx::query_scalar(&format!("SELECT count(*) FROM {table}")).fetch_one(pool).await.unwrap() }

#[tokio::test]
async fn identical_members_cross_source_and_restarts_have_one_right_each() {
    let (pool,r,t,p)=fixture().await;
    observe(&pool,&r,&t).await;
    plan_next_batch(&pool,1).await.unwrap(); // first credit already consumed
    snapshot(&pool,&t,2).await;
    assert_eq!(confirm(&pool,&p).await.unwrap(),1);
    plan_next_batch(&pool,1).await.unwrap();
    let path:String=sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'").fetch_one(&pool).await.unwrap();
    pool.close().await;
    let pool=db::open_and_migrate(&path).await.unwrap();
    for _ in 0..3 {observe(&pool,&r,&t).await; snapshot(&pool,&t,2).await; assert_eq!(confirm(&pool,&p).await.unwrap(),0); plan_next_batch(&pool,1).await.unwrap();}
    assert_eq!(count(&pool,"signal_group_members").await,2);
    assert_eq!(count(&pool,"copy_intents").await,2);
    assert_eq!(count(&pool,"signal_group_claims").await,2);
}
#[tokio::test]
async fn same_order_partial_fills_in_separate_transactions_are_distinct() {
    let (pool,r,mut t,mut p)=fixture().await;
    p.members.truncate(1);
    for tx in ["0xsynthetic-tx-a","0xsynthetic-tx-b"] {
        t.transaction_hash=tx.into();p.tx_hash=tx.into();
        observe(&pool,&r,&t).await;snapshot(&pool,&t,1).await;
        confirm(&pool,&p).await.unwrap();plan_next_batch(&pool,1).await.unwrap();
    }
    assert_eq!(count(&pool,"signal_group_members").await,2);
    assert_eq!(count(&pool,"copy_intents").await,2);
}
#[tokio::test]
async fn incomplete_or_repeated_snapshots_cannot_add_up_to_a_complete_group() {
    let (pool,r,t,p)=fixture().await;
    observe(&pool,&r,&t).await;
    for _ in 0..3 { snapshot(&pool,&t,1).await; assert!(confirm(&pool,&p).await.is_err()); }
    assert_eq!(count(&pool,"leader_events").await,1);
    assert_eq!(count(&pool,"signal_group_members").await,0);
    snapshot(&pool,&t,2).await;
    assert_eq!(confirm(&pool,&p).await.unwrap(),1);
}
#[tokio::test]
async fn failure_during_member_installation_rolls_back_all_rights_and_replay_recovers() {
    let(pool,r,t,p)=fixture().await;observe(&pool,&r,&t).await;snapshot(&pool,&t,2).await;
    sqlx::raw_sql("CREATE TRIGGER fail_member BEFORE INSERT ON signal_group_members WHEN NEW.log_index=1 BEGIN SELECT RAISE(ABORT,'injected member failure'); END;").execute(&pool).await.unwrap();
    assert!(confirm(&pool,&p).await.is_err());
    assert_eq!(count(&pool,"signal_group_members").await,0);
    assert_eq!(count(&pool,"signal_group_slots").await,1);
    assert_eq!(count(&pool,"leader_events").await,1);
    sqlx::query("DROP TRIGGER fail_member").execute(&pool).await.unwrap();
    assert_eq!(confirm(&pool,&p).await.unwrap(),1);
}
#[tokio::test]
async fn receipts_alone_never_originate_activity_or_execution() {
    let(pool,_,_,p)=fixture().await;
    assert!(confirm(&pool,&p).await.is_err());
    assert_eq!(count(&pool,"leader_events").await,0);
}
#[tokio::test]
async fn late_members_keep_original_price_and_observation_deadline() {
    let(pool,r,mut t,p)=fixture().await;observe(&pool,&r,&t).await;
    t.price="0.65".into(); snapshot(&pool,&t,2).await;
    confirm(&pool,&p).await.unwrap();
    let rows:Vec<(String,String)>=sqlx::query_as("SELECT price,observed_at FROM leader_events ORDER BY id").fetch_all(&pool).await.unwrap();
    assert_eq!(rows.len(),2); assert_eq!(rows[0],rows[1]); assert_eq!(rows[0].0,"0.50");
}
