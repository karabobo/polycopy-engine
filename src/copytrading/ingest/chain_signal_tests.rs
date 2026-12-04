use super::*;
use crate::copytrading::db::open_and_migrate;

const LEADER: &str = "0x1111111111111111111111111111111111111111";
const STRANGER: &str = "0x2222222222222222222222222222222222222222";
const BLOCK_TS: i64 = 1_796_000_000;

fn tx(n: u8) -> String {
    format!("0x{}", format!("{n:02x}").repeat(32))
}

/// Synthetic PositionId with the deployed bit layout.
fn position(module: u64, condition_index: u64, outcome: u64) -> U256 {
    (U256::from(module) << 248)
        | (U256::from(0xabcdef_u64) << 120)
        | (U256::from(2u8) << 104)
        | (U256::from(condition_index) << 8)
        | U256::from(outcome)
}

#[allow(clippy::too_many_arguments)]
fn fill_log(
    maker: &str,
    side: u8,
    position: U256,
    maker_amount: u128,
    taker_amount: u128,
    fee: u128,
    tx_hash: &str,
    log_index: u64,
    block: u64,
) -> RpcLog {
    let words = [
        U256::from(side),
        position,
        U256::from(maker_amount),
        U256::from(taker_amount),
        U256::from(fee),
        U256::ZERO,
        U256::ZERO,
    ];
    let data: String = words.iter().map(|w| format!("{w:064x}")).collect();
    RpcLog {
        address: "0xE3333700cA9d93003F00f0F71f8515005F6c00Aa".into(),
        topics: vec![
            ORDER_FILLED_V3_TOPIC.into(),
            format!("0x{}", "cd".repeat(32)),
            format!("0x{:0>64}", maker.trim_start_matches("0x")),
            format!("0x{:0>64}", EXCHANGE_V3.trim_start_matches("0x")),
        ],
        data: format!("0x{data}"),
        block_number: format!("0x{block:x}"),
        block_hash: format!("0x{:064x}", block),
        transaction_hash: tx_hash.into(),
        log_index: format!("0x{log_index:x}"),
        removed: false,
        block_timestamp: None,
    }
}

fn taker_buy() -> RpcLog {
    // 163.8084 collateral for 249.99 shares, fee 0.56471.
    fill_log(
        LEADER,
        0,
        position(2, 6, 0),
        163_808_400,
        249_990_000,
        564_710,
        &tx(1),
        7,
        100,
    )
}

#[test]
fn a_buy_fill_decodes_to_the_trade_activity_rest_reports() {
    let trade = decode_fill(&taker_buy(), BLOCK_TS).unwrap();
    let pos = position(2, 6, 0);
    assert_eq!(trade.trader_address, LEADER);
    assert_eq!(trade.token_id, pos.to_string());
    assert_eq!(trade.condition_id, format!("0x{pos:064x}"));
    assert_eq!(trade.outcome_index, 0);
    assert_eq!(trade.side, TradeSide::Buy);
    assert_eq!(trade.size, "249.99");
    assert_eq!(trade.price, "0.6552598104", "principal price, fee excluded");
    assert_eq!(trade.occurred_at_utc, "2026-11-30T00:53:20.000Z");
    assert_eq!(trade.transaction_hash, tx(1));
}

#[test]
fn a_sell_fill_and_a_no_outcome_position_decode_shares_from_the_maker_amount() {
    let pos = position(1, 3, 1);
    let log = fill_log(
        LEADER,
        1,
        pos,
        103_220_000,
        73_780_100,
        210_430,
        &tx(2),
        1,
        5,
    );
    let trade = decode_fill(&log, BLOCK_TS).unwrap();
    assert_eq!(trade.side, TradeSide::Sell);
    assert_eq!(trade.size, "103.22");
    assert_eq!(trade.price, "0.7147849254");
    assert_eq!(trade.outcome_index, 1);
    assert_eq!(
        trade.condition_id,
        format!("0x{:064x}", pos & !U256::from(0xffu8)),
        "the condition drops the outcome byte, matching Activity REST"
    );
    assert_eq!(trade.token_id, pos.to_string());
}

#[test]
fn malformed_or_unsupported_logs_are_rejected_without_panicking() {
    let base = taker_buy();
    let cases: Vec<(&str, RpcLog)> = vec![
        (
            "removed log",
            RpcLog {
                removed: true,
                ..base.clone()
            },
        ),
        (
            "not the Exchange V3 contract",
            RpcLog {
                address: format!("0x{}", "33".repeat(20)),
                ..base.clone()
            },
        ),
        (
            "not an Exchange V3 OrderFilled log",
            RpcLog {
                topics: {
                    let mut t = base.topics.clone();
                    t[0] = format!("0x{}", "44".repeat(32));
                    t
                },
                ..base.clone()
            },
        ),
        (
            "not an Exchange V3 OrderFilled log",
            RpcLog {
                topics: base.topics[..3].to_vec(),
                ..base.clone()
            },
        ),
        (
            "invalid maker topic",
            RpcLog {
                topics: {
                    let mut t = base.topics.clone();
                    t[2] = format!("0x{}", "ff".repeat(32));
                    t
                },
                ..base.clone()
            },
        ),
        (
            "unexpected OrderFilled data length",
            RpcLog {
                data: base.data[..base.data.len() - 64].into(),
                ..base.clone()
            },
        ),
        (
            "invalid transaction hash",
            RpcLog {
                transaction_hash: "0x12".into(),
                ..base.clone()
            },
        ),
        (
            "invalid side",
            fill_log(
                LEADER,
                2,
                position(2, 6, 0),
                1_000_000,
                2_000_000,
                0,
                &tx(3),
                0,
                1,
            ),
        ),
        (
            "unsupported position module",
            fill_log(
                LEADER,
                0,
                position(3, 6, 0),
                1_000_000,
                2_000_000,
                0,
                &tx(3),
                0,
                1,
            ),
        ),
        (
            "unsupported position module",
            fill_log(
                LEADER,
                0,
                position(0, 6, 0),
                1_000_000,
                2_000_000,
                0,
                &tx(3),
                0,
                1,
            ),
        ),
        (
            "invalid binary outcome index",
            fill_log(
                LEADER,
                0,
                position(2, 6, 2),
                1_000_000,
                2_000_000,
                0,
                &tx(3),
                0,
                1,
            ),
        ),
        (
            "invalid maker amount",
            fill_log(LEADER, 0, position(2, 6, 0), 0, 2_000_000, 0, &tx(3), 0, 1),
        ),
        (
            "fill price outside (0, 1)",
            fill_log(
                LEADER,
                0,
                position(2, 6, 0),
                3_000_000,
                2_000_000,
                0,
                &tx(3),
                0,
                1,
            ),
        ),
    ];
    for (reason, log) in cases {
        assert_eq!(decode_fill(&log, BLOCK_TS).unwrap_err(), reason);
    }
    let huge = RpcLog {
        data: format!("0x{}", "f".repeat(7 * 64)),
        ..base
    };
    assert!(decode_fill(&huge, BLOCK_TS).is_err());
}

#[cfg(feature = "intl_clob")]
#[test]
fn constants_match_the_abi_signature_and_the_sdk_contract_config() {
    let topic = alloy::primitives::keccak256(
        "OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)",
    );
    assert_eq!(format!("{topic:#x}"), ORDER_FILLED_V3_TOPIC);
    for neg_risk in [false, true] {
        let config = polymarket_client_sdk_v2::contract_config(137, neg_risk).unwrap();
        assert_eq!(format!("{:#x}", config.exchange_v3.unwrap()), EXCHANGE_V3);
    }
}

#[test]
fn the_logs_filter_selects_watched_makers_on_exchange_v3_only() {
    let filter = logs_filter(10, 12, &[LEADER.to_uppercase().replace("0X", "0x")]);
    assert_eq!(
        filter,
        json!([{"fromBlock":"0xa","toBlock":"0xc","address":EXCHANGE_V3,
            "topics":[ORDER_FILLED_V3_TOPIC, null, [format!("0x{:0>64}", &LEADER[2..])]]}])
    );
}

#[test]
fn configuration_is_optional_and_strict() {
    assert_eq!(ChainSignalConfig::from_values(None, None), Ok(None));
    assert_eq!(ChainSignalConfig::from_values(Some("  "), None), Ok(None));
    let one = ChainSignalConfig::from_values(Some("https://rpc-a.invalid/k"), None)
        .unwrap()
        .unwrap();
    assert_eq!(one.poll, DEFAULT_POLL);
    let two = ChainSignalConfig::from_values(
        Some("https://rpc-a.invalid, https://rpc-b.invalid"),
        Some("250"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(two.endpoints.len(), 2);
    assert_eq!(two.poll, Duration::from_millis(250));
    for (rpcs, poll) in [
        ("http://rpc-a.invalid", None),
        ("https://a.invalid,https://a.invalid", None),
        (
            "https://a.invalid,https://b.invalid,https://c.invalid,https://d.invalid",
            None,
        ),
        ("https://a.invalid", Some("50")),
        ("https://a.invalid", Some("5000")),
        ("https://a.invalid", Some("fast")),
    ] {
        assert!(
            ChainSignalConfig::from_values(Some(rpcs), poll).is_err(),
            "{rpcs} {poll:?}"
        );
    }
}

#[derive(Default)]
struct Fake {
    head: Mutex<u64>,
    logs: Mutex<Vec<RpcLog>>,
    fail_logs: Mutex<bool>,
    /// A provider error for `eth_getLogs`, returned once.
    logs_error: Mutex<Option<String>>,
    /// Simulates a load-balanced provider whose log index lags its head:
    /// this many `eth_getLogs` calls return nothing, without an error.
    lagging_log_queries: Mutex<usize>,
    log_queries: Mutex<Vec<(u64, u64)>>,
}

#[async_trait::async_trait]
impl Transport for Arc<Fake> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        match method {
            "eth_chainId" => Ok(json!("0x89")),
            "eth_blockNumber" => Ok(json!(format!("0x{:x}", *self.head.lock().unwrap()))),
            "eth_getLogs" => {
                if *self.fail_logs.lock().unwrap() {
                    return Err("eth_getLogs transport failure".into());
                }
                if let Some(error) = self.logs_error.lock().unwrap().take() {
                    return Err(error);
                }
                let f = &params[0];
                let from = hex_u64(f["fromBlock"].as_str().unwrap()).unwrap();
                let to = hex_u64(f["toBlock"].as_str().unwrap()).unwrap();
                self.log_queries.lock().unwrap().push((from, to));
                {
                    let mut lagging = self.lagging_log_queries.lock().unwrap();
                    if *lagging > 0 {
                        *lagging -= 1;
                        return Ok(json!([]));
                    }
                }
                let makers: Vec<String> = f["topics"][2]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_owned())
                    .collect();
                let logs: Vec<_> = self
                    .logs
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|l| {
                        let n = hex_u64(&l.block_number).unwrap();
                        n >= from && n <= to && makers.contains(&l.topics[2])
                    })
                    .cloned()
                    .collect();
                Ok(serde_json::to_value(logs).unwrap())
            }
            "eth_getBlockByNumber" => {
                let n = hex_u64(params[0].as_str().unwrap()).unwrap();
                Ok(json!({"hash":format!("0x{n:064x}"),"timestamp":format!("0x{:x}", BLOCK_TS)}))
            }
            other => Err(format!("unexpected {other}")),
        }
    }
}

struct Db {
    pool: SqlitePool,
    path: std::path::PathBuf,
}
impl Drop for Db {
    fn drop(&mut self) {
        for suffix in ["", "-shm", "-wal"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.path.display()));
        }
    }
}
async fn db() -> (Db, AddressResolver) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "polycopy-chain-signal-test-{}-{}-{}.sqlite",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let pool = open_and_migrate(&path).await.unwrap();
    sqlx::raw_sql(&format!(
        "INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'synthetic','0xsynthetic-account','eoa');
         INSERT INTO leader_config(id,label,activation_at) VALUES(1,'leader-one','2020-01-01T00:00:00.000Z');
         INSERT INTO leader_wallet_aliases(leader_id,address) VALUES(1,'{LEADER}');"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let resolver = AddressResolver::new();
    resolver.reload([(LEADER.to_owned(), 1)]);
    (Db { pool, path }, resolver)
}

async fn count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

fn noop(_: &NormalizedTrade) {}

/// What Activity REST later reports for `taker_buy()`.
fn rest_view() -> NormalizedTrade {
    let pos = position(2, 6, 0);
    NormalizedTrade {
        trader_address: LEADER.into(),
        token_id: pos.to_string(),
        condition_id: format!("0x{pos:064x}"),
        outcome_index: 0,
        side: TradeSide::Buy,
        size: "249.99".into(),
        price: "0.6552598104".into(),
        occurred_at_utc: "2026-11-30T00:53:20.000Z".into(),
        transaction_hash: tx(1),
    }
}

#[tokio::test]
async fn latency_batch_uses_one_receive_time() {
    let (db, resolver) = db().await;
    let fake = Arc::new(Fake::default());
    let mut endpoint = Endpoint::new(0, fake.clone());
    endpoint.cursor = Some(99);
    *fake.head.lock().unwrap() = 100;
    let first = taker_buy();
    let mut second = first.clone();
    second.transaction_hash = tx(42);
    fake.logs.lock().unwrap().extend([first, second]);
    endpoint
        .poll_once(
            &db.pool,
            &resolver,
            &[LEADER.to_owned()],
            &Seen::default(),
            &|_| std::thread::sleep(std::time::Duration::from_millis(10)),
        )
        .await
        .unwrap();
    let times: Vec<String> = sqlx::query_scalar("SELECT observed_at FROM leader_events")
        .fetch_all(&db.pool)
        .await
        .unwrap();
    assert_eq!(times.len(), 2);
    assert_eq!(times[0], times[1]);
}

#[tokio::test]
async fn a_chain_fill_becomes_one_queued_realtime_event_that_rest_later_joins() {
    let (db, resolver) = db().await;
    let fake = Arc::new(Fake::default());
    *fake.head.lock().unwrap() = 99;
    let mut endpoint = Endpoint::new(0, fake.clone());
    let seen = Seen::default();
    let makers = vec![LEADER.to_owned()];
    endpoint
        .poll_once(&db.pool, &resolver, &makers, &seen, &noop)
        .await
        .unwrap();
    assert_eq!(
        endpoint.cursor,
        Some(99),
        "the first poll only pins the head"
    );

    fake.logs.lock().unwrap().push(taker_buy());
    // A fill by someone else in the same block is filtered server-side.
    fake.logs.lock().unwrap().push(fill_log(
        STRANGER,
        0,
        position(2, 6, 0),
        1_000_000,
        2_000_000,
        0,
        &tx(9),
        8,
        100,
    ));
    *fake.head.lock().unwrap() = 100;
    let ingested = std::sync::atomic::AtomicU64::new(0);
    let hook = |_: &NormalizedTrade| {
        ingested.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    };
    endpoint
        .poll_once(&db.pool, &resolver, &makers, &seen, &hook)
        .await
        .unwrap();
    assert_eq!(endpoint.cursor, Some(100));
    assert_eq!(ingested.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events WHERE realtime_observed=1 AND observed_at IS NOT NULL").await,
        1
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM leader_event_execution_queue"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM leader_event_observations WHERE source='onchain_ws'"
        )
        .await,
        1
    );

    // Activity REST reports the same fill later: it attaches, no new right.
    let rest = super::super::apply_trade(
        &db.pool,
        &resolver,
        &rest_view(),
        "activity_backfill",
        "rest-row",
        "{}",
    )
    .await;
    assert!(matches!(rest, ProcessOutcome::Ingested { .. }));
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM signal_group_slots").await,
        1
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM leader_event_execution_queue"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(DISTINCT source) FROM leader_event_observations"
        )
        .await,
        2
    );
}

#[tokio::test]
async fn a_chain_fill_after_rest_joins_the_existing_event() {
    let (db, resolver) = db().await;
    let rest = super::super::apply_trade(
        &db.pool,
        &resolver,
        &rest_view(),
        "activity_backfill",
        "rest-row",
        "{}",
    )
    .await;
    let ProcessOutcome::Ingested {
        canonical_event_key,
        ..
    } = rest
    else {
        panic!("REST must ingest: {rest:?}");
    };
    let fake = Arc::new(Fake::default());
    *fake.head.lock().unwrap() = 99;
    let mut endpoint = Endpoint::new(0, fake.clone());
    endpoint.cursor = Some(99);
    fake.logs.lock().unwrap().push(taker_buy());
    *fake.head.lock().unwrap() = 100;
    endpoint
        .poll_once(
            &db.pool,
            &resolver,
            &[LEADER.into()],
            &Seen::default(),
            &noop,
        )
        .await
        .unwrap();
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM signal_group_slots").await,
        1
    );
    let key: String = sqlx::query_scalar(
        "SELECT e.canonical_event_key FROM leader_event_observations o JOIN leader_events e ON e.id=o.leader_event_id WHERE o.source='onchain_ws'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(key, canonical_event_key);
}

#[tokio::test]
async fn a_second_endpoint_does_not_reapply_a_log_and_failures_retry_the_range() {
    let (db, resolver) = db().await;
    let fake = Arc::new(Fake::default());
    fake.logs.lock().unwrap().push(taker_buy());
    *fake.head.lock().unwrap() = 100;
    let seen = Seen::default();
    let makers = vec![LEADER.to_owned()];

    let mut a = Endpoint::new(0, fake.clone());
    a.cursor = Some(99);
    *fake.fail_logs.lock().unwrap() = true;
    assert!(a
        .poll_once(&db.pool, &resolver, &makers, &seen, &noop)
        .await
        .is_err());
    assert_eq!(a.cursor, Some(99), "a failed range is retried, not skipped");
    *fake.fail_logs.lock().unwrap() = false;
    a.poll_once(&db.pool, &resolver, &makers, &seen, &noop)
        .await
        .unwrap();

    let mut b = Endpoint::new(1, fake.clone());
    b.cursor = Some(99);
    let applied = std::sync::atomic::AtomicU64::new(0);
    let hook = |_: &NormalizedTrade| {
        applied.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    };
    b.poll_once(&db.pool, &resolver, &makers, &seen, &hook)
        .await
        .unwrap();
    assert_eq!(applied.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert_eq!(b.cursor, Some(100));
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events").await,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM signal_group_observations").await,
        1
    );
}

#[tokio::test]
async fn a_long_outage_skips_to_recent_blocks_and_no_makers_only_tracks_the_head() {
    let (db, resolver) = db().await;
    let fake = Arc::new(Fake::default());
    *fake.head.lock().unwrap() = 1_000;
    let mut endpoint = Endpoint::new(0, fake.clone());
    endpoint.cursor = Some(10);
    endpoint
        .poll_once(&db.pool, &resolver, &[], &Seen::default(), &noop)
        .await
        .unwrap();
    assert_eq!(endpoint.cursor, Some(1_000));
    assert!(fake.log_queries.lock().unwrap().is_empty());

    endpoint.cursor = Some(10);
    endpoint
        .poll_once(
            &db.pool,
            &resolver,
            &[LEADER.into()],
            &Seen::default(),
            &noop,
        )
        .await
        .unwrap();
    assert_eq!(
        fake.log_queries.lock().unwrap().as_slice(),
        &[(1_000 - MAX_CATCHUP_BLOCKS + 1, 1_000)]
    );
    assert_eq!(
        endpoint.stats.skipped_blocks,
        1_000 - MAX_CATCHUP_BLOCKS - 10
    );
}

#[tokio::test]
async fn an_unsupported_log_is_rejected_once_and_does_not_block_the_cursor() {
    let (db, resolver) = db().await;
    let fake = Arc::new(Fake::default());
    fake.logs.lock().unwrap().push(fill_log(
        LEADER,
        0,
        position(3, 6, 0),
        1_000_000,
        2_000_000,
        0,
        &tx(4),
        0,
        100,
    ));
    *fake.head.lock().unwrap() = 100;
    let mut endpoint = Endpoint::new(0, fake.clone());
    endpoint.cursor = Some(99);
    endpoint
        .poll_once(
            &db.pool,
            &resolver,
            &[LEADER.into()],
            &Seen::default(),
            &noop,
        )
        .await
        .unwrap();
    assert_eq!(endpoint.cursor, Some(100));
    assert_eq!(endpoint.stats.rejected, 1);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events").await,
        0
    );
}

#[tokio::test]
async fn a_provider_whose_log_index_lags_its_head_does_not_lose_the_fill() {
    let (db, resolver) = db().await;
    let fake = Arc::new(Fake::default());
    fake.logs.lock().unwrap().push(taker_buy());
    *fake.lagging_log_queries.lock().unwrap() = 1;
    *fake.head.lock().unwrap() = 100;
    let mut endpoint = Endpoint::new(0, fake.clone());
    endpoint.cursor = Some(99);
    let makers = vec![LEADER.to_owned()];
    let seen = Seen::default();
    endpoint
        .poll_once(&db.pool, &resolver, &makers, &seen, &noop)
        .await
        .unwrap();
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events").await,
        0
    );
    *fake.head.lock().unwrap() = 101;
    endpoint
        .poll_once(&db.pool, &resolver, &makers, &seen, &noop)
        .await
        .unwrap();
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events").await,
        1,
        "the next poll rescans recent blocks"
    );
}

#[tokio::test]
async fn a_range_beyond_a_lagging_node_head_is_retried_without_counting_an_error() {
    let (db, resolver) = db().await;
    let fake = Arc::new(Fake::default());
    fake.logs.lock().unwrap().push(taker_buy());
    *fake.logs_error.lock().unwrap() =
        Some("eth_getLogs RPC error -32000: invalid block range params".into());
    *fake.head.lock().unwrap() = 100;
    let mut endpoint = Endpoint::new(0, fake.clone());
    endpoint.cursor = Some(99);
    endpoint.chain_verified = true;
    let makers = vec![LEADER.to_owned()];
    let seen = Seen::default();
    endpoint
        .poll_once(&db.pool, &resolver, &makers, &seen, &noop)
        .await
        .expect("a lagging node is not an endpoint failure");
    assert_eq!(
        endpoint.cursor,
        Some(99),
        "the range is retried, not skipped"
    );
    assert_eq!(endpoint.stats.range_retries, 1);
    assert!(endpoint.chain_verified);
    endpoint
        .poll_once(&db.pool, &resolver, &makers, &seen, &noop)
        .await
        .unwrap();
    assert_eq!(endpoint.cursor, Some(100));
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM leader_events").await,
        1
    );

    // Any other provider error still fails the poll.
    *fake.logs_error.lock().unwrap() = Some("eth_getLogs RPC error -32005: rate limited".into());
    *fake.head.lock().unwrap() = 101;
    assert!(endpoint
        .poll_once(&db.pool, &resolver, &makers, &seen, &noop)
        .await
        .is_err());
}

#[test]
fn only_block_range_errors_from_get_logs_count_as_a_lagging_node() {
    assert!(is_head_not_indexed(
        "eth_getLogs RPC error -32000: invalid block range params"
    ));
    assert!(is_head_not_indexed(
        "eth_getLogs RPC error -32000: block range extends beyond current head block"
    ));
    assert!(!is_head_not_indexed(
        "eth_getLogs RPC error -32005: rate limited"
    ));
    assert!(!is_head_not_indexed(
        "eth_blockNumber RPC error -32000: invalid block range params"
    ));
    assert!(!is_head_not_indexed("eth_getLogs transport failure"));
}
