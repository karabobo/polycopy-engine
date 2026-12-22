//! Exchange V3 `OrderFilled` logs as executable leader signals for V2 markets.
//!
//! The Activity WebSocket does not publish trades on Polymarket V2 markets
//! (Exchange V3 / PositionManager positions), and Activity REST reports them
//! roughly 3-5 seconds after the block. ADR 0005 accepts one narrowly scoped
//! on-chain signal source: `OrderFilled` logs emitted by the deployed
//! Exchange V3 whose indexed `maker` is a watched leader alias.
//!
//! A decoded log becomes the same [`NormalizedTrade`] that Activity REST
//! produces for that fill: proxy wallet, transaction, position ID, condition
//! ID, outcome index, side, share size and principal price. It then enters
//! the shared [`apply_observed_trade`] path, so the signal group
//! `(leader, wallet, transaction, token, side)` gives the first observation
//! from any source the single execution credit and later Activity
//! observations attach to it. Fill confirmation, receipts, funds and recovery
//! keep using exchange evidence (ADR 0003); nothing here confirms a fill.
//!
//! Endpoints are polled over HTTPS with server-side topic filtering. Each
//! endpoint runs independently; the first to deliver a log wins and the
//! others are deduplicated in-process and by the group identity. Endpoint
//! URLs may embed provider keys, so they are only ever logged by index.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

use polymarket_client_sdk_v2::types::U256;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::SqlitePool;

use super::{
    address_resolver::AddressResolver,
    apply::{apply_observed_trade, ProcessOutcome, TradeObservation},
    NormalizedTrade, TradeSide,
};

/// Observation source recorded for an on-chain fill. The schema reserved this
/// value for on-chain observations since migration 0002.
pub const SOURCE: &str = "onchain_ws";
/// Deployed Polymarket Exchange V3 (same contract for neg-risk and binary).
pub const EXCHANGE_V3: &str = "0xe3333700ca9d93003f00f0f71f8515005f6c00aa";
/// `keccak256("OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)")`.
pub const ORDER_FILLED_V3_TOPIC: &str =
    "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee";
const POLYGON_CHAIN_ID: &str = "0x89";
/// Shares and collateral both use six decimals on Polymarket.
const AMOUNT_DECIMALS: u32 = 6;
/// Matches the precision Activity REST uses for display prices.
const PRICE_DP: u32 = 10;
/// PositionId layout: `[moduleId(8) | baseHash(128) | arity(16) | reserved(64)
/// | resolutionChain(16) | conditionIndex(16) | outcomeIndex(8)]`.
const MODULE_SHIFT: usize = 248;
const MODULE_BINARY: u64 = 1;
const MODULE_NEG_RISK: u64 = 2;

pub const RPCS_ENV: &str = "POLYCOPY_CHAIN_SIGNAL_RPCS";
pub const POLL_MS_ENV: &str = "POLYCOPY_CHAIN_SIGNAL_POLL_MS";
const DEFAULT_POLL: Duration = Duration::from_millis(300);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
const ALIAS_REFRESH: Duration = Duration::from_secs(1);
const STATS_EVERY: Duration = Duration::from_secs(60);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(10);
/// About one minute of Polygon blocks. Older gaps are left to Activity REST:
/// a signal that old is beyond every configured signal age anyway.
pub const MAX_CATCHUP_BLOCKS: u64 = 30;
/// Every query re-reads this many already-scanned blocks. A load-balanced
/// provider can report a head from one node and answer `eth_getLogs` from
/// another that has not indexed it yet, returning an empty result without an
/// error. Logs already applied are skipped through `Seen`.
pub const RESCAN_BLOCKS: u64 = 3;
const SEEN_CAPACITY: usize = 4096;

/// One `eth_getLogs` result entry.
#[derive(Debug, Clone, Deserialize, serde::Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RpcLog {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
    pub block_number: String,
    pub block_hash: String,
    pub transaction_hash: String,
    pub log_index: String,
    #[serde(default)]
    pub removed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_timestamp: Option<String>,
}

fn hex_u64(raw: &str) -> Option<u64> {
    u64::from_str_radix(raw.strip_prefix("0x")?, 16).ok()
}

fn word(data: &str, index: usize) -> Option<U256> {
    let start = index * 64;
    U256::from_str_radix(data.get(start..start + 64)?, 16).ok()
}

fn amount(value: U256) -> Option<Decimal> {
    let raw: u128 = value.try_into().ok()?;
    let raw: i128 = raw.try_into().ok()?;
    let value = Decimal::try_from_i128_with_scale(raw, AMOUNT_DECIMALS).ok()?;
    (value > Decimal::ZERO).then_some(value)
}

fn is_hash(raw: &str) -> bool {
    raw.len() == 66 && raw.starts_with("0x") && raw[2..].bytes().all(|b| b.is_ascii_hexdigit())
}

/// Decodes one Exchange V3 `OrderFilled` log into the trade Activity REST
/// reports for the same fill. `block_timestamp` is the block's Unix time in
/// seconds. Never panics on malformed input.
pub fn decode_fill(log: &RpcLog, block_timestamp: i64) -> Result<NormalizedTrade, &'static str> {
    if log.removed {
        return Err("removed log");
    }
    if !log.address.eq_ignore_ascii_case(EXCHANGE_V3) {
        return Err("not the Exchange V3 contract");
    }
    if log.topics.len() != 4 || !log.topics[0].eq_ignore_ascii_case(ORDER_FILLED_V3_TOPIC) {
        return Err("not an Exchange V3 OrderFilled log");
    }
    let maker = log.topics[2].to_ascii_lowercase();
    if !is_hash(&maker) || !maker[2..26].bytes().all(|b| b == b'0') {
        return Err("invalid maker topic");
    }
    if !is_hash(&log.transaction_hash) {
        return Err("invalid transaction hash");
    }
    let data = log.data.strip_prefix("0x").ok_or("data is not hex")?;
    // side, tokenId, makerAmountFilled, takerAmountFilled, fee, builder, metadata
    if data.len() != 7 * 64 || !data.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("unexpected OrderFilled data length");
    }
    let side_word = word(data, 0).ok_or("invalid side")?;
    let side = if side_word == U256::ZERO {
        TradeSide::Buy
    } else if side_word == U256::from(1u8) {
        TradeSide::Sell
    } else {
        return Err("invalid side");
    };
    let position = word(data, 1).ok_or("invalid position id")?;
    match u64::try_from(position >> MODULE_SHIFT).unwrap_or(u64::MAX) {
        MODULE_BINARY | MODULE_NEG_RISK => {}
        // Combinatorial positions stay excluded like Activity `isCombo`.
        _ => return Err("unsupported position module"),
    }
    let outcome_index = i64::try_from(position & U256::from(0xffu8)).unwrap_or(i64::MAX);
    if !matches!(outcome_index, 0 | 1) {
        return Err("invalid binary outcome index");
    }
    let condition = position & !U256::from(0xffu8);
    let maker_amount =
        amount(word(data, 2).ok_or("invalid maker amount")?).ok_or("invalid maker amount")?;
    let taker_amount =
        amount(word(data, 3).ok_or("invalid taker amount")?).ok_or("invalid taker amount")?;
    // BUY pays collateral for shares; SELL gives shares for collateral. The
    // fee is a separate field, so this is the principal price Activity shows.
    let (shares, cash) = match side {
        TradeSide::Buy => (taker_amount, maker_amount),
        TradeSide::Sell => (maker_amount, taker_amount),
    };
    let price = cash
        .checked_div(shares)
        .ok_or("invalid fill amounts")?
        .round_dp(PRICE_DP)
        .normalize();
    if price <= Decimal::ZERO || price >= Decimal::ONE {
        return Err("fill price outside (0, 1)");
    }
    let occurred_at_utc = chrono::DateTime::from_timestamp(block_timestamp, 0)
        .ok_or("invalid block timestamp")?
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    Ok(NormalizedTrade {
        trader_address: format!("0x{}", &maker[26..]),
        token_id: position.to_string(),
        condition_id: format!("0x{condition:064x}"),
        outcome_index,
        side,
        size: shares.normalize().to_string(),
        price: price.to_string(),
        occurred_at_utc,
        transaction_hash: log.transaction_hash.to_ascii_lowercase(),
    })
}

/// `eth_getLogs` filter for watched makers in `[from, to]`.
pub fn logs_filter(from: u64, to: u64, makers: &[String]) -> Value {
    let topics: Vec<String> = makers
        .iter()
        .map(|address| {
            format!(
                "0x{:0>64}",
                address.trim_start_matches("0x").to_ascii_lowercase()
            )
        })
        .collect();
    json!([{
        "fromBlock": format!("0x{from:x}"),
        "toBlock": format!("0x{to:x}"),
        "address": EXCHANGE_V3,
        "topics": [ORDER_FILLED_V3_TOPIC, Value::Null, topics],
    }])
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChainSignalConfig {
    endpoints: Vec<String>,
    poll: Duration,
}

impl ChainSignalConfig {
    pub fn new(endpoints: Vec<String>, poll: Duration) -> Result<Self, String> {
        let unique: HashSet<_> = endpoints.iter().collect();
        if endpoints.is_empty()
            || endpoints.len() > 3
            || unique.len() != endpoints.len()
            || endpoints.iter().any(|e| !e.starts_with("https://"))
        {
            return Err("chain signal needs 1 to 3 distinct HTTPS RPC endpoints".into());
        }
        if !(Duration::from_millis(100)..=Duration::from_millis(2000)).contains(&poll) {
            return Err("chain signal poll interval must be 100..=2000 ms".into());
        }
        Ok(Self { endpoints, poll })
    }

    /// `None` when the source is not configured: the engine then runs exactly
    /// as before, with Activity WS and REST only.
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::from_values(
            std::env::var(RPCS_ENV).ok().as_deref(),
            std::env::var(POLL_MS_ENV).ok().as_deref(),
        )
    }

    fn from_values(rpcs: Option<&str>, poll_ms: Option<&str>) -> Result<Option<Self>, String> {
        let Some(rpcs) = rpcs.filter(|raw| !raw.trim().is_empty()) else {
            return Ok(None);
        };
        let endpoints = rpcs
            .split(',')
            .map(str::trim)
            .filter(|e| !e.is_empty())
            .map(str::to_owned)
            .collect();
        let poll = match poll_ms {
            None => DEFAULT_POLL,
            Some(raw) => Duration::from_millis(
                u64::from_str(raw.trim()).map_err(|_| "invalid chain signal poll interval")?,
            ),
        };
        Self::new(endpoints, poll).map(Some)
    }
}

#[async_trait::async_trait]
pub(super) trait Transport: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, String>;
}

struct HttpTransport {
    client: reqwest::Client,
    url: String,
}

#[async_trait::async_trait]
impl Transport for HttpTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        let response = self
            .client
            .post(&self.url)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await
            .map_err(|_| format!("{method} transport failure"))?;
        if !response.status().is_success() {
            return Err(format!("{method} HTTP {}", response.status().as_u16()));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|_| format!("{method} malformed JSON"))?;
        if let Some(error) = body.get("error") {
            // Provider text only (never the endpoint URL), bounded in length.
            let code = error
                .get("code")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            let message: String = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("")
                .chars()
                .filter(|c| !c.is_control())
                .take(120)
                .collect();
            return Err(format!("{method} RPC error {code}: {message}"));
        }
        body.get("result")
            .cloned()
            .filter(|v| !v.is_null())
            .ok_or_else(|| format!("{method} missing result"))
    }
}

/// Shared across endpoint tasks so a log applied from one endpoint is not
/// re-applied from another. Bounded; the group identity remains the durable
/// deduplication.
type LogKey = (String, u64);

#[derive(Default)]
pub(super) struct Seen {
    inner: Mutex<(HashSet<LogKey>, VecDeque<LogKey>)>,
}

impl Seen {
    fn contains(&self, key: &LogKey) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .0
            .contains(key)
    }
    fn insert(&self, key: LogKey) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (set, order) = &mut *guard;
        if set.insert(key.clone()) {
            order.push_back(key);
            while order.len() > SEEN_CAPACITY {
                if let Some(old) = order.pop_front() {
                    set.remove(&old);
                }
            }
        }
    }
}

/// A load-balanced provider can report a head from one backend and route
/// `eth_getLogs` to another that has not reached it, which rejects the range
/// (`invalid block range params`, `block range extends beyond current head`).
/// That is a lagging node, not an endpoint failure: retry the same range on
/// the next poll without backoff.
pub(super) fn is_head_not_indexed(error: &str) -> bool {
    error.starts_with("eth_getLogs RPC error") && error.to_ascii_lowercase().contains("block range")
}

#[derive(Default, Debug, Clone, serde::Serialize)]
struct Stats {
    polls: u64,
    errors: u64,
    range_retries: u64,
    logs: u64,
    ingested: u64,
    rejected: u64,
    skipped_blocks: u64,
    head: Option<u64>,
    cursor: Option<u64>,
    last_error: Option<String>,
}

pub(super) struct Endpoint<T: Transport> {
    pub index: usize,
    pub transport: T,
    pub cursor: Option<u64>,
    pub chain_verified: bool,
    block_times: HashMap<u64, (String, i64)>,
    stats: Stats,
}

impl<T: Transport> Endpoint<T> {
    pub fn new(index: usize, transport: T) -> Self {
        Self {
            index,
            transport,
            cursor: None,
            chain_verified: false,
            block_times: HashMap::new(),
            stats: Stats::default(),
        }
    }

    async fn block_time(&mut self, log: &RpcLog) -> Result<i64, String> {
        let number = hex_u64(&log.block_number).ok_or("invalid log block number")?;
        if let Some(ts) = log.block_timestamp.as_deref().and_then(hex_u64) {
            return i64::try_from(ts).map_err(|_| "invalid block timestamp".into());
        }
        if let Some((hash, ts)) = self.block_times.get(&number) {
            if hash.eq_ignore_ascii_case(&log.block_hash) {
                return Ok(*ts);
            }
        }
        let block = self
            .transport
            .call(
                "eth_getBlockByNumber",
                json!([format!("0x{number:x}"), false]),
            )
            .await?;
        let hash = block.get("hash").and_then(Value::as_str).unwrap_or("");
        if !hash.eq_ignore_ascii_case(&log.block_hash) {
            // The head moved under us; retry the whole range next poll.
            return Err("block hash changed while reading logs".into());
        }
        let ts = block
            .get("timestamp")
            .and_then(Value::as_str)
            .and_then(hex_u64)
            .and_then(|ts| i64::try_from(ts).ok())
            .ok_or("invalid block timestamp")?;
        if self.block_times.len() > 256 {
            self.block_times.clear();
        }
        self.block_times.insert(number, (hash.to_owned(), ts));
        Ok(ts)
    }

    /// One poll. Advances the cursor only after every log in the range was
    /// durably applied or deliberately rejected; any failure retries the
    /// whole range, which the group identity makes idempotent.
    pub async fn poll_once(
        &mut self,
        pool: &SqlitePool,
        resolver: &AddressResolver,
        makers: &[String],
        seen: &Seen,
        on_ingested: &(dyn Fn(&NormalizedTrade) + Send + Sync),
    ) -> Result<(), String> {
        self.stats.polls += 1;
        if !self.chain_verified {
            let chain = self.transport.call("eth_chainId", json!([])).await?;
            if chain.as_str() != Some(POLYGON_CHAIN_ID) {
                return Err("endpoint is not Polygon mainnet".into());
            }
            self.chain_verified = true;
        }
        let head = self
            .transport
            .call("eth_blockNumber", json!([]))
            .await?
            .as_str()
            .and_then(hex_u64)
            .ok_or("invalid block number")?;
        self.stats.head = Some(head);
        let Some(cursor) = self.cursor else {
            // Real-time only: history and restarts are Activity REST's job.
            self.cursor = Some(head);
            self.stats.cursor = self.cursor;
            return Ok(());
        };
        if head <= cursor {
            return Ok(());
        }
        if makers.is_empty() {
            self.cursor = Some(head);
            self.stats.cursor = self.cursor;
            return Ok(());
        }
        let oldest = head.saturating_sub(MAX_CATCHUP_BLOCKS - 1);
        let from = (cursor + 1).saturating_sub(RESCAN_BLOCKS).max(oldest);
        if oldest > cursor + 1 {
            let skipped = oldest - cursor - 1;
            self.stats.skipped_blocks += skipped;
            log_event(
                "gap",
                self.index,
                &format!("skipped {skipped} blocks after {cursor}; Activity REST covers them"),
            );
        }
        let logs = match self
            .transport
            .call("eth_getLogs", logs_filter(from, head, makers))
            .await
        {
            Ok(logs) => logs,
            Err(error) if is_head_not_indexed(&error) => {
                self.stats.range_retries += 1;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let received = chrono::Utc::now();
        let at = received.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let mut logs: Vec<RpcLog> =
            serde_json::from_value(logs).map_err(|_| "malformed eth_getLogs result")?;
        logs.sort_by_key(|log| {
            (
                hex_u64(&log.block_number).unwrap_or(u64::MAX),
                hex_u64(&log.log_index).unwrap_or(u64::MAX),
            )
        });
        for log in &logs {
            self.stats.logs += 1;
            let index = hex_u64(&log.log_index).ok_or("invalid log index")?;
            let key = (log.transaction_hash.to_ascii_lowercase(), index);
            if seen.contains(&key) {
                continue;
            }
            let block_time = self.block_time(log).await?;
            let trade = match decode_fill(log, block_time) {
                Ok(trade) => trade,
                Err(reason) => {
                    self.stats.rejected += 1;
                    log_event("rejected", self.index, reason);
                    seen.insert(key);
                    continue;
                }
            };
            let identifier = json!({"exchange":EXCHANGE_V3,"tx":key.0,"log_index":index,
                "block_hash":log.block_hash.to_ascii_lowercase()})
            .to_string();
            let raw = serde_json::to_string(log).map_err(|e| e.to_string())?;
            let outcome = apply_observed_trade(
                pool,
                resolver,
                &trade,
                TradeObservation {
                    source: SOURCE,
                    source_identifier: &identifier,
                    raw_payload: &raw,
                    observed_at: &at,
                    received_at: &at,
                    executable: true,
                },
            )
            .await;
            let lag_ms = received.timestamp_millis() - block_time * 1000;
            let status = match &outcome {
                ProcessOutcome::Ingested { .. } => "ingested",
                ProcessOutcome::DatabaseError(_) => "database_error",
                ProcessOutcome::NotWatched => "not_watched",
                ProcessOutcome::LeaderNotActivated => "not_activated",
                ProcessOutcome::BeforeActivation => "before_activation",
                ProcessOutcome::Rejected(_) => "rejected",
                ProcessOutcome::Skip => "skip",
            };
            println!(
                "CHAIN_SIGNAL: {}",
                json!({"endpoint":self.index,"tx":key.0,"log_index":index,
                    "block_lag_ms":lag_ms,"outcome":status,
                    "canonical_event_key": match &outcome {
                        ProcessOutcome::Ingested { canonical_event_key, .. } => Some(canonical_event_key.as_str()),
                        _ => None }})
            );
            if let ProcessOutcome::DatabaseError(error) = outcome {
                return Err(format!("database error: {error}"));
            }
            if status == "ingested" {
                self.stats.ingested += 1;
                on_ingested(&trade);
            }
            seen.insert(key);
        }
        self.cursor = Some(head);
        self.stats.cursor = self.cursor;
        Ok(())
    }
}

fn log_event(kind: &str, endpoint: usize, detail: &str) {
    eprintln!(
        "CHAIN_SIGNAL_EVENT: {}",
        json!({"kind":kind,"endpoint":endpoint,"detail":detail})
    );
}

async fn watched_makers(pool: &SqlitePool) -> Result<Vec<String>, String> {
    sqlx::query_scalar(
        "SELECT DISTINCT lower(lwa.address) FROM leader_wallet_aliases lwa \
         JOIN leader_config lc ON lc.id = lwa.leader_id WHERE lwa.enabled=1 AND lc.enabled=1",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| e.to_string())
}

/// Runs every configured endpoint until aborted.
pub async fn run(
    pool: SqlitePool,
    resolver: Arc<AddressResolver>,
    config: ChainSignalConfig,
    wakeup: Option<Arc<tokio::sync::Notify>>,
    prefetch: Option<tokio::sync::mpsc::Sender<super::MarketHint>>,
) {
    let client = match reqwest::Client::builder()
        .user_agent("polycopy-chain-signal/1.0")
        .timeout(REQUEST_TIMEOUT)
        .build()
    {
        Ok(client) => client,
        Err(_) => {
            log_event("setup_failure", 0, "RPC client setup failed");
            return;
        }
    };
    let seen = Arc::new(Seen::default());
    let mut workers = tokio::task::JoinSet::new();
    for (index, url) in config.endpoints.iter().cloned().enumerate() {
        let endpoint = Endpoint::new(
            index,
            HttpTransport {
                client: client.clone(),
                url,
            },
        );
        let args = (
            pool.clone(),
            resolver.clone(),
            seen.clone(),
            wakeup.clone(),
            prefetch.clone(),
        );
        let poll = config.poll;
        workers.spawn(async move {
            run_endpoint(endpoint, args.0, args.1, args.2, poll, args.3, args.4).await;
        });
    }
    while let Some(result) = workers.join_next().await {
        if let Err(error) = result {
            if !error.is_cancelled() {
                log_event("worker_failure", 0, &error.to_string());
            }
        }
    }
}

async fn run_endpoint<T: Transport>(
    mut endpoint: Endpoint<T>,
    pool: SqlitePool,
    resolver: Arc<AddressResolver>,
    seen: Arc<Seen>,
    poll: Duration,
    wakeup: Option<Arc<tokio::sync::Notify>>,
    prefetch: Option<tokio::sync::mpsc::Sender<super::MarketHint>>,
) {
    let on_ingested = move |trade: &NormalizedTrade| {
        if let Some(wakeup) = &wakeup {
            wakeup.notify_one();
        }
        if let Some(prefetch) = &prefetch {
            let _ = prefetch.try_send(trade.market_hint());
        }
    };
    let mut ticks = tokio::time::interval(poll);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut makers = Vec::new();
    let mut makers_at: Option<tokio::time::Instant> = None;
    let mut stats_at = tokio::time::Instant::now();
    let mut retry = poll;
    loop {
        ticks.tick().await;
        if makers_at.is_none_or(|at| at.elapsed() >= ALIAS_REFRESH) {
            match watched_makers(&pool).await {
                Ok(next) => {
                    makers = next;
                    makers_at = Some(tokio::time::Instant::now());
                }
                Err(error) => log_event("configuration_failure", endpoint.index, &error),
            }
        }
        let result = endpoint
            .poll_once(&pool, &resolver, &makers, &seen, &on_ingested)
            .await;
        if stats_at.elapsed() >= STATS_EVERY {
            stats_at = tokio::time::Instant::now();
            println!(
                "CHAIN_SIGNAL_STATS: {}",
                json!({"endpoint":endpoint.index,"stats":endpoint.stats})
            );
        }
        match result {
            Ok(()) => retry = poll,
            Err(error) => {
                endpoint.stats.errors += 1;
                endpoint.stats.last_error = Some(error.clone());
                endpoint.chain_verified = false;
                log_event("poll_failure", endpoint.index, &error);
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(MAX_RETRY_DELAY);
            }
        }
    }
}

#[cfg(test)]
#[path = "chain_signal_tests.rs"]
mod tests;
