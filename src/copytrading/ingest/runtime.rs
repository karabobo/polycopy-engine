//! Independent Activity WS, per-alias REST and optional Exchange V3 fill
//! execution feeds.
use super::{activity_ws, backfill::backfill_leader_with_hints, AddressResolver, WsExecutionGate};
use sqlx::SqlitePool;
use std::{
    collections::HashMap,
    error::Error,
    sync::{Arc, Mutex},
    time::Duration,
};

const DATA_API_HOST: &str = "https://data-api.polymarket.com";
const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_REST_RETRY_DELAY: Duration = Duration::from_secs(60);
const CONFIG_REFRESH: Duration = Duration::from_secs(1);
type Alias = (i64, String);

#[derive(Clone, Default)]
struct RestHealth(Arc<Mutex<HashMap<Alias, Option<tokio::time::Instant>>>>);
impl RestHealth {
    fn register(&self, alias: &Alias) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(alias.clone(), None);
    }
    fn success(&self, alias: &Alias) {
        if let Some(last) = self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(alias)
        {
            *last = Some(tokio::time::Instant::now());
        }
    }
    fn unavailable(&self, alias: &Alias) {
        if let Some(last) = self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(alias)
        {
            *last = None;
        }
    }
    fn unregister(&self, alias: &Alias) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(alias);
    }
    fn available(&self, max_age: Duration) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .flatten()
            .any(|at| at.elapsed() < max_age)
    }
}

/// Dropping the guard aborts both supervisors and all child REST workers.
pub struct IngestSupervisor {
    #[cfg(feature = "execute")]
    groups: Option<tokio::task::JoinHandle<()>>,
    realtime: tokio::task::JoinHandle<()>,
    rest: tokio::task::JoinHandle<()>,
    /// Exchange V3 fill signals (ADR 0005); absent unless configured.
    chain: Option<tokio::task::JoinHandle<()>>,
    execution_gate: WsExecutionGate,
    rest_health: RestHealth,
    rest_max_age: Duration,
    wakeup: Arc<tokio::sync::Notify>,
}
impl IngestSupervisor {
    pub async fn wait_for_work(&self, tick: Duration) {
        wait_for_notification(&self.wakeup, tick).await;
    }
    /// Either a live WS link or a recently successful REST poll can admit
    /// ledger work. A stopped/expired source cannot claim health forever.
    pub fn execution_available(&self) -> bool {
        (!self.realtime.is_finished() && self.execution_gate.is_connected())
            || (!self.rest.is_finished() && self.rest_health.available(self.rest_max_age))
    }
    /// A single failed source must not terminate its independent sibling.
    pub fn ingestion_finished(&self) -> bool {
        self.realtime.is_finished() && self.rest.is_finished()
    }
}
async fn wait_for_notification(wakeup: &tokio::sync::Notify, tick: Duration) {
    tokio::select! { _ = wakeup.notified() => {}, _ = tokio::time::sleep(tick) => {} }
}
#[cfg(test)]
#[path = "wakeup_tests.rs"]
mod wakeup_tests;
impl Drop for IngestSupervisor {
    fn drop(&mut self) {
        #[cfg(feature = "execute")]
        if let Some(worker) = &self.groups {
            worker.abort();
        }
        self.realtime.abort();
        self.rest.abort();
        if let Some(chain) = &self.chain {
            chain.abort();
        }
    }
}

pub fn spawn_supervised_ingest(
    pool: SqlitePool,
    resolver: Arc<AddressResolver>,
    backfill_every: Duration,
) -> Result<IngestSupervisor, Box<dyn Error>> {
    spawn_supervised_ingest_with_prefetch(pool, resolver, backfill_every, None)
}
pub fn spawn_supervised_ingest_with_prefetch(
    pool: SqlitePool,
    resolver: Arc<AddressResolver>,
    backfill_every: Duration,
    prefetch: Option<tokio::sync::mpsc::Sender<super::MarketHint>>,
) -> Result<IngestSupervisor, Box<dyn Error>> {
    if backfill_every.is_zero() {
        return Err("REST polling interval must be positive".into());
    }
    let ws_config = activity_ws::WsPoolConfig::from_env()?;
    let chain_config = super::chain_signal::ChainSignalConfig::from_env()?;
    let client = polymarket_client_sdk_v2::data::Client::new(DATA_API_HOST)?;
    let execution_gate = WsExecutionGate::default();
    let rest_health = RestHealth::default();
    let wakeup = Arc::new(tokio::sync::Notify::new());
    #[cfg(feature = "execute")]
    let groups = super::group_worker::spawn(pool.clone(), wakeup.clone())?;
    let (ws_pool, ws_resolver, ws_gate, ws_wakeup, ws_prefetch) = (
        pool.clone(),
        resolver.clone(),
        execution_gate.clone(),
        wakeup.clone(),
        prefetch.clone(),
    );
    let realtime = tokio::spawn(async move {
        activity_ws::run_with_config(
            ws_pool,
            ws_resolver.as_ref(),
            ws_gate,
            ws_config,
            Some(ws_wakeup),
            ws_prefetch,
        )
        .await;
    });
    let chain = chain_config.map(|config| {
        let args = (
            pool.clone(),
            resolver.clone(),
            wakeup.clone(),
            prefetch.clone(),
        );
        eprintln!(
            "CHAIN_SIGNAL_EVENT: {}",
            serde_json::json!({"kind":"enabled","endpoint":null,"detail":"Exchange V3 OrderFilled signals enabled"})
        );
        tokio::spawn(async move {
            super::chain_signal::run(args.0, args.1, config, Some(args.2), args.3).await;
        })
    });
    let (health, rest_wakeup) = (rest_health.clone(), wakeup.clone());
    let rest = tokio::spawn(async move {
        run_rest_feeds(
            pool,
            resolver,
            client,
            backfill_every,
            health,
            rest_wakeup,
            prefetch,
        )
        .await;
    });
    Ok(IngestSupervisor {
        #[cfg(feature = "execute")]
        groups,
        realtime,
        rest,
        chain,
        execution_gate,
        rest_health,
        rest_max_age: backfill_every
            .saturating_mul(2)
            .saturating_add(REST_REQUEST_TIMEOUT),
        wakeup,
    })
}

/// Each alias has its own timer, timeout and retry state. A slow or failing
/// leader does not extend another leader's configured polling interval.
async fn run_rest_feeds(
    pool: SqlitePool,
    resolver: Arc<AddressResolver>,
    client: polymarket_client_sdk_v2::data::Client,
    interval: Duration,
    health: RestHealth,
    wakeup: Arc<tokio::sync::Notify>,
    prefetch: Option<tokio::sync::mpsc::Sender<super::MarketHint>>,
) {
    // JoinSet aborts every child when this supervisor is aborted or dropped.
    let mut workers = tokio::task::JoinSet::new();
    let mut active: HashMap<Alias, tokio::task::AbortHandle> = HashMap::new();
    let mut refresh = tokio::time::interval(CONFIG_REFRESH);
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = refresh.tick() => {
                let aliases = match enabled_aliases(&pool, &resolver).await {
                    Ok(aliases) => aliases,
                    Err(error) => { log_rest_event("configuration_failure", None, &error); continue; }
                };
                active.retain(|alias, handle| {
                    if !aliases.contains(alias) || handle.is_finished() {
                        handle.abort(); health.unregister(alias); false
                    } else { true }
                });
                for alias in aliases {
                    if active.contains_key(&alias) { continue; }
                    health.register(&alias);
                    let args = (pool.clone(), resolver.clone(), client.clone(), alias.clone(), health.clone(), wakeup.clone(), prefetch.clone());
                    let handle = workers.spawn(async move {
                        run_rest_alias(args.0, args.1, args.2, args.3, interval, args.4, args.5, args.6).await;
                    });
                    active.insert(alias, handle);
                }
            }
            result = workers.join_next(), if !workers.is_empty() => {
                if let Some(Err(error)) = result {
                    if !error.is_cancelled() { log_rest_event("worker_failure", None, &error.to_string()); }
                }
            }
        }
    }
}
async fn enabled_aliases(
    pool: &SqlitePool,
    resolver: &AddressResolver,
) -> Result<Vec<Alias>, String> {
    resolver
        .reload_from_db(pool)
        .await
        .map_err(|e| e.to_string())?;
    sqlx::query_as(
        "SELECT lwa.leader_id, lower(lwa.address) FROM leader_wallet_aliases lwa \
        JOIN leader_config lc ON lc.id = lwa.leader_id WHERE lwa.enabled=1 AND lc.enabled=1",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| e.to_string())
}
#[allow(clippy::too_many_arguments)]
async fn run_rest_alias(
    pool: SqlitePool,
    resolver: Arc<AddressResolver>,
    client: polymarket_client_sdk_v2::data::Client,
    alias: Alias,
    interval: Duration,
    health: RestHealth,
    wakeup: Arc<tokio::sync::Notify>,
    prefetch: Option<tokio::sync::mpsc::Sender<super::MarketHint>>,
) {
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut retry = interval.min(MAX_REST_RETRY_DELAY);
    loop {
        ticks.tick().await;
        let result = tokio::time::timeout(
            REST_REQUEST_TIMEOUT,
            backfill_leader_with_hints(
                &pool,
                &resolver,
                &client,
                alias.0,
                &alias.1,
                Some(&wakeup),
                prefetch.as_ref(),
            ),
        )
        .await;
        match result {
            Ok(Ok(summary)) => {
                health.success(&alias);
                wakeup.notify_one();
                retry = interval.min(MAX_REST_RETRY_DELAY);
                if summary.has_more {
                    ticks.reset_immediately();
                }
                if summary.ingested > 0 {
                    log_rest_event(
                        "poll_success",
                        Some(alias.0),
                        &format!(
                            "fetched={} ingested={} rejected={}",
                            summary.fetched, summary.ingested, summary.rejected
                        ),
                    );
                }
            }
            error => {
                health.unavailable(&alias);
                let detail = match error {
                    Ok(Err(e)) => e.to_string(),
                    Err(_) => "REST poll deadline exceeded".into(),
                    _ => unreachable!(),
                };
                log_rest_event("leader_failure", Some(alias.0), &detail);
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(MAX_REST_RETRY_DELAY);
            }
        }
    }
}
fn log_rest_event(kind: &str, leader_id: Option<i64>, detail: &str) {
    eprintln!(
        "REST_FEED_EVENT: {}",
        serde_json::json!({"kind":kind,"leader_id":leader_id,"detail":detail})
    );
}
