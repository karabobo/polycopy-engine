//! Advisory metadata warming; no signing or execution-ledger mutations.
use super::ingest::MarketHint;
use crate::venue::intl_clob_exec::IntlClobCopyAdapter;
use futures_util::{stream::FuturesUnordered, StreamExt};
use sqlx::SqlitePool;
use std::{
    collections::{BTreeSet, HashSet},
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(2);
const RECENT_WINDOWS_SQL: &str = "SELECT o.payload FROM leader_events e INDEXED BY leader_events_occurred_at JOIN leader_event_observations o ON e.id = o.leader_event_id JOIN leader_config l ON l.id = e.leader_id WHERE l.enabled = 1 AND e.occurred_at >= ? ORDER BY e.occurred_at DESC LIMIT 1000";

/// Bounded queue. Dropping a hint is safe: execution performs normal lookups.
pub fn spawn_ingest_warmer(
    adapter: IntlClobCopyAdapter,
) -> (
    tokio::sync::mpsc::Sender<MarketHint>,
    tokio::task::JoinHandle<()>,
) {
    let (tx, rx) = tokio::sync::mpsc::channel::<MarketHint>(64);
    let task = tokio::spawn(async move {
        run_ingest_warmer(rx, move |hint| {
            let adapter = adapter.clone();
            async move { warm(&adapter, &hint.token_id, Some(&hint.condition_id)).await }
        })
        .await;
    });
    (tx, task)
}

async fn run_ingest_warmer<F, Fut>(mut rx: tokio::sync::mpsc::Receiver<MarketHint>, warm: F)
where
    F: Fn(MarketHint) -> Fut,
    Fut: std::future::Future<Output = ()> + Send,
{
    const CAPACITY: usize = 4;
    let mut running = FuturesUnordered::new();
    let mut hints = HashSet::new();
    let mut closed = false;
    loop {
        tokio::select! {
            Some(hint) = running.next(), if !running.is_empty() => { hints.remove(&hint); },
            hint = rx.recv(), if !closed && running.len() < CAPACITY => {
                match hint {
                    Some(hint) if hints.insert(hint.clone()) => {
                        let job = warm(hint.clone());
                        running.push(async move { job.await; hint });
                    }
                    Some(_) => {},
                    None => closed = true,
                }
            }
            else => break,
        }
    }
}

async fn warm(adapter: &IntlClobCopyAdapter, token: &str, condition: Option<&str>) {
    match tokio::time::timeout(TIMEOUT, adapter.warm_token_metadata(token, condition)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => eprintln!("metadata prefetch failed: {error}"),
        Err(_) => eprintln!("metadata prefetch timed out"),
    }
}

/// Recognize only the fixed-window series explicitly covered by this warmer.
fn windows(slug: &str, now: i64) -> Vec<String> {
    let Some((prefix, timestamp)) = slug.rsplit_once('-') else {
        return vec![];
    };
    if timestamp.parse::<i64>().is_err() {
        return vec![];
    }
    let period = if prefix.ends_with("-updown-5m") {
        300
    } else if prefix.ends_with("-updown-15m") {
        900
    } else {
        return vec![];
    };
    let start = now.div_euclid(period) * period;
    (0..3)
        .map(|offset| format!("{prefix}-{}", start + offset * period))
        .collect()
}

pub fn spawn_window_warmer(
    pool: SqlitePool,
    adapter: IntlClobCopyAdapter,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let http = match reqwest::Client::builder().timeout(TIMEOUT).build() {
            Ok(client) => client,
            Err(error) => {
                eprintln!("metadata warmer initialization failed: {error}");
                return;
            }
        };
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            match tokio::time::timeout(
                Duration::from_secs(20),
                warm_windows(&pool, &adapter, &http),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => eprintln!("metadata window discovery failed: {error}"),
                Err(_) => eprintln!("metadata window pass timed out"),
            }
        }
    })
}

async fn recent_windows(pool: &SqlitePool, now: i64) -> Result<BTreeSet<String>, String> {
    // Read-only observations of enabled leaders. Never create executable work.
    let cutoff = chrono::DateTime::from_timestamp(now - 86400, 0)
        .ok_or_else(|| "invalid warmer cutoff".to_owned())?
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let rows: Vec<String> = sqlx::query_scalar(RECENT_WINDOWS_SQL)
        .bind(cutoff)
        .fetch_all(pool)
        .await
        .map_err(|e| e.to_string())?;
    let mut slugs = BTreeSet::new();
    for raw in rows {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) else {
            continue;
        };
        let payload = value.get("payload").unwrap_or(&value);
        if let Some(slug) = payload.get("slug").and_then(|v| v.as_str()) {
            slugs.extend(windows(slug, now));
        }
    }
    Ok(slugs)
}

async fn warm_windows(
    pool: &SqlitePool,
    adapter: &IntlClobCopyAdapter,
    http: &reqwest::Client,
) -> Result<(), String> {
    let slugs = recent_windows(pool, chrono::Utc::now().timestamp()).await?;
    // Sequential HTTP requests deliberately bound concurrency to one.
    for slug in slugs.into_iter().take(48) {
        let markets = match discover_market(http, &slug).await {
            Ok(markets) => markets,
            Err(error) => {
                eprintln!("metadata market discovery failed for {slug}: {error}");
                continue;
            }
        };
        for market in markets {
            if market.get("slug").and_then(|v| v.as_str()) != Some(&slug) {
                continue;
            }
            warm_discovered_market(adapter, &market).await;
            let tokens = match market.get("clobTokenIds") {
                Some(serde_json::Value::String(raw)) => {
                    serde_json::from_str::<Vec<String>>(raw).unwrap_or_default()
                }
                Some(serde_json::Value::Array(values)) => values
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect(),
                _ => vec![],
            };
            let condition = market.get("conditionId").and_then(|v| v.as_str());
            for token in tokens.into_iter().take(2) {
                warm(adapter, &token, condition).await;
            }
        }
    }
    Ok(())
}

pub(crate) async fn warm_discovered_market(
    adapter: &IntlClobCopyAdapter,
    market: &serde_json::Value,
) {
    if let Some(condition) = market.get("conditionId").and_then(|v| v.as_str()) {
        match tokio::time::timeout(TIMEOUT, adapter.cached_market(condition)).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => eprintln!("market prefetch failed: {error}"),
            Err(_) => eprintln!("market prefetch timed out"),
        }
    }
}

async fn discover_market(
    http: &reqwest::Client,
    slug: &str,
) -> Result<Vec<serde_json::Value>, reqwest::Error> {
    http.get("https://gamma-api.polymarket.com/markets")
        .query(&[("slug", slug)])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn slow_token_does_not_serialize_other_warms_and_duplicates_share_capacity() {
        use std::sync::{Arc, Mutex};
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let arrivals = Arc::new(Mutex::new(Vec::new()));
        let task_gate = gate.clone();
        let calls = arrivals.clone();
        let task = tokio::spawn(run_ingest_warmer(rx, move |hint: MarketHint| {
            let gate = task_gate.clone();
            let calls = calls.clone();
            async move {
                calls.lock().unwrap().push(hint.token_id);
                gate.acquire().await.unwrap().forget();
            }
        }));
        for token in ["a", "a", "b", "c", "d", "e"] {
            tx.send(MarketHint {
                token_id: token.into(),
                condition_id: "market".into(),
            })
            .await
            .unwrap();
        }
        drop(tx);
        let progressed = tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                if arrivals.lock().unwrap().len() == 4 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();
        let before = arrivals.lock().unwrap().clone();
        gate.add_permits(8);
        task.await.unwrap();
        assert!(progressed, "one slow token held the prefetch queue");
        assert_eq!(before.len(), 4, "bounded metadata concurrency");
        assert_eq!(
            arrivals
                .lock()
                .unwrap()
                .iter()
                .filter(|x| *x == "a")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn discovery_uses_enabled_recent_leaders_and_never_writes() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql("CREATE TABLE leader_config(id INTEGER, enabled INTEGER);
            CREATE TABLE leader_events(id INTEGER, leader_id INTEGER, occurred_at TEXT);
            CREATE INDEX leader_events_occurred_at ON leader_events(occurred_at);
            CREATE TABLE leader_event_observations(leader_event_id INTEGER, payload TEXT);
            INSERT INTO leader_config VALUES (1,1),(2,0);
            INSERT INTO leader_events VALUES (1,1,'1970-01-01T00:20:00.000Z'),(2,2,'1970-01-01T00:20:00.000Z'),(3,1,'1969-12-29T00:00:00.000Z');
            INSERT INTO leader_event_observations VALUES
            (1,'{\"payload\":{\"slug\":\"btc-updown-5m-900\"}}'),
            (2,'{\"slug\":\"eth-updown-5m-900\"}'),
            (3,'{\"slug\":\"sol-updown-15m-900\"}');")
            .execute(&pool).await.unwrap();
        let plan: Vec<(i64, i64, i64, String)> =
            sqlx::query_as(&format!("EXPLAIN QUERY PLAN {RECENT_WINDOWS_SQL}"))
                .bind("1969-12-31T00:20:50.000Z")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert!(
            plan.iter().any(|row| row
                .3
                .contains("USING INDEX leader_events_occurred_at (occurred_at>?)")),
            "{plan:?}"
        );
        let before: i64 = sqlx::query_scalar("SELECT total_changes()")
            .fetch_one(&pool)
            .await
            .unwrap();
        sqlx::query("PRAGMA query_only = ON")
            .execute(&pool)
            .await
            .unwrap();
        let found = recent_windows(&pool, 1250).await.unwrap();
        assert_eq!(
            found,
            windows("btc-updown-5m-900", 1250).into_iter().collect()
        );
        let after: i64 = sqlx::query_scalar("SELECT total_changes()")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(before, after);
    }

    #[test]
    fn only_recurring_series_produce_current_and_next_two_windows() {
        assert_eq!(
            windows("btc-updown-5m-900", 1250),
            vec![
                "btc-updown-5m-1200",
                "btc-updown-5m-1500",
                "btc-updown-5m-1800"
            ]
        );
        assert_eq!(
            windows("eth-updown-15m-900", 1250),
            vec![
                "eth-updown-15m-900",
                "eth-updown-15m-1800",
                "eth-updown-15m-2700"
            ]
        );
        assert!(windows("unrelated-900", 1250).is_empty());
        assert!(windows("btc-updown-5m-invalid", 1250).is_empty());
    }
}
