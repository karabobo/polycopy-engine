//! Read-only per-reader telemetry. Group counts are observation coverage, never
//! an assertion that every real fill was observed. Monotonic clocks are scoped
//! to a single pool session and never compared across restarts.
use super::{build_connection_health_report, ConnectionHealthReport};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Default)]
pub struct WsConnectionReport {
    pub session_id: String,
    pub connection_id: u32,
    pub messages: usize,
    pub observed_groups: usize,
    pub first_groups: usize,
    pub max_queue_us: u64,
    pub max_persist_us: u64,
    pub health: ConnectionHealthReport,
}
#[derive(Debug, Default)]
pub struct WsPoolReport {
    pub connections: Vec<WsConnectionReport>,
    pub observed_groups: usize,
    pub gaps: usize,
    pub unprocessed: u64,
    pub unparseable_lines: usize,
}
impl WsPoolReport {
    pub fn complete(&self) -> bool {
        self.gaps == 0 && self.unprocessed == 0 && self.unparseable_lines == 0
    }
}
#[derive(Deserialize)]
struct Identity {
    session_id: String,
    connection_id: u32,
    generation: u64,
}
#[derive(Deserialize)]
struct Observation {
    #[serde(flatten)]
    identity: Identity,
    sequence: u64,
    received_mono_us: u64,
}
#[derive(Deserialize)]
struct Message {
    observation: Observation,
    canonical_event_key: Option<String>,
    outcome: String,
    queue_us: u64,
    persist_us: u64,
}
#[derive(Deserialize)]
struct Stats {
    #[serde(flatten)]
    identity: Identity,
    counters: Counters,
}
#[derive(Deserialize)]
struct Counters {
    enqueued: u64,
}

pub fn build_ws_pool_report(log: &str, as_of: Option<&str>) -> WsPoolReport {
    let mut result = WsPoolReport::default();
    let mut connections = BTreeMap::<(String, u32), WsConnectionReport>::new();
    let mut logs = BTreeMap::<(String, u32), String>::new();
    let mut coverage = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut earliest = BTreeMap::<(String, String), (u64, u32)>::new();
    let mut queued = BTreeMap::<(String, u32, u64), u64>::new();
    let mut processed = BTreeMap::<(String, u32, u64), u64>::new();
    for line in log.lines().map(str::trim) {
        if line.starts_with("WS_GAP: ") {
            result.gaps += 1;
            continue;
        }
        if let Some(raw) = line.strip_prefix("WS_EVENT: ") {
            match serde_json::from_str::<super::WsConnectionEvent>(raw) {
                Ok(event) => {
                    let key = (event.session_id, event.connection_id);
                    let text = logs.entry(key.clone()).or_default();
                    text.push_str(line);
                    text.push('\n');
                    connections
                        .entry(key.clone())
                        .or_insert_with(|| WsConnectionReport {
                            session_id: key.0,
                            connection_id: key.1,
                            ..Default::default()
                        });
                }
                Err(_) => result.unparseable_lines += 1,
            }
        } else if let Some(raw) = line.strip_prefix("WS_STATS: ") {
            match serde_json::from_str::<Stats>(raw) {
                Ok(stats) => {
                    let key = (
                        stats.identity.session_id,
                        stats.identity.connection_id,
                        stats.identity.generation,
                    );
                    let n = queued.entry(key).or_default();
                    *n = (*n).max(stats.counters.enqueued);
                }
                Err(_) => result.unparseable_lines += 1,
            }
        } else if let Some(raw) = line.strip_prefix("WS_MESSAGE: ") {
            let message = match serde_json::from_str::<Message>(raw) {
                Ok(message) => message,
                Err(_) => {
                    result.unparseable_lines += 1;
                    continue;
                }
            };
            let id = message.observation.identity;
            if !seen.insert((
                id.session_id.clone(),
                id.connection_id,
                id.generation,
                message.observation.sequence,
            )) {
                continue;
            }
            *processed
                .entry((id.session_id.clone(), id.connection_id, id.generation))
                .or_default() += 1;
            let connection = connections
                .entry((id.session_id.clone(), id.connection_id))
                .or_insert_with(|| WsConnectionReport {
                    session_id: id.session_id.clone(),
                    connection_id: id.connection_id,
                    ..Default::default()
                });
            connection.messages += 1;
            connection.max_queue_us = connection.max_queue_us.max(message.queue_us);
            connection.max_persist_us = connection.max_persist_us.max(message.persist_us);
            if message.outcome == "ingested" {
                if let Some(key) = message.canonical_event_key {
                    if coverage.insert((id.session_id.clone(), id.connection_id, key.clone())) {
                        connection.observed_groups += 1;
                    }
                    let arrival = (message.observation.received_mono_us, id.connection_id);
                    let first = earliest.entry((id.session_id, key)).or_insert(arrival);
                    *first = (*first).min(arrival);
                } else {
                    result.unparseable_lines += 1;
                }
            }
        }
    }
    result.observed_groups = coverage
        .iter()
        .map(|(_, _, key)| key)
        .collect::<BTreeSet<_>>()
        .len();
    for ((session, _), (_, id)) in earliest {
        if let Some(connection) = connections.get_mut(&(session, id)) {
            connection.first_groups += 1;
        }
    }
    for (key, text) in logs {
        let health = build_connection_health_report(&text, as_of);
        result.unparseable_lines += health.unparseable_lines;
        if let Some(connection) = connections.get_mut(&key) {
            connection.health = health;
        }
    }
    for (key, n) in queued {
        result.unprocessed += n.saturating_sub(*processed.get(&key).unwrap_or(&0));
    }
    result.connections = connections.into_values().collect();
    result
}
