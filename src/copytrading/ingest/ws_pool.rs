//! Independent readers feed one bounded persistence queue. Connection metadata
//! is evidence about observations, never a new business/execution identity.
use super::super::apply::{apply_observed_trade, TradeObservation};
use super::*;
use futures_util::stream::FuturesUnordered;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::{sync::mpsc, time::Instant};

const QUEUE_CAPACITY: usize = 128;
const IO_TIMEOUT: Duration = Duration::from_secs(10);
pub const CONNECTIONS_ENV: &str = "POLYCOPY_ACTIVITY_WS_CONNECTIONS";

#[derive(Clone, Copy, Debug)]
pub struct WsPoolConfig {
    connections: u32,
}
impl Default for WsPoolConfig {
    fn default() -> Self {
        Self { connections: 3 }
    }
}
impl WsPoolConfig {
    pub fn new(connections: u32) -> Result<Self, String> {
        if !(1..=3).contains(&connections) {
            return Err("Activity WS connections must be between 1 and 3".into());
        }
        Ok(Self { connections })
    }
    pub fn from_env() -> Result<Self, String> {
        match std::env::var(CONNECTIONS_ENV) {
            Ok(v) => Self::new(
                v.parse()
                    .map_err(|_| "invalid Activity WS connection count")?,
            ),
            Err(std::env::VarError::NotPresent) => Ok(Self::default()),
            Err(_) => Err("invalid Activity WS connection count".into()),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct Observation {
    session_id: String,
    connection_id: u32,
    generation: u64,
    sequence: u64,
    received_at: String,
    received_mono_us: u64,
}
struct ReceivedTrade {
    observation: Observation,
    received: Instant,
    trade: super::super::NormalizedTrade,
    raw: String,
}

#[derive(Default, Serialize)]
struct Stats {
    text_frames: u64,
    watched_frames: u64,
    enqueued: u64,
    queue_dropped: u64,
    rejected_frames: u64,
    last_data_at: Option<String>,
    last_pong_at: Option<String>,
}
struct Attempt {
    health: ConnectionGuard,
    session_id: String,
    generation: u64,
    reason: String,
    delay_ms: Option<u64>,
    stats: Stats,
}
impl Attempt {
    fn event(&self, kind: WsConnectionEventKind) {
        log_ws_event(&WsConnectionEvent {
            session_id: self.session_id.clone(),
            connection_id: self.health.id,
            generation: self.generation,
            at_utc: now_utc(),
            kind,
            detail: if kind == WsConnectionEventKind::Connected {
                String::new()
            } else {
                self.reason.clone()
            },
            next_reconnect_delay_ms: self.delay_ms,
        });
    }
    fn stats(&self) {
        println!(
            "WS_STATS: {}",
            serde_json::json!({
                "session_id":self.session_id,"connection_id":self.health.id,"generation":self.generation,
                "at_utc":now_utc(),"counters":self.stats
            })
        );
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        self.health.mark_disconnected();
        self.event(WsConnectionEventKind::Disconnected);
        self.stats();
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_at(
    pool: SqlitePool,
    resolver: &AddressResolver,
    gate: WsExecutionGate,
    config: WsPoolConfig,
    url: &str,
    wakeup: Option<Arc<tokio::sync::Notify>>,
    prefetch: Option<mpsc::Sender<crate::copytrading::ingest::MarketHint>>,
) -> ! {
    static NEXT_SESSION: AtomicU64 = AtomicU64::new(0);
    let session = format!(
        "{}-{}-{}",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default(),
        NEXT_SESSION.fetch_add(1, Ordering::Relaxed)
    );
    let epoch = Instant::now();
    let (send, receive) = mpsc::channel(QUEUE_CAPACITY);
    let mut readers = FuturesUnordered::new();
    for id in 0..config.connections {
        readers.push(reader_loop(
            resolver,
            gate.clone(),
            id,
            &session,
            epoch,
            url,
            send.clone(),
        ));
    }
    drop(send);
    // Dropping this parent drops every reader/lease, including on task abort.
    // Persistence awaits cannot stop another reader's heartbeat or reconnect.
    tokio::select! {
        _ = readers.next() => panic!("Activity WS reader unexpectedly stopped"),
        _ = consume(&pool,resolver,receive,wakeup.as_deref(),prefetch.as_ref()) => {
            panic!("Activity WS persistence worker unexpectedly stopped")
        }
    }
}

async fn reader_loop(
    resolver: &AddressResolver,
    gate: WsExecutionGate,
    id: u32,
    session: &str,
    epoch: Instant,
    url: &str,
    sender: mpsc::Sender<ReceivedTrade>,
) {
    tokio::time::sleep(Duration::from_millis(u64::from(id) * 250)).await;
    let mut generation = 0;
    let mut delay = INITIAL_RECONNECT_DELAY;
    loop {
        generation += 1;
        let mut attempt = Attempt {
            health: gate.connection(id),
            session_id: session.into(),
            generation,
            reason: "reader cancelled".into(),
            delay_ms: None,
            stats: Stats::default(),
        };
        let result = read_once(resolver, &mut attempt, epoch, url, &sender, &mut delay).await;
        // Different per-session phases avoid synchronized reconnect storms.
        let salt = session
            .bytes()
            .fold(0u64, |n, b| n.wrapping_mul(31).wrapping_add(b.into()));
        let jitter = (salt
            .wrapping_add(u64::from(id) * 97)
            .wrapping_add(generation * 53))
            % 251;
        let wait = delay + Duration::from_millis(jitter);
        attempt.reason = match result {
            Err(e) => e.to_string(),
            Ok(never) => match never {},
        };
        attempt.delay_ms = Some(wait.as_millis() as u64);
        drop(attempt);
        tokio::time::sleep(wait).await;
        delay = (delay * 2).min(MAX_RECONNECT_DELAY);
    }
}

async fn read_once(
    resolver: &AddressResolver,
    attempt: &mut Attempt,
    epoch: Instant,
    url: &str,
    sender: &mpsc::Sender<ReceivedTrade>,
    delay: &mut Duration,
) -> Result<std::convert::Infallible, ActivityWsError> {
    ensure_crypto_provider_installed();
    let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
        max_message_size: Some(normalize::MAX_WS_FRAME_BYTES),
        max_frame_size: Some(normalize::MAX_WS_FRAME_BYTES),
        ..Default::default()
    };
    let (socket, _) = tokio::time::timeout(
        IO_TIMEOUT,
        tokio_tungstenite::connect_async_with_config(url, Some(config), false),
    )
    .await
    .map_err(|_| ActivityWsError::Timeout)?
    .map_err(|e| ActivityWsError::Connect(Box::new(e)))?;
    let (mut writer, mut reader) = socket.split();
    send(&mut writer, Message::Text(SUBSCRIBE_MESSAGE.into())).await?;
    attempt.health.mark_connected();
    attempt.event(WsConnectionEventKind::Connected);
    reset_backoff(delay);
    let mut ping = tokio::time::interval(PING_INTERVAL);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ping.tick().await;
    let mut heartbeat = ApplicationHeartbeat::default();
    let mut stream = StreamWatchdog::started_at(Instant::now());
    loop {
        tokio::select! {
            _=ping.tick()=> {
                attempt.stats();
                if stream.is_silent(Instant::now()) { return Err(ActivityWsError::StreamSilent); }
                match heartbeat.tick(Instant::now()) {
                    HeartbeatTick::SendPing=> {
                        send(&mut writer,Message::Text("PING".into())).await?;
                        send(&mut writer,Message::Ping(Vec::new())).await?;
                    }
                    HeartbeatTick::TimedOut=>return Err(ActivityWsError::HeartbeatTimedOut),
                    HeartbeatTick::AwaitingPong=>{}
                }
            }
            frame=reader.next()=>match frame {
                Some(Ok(Message::Text(raw))) if is_application_pong(&raw)=> {
                    heartbeat.observe_pong(); attempt.stats.last_pong_at=Some(now_utc());
                }
                Some(Ok(Message::Text(raw)))=> {
                    let received=Instant::now();
                    let at=now_utc();
                    stream.observe_message(received);
                    attempt.stats.text_frames+=1;
                    attempt.stats.last_data_at=Some(at.clone());
                    let trade=match normalize::parse(&raw) {
                        ParseResult::Trade(t)=>t,
                        ParseResult::Rejected(_)=>{attempt.stats.rejected_frames+=1;continue;}
                        ParseResult::Skip=>continue,
                    };
                    if resolver.resolve(&trade.trader_address).is_none() { continue; }
                    attempt.stats.watched_frames+=1;
                    let observation=Observation {
                        session_id:attempt.session_id.clone(),connection_id:attempt.health.id,
                        generation:attempt.generation,sequence:attempt.stats.text_frames,
                        received_at:at,received_mono_us:received.duration_since(epoch).as_micros() as u64,
                    };
                    enqueue(sender,ReceivedTrade{observation,received,trade,raw},&mut attempt.stats)?;
                }
                Some(Ok(Message::Pong(_)))=> {
                    heartbeat.observe_pong(); attempt.stats.last_pong_at=Some(now_utc());
                }
                Some(Ok(Message::Ping(v)))=>send(&mut writer,Message::Pong(v)).await?,
                Some(Ok(Message::Close(_)))|None=>return Err(ActivityWsError::ConnectionClosed),
                Some(Err(e))=>return Err(ActivityWsError::Stream(Box::new(e))),
                Some(Ok(_))=>{}
            }
        }
    }
}

async fn send<S>(writer: &mut S, message: Message) -> Result<(), ActivityWsError>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    tokio::time::timeout(IO_TIMEOUT, writer.send(message))
        .await
        .map_err(|_| ActivityWsError::Timeout)?
        .map_err(|e| ActivityWsError::Send(Box::new(e)))
}
fn enqueue(
    sender: &mpsc::Sender<ReceivedTrade>,
    item: ReceivedTrade,
    stats: &mut Stats,
) -> Result<(), ActivityWsError> {
    match sender.try_send(item) {
        Ok(()) => {
            stats.enqueued += 1;
            Ok(())
        }
        Err(error) => {
            stats.queue_dropped += 1;
            let stopped = matches!(error, mpsc::error::TrySendError::Closed(_));
            let item = error.into_inner();
            println!(
                "WS_GAP: {}",
                serde_json::json!({"observation":item.observation,
                "reason":if stopped {"consumer_stopped"}else{"queue_full"}})
            );
            Err(if stopped {
                ActivityWsError::ConsumerStopped
            } else {
                ActivityWsError::QueueFull
            })
        }
    }
}
async fn consume(
    pool: &SqlitePool,
    resolver: &AddressResolver,
    mut receiver: mpsc::Receiver<ReceivedTrade>,
    wakeup: Option<&tokio::sync::Notify>,
    prefetch: Option<&mpsc::Sender<crate::copytrading::ingest::MarketHint>>,
) {
    while let Some(item) = receiver.recv().await {
        let started = Instant::now();
        let identifier =
            serde_json::to_string(&item.observation).expect("serializable observation");
        let outcome = apply_observed_trade(
            pool,
            resolver,
            &item.trade,
            TradeObservation {
                source: "activity_ws",
                source_identifier: &identifier,
                raw_payload: &item.raw,
                observed_at: &item.observation.received_at,
                received_at: &item.observation.received_at,
                executable: true,
            },
        )
        .await;
        let (status, key) = match &outcome {
            ProcessOutcome::Ingested {
                canonical_event_key,
                ..
            } => ("ingested", Some(canonical_event_key.as_str())),
            ProcessOutcome::DatabaseError(_) => ("database_error", None),
            ProcessOutcome::NotWatched => ("not_watched", None),
            ProcessOutcome::LeaderNotActivated => ("not_activated", None),
            ProcessOutcome::BeforeActivation => ("before_activation", None),
            ProcessOutcome::Rejected(_) => ("rejected", None),
            ProcessOutcome::Skip => ("skip", None),
        };
        println!(
            "WS_MESSAGE: {}",
            serde_json::json!({"observation":item.observation,
            "queue_us":started.duration_since(item.received).as_micros() as u64,
            "persist_us":started.elapsed().as_micros() as u64,"outcome":status,"canonical_event_key":key})
        );
        if let ProcessOutcome::DatabaseError(_) = &outcome {
            println!(
                "WS_GAP: {}",
                serde_json::json!({"observation":item.observation,"reason":"database_error"})
            );
        }
        if matches!(outcome, ProcessOutcome::Ingested { .. }) {
            if let Some(wakeup) = wakeup {
                wakeup.notify_one();
            }
            if let Some(prefetch) = prefetch {
                let _ = prefetch.try_send(item.trade.market_hint());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn connection_count_is_bounded_and_invalid_values_are_rejected() {
        assert!(WsPoolConfig::new(0).is_err());
        assert!(WsPoolConfig::new(4).is_err());
        assert!(WsPoolConfig::new(1).is_ok());
        assert!(WsPoolConfig::new(3).is_ok());
    }
    #[tokio::test]
    async fn a_full_queue_reports_loss_without_overwriting_accepted_work() {
        let (tx, mut rx) = mpsc::channel(1);
        let make = |sequence| ReceivedTrade {
            observation: Observation {
                session_id: "synthetic-session".into(),
                connection_id: 0,
                generation: 1,
                sequence,
                received_at: "2026-01-01T00:00:00.000Z".into(),
                received_mono_us: sequence,
            },
            received: Instant::now(),
            raw: "{}".into(),
            trade: super::super::super::NormalizedTrade {
                trader_address: "synthetic".into(),
                token_id: "980001".into(),
                condition_id: "synthetic".into(),
                outcome_index: 0,
                side: super::super::super::TradeSide::Buy,
                size: "20".into(),
                price: "0.5".into(),
                occurred_at_utc: "2026-01-01T00:00:00Z".into(),
                transaction_hash: "synthetic".into(),
            },
        };
        let mut stats = Stats::default();
        enqueue(&tx, make(1), &mut stats).unwrap();
        assert!(matches!(
            enqueue(&tx, make(2), &mut stats),
            Err(ActivityWsError::QueueFull)
        ));
        assert_eq!((stats.enqueued, stats.queue_dropped), (1, 1));
        assert_eq!(rx.recv().await.unwrap().observation.sequence, 1);
        drop(rx);
        assert!(matches!(
            enqueue(&tx, make(3), &mut stats),
            Err(ActivityWsError::ConsumerStopped)
        ));
    }
}
