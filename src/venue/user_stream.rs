//! Authenticated user-channel transport and minimal normalized evidence.
//! No ledger dependency. Wire credentials and full messages are never logged.
use futures_util::{SinkExt, StreamExt};
use polymarket_client_sdk_v2::{
    auth::Credentials,
    clob::{
        types::{Side, TraderSide},
        ws::types::{
            request::SubscriptionRequest,
            response::{OrderMessageType, TradeMessageStatus, WsMessage},
        },
    },
    ws::WithCredentials,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{future::Future, time::Duration};
use tokio_tungstenite::tungstenite::Message;

pub const ENDPOINT: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradeState {
    MatchedNotBroadcasted,
    Matched,
    Mined,
    Retrying,
    Confirmed,
    Failed,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventKind {
    Order {
        state: String,
        matched: Option<Decimal>,
        original: Option<Decimal>,
    },
    Trade {
        trade_id: String,
        state: TradeState,
        quantity: Decimal,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserEvent {
    pub order_id: String,
    pub market: String,
    pub token: String,
    pub side: String,
    pub price: Decimal,
    pub event: EventKind,
}

fn side(s: &Side) -> Result<String, &'static str> {
    match s {
        Side::Buy => Ok("BUY".into()),
        Side::Sell => Ok("SELL".into()),
        _ => Err("unknown side"),
    }
}

/// SDK decoding plus explicit extraction. Missing quantities remain missing.
/// Per-maker asset/side/price are required: a maker can be on the complement.
pub fn decode(raw: &str) -> Result<Vec<UserEvent>, &'static str> {
    let value: serde_json::Value = serde_json::from_str(raw).map_err(|_| "invalid user message")?;
    let values = match value {
        serde_json::Value::Array(v) if v.len() <= 256 => v,
        v if v.is_object() => vec![v],
        _ => return Err("invalid user batch"),
    };
    let mut out = Vec::new();
    for value in values {
        let message: WsMessage =
            serde_json::from_value(value).map_err(|_| "invalid user event fields")?;
        match message {
            WsMessage::Order(o) => {
                let state = match o.msg_type {
                    Some(OrderMessageType::Placement) => "placement",
                    Some(OrderMessageType::Update) => "update",
                    Some(OrderMessageType::Cancellation) => "cancellation",
                    _ => return Err("unknown order event"),
                };
                out.push(UserEvent {
                    order_id: o.id,
                    market: o.market.to_string(),
                    token: o.asset_id.to_string(),
                    side: side(&o.side)?,
                    price: o.price.normalize(),
                    event: EventKind::Order {
                        state: state.into(),
                        matched: o.size_matched.map(|d| d.normalize()),
                        original: o.original_size.map(|d| d.normalize()),
                    },
                });
            }
            WsMessage::Trade(t) => {
                let state = match t.status {
                    TradeMessageStatus::MatchedNotBroadcasted => TradeState::MatchedNotBroadcasted,
                    TradeMessageStatus::Matched => TradeState::Matched,
                    TradeMessageStatus::Mined => TradeState::Mined,
                    TradeMessageStatus::Retrying => TradeState::Retrying,
                    TradeMessageStatus::Confirmed => TradeState::Confirmed,
                    TradeMessageStatus::Failed => TradeState::Failed,
                    _ => return Err("unknown trade status"),
                };
                if t.id.is_empty() {
                    return Err("missing trade identity");
                }
                match t.trader_side {
                    Some(TraderSide::Taker) => out.push(UserEvent {
                        order_id: t.taker_order_id.ok_or("missing taker identity")?,
                        market: t.market.to_string(),
                        token: t.asset_id.to_string(),
                        side: side(&t.side)?,
                        price: t.price.normalize(),
                        event: EventKind::Trade {
                            trade_id: t.id,
                            state,
                            quantity: t.size.normalize(),
                        },
                    }),
                    Some(TraderSide::Maker) => {
                        if t.maker_orders.is_empty() {
                            return Err("missing maker identities");
                        }
                        for m in t.maker_orders {
                            out.push(UserEvent {
                                order_id: m.order_id,
                                market: t.market.to_string(),
                                token: m.asset_id.to_string(),
                                side: side(m.side.as_ref().ok_or("missing maker side")?)?,
                                price: m.price.normalize(),
                                event: EventKind::Trade {
                                    trade_id: t.id.clone(),
                                    state: state.clone(),
                                    quantity: m.matched_amount.normalize(),
                                },
                            });
                        }
                    }
                    _ => return Err("missing trade role"),
                }
            }
            _ => return Err("unexpected user event"),
        }
    }
    for e in &out {
        if e.order_id.is_empty() || e.price <= Decimal::ZERO || e.price >= Decimal::ONE {
            return Err("invalid user order identity or price");
        }
        match &e.event {
            EventKind::Trade { quantity, .. } if *quantity <= Decimal::ZERO => {
                return Err("invalid trade quantity")
            }
            EventKind::Order {
                matched, original, ..
            } if matched.is_some_and(|n| n < Decimal::ZERO)
                || original.is_some_and(|n| n < Decimal::ZERO)
                || matched.zip(*original).is_some_and(|(a, b)| a > b) =>
            {
                return Err("invalid order quantities")
            }
            _ => {}
        }
    }
    Ok(out)
}

pub trait EventSink: Send + Sync {
    fn connected(&self, connected: bool) -> impl Future<Output = Result<(), String>> + Send;
    fn events(&self, events: Vec<UserEvent>) -> impl Future<Output = Result<(), String>> + Send;
}

/// One owned socket, bounded messages and awaited persistence. Dropping this
/// future closes the socket; no detached SDK reconnect tasks survive shutdown.
pub async fn session<S: EventSink>(
    endpoint: &str,
    credentials: &Credentials,
    sink: &S,
) -> Result<(), &'static str> {
    let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
        max_message_size: Some(1_048_576),
        max_frame_size: Some(1_048_576),
        ..Default::default()
    };
    let (mut socket, _) = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async_with_config(endpoint, Some(config), false),
    )
    .await
    .map_err(|_| "connect timeout")?
    .map_err(|_| "connect failed")?;
    let auth = SubscriptionRequest::user(vec![])
        .as_authenticated(credentials)
        .map_err(|_| "subscription encoding failed")?;
    send(&mut socket, Message::Text(auth)).await?;
    sink.connected(true)
        .await
        .map_err(|_| "health persistence failed")?;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut pong = tokio::time::Instant::now();
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                if pong.elapsed() > Duration::from_secs(25) { return Err("heartbeat timeout"); }
                send(&mut socket, Message::Text("PING".into())).await?;
            }
            next = socket.next() => match next {
                Some(Ok(Message::Text(text))) if text == "PONG" => { pong = tokio::time::Instant::now(); }
                Some(Ok(Message::Text(text))) => {
                    if text.len() > 1_048_576 { return Err("user message too large"); }
                    let events = decode(&text)?;
                    sink.events(events).await.map_err(|_| "event persistence failed")?;
                }
                Some(Ok(Message::Ping(v))) => { send(&mut socket, Message::Pong(v)).await?; }
                Some(Ok(Message::Pong(_))) => { pong = tokio::time::Instant::now(); }
                Some(Ok(Message::Close(_))) | None => return Err("user connection closed"),
                Some(Err(_)) => return Err("user connection failed"),
                _ => return Err("unexpected user frame"),
            }
        }
    }
}

async fn send<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
    message: Message,
) -> Result<(), &'static str> {
    tokio::time::timeout(Duration::from_secs(5), socket.send(message))
        .await
        .map_err(|_| "user write timeout")?
        .map_err(|_| "user write failed")
}

#[cfg(test)]
mod tests;
