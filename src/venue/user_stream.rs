//! Authenticated user-channel transport and minimal normalized evidence.
//! No ledger dependency. Wire credentials and full messages are never logged.
use futures_util::{SinkExt, StreamExt};
use polymarket_client_sdk_v2::{
    auth::Credentials,
    clob::{
        types::{Side, TraderSide},
        ws::types::{
            request::SubscriptionRequest,
            response::{OrderMessageType, TradeMessageStatus},
        },
    },
    types::{B256, U256},
    ws::WithCredentials,
};
use rust_decimal::Decimal;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{fmt, future::Future, str::FromStr, time::Duration};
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

/// Why a user-channel message was rejected. Static text only: field names,
/// never values, so a rejection can be logged without exposing order data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeError {
    pub reason: &'static str,
    pub event: Option<&'static str>,
    pub field: Option<&'static str>,
    /// JSON shape of the rejected value (e.g. "empty string"), never the value.
    pub kind: Option<&'static str>,
}

impl DecodeError {
    const fn new(reason: &'static str) -> Self {
        Self {
            reason,
            event: None,
            field: None,
            kind: None,
        }
    }
}

impl From<&'static str> for DecodeError {
    fn from(reason: &'static str) -> Self {
        Self::new(reason)
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.reason)?;
        if let Some(event) = self.event {
            write!(f, " event={event}")?;
        }
        if let Some(field) = self.field {
            write!(f, " field={field}")?;
        }
        if let Some(kind) = self.kind {
            write!(f, " kind={kind}")?;
        }
        Ok(())
    }
}

/// Reads exactly the fields the engine uses, one at a time, so a rejection
/// names the field. Fields the engine does not use (timestamps, owners,
/// outcome, transaction hash, fees, created/expiry times) are never parsed:
/// a format change there must not discard order and trade evidence.
struct Fields<'a> {
    map: &'a Map<String, Value>,
    event: &'static str,
}

impl Fields<'_> {
    fn bad(&self, reason: &'static str, field: &'static str) -> DecodeError {
        DecodeError {
            reason,
            event: Some(self.event),
            field: Some(field),
            kind: None,
        }
    }

    fn invalid(&self, field: &'static str, value: &Value) -> DecodeError {
        DecodeError {
            kind: Some(value_kind(value)),
            ..self.bad("invalid user event field", field)
        }
    }

    fn required<T: DeserializeOwned>(&self, name: &'static str) -> Result<T, DecodeError> {
        match self.map.get(name) {
            None | Some(Value::Null) => Err(self.bad("missing user event field", name)),
            Some(v) => T::deserialize(v).map_err(|_| self.invalid(name, v)),
        }
    }

    fn optional<T: DeserializeOwned>(&self, name: &'static str) -> Result<Option<T>, DecodeError> {
        match self.map.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => T::deserialize(v)
                .map(Some)
                .map_err(|_| self.invalid(name, v)),
        }
    }

    fn text(&self, name: &'static str) -> Result<String, DecodeError> {
        self.required(name)
    }

    /// Decimal quantities and prices are documented as strings; a plain JSON
    /// number is accepted through its exact textual form, and exponent
    /// notation is parsed exactly. `Ok(None)` means an empty string.
    fn decimal_value(&self, v: &Value, name: &'static str) -> Result<Option<Decimal>, DecodeError> {
        let text = match v {
            Value::String(s) => s.trim().to_owned(),
            Value::Number(n) => n.to_string(),
            _ => return Err(self.invalid(name, v)),
        };
        if text.is_empty() {
            return Ok(None);
        }
        Decimal::from_str(&text)
            .or_else(|_| Decimal::from_scientific(&text))
            .map(Some)
            .map_err(|_| self.invalid(name, v))
    }

    fn decimal(&self, name: &'static str) -> Result<Decimal, DecodeError> {
        match self.map.get(name) {
            None | Some(Value::Null) => Err(self.bad("missing user event field", name)),
            Some(v) => self
                .decimal_value(v, name)?
                .ok_or_else(|| self.invalid(name, v)),
        }
    }

    /// An absent, null or empty quantity stays missing: it is not zero.
    fn optional_decimal(&self, name: &'static str) -> Result<Option<Decimal>, DecodeError> {
        match self.map.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => self.decimal_value(v, name),
        }
    }
}

/// JSON shape of a value for diagnostics; never the value itself.
fn value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(s) if s.trim().is_empty() => "empty string",
        Value::String(_) => "non-numeric string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn object<'a>(value: &'a Value, event: &'static str) -> Result<Fields<'a>, DecodeError> {
    value
        .as_object()
        .map(|map| Fields { map, event })
        .ok_or(DecodeError {
            reason: "invalid user event fields",
            event: Some(event),
            field: None,
            kind: Some(value_kind(value)),
        })
}

/// A decoded user-channel message: order/trade evidence plus the
/// `event_type` labels of entries that are not user order/trade events.
#[derive(Debug, Default)]
pub struct Decoded {
    pub events: Vec<UserEvent>,
    /// Sanitized labels: a short lowercase type name, "missing" or "other".
    pub skipped: Vec<String>,
}

fn event_label(value: &Value) -> String {
    match value.get("event_type").and_then(Value::as_str) {
        None => "missing".into(),
        Some(t)
            if !t.is_empty()
                && t.len() <= 32
                && t.bytes().all(|b| b.is_ascii_lowercase() || b == b'_') =>
        {
            t.into()
        }
        Some(_) => "other".into(),
    }
}

/// Minimal extraction of the user-channel `order` and `trade` messages.
/// Missing quantities remain missing.
/// Per-maker asset/side/price are required: a maker can be on the complement.
pub fn decode(raw: &str) -> Result<Vec<UserEvent>, DecodeError> {
    decode_message(raw).map(|decoded| decoded.events)
}

/// Like [`decode`], also reporting entries that were skipped because they are
/// not order/trade events (acknowledgements, notices, future types). A bad
/// order/trade entry still rejects the whole message.
pub fn decode_message(raw: &str) -> Result<Decoded, DecodeError> {
    let value = parse_message(raw)?;
    decode_entries(entries(&value)?)
}

fn parse_message(raw: &str) -> Result<Value, DecodeError> {
    serde_json::from_str(raw).map_err(|_| "invalid user message".into())
}

fn entries(value: &Value) -> Result<&[Value], DecodeError> {
    match value {
        Value::Array(values) if values.len() <= 256 => Ok(values),
        Value::Object(_) => Ok(std::slice::from_ref(value)),
        _ => Err("invalid user batch".into()),
    }
}

fn decode_entries(values: &[Value]) -> Result<Decoded, DecodeError> {
    let mut out = Vec::new();
    let mut skipped = Vec::new();
    for value in values {
        match value.get("event_type").and_then(Value::as_str) {
            Some("order") => {
                let o = object(value, "order")?;
                let state = match o.optional::<OrderMessageType>("type")? {
                    Some(OrderMessageType::Placement) => "placement",
                    Some(OrderMessageType::Update) => "update",
                    Some(OrderMessageType::Cancellation) => "cancellation",
                    _ => return Err(o.bad("unknown order event", "type")),
                };
                let status: Option<String> = o.optional("status")?;
                let state = if status.as_deref().is_some_and(|s| {
                    matches!(s.to_ascii_lowercase().as_str(), "canceled" | "cancelled")
                }) {
                    "cancellation"
                } else {
                    state
                };
                out.push(UserEvent {
                    order_id: o.text("id")?,
                    market: o.required::<B256>("market")?.to_string(),
                    token: o.required::<U256>("asset_id")?.to_string(),
                    side: side(&o.required::<Side>("side")?).map_err(|r| o.bad(r, "side"))?,
                    price: o.decimal("price")?.normalize(),
                    event: EventKind::Order {
                        state: state.into(),
                        matched: o.optional_decimal("size_matched")?.map(|d| d.normalize()),
                        original: o.optional_decimal("original_size")?.map(|d| d.normalize()),
                    },
                });
            }
            Some("trade") => {
                let t = object(value, "trade")?;
                let state = match t.required::<TradeMessageStatus>("status")? {
                    TradeMessageStatus::MatchedNotBroadcasted => TradeState::MatchedNotBroadcasted,
                    TradeMessageStatus::Matched => TradeState::Matched,
                    TradeMessageStatus::Mined => TradeState::Mined,
                    TradeMessageStatus::Retrying => TradeState::Retrying,
                    TradeMessageStatus::Confirmed => TradeState::Confirmed,
                    TradeMessageStatus::Failed => TradeState::Failed,
                    _ => return Err(t.bad("unknown trade status", "status")),
                };
                let trade_id = t.text("id")?;
                if trade_id.is_empty() {
                    return Err(t.bad("missing trade identity", "id"));
                }
                let market = t.required::<B256>("market")?.to_string();
                match t.optional::<TraderSide>("trader_side")? {
                    Some(TraderSide::Taker) => out.push(UserEvent {
                        order_id: t
                            .optional::<String>("taker_order_id")?
                            .ok_or(t.bad("missing taker identity", "taker_order_id"))?,
                        market,
                        token: t.required::<U256>("asset_id")?.to_string(),
                        side: side(&t.required::<Side>("side")?).map_err(|r| t.bad(r, "side"))?,
                        price: t.decimal("price")?.normalize(),
                        event: EventKind::Trade {
                            trade_id,
                            state,
                            quantity: t.decimal("size")?.normalize(),
                        },
                    }),
                    Some(TraderSide::Maker) => {
                        let makers = t
                            .optional::<Vec<Value>>("maker_orders")?
                            .unwrap_or_default();
                        if makers.is_empty() {
                            return Err(t.bad("missing maker identities", "maker_orders"));
                        }
                        for maker in &makers {
                            let m = object(maker, "trade.maker_orders")?;
                            let maker_side = m
                                .optional::<Side>("side")?
                                .ok_or(m.bad("missing maker side", "side"))?;
                            out.push(UserEvent {
                                order_id: m.text("order_id")?,
                                market: market.clone(),
                                token: m.required::<U256>("asset_id")?.to_string(),
                                side: side(&maker_side).map_err(|r| m.bad(r, "side"))?,
                                price: m.decimal("price")?.normalize(),
                                event: EventKind::Trade {
                                    trade_id: trade_id.clone(),
                                    state: state.clone(),
                                    quantity: m.decimal("matched_amount")?.normalize(),
                                },
                            });
                        }
                    }
                    _ => return Err(t.bad("missing trade role", "trader_side")),
                }
            }
            _ => skipped.push(event_label(value)),
        }
    }
    for e in &out {
        if e.order_id.is_empty() || e.price <= Decimal::ZERO || e.price >= Decimal::ONE {
            return Err("invalid user order identity or price".into());
        }
        match &e.event {
            EventKind::Trade { quantity, .. } if *quantity <= Decimal::ZERO => {
                return Err("invalid trade quantity".into())
            }
            EventKind::Order {
                matched, original, ..
            } if matched.is_some_and(|n| n < Decimal::ZERO)
                || original.is_some_and(|n| n < Decimal::ZERO)
                || matched.zip(*original).is_some_and(|(a, b)| a > b) =>
            {
                return Err("invalid order quantities".into())
            }
            _ => {}
        }
    }
    Ok(Decoded {
        events: out,
        skipped,
    })
}

pub trait EventSink: Send + Sync {
    fn cancellation(
        &self,
        order_id: &str,
        raw: &str,
    ) -> impl Future<Output = Result<(), String>> + Send;
    fn connected(&self, connected: bool) -> impl Future<Output = Result<(), String>> + Send;
    fn events(&self, events: Vec<UserEvent>) -> impl Future<Output = Result<(), String>> + Send;
}

/// Preserve the individual inbound order object even when a sibling or an
/// unfamiliar quantity prevents the batch from becoming execution evidence.
pub(crate) async fn receive_message<S: EventSink>(raw: &str, sink: &S) -> Result<(), &'static str> {
    let value = parse_message(raw).map_err(|e| e.reason)?;
    let items = entries(&value).map_err(|e| e.reason)?;
    let mut originals: Option<Vec<&serde_json::value::RawValue>> = None;
    for (index, item) in items.iter().enumerate() {
        if item.get("event_type").and_then(Value::as_str) != Some("order") {
            continue;
        }
        let is_cancel = item
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|s| s.eq_ignore_ascii_case("cancellation"))
            || item.get("status").and_then(Value::as_str).is_some_and(|s| {
                s.eq_ignore_ascii_case("canceled") || s.eq_ignore_ascii_case("cancelled")
            });
        if !is_cancel {
            continue;
        }
        let Some(id) = item.get("id").and_then(Value::as_str) else {
            continue;
        };
        let object = if value.is_array() {
            let objects = match &originals {
                Some(objects) => objects,
                None => {
                    originals.insert(serde_json::from_str(raw).map_err(|_| "invalid user batch")?)
                }
            };
            objects[index].get()
        } else {
            raw
        };
        if let Err(error) = sink.cancellation(id, object).await {
            eprintln!("user_feedback: cancellation archive failed: {error}");
        }
    }
    let decoded = decode_entries(items).map_err(|error| {
        eprintln!("user_feedback: rejected user message: {error}");
        error.reason
    })?;
    if !decoded.skipped.is_empty() {
        eprintln!(
            "user_feedback: ignored non order/trade entries: {}",
            decoded.skipped.join(",")
        );
    }
    if !decoded.events.is_empty() {
        sink.events(decoded.events).await.map_err(|error| {
            eprintln!("user_feedback: event persistence failed: {error}");
            "event persistence failed"
        })?;
    }
    Ok(())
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
                    receive_message(&text, sink).await?;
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
