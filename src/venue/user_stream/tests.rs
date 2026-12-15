use super::*;
#[test]
fn pending_trade_is_not_a_settlement_and_missing_role_is_rejected() {
    let raw = r#"{"event_type":"trade","id":"synthetic-trade","market":"0x0000000000000000000000000000000000000000000000000000000000000001","asset_id":"1001","side":"BUY","size":"2","price":"0.5","status":"MATCHED","trader_side":"TAKER","taker_order_id":"synthetic-order"}"#;
    let e = decode(raw).unwrap();
    assert!(matches!(
        e[0].event,
        EventKind::Trade {
            state: TradeState::Matched,
            ..
        }
    ));
    assert!(decode(&raw.replace("\"trader_side\":\"TAKER\",", "")).is_err());
}

#[test]
fn maker_complement_uses_its_own_side_asset_and_price() {
    let value = serde_json::json!({"event_type":"trade","id":"synthetic-trade","market":format!("0x{:064x}",1),"asset_id":"1001","side":"BUY","size":"3","price":"0.6","status":"CONFIRMED","trader_side":"MAKER","taker_order_id":"other-order","maker_orders":[{"asset_id":"1002","matched_amount":"3","order_id":"synthetic-maker","outcome":"No","owner":"00000000-0000-0000-0000-000000000001","price":"0.4","side":"BUY"}]});
    let events = decode(&value.to_string()).unwrap();
    assert_eq!(events[0].token, "1002");
    assert_eq!(events[0].side, "BUY");
    assert_eq!(events[0].price, Decimal::new(4, 1));
    let mut missing = value;
    missing["maker_orders"][0]
        .as_object_mut()
        .unwrap()
        .remove("side");
    assert!(decode(&missing.to_string()).is_err());
}
#[test]
fn cancellation_without_quantity_is_not_zero_and_bad_batches_are_not_partially_accepted() {
    let raw = serde_json::json!({"event_type":"order","id":"synthetic-order","market":format!("0x{:064x}",1),"asset_id":"1001","side":"BUY","price":"0.5","type":"CANCELLATION"});
    assert!(matches!(
        decode(&raw.to_string()).unwrap()[0].event,
        EventKind::Order { matched: None, .. }
    ));
    let batch = serde_json::json!([raw,{"event_type":"trade","id":"broken"}]);
    assert!(decode(&batch.to_string()).is_err());
}

struct Sink {
    events: std::sync::Mutex<Vec<UserEvent>>,
    connections: std::sync::atomic::AtomicUsize,
}
impl EventSink for Sink {
    async fn cancellation(&self, _: &str, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn connected(&self, _: bool) -> Result<(), String> {
        self.connections
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    async fn events(&self, e: Vec<UserEvent>) -> Result<(), String> {
        self.events.lock().unwrap().extend(e);
        Ok(())
    }
}
#[tokio::test]
async fn loopback_authentication_heartbeat_and_reconnect_deliver_replayed_events() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}/ws/user", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let auth = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let value: serde_json::Value = serde_json::from_str(&auth).unwrap();
            assert_eq!(value["type"], "user");
            assert_eq!(value["auth"]["passphrase"], "synthetic-passphrase");
            loop {
                let m = ws.next().await.unwrap().unwrap();
                if m == Message::Text("PING".into()) {
                    break;
                }
            }
            ws.send(Message::Text("PONG".into())).await.unwrap();
            ws.send(Message::Text(serde_json::json!({"event_type":"order","id":"synthetic-order","market":format!("0x{:064x}",1),"asset_id":"1001","side":"BUY","price":"0.5","type":"PLACEMENT","size_matched":"0"}).to_string())).await.unwrap();
            ws.close(None).await.unwrap();
        }
    });
    let sink = Sink {
        events: Default::default(),
        connections: Default::default(),
    };
    let credentials = Credentials::new(
        "00000000-0000-0000-0000-000000000001".parse().unwrap(),
        "synthetic-secret".into(),
        "synthetic-passphrase".into(),
    );
    for _ in 0..2 {
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(3),
                session(&endpoint, &credentials, &sink)
            )
            .await
            .unwrap(),
            Err("user connection closed")
        );
    }
    server.await.unwrap();
    assert_eq!(sink.events.lock().unwrap().len(), 2);
    assert_eq!(
        sink.connections.load(std::sync::atomic::Ordering::SeqCst),
        2
    );
}

// Field layout of the venue's documented raw user-channel messages
// (docs.polymarket.com "Real-Time Order Updates", raw API examples), with
// synthetic identifiers. Every documented field is present, including nulls.
fn documented_order(status: &str, kind: &str) -> serde_json::Value {
    serde_json::json!({
        "event_type": "order",
        "id": format!("0x{:064x}", 0xaa),
        "owner": "00000000-0000-0000-0000-000000000001",
        "market": format!("0x{:064x}", 1),
        "asset_id": "1001",
        "side": "BUY",
        "order_owner": "00000000-0000-0000-0000-000000000001",
        "original_size": "8.1967",
        "size_matched": "0",
        "price": "0.61",
        "associate_trades": null,
        "outcome": "Yes",
        "type": kind,
        "created_at": "1782753357",
        "expiration": "0",
        "order_type": "FAK",
        "status": status,
        "maker_address": format!("0x{:040x}", 2),
        "timestamp": "1782753357257"
    })
}

fn documented_trade() -> serde_json::Value {
    serde_json::json!({
        "event_type": "trade",
        "type": "TRADE",
        "id": "synthetic-trade",
        "taker_order_id": format!("0x{:064x}", 0xaa),
        "market": format!("0x{:064x}", 1),
        "asset_id": "1001",
        "side": "BUY",
        "size": "10",
        "fee_rate_bps": "0",
        "price": "0.52",
        "status": "MATCHED",
        "match_time": "1782753357",
        "last_update": "1782753357",
        "outcome": "Yes",
        "owner": "00000000-0000-0000-0000-000000000001",
        "trade_owner": "00000000-0000-0000-0000-000000000001",
        "maker_address": format!("0x{:040x}", 2),
        "transaction_hash": null,
        "bucket_index": 0,
        "maker_orders": [{
            "order_id": "synthetic-maker",
            "owner": "00000000-0000-0000-0000-000000000002",
            "maker_address": format!("0x{:040x}", 3),
            "matched_amount": "10",
            "price": "0.52",
            "fee_rate_bps": "0",
            "asset_id": "1001",
            "outcome": "Yes",
            "outcome_index": 0,
            "side": "SELL"
        }],
        "trader_side": "TAKER",
        "timestamp": "1782753357257"
    })
}

#[test]
fn documented_order_messages_decode_for_every_status_and_kind() {
    for kind in ["PLACEMENT", "UPDATE", "CANCELLATION"] {
        for status in ["LIVE", "MATCHED", "DELAYED", "UNMATCHED", "CANCELED"] {
            let raw = documented_order(status, kind).to_string();
            let events = decode(&raw).unwrap_or_else(|e| panic!("{kind}/{status}: {e}"));
            assert_eq!(events.len(), 1);
        }
    }
}

#[test]
fn documented_trade_message_with_null_transaction_hash_decodes() {
    let events = decode(&documented_trade().to_string()).unwrap();
    assert!(matches!(
        events[0].event,
        EventKind::Trade {
            state: TradeState::Matched,
            ..
        }
    ));
}

#[test]
fn documented_messages_with_numeric_timestamps_decode() {
    let mut order = documented_order("DELAYED", "PLACEMENT");
    order["timestamp"] = serde_json::json!(1782753357257_i64);
    decode(&order.to_string()).unwrap();
    let mut trade = documented_trade();
    trade["timestamp"] = serde_json::json!(1782753357257_i64);
    trade["match_time"] = serde_json::json!(1782753357_i64);
    trade["last_update"] = serde_json::json!(1782753357_i64);
    decode(&trade.to_string()).unwrap();
}

#[test]
fn unused_fields_in_unexpected_formats_do_not_discard_evidence() {
    let mut order = documented_order("DELAYED", "PLACEMENT");
    order["owner"] = serde_json::json!("not-a-uuid");
    order["order_owner"] = serde_json::json!("");
    order["timestamp"] = serde_json::json!("2026-06-29T17:15:57.257000Z");
    order["associate_trades"] = serde_json::json!([]);
    order["outcome"] = serde_json::Value::Null;
    decode(&order.to_string()).unwrap();

    let mut trade = documented_trade();
    trade["transaction_hash"] = serde_json::json!("");
    trade["owner"] = serde_json::json!("not-a-uuid");
    trade["match_time"] = serde_json::Value::Null;
    trade["trader_side"] = serde_json::json!("MAKER");
    let maker = trade["maker_orders"][0].as_object_mut().unwrap();
    maker.remove("outcome");
    maker.remove("owner");
    let events = decode(&trade.to_string()).unwrap();
    assert_eq!(events[0].order_id, "synthetic-maker");
    assert_eq!(events[0].side, "SELL");
}

#[test]
fn used_fields_stay_strict_and_rejections_name_the_field_without_values() {
    let mut order = documented_order("LIVE", "UPDATE");
    order["price"] = serde_json::json!("SECRET-NOT-A-NUMBER");
    let error = decode(&order.to_string()).unwrap_err();
    assert_eq!((error.event, error.field), (Some("order"), Some("price")));
    let shown = error.to_string();
    assert!(shown.contains("field=price"), "{shown}");
    assert!(!shown.contains("SECRET"), "{shown}");

    let mut order = documented_order("LIVE", "UPDATE");
    order.as_object_mut().unwrap().remove("asset_id");
    assert_eq!(
        decode(&order.to_string()).unwrap_err().field,
        Some("asset_id")
    );

    let mut order = documented_order("LIVE", "SOMETHING_NEW");
    order["type"] = serde_json::json!("SOMETHING_NEW");
    assert_eq!(decode(&order.to_string()).unwrap_err().field, Some("type"));

    let mut trade = documented_trade();
    trade["size"] = serde_json::json!("-1");
    assert!(decode(&trade.to_string()).is_err());
    let mut trade = documented_trade();
    trade["status"] = serde_json::json!("SETTLED_SOMEHOW");
    assert_eq!(
        decode(&trade.to_string()).unwrap_err().field,
        Some("status")
    );
    let mut trade = documented_trade();
    trade["side"] = serde_json::json!("HOLD");
    assert_eq!(decode(&trade.to_string()).unwrap_err().field, Some("side"));
}

// Production 2026-11-06: the order event that follows a DELAYED FAK was
// rejected at `size_matched`, and messages without an order/trade
// `event_type` forced reconnects.
#[test]
fn order_with_empty_size_fields_keeps_quantities_missing() {
    let mut order = documented_order("DELAYED", "PLACEMENT");
    order["size_matched"] = serde_json::json!("");
    order["original_size"] = serde_json::json!(" ");
    let events = decode(&order.to_string()).unwrap();
    assert!(matches!(
        events[0].event,
        EventKind::Order {
            matched: None,
            original: None,
            ..
        }
    ));
}

#[test]
fn scientific_notation_quantities_are_exact() {
    let mut order = documented_order("CANCELED", "CANCELLATION");
    order["size_matched"] = serde_json::json!("0E-6");
    order["original_size"] = serde_json::json!("8.1967e0");
    let events = decode(&order.to_string()).unwrap();
    let EventKind::Order {
        matched, original, ..
    } = &events[0].event
    else {
        panic!("order expected");
    };
    assert_eq!(*matched, Some(Decimal::ZERO));
    assert_eq!(*original, Some(Decimal::new(81967, 4)));
}

#[test]
fn non_user_events_are_skipped_without_dropping_the_batch() {
    let batch = serde_json::json!([
        {"event_type": "heartbeat"},
        {"type": "subscribed"},
        documented_order("LIVE", "PLACEMENT"),
    ]);
    let decoded = decode_message(&batch.to_string()).unwrap();
    assert_eq!(decoded.events.len(), 1);
    assert_eq!(decoded.skipped, vec!["heartbeat", "missing"]);
    let odd = serde_json::json!({"event_type": "Weird Type With Spaces and a very long suffix"});
    assert_eq!(
        decode_message(&odd.to_string()).unwrap().skipped,
        vec!["other"]
    );
}

#[test]
fn rejections_report_the_value_kind_not_the_value() {
    let mut order = documented_order("LIVE", "UPDATE");
    order["size_matched"] = serde_json::json!("SECRET-abc");
    let error = decode(&order.to_string()).unwrap_err();
    assert_eq!(error.field, Some("size_matched"));
    let shown = error.to_string();
    assert!(shown.contains("kind=non-numeric string"), "{shown}");
    assert!(!shown.contains("SECRET"), "{shown}");
    order["size_matched"] = serde_json::json!(true);
    assert!(decode(&order.to_string())
        .unwrap_err()
        .to_string()
        .contains("kind=bool"));
    let mut order = documented_order("LIVE", "UPDATE");
    order["price"] = serde_json::json!("");
    assert!(decode(&order.to_string())
        .unwrap_err()
        .to_string()
        .contains("kind=empty string"));
}

/// V2-market identifiers: the asset is a PositionManager position ID and the
/// market is that ID with the outcome byte cleared, the same condition string
/// Activity REST and the Exchange V3 signal source store for the event. Both
/// survive decoding unchanged, so feedback matching needs no V2 special case.
#[test]
fn v2_market_position_ids_decode_to_the_ledger_token_and_condition() {
    let position: U256 =
        (U256::from(2u8) << 248usize) | (U256::from(0x5eedu64) << 8usize) | U256::from(1u8);
    let condition = format!("0x{:064x}", position & !U256::from(0xffu8));
    let raw = serde_json::json!({"event_type":"trade","id":"synthetic-trade","market":condition,
        "asset_id":position.to_string(),"side":"BUY","size":"2","price":"0.5","status":"CONFIRMED",
        "trader_side":"TAKER","taker_order_id":"synthetic-order"});
    let event = &decode(&raw.to_string()).unwrap()[0];
    assert_eq!(event.token, position.to_string());
    assert_eq!(event.market, condition);
}
