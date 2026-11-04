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
