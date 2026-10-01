use super::*;
use std::{io::{Read, Write}, net::TcpListener, sync::{Arc, atomic::{AtomicUsize, Ordering}}};
use crate::copytrading::orchestrate::EnvelopeFactory;

#[tokio::test]
async fn warmed_signing_client_builds_and_signs_without_network_calls() {
    // Local counting HTTP venue; never contacts Polymarket or submits orders.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let count = calls.clone();
    let finished = stop.clone();
    let server = std::thread::spawn(move || {
        while !finished.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                std::thread::sleep(std::time::Duration::from_millis(1)); continue;
            };
            stream.set_read_timeout(Some(std::time::Duration::from_secs(2))).unwrap();
            let mut bytes = [0; 8192];
            let n = match stream.read(&mut bytes) {
                Ok(0) | Err(_) => continue,
                Ok(n) => n,
            };
            let request = String::from_utf8_lossy(&bytes[..n]);
            let path = request.split_whitespace().nth(1).unwrap();
            count.fetch_add(1, Ordering::SeqCst);
            let condition = format!("0x{}", "11".repeat(32));
            let body = if path.starts_with("/tick-size") { serde_json::json!({"minimum_tick_size":"0.01"}) }
                else if path.starts_with("/neg-risk") { serde_json::json!({"neg_risk":false}) }
                else if path.starts_with("/version") { serde_json::json!({"version":2}) }
                else if path.starts_with("/markets-by-token") { serde_json::json!({"condition_id":condition,"primary_token_id":"123456","secondary_token_id":"654321"}) }
                else if path.starts_with("/clob-markets") { serde_json::json!({"c":condition,"t":[{"t":"123456","o":"Yes"},{"t":"654321","o":"No"}],"mts":"0.01","mos":"5","nr":false,"fd":{"r":0,"e":0,"to":false}}) }
                else { panic!("unexpected venue request: {path}") };
            let body = body.to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        }
    });
    // Ephemeral test key only. Explicit credentials avoid authentication I/O.
    let signer = PrivateKeySigner::random().with_chain_id(Some(POLYGON));
    let credentials = Credentials::new(Default::default(), "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(), "test".to_owned());
    let client = Client::new(&host, Config::default()).unwrap()
        .authentication_builder(&signer).credentials(credentials).authenticate().await.unwrap();
    let adapter = IntlClobCopyAdapter { read: IntlClobReadAdapter::new(client.clone()), client, signer };
    let result = async {
        adapter.warm_token_metadata("123456").await.unwrap();
        let before = calls.load(Ordering::SeqCst);
        assert!(before > 0);
        let decision = crate::copytrading::SizedDecision {
            intent_id: 1, token_id: "123456".to_owned(), side: crate::copytrading::Side::Buy,
            qty: Decimal::new(5, 0), limit_price: Decimal::new(50, 2),
            buy_budget: Some(Decimal::new(250, 2)), buy_shares_exact: true, maker_only: false,
        };
        let fak = adapter.prepare(&decision).await.unwrap();
        assert_eq!(fak.order_type, "FAK");
        let gtd = adapter.prepare_post_only_gtd_buy(&decision, chrono::Utc::now() + chrono::Duration::minutes(5)).await.unwrap();
        assert_eq!(gtd.order_type, "GTD");
        assert_eq!(calls.load(Ordering::SeqCst), before, "warm builds/signatures must use only cached metadata");
    };
    // Always stop the server if an assertion panics.
    let result = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    if let Err(panic) = result { std::panic::resume_unwind(panic); }
}
