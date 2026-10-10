use super::*;
use std::{io::{Read, Write}, net::TcpListener, sync::{Arc, atomic::{AtomicUsize, Ordering}}};
use crate::copytrading::orchestrate::EnvelopeFactory;

fn read_request_headers(reader: &mut impl Read) -> std::io::Result<Vec<u8>> {
    let mut headers = Vec::new();
    let mut chunk = [0; 1024];
    loop {
        let n = match reader.read(&mut chunk) {
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "incomplete HTTP headers"));
        }
        headers.extend_from_slice(&chunk[..n]);
        if headers.len() > 8192 {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "HTTP headers exceed test limit"));
        }
        if headers.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
            return Ok(headers);
        }
    }
}

#[test]
fn request_headers_allow_fragmented_reads_and_reject_incomplete_requests() {
    struct Fragmented(std::io::Cursor<Vec<u8>>);
    impl Read for Fragmented {
        fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
            let n = output.len().min(3);
            self.0.read(&mut output[..n])
        }
    }
    let request = b"GET /version HTTP/1.1\r\nHost: localhost\r\n\r\n";
    let mut fragmented = Fragmented(std::io::Cursor::new(request.to_vec()));
    assert_eq!(read_request_headers(&mut fragmented).unwrap(), request);
    let error = read_request_headers(&mut &b"GET /version HTTP/1.1\r\n"[..]).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    let error = read_request_headers(&mut &vec![b'x'; 8193][..]).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
}

#[tokio::test]
async fn fee_metadata_missing_fd_is_free_but_lookup_failure_is_an_error() {
    use crate::venue::intl_clob::StrictAccountBalanceReader;
    for fail in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            for _ in 0..if fail { 1 } else { 2 } {
                let (mut stream, _) = listener.accept().unwrap();
                stream.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
                let bytes = read_request_headers(&mut stream).unwrap();
                let request = String::from_utf8_lossy(&bytes);
                let condition = format!("0x{}", "11".repeat(32));
                let body = if fail { serde_json::json!({"error":"metadata unavailable"}) }
                    else if request.contains("/markets-by-token") {
                        serde_json::json!({"condition_id":condition,"primary_token_id":"123456","secondary_token_id":"654321"})
                    } else {
                        // A resolved fee-free market deliberately has no fd.
                        serde_json::json!({"c":condition,"t":[{"t":"123456","o":"Yes"}],"mts":"0.01","mos":"5","nr":false})
                    }.to_string();
                let status = if fail { "404 Not Found" } else { "200 OK" };
                write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        let signer = PrivateKeySigner::random().with_chain_id(Some(POLYGON));
        let credentials = Credentials::new(Default::default(), "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(), "test".to_owned());
        let client = Client::new(&host, Config::default()).unwrap()
            .authentication_builder(&signer).credentials(credentials).authenticate().await.unwrap();
        let reader = IntlClobReadAdapter::new(client.clone());
        let result = reader.taker_fees("123456").await;
        if fail { assert!(result.is_err()); }
        else {
            assert_eq!(result.unwrap().rate, Decimal::ZERO);
            assert_eq!(client.fee_exponent("123456".parse().unwrap()).await.unwrap(), 0);
            assert_eq!(reader.taker_fees("123456").await.unwrap().rate, Decimal::ZERO);
        }
        server.join().unwrap();
    }
}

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
            // macOS may inherit O_NONBLOCK from the listener. Wait for the
            // request instead of dropping a connection whose data is in flight.
            stream.set_nonblocking(false).unwrap();
            stream.set_read_timeout(Some(std::time::Duration::from_secs(2))).unwrap();
            let bytes = read_request_headers(&mut stream).expect("complete HTTP request headers");
            let request = String::from_utf8_lossy(&bytes);
            let path = request.split_whitespace().nth(1).unwrap();
            count.fetch_add(1, Ordering::SeqCst);
            let condition = format!("0x{}", "11".repeat(32));
            let body = if path.starts_with("/tick-size") { serde_json::json!({"minimum_tick_size":"0.01"}) }
                else if path.starts_with("/neg-risk") { serde_json::json!({"neg_risk":false}) }
                else if path.starts_with("/version") { serde_json::json!({"version":2}) }
                else if path.starts_with("/markets-by-token") { serde_json::json!({"condition_id":condition,"primary_token_id":"123456","secondary_token_id":"654321"}) }
                else if path.starts_with("/clob-markets") { serde_json::json!({"c":condition,"t":[{"t":"123456","o":"Yes"},{"t":"654321","o":"No"}],"mts":"0.01","mos":"5","nr":false,"fd":{"r":0,"e":0,"to":false}}) }
                else if path.starts_with("/markets/") { serde_json::json!({
                    "enable_order_book":true,"active":true,"closed":false,"archived":false,"accepting_orders":true,
                    "minimum_order_size":"5","minimum_tick_size":"0.01","question":"test","description":"test","market_slug":"test",
                    "end_date_iso":chrono::Utc::now().date_naive().and_hms_opt(0, 0, 0).unwrap().and_utc().to_rfc3339(),"seconds_delay":0,"maker_base_fee":"0","taker_base_fee":"0",
                    "notifications_enabled":false,"neg_risk":false,"icon":"","image":"","rewards":{"rates":null,"min_size":0,"max_spread":0},"is_50_50_outcome":false
                }) }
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
    let adapter = IntlClobCopyAdapter { read: IntlClobReadAdapter::new(client.clone()), client, signer, funder: None, signature_type: polymarket_client_sdk_v2::clob::types::SignatureType::Eoa, markets: Default::default() };
    let result = async {
        let condition = format!("0x{}", "11".repeat(32));
        crate::copytrading::metadata_warmer::warm_discovered_market(&adapter, &serde_json::json!({"conditionId":condition})).await;
        let warmed_count = calls.load(Ordering::SeqCst);
        let first = adapter.market_spec_for_gtd(&condition).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let second = adapter.clone().market_spec_for_gtd(&condition).await.unwrap();
        assert!(second.expires_at > first.expires_at, "derive expiry from current time, not cached spec");
        assert_eq!(calls.load(Ordering::SeqCst), warmed_count, "warmer and both preparations share the market cache");
        let market = adapter.cached_market(&condition).await.unwrap();
        assert!(market.end_date_iso.unwrap() <= chrono::Utc::now());
        assert!(market.accepting_orders && !market.closed);
        assert_eq!(calls.load(Ordering::SeqCst), warmed_count, "stale midnight end_date_iso must not disable caching");
        {
            let mut markets = adapter.markets.lock().await;
            markets.get_mut(&condition).unwrap().0 = tokio::time::Instant::now() - std::time::Duration::from_secs(60);
        }
        adapter.market_spec_for_gtd(&condition).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), warmed_count + 1, "TTL must expire at 60 seconds");
        for (closed, accepting_orders) in [(true, true), (false, false)] {
            {
                let mut markets = adapter.markets.lock().await;
                let market = &mut markets.get_mut(&condition).unwrap().1;
                market.closed = closed;
                market.accepting_orders = accepting_orders;
            }
            let error = adapter.market_spec_for_gtd(&condition).await.unwrap_err();
            assert!(error.contains("closed or not accepting orders"), "{error}");
            assert_eq!(calls.load(Ordering::SeqCst), warmed_count + 1, "cached responses must still pass through derive validation");
        }
        adapter.warm_token_metadata("123456").await.unwrap();
        let before = calls.load(Ordering::SeqCst);
        assert!(before > 0);
        use crate::venue::intl_clob::StrictAccountBalanceReader;
        assert_eq!(adapter.read_adapter().cached_market_tick("123456"), Some(Decimal::new(1, 2)));
        assert_eq!(adapter.read_adapter().cached_market_tick("999999"), None);
        assert_eq!(adapter.read_adapter().cached_market_tick("invalid"), None);
        assert_eq!(calls.load(Ordering::SeqCst), before, "cache miss must never perform HTTP");
        let decision = crate::copytrading::SizedDecision {
            intent_id: 1, token_id: "123456".to_owned(), side: crate::copytrading::Side::Buy,
            qty: Decimal::new(5, 0), limit_price: Decimal::new(50, 2),
            buy_budget: Some(Decimal::new(250, 2)), buy_shares_exact: true, maker_only: false,
        };
        let fak = adapter.prepare(&decision).await.unwrap();
        assert_eq!(fak.order_type, "FAK");
        let gtd = adapter.prepare_post_only_gtd_buy(&decision, chrono::Utc::now() + chrono::Duration::minutes(5)).await.unwrap();
        assert_eq!(gtd.order_type, "GTD");
        adapter.client.set_tick_size("123456".parse().unwrap(), polymarket_client_sdk_v2::clob::types::TickSize::Thousandth);
        assert_eq!(adapter.read_adapter().cached_market_tick("123456"), Some(Decimal::new(1, 3)));
        let subcent = crate::copytrading::SizedDecision {
            qty: Decimal::new(46747, 2), limit_price: Decimal::new(8, 3),
            buy_budget: Some(Decimal::new(327, 2)), buy_shares_exact: false,
            ..decision
        };
        let envelope = adapter.prepare(&subcent).await.unwrap();
        assert_eq!(envelope.order_type, "FAK");
        assert_eq!(envelope.price, "0.008");
        assert_eq!(envelope.buy_budget_usdc.as_deref(), Some("3.27"));
        assert!(!envelope.buy_shares_exact);
        assert_eq!(calls.load(Ordering::SeqCst), before, "warm builds/signatures must use only cached metadata");
        assert_eq!(adapter.read_adapter().fetch_market_tick("999999").await.unwrap(), Decimal::new(1, 2));
        assert_eq!(calls.load(Ordering::SeqCst), before + 1, "cold tick performs one HTTP lookup");
        assert_eq!(adapter.read_adapter().cached_market_tick("999999"), Some(Decimal::new(1, 2)));
        assert_eq!(adapter.read_adapter().fetch_market_tick("999999").await.unwrap(), Decimal::new(1, 2));
        assert_eq!(calls.load(Ordering::SeqCst), before + 1, "SDK reuses fetched tick");
    };
    // Always stop the server if an assertion panics.
    let result = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    if let Err(panic) = result { std::panic::resume_unwind(panic); }
}
