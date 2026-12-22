use super::*;
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::{atomic::Ordering, Arc},
};

fn read_request_headers(reader: &mut impl Read) -> std::io::Result<Vec<u8>> {
    let mut headers = Vec::new();
    let mut chunk = [0; 1024];
    loop {
        let n = match reader.read(&mut chunk) {
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "incomplete HTTP headers",
            ));
        }
        headers.extend_from_slice(&chunk[..n]);
        if headers.len() > 8192 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP headers exceed test limit",
            ));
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
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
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
        let credentials = Credentials::new(
            Default::default(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
            "test".to_owned(),
        );
        let client = Client::new(&host, Config::default())
            .unwrap()
            .authentication_builder(&signer)
            .credentials(credentials)
            .authenticate()
            .await
            .unwrap();
        let reader = IntlClobReadAdapter::new(client.clone());
        let result = reader.taker_fees("123456").await;
        if fail {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap().rate, Decimal::ZERO);
            assert_eq!(
                client
                    .fee_exponent("123456".parse().unwrap())
                    .await
                    .unwrap(),
                0
            );
            assert_eq!(
                reader.taker_fees("123456").await.unwrap().rate,
                Decimal::ZERO
            );
        }
        server.join().unwrap();
    }
}

#[cfg(feature = "persistent")]
#[tokio::test]
async fn warmed_signing_client_builds_and_signs_without_network_calls() {
    use crate::copytrading::orchestrate::EnvelopeFactory;
    use std::sync::atomic::AtomicUsize;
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
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            };
            // macOS may inherit O_NONBLOCK from the listener. Wait for the
            // request instead of dropping a connection whose data is in flight.
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                .unwrap();
            let bytes = read_request_headers(&mut stream).expect("complete HTTP request headers");
            let request = String::from_utf8_lossy(&bytes);
            let path = request.split_whitespace().nth(1).unwrap();
            count.fetch_add(1, Ordering::SeqCst);
            let condition = format!("0x{}", "11".repeat(32));
            let body = if path.starts_with("/tick-size") {
                serde_json::json!({"minimum_tick_size":"0.01"})
            } else if path.starts_with("/neg-risk") {
                serde_json::json!({"neg_risk":false})
            } else if path.starts_with("/version") {
                serde_json::json!({"version":2})
            } else if path.starts_with("/markets-by-token") {
                serde_json::json!({"condition_id":condition,"primary_token_id":"123456","secondary_token_id":"654321"})
            } else if path.starts_with("/clob-markets") {
                serde_json::json!({"c":condition,"t":[{"t":"123456","o":"Yes"},{"t":"654321","o":"No"}],"mts":"0.01","mos":"5","nr":false,"fd":{"r":0,"e":0,"to":false}})
            } else if path.starts_with("/markets/") {
                serde_json::json!({
                    "enable_order_book":true,"active":true,"closed":false,"archived":false,"accepting_orders":true,
                    "minimum_order_size":"5","minimum_tick_size":"0.01","question":"test","description":"test","market_slug":"test",
                    "end_date_iso":chrono::Utc::now().date_naive().and_hms_opt(0, 0, 0).unwrap().and_utc().to_rfc3339(),"seconds_delay":0,"maker_base_fee":"0","taker_base_fee":"0",
                    "notifications_enabled":false,"neg_risk":false,"icon":"","image":"","rewards":{"rates":null,"min_size":0,"max_spread":0},"is_50_50_outcome":false
                })
            } else {
                panic!("unexpected venue request: {path}")
            };
            let body = body.to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        }
    });
    // Ephemeral test key only. Explicit credentials avoid authentication I/O.
    let signer = PrivateKeySigner::random().with_chain_id(Some(POLYGON));
    let credentials = Credentials::new(
        Default::default(),
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
        "test".to_owned(),
    );
    let client = Client::new(&host, Config::default())
        .unwrap()
        .authentication_builder(&signer)
        .credentials(credentials)
        .authenticate()
        .await
        .unwrap();
    let adapter = IntlClobCopyAdapter {
        read: IntlClobReadAdapter::new(client.clone()),
        client,
        signer,
        funder: None,
        signature_type: polymarket_client_sdk_v2::clob::types::SignatureType::Eoa,
        v2_order_cap: None,
        markets: Default::default(),
    };
    let result = async {
        let condition = format!("0x{}", "11".repeat(32));
        crate::copytrading::metadata_warmer::warm_discovered_market(
            &adapter,
            &serde_json::json!({"conditionId":condition}),
        )
        .await;
        let warmed_count = calls.load(Ordering::SeqCst);
        let first = adapter.market_spec_for_gtd(&condition).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let second = adapter
            .clone()
            .market_spec_for_gtd(&condition)
            .await
            .unwrap();
        assert!(
            second.expires_at > first.expires_at,
            "derive expiry from current time, not cached spec"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            warmed_count,
            "warmer and both preparations share the market cache"
        );
        let market = adapter.cached_market(&condition).await.unwrap();
        assert!(market.end_date_iso.unwrap() <= chrono::Utc::now());
        assert!(market.accepting_orders && !market.closed);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            warmed_count,
            "stale midnight end_date_iso must not disable caching"
        );
        {
            let mut markets = adapter.markets.lock().await;
            markets.get_mut(&condition).unwrap().0 =
                tokio::time::Instant::now() - std::time::Duration::from_secs(60);
        }
        adapter.market_spec_for_gtd(&condition).await.unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            warmed_count + 1,
            "TTL must expire at 60 seconds"
        );
        for (closed, accepting_orders) in [(true, true), (false, false)] {
            {
                let mut markets = adapter.markets.lock().await;
                let market = &mut markets.get_mut(&condition).unwrap().1;
                market.closed = closed;
                market.accepting_orders = accepting_orders;
            }
            let error = adapter.market_spec_for_gtd(&condition).await.unwrap_err();
            assert!(error.contains("closed or not accepting orders"), "{error}");
            assert_eq!(
                calls.load(Ordering::SeqCst),
                warmed_count + 1,
                "cached responses must still pass through derive validation"
            );
        }
        adapter.warm_token_metadata("123456", None).await.unwrap();
        let before = calls.load(Ordering::SeqCst);
        assert!(before > 0);
        use crate::venue::intl_clob::StrictAccountBalanceReader;
        assert_eq!(
            adapter.read_adapter().cached_market_tick("123456"),
            Some(Decimal::new(1, 2))
        );
        assert_eq!(adapter.read_adapter().cached_market_tick("999999"), None);
        assert_eq!(adapter.read_adapter().cached_market_tick("invalid"), None);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            before,
            "cache miss must never perform HTTP"
        );
        let decision = crate::copytrading::SizedDecision {
            intent_id: 1,
            token_id: "123456".to_owned(),
            side: crate::copytrading::Side::Buy,
            qty: Decimal::new(5, 0),
            limit_price: Decimal::new(50, 2),
            buy_budget: Some(Decimal::new(250, 2)),
            buy_shares_exact: true,
            maker_only: false,
            tick_size: None,
        };
        let fak = adapter.prepare(&decision).await.unwrap();
        assert_eq!(fak.order_type, "FAK");
        let gtd = adapter
            .prepare_post_only_gtd_buy(&decision, chrono::Utc::now() + chrono::Duration::minutes(5))
            .await
            .unwrap();
        assert_eq!(gtd.order_type, "GTD");
        adapter.client.set_tick_size(
            "123456".parse().unwrap(),
            polymarket_client_sdk_v2::clob::types::TickSize::Thousandth,
        );
        assert_eq!(
            adapter.read_adapter().cached_market_tick("123456"),
            Some(Decimal::new(1, 3))
        );
        let subcent = crate::copytrading::SizedDecision {
            qty: Decimal::new(46747, 2),
            limit_price: Decimal::new(8, 3),
            buy_budget: Some(Decimal::new(327, 2)),
            buy_shares_exact: false,
            ..decision
        };
        let envelope = adapter.prepare(&subcent).await.unwrap();
        assert_eq!(envelope.order_type, "FAK");
        assert_eq!(envelope.price, "0.008");
        assert_eq!(envelope.buy_budget_usdc.as_deref(), Some("3.27"));
        assert!(!envelope.buy_shares_exact);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            before,
            "warm builds/signatures must use only cached metadata"
        );
        assert_eq!(
            adapter
                .read_adapter()
                .fetch_market_tick("999999")
                .await
                .unwrap(),
            Decimal::new(1, 2)
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            before + 1,
            "cold tick performs one HTTP lookup"
        );
        assert_eq!(
            adapter.read_adapter().cached_market_tick("999999"),
            Some(Decimal::new(1, 2))
        );
        assert_eq!(
            adapter
                .read_adapter()
                .fetch_market_tick("999999")
                .await
                .unwrap(),
            Decimal::new(1, 2)
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            before + 1,
            "SDK reuses fetched tick"
        );
    };
    // Always stop the server if an assertion panics.
    let result = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
async fn gtd_settlement_authenticated_poll_consumes_all_unfiltered_pages_and_keeps_errors() {
    use crate::venue::types::GtdSettlement;
    for (status, expected) in [
        (
            "CONFIRMED",
            Some(GtdSettlement::ConfirmedMembers(vec![
                ("a".into(), 3.into()),
                ("b".into(), 2.into()),
            ])),
        ),
        // EXEC-37: FAILED is not final on NEX; the settlement stays pending.
        ("FAILED", Some(GtdSettlement::Pending)),
        ("MATCHED", Some(GtdSettlement::Pending)),
        ("MINED", Some(GtdSettlement::Pending)),
        ("RETRYING", Some(GtdSettlement::Pending)),
        ("HTTP_ERROR", None),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let mut requests = Vec::new();
            while requests.len() < 3 && std::time::Instant::now() < deadline {
                let Ok((mut stream, _)) = listener.accept() else {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                    continue;
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                    .unwrap();
                let bytes = read_request_headers(&mut stream).unwrap();
                let request = String::from_utf8_lossy(&bytes).into_owned();
                let index = requests.len();
                requests.push(request);
                let address = "0x1111111111111111111111111111111111111111";
                let owner = "00000000-0000-0000-0000-000000000001";
                let market = format!("0x{}", "00".repeat(32));
                let body = if index == 0 { serde_json::json!({
                    "id":"maker-a","status":"MATCHED","owner":owner,"maker_address":address,
                    "market":market,"asset_id":"123456","side":"BUY","original_size":"10",
                    "size_matched":"5","price":"0.50","associate_trades":["a","b"],"outcome":"YES",
                    "created_at":1700000000,"expiration":"1700000300","order_type":"GTD"
                }) } else { serde_json::json!({"data":[{
                    "id":if index==1 {"a"} else {"b"},"taker_order_id":"other","market":market,
                    "asset_id":"654321","side":"BUY","size":"100","fee_rate_bps":"0","price":"0.50",
                    "status":if index==1 || status=="HTTP_ERROR" {"CONFIRMED"} else {status},
                    "match_time":"1700000001","last_update":"1700000002","outcome":"NO","bucket_index":0,
                    "owner":owner,"maker_address":address,"trader_side":"MAKER","transaction_hash":"",
                    "maker_orders":[{"order_id":"maker-a","owner":owner,"maker_address":address,
                        "matched_amount":if index==1 {"3"} else {"2"},"price":"0.50","fee_rate_bps":"0",
                        "asset_id":"123456","outcome":"YES","side":"BUY"}]
                }],"limit":1,"count":1,"next_cursor":if index==1 {"second"} else {"LTE="}}) }.to_string();
                let http = if index == 2 && status == "HTTP_ERROR" {
                    "503 Service Unavailable"
                } else {
                    "200 OK"
                };
                write!(stream,"HTTP/1.1 {http}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
            }
            requests
        });
        let signer = PrivateKeySigner::random().with_chain_id(Some(POLYGON));
        let credentials = Credentials::new(
            Default::default(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
            "test".into(),
        );
        let client = Client::new(&host, Config::default())
            .unwrap()
            .authentication_builder(&signer)
            .credentials(credentials)
            .authenticate()
            .await
            .unwrap();
        let adapter = IntlClobCopyAdapter {
            read: IntlClobReadAdapter::new(client.clone()),
            client,
            signer,
            funder: None,
            signature_type: SignatureType::Eoa,
            v2_order_cap: None,
            markets: Default::default(),
        };
        let result = adapter.order_for_receipt(&OrderId("maker-a".into())).await;
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 3, "every associated trade must be examined");
        assert!(requests[0].starts_with("GET /data/order/maker-a "));
        assert!(requests[1..]
            .iter()
            .all(|r| r.starts_with("GET /data/trades?") && !r.contains("asset_id=")));
        assert!(requests[2].contains("next_cursor=second"));
        match expected {
            Some(evidence) => assert_eq!(result.unwrap().gtd_settlement, evidence),
            None => assert!(result.is_err()),
        }
    }
}

#[tokio::test]
async fn cloned_sdk_clients_reuse_a_keep_alive_connection_for_uncached_reads() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let server = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "no loopback connection"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Err(e) => panic!("loopback accept failed: {e}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(3)))
            .unwrap();
        for _ in 0..2 {
            let request =
                read_request_headers(&mut stream).expect("both requests on the same socket");
            assert!(String::from_utf8_lossy(&request).starts_with("GET /time "));
            let body = "1700000000";
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",body.len()).unwrap();
            stream.flush().unwrap();
        }
    });
    let client = Client::new(&host, Config::default()).unwrap();
    let clone = client.clone();
    let first = tokio::time::timeout(std::time::Duration::from_secs(4), client.server_time()).await;
    tokio::task::yield_now().await;
    let second = tokio::time::timeout(std::time::Duration::from_secs(4), clone.server_time()).await;
    server.join().unwrap();
    assert_eq!(first.unwrap().unwrap(), second.unwrap().unwrap());
}

/// A cold BUY must not pay two serial round trips (`/markets-by-token` then
/// `/clob-markets`) for fee metadata when the leader event already names the
/// market: one `/clob-markets` read primes tick, neg-risk and fee together.
#[tokio::test]
async fn cold_warm_with_known_condition_uses_one_market_info_request() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let paths = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = paths.clone();
    let finished = stop.clone();
    let server = std::thread::spawn(move || {
        while !finished.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            };
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                .unwrap();
            let bytes = read_request_headers(&mut stream).expect("complete HTTP request headers");
            let request = String::from_utf8_lossy(&bytes);
            let path = request.split_whitespace().nth(1).unwrap().to_owned();
            seen.lock().unwrap().push(path.clone());
            let condition = format!("0x{}", "11".repeat(32));
            let body = if path.starts_with("/tick-size") { serde_json::json!({"minimum_tick_size":"0.01"}) }
                else if path.starts_with("/neg-risk") { serde_json::json!({"neg_risk":false}) }
                else if path.starts_with("/version") { serde_json::json!({"version":2}) }
                else if path.starts_with("/markets-by-token") { serde_json::json!({"condition_id":condition,"primary_token_id":"123456","secondary_token_id":"654321"}) }
                else if path.starts_with("/clob-markets") { serde_json::json!({"c":condition,"t":[{"t":"123456","o":"Yes"},{"t":"654321","o":"No"}],"mts":"0.01","mos":"5","nr":false,"fd":{"r":0,"e":0,"to":false}}) }
                else { panic!("unexpected venue request: {path}") }.to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        }
    });
    let signer = PrivateKeySigner::random().with_chain_id(Some(POLYGON));
    let credentials = Credentials::new(
        Default::default(),
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
        "test".to_owned(),
    );
    let client = Client::new(&host, Config::default())
        .unwrap()
        .authentication_builder(&signer)
        .credentials(credentials)
        .authenticate()
        .await
        .unwrap();
    let adapter = IntlClobCopyAdapter {
        read: IntlClobReadAdapter::new(client.clone()),
        client,
        signer,
        funder: None,
        signature_type: polymarket_client_sdk_v2::clob::types::SignatureType::Eoa,
        v2_order_cap: None,
        markets: Default::default(),
    };
    let result = async {
        let condition = format!("0x{}", "11".repeat(32));
        adapter
            .warm_token_metadata("123456", Some(&condition))
            .await
            .unwrap();
        let first: Vec<String> = paths.lock().unwrap().drain(..).collect();
        assert!(
            first.iter().any(|p| p.starts_with("/clob-markets/")),
            "{first:?}"
        );
        assert!(
            first.iter().all(|p| p.starts_with("/clob-markets/") || p.starts_with("/version")),
            "known condition must replace per-token tick/neg-risk/markets-by-token reads: {first:?}"
        );
        assert_eq!(
            first
                .iter()
                .filter(|p| p.starts_with("/clob-markets/"))
                .count(),
            1,
            "{first:?}"
        );
        assert!(
            first.iter().filter(|p| p.starts_with("/version")).count() <= 1,
            "{first:?}"
        );

        // Warm again: everything is cached, so no request at all.
        adapter
            .warm_token_metadata("123456", Some(&condition))
            .await
            .unwrap();
        assert!(
            paths.lock().unwrap().is_empty(),
            "warm token must not hit the venue"
        );

        // A condition that does not list the token is only a hint: the normal
        // per-token lookups still run and the warm still succeeds.
        adapter
            .warm_token_metadata("777777", Some(&condition))
            .await
            .unwrap();
        let fallback: Vec<String> = paths.lock().unwrap().drain(..).collect();
        assert!(
            fallback.iter().any(|p| p.starts_with("/tick-size")),
            "{fallback:?}"
        );
        assert!(
            fallback.iter().any(|p| p.starts_with("/neg-risk")),
            "{fallback:?}"
        );
    }
    .await;
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    result
}

/// PERF-13: sizing, the concurrent signing warm-up and the ingest warmer all
/// meet a cold token at the same moment. Together they must cost one
/// `/clob-markets` read, and sizing's strict lookups must then be cache hits.
#[tokio::test]
async fn concurrent_cold_buy_reads_share_one_market_request() {
    use crate::venue::intl_clob::{StrictAccountBalanceReader, TickCollateralCache};
    let (host, paths, stop, server) = spawn_recording_venue(std::time::Duration::from_millis(50));
    let adapter = versioned_adapter(&host).await;
    let result = async {
        let condition = format!("0x{}", "11".repeat(32));
        let reads = adapter.read_adapter().clone();
        let sizing = async {
            let cache = TickCollateralCache::new(&reads);
            cache.prime_market("123456", &condition).await;
            assert_eq!(
                cache.cached_market_tick("123456"),
                Some(Decimal::new(1, 2)),
                "the wrapper must forward the prime"
            );
            tokio::join!(cache.taker_fees("123456"), cache.v2_buy_cap("123456"))
        };
        let ((fees, cap), signing, ingest) = tokio::join!(
            sizing,
            adapter.warm_token_metadata("123456", Some(&condition)),
            adapter.warm_token_metadata("123456", Some(&condition)),
        );
        fees.unwrap();
        cap.unwrap();
        signing.unwrap();
        ingest.unwrap();
        let seen: Vec<String> = paths.lock().unwrap().drain(..).collect();
        let markets = seen
            .iter()
            .filter(|p| p.starts_with("/clob-markets/"))
            .count();
        assert_eq!(markets, 1, "{seen:?}");
        assert!(
            seen.iter()
                .all(|p| p.starts_with("/clob-markets/") || p.starts_with("/version")),
            "no per-token lookup may remain: {seen:?}"
        );

        // Warm: no request. Unknown token or no condition: the strict lookups
        // still resolve it themselves, so the hint never decides anything.
        reads.prime_market("123456", &condition).await;
        reads.prime_market("654321", &condition).await;
        reads.prime_market("777777", "").await;
        assert!(paths.lock().unwrap().is_empty());
        reads.prime_market("777777", &condition).await;
        assert_eq!(reads.cached_market_tick("777777"), None);
        reads.taker_fees("777777").await.unwrap();
        let fallback: Vec<String> = paths.lock().unwrap().drain(..).collect();
        assert!(
            fallback.iter().any(|p| p.starts_with("/markets-by-token")),
            "{fallback:?}"
        );
    }
    .await;
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    result
}

/// A caller that times out or is dropped must not strand the others.
#[tokio::test]
async fn a_cancelled_market_prime_hands_over_to_the_next_waiter() {
    use crate::venue::intl_clob::StrictAccountBalanceReader;
    let (host, _, stop, server) = spawn_recording_venue(std::time::Duration::from_millis(100));
    let adapter = versioned_adapter(&host).await;
    let condition = format!("0x{}", "11".repeat(32));
    let reads = adapter.read_adapter();
    let (cancelled, waited) = tokio::join!(
        tokio::time::timeout(
            std::time::Duration::from_millis(20),
            reads.prime_market("123456", &condition)
        ),
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            reads.prime_market("123456", &condition)
        ),
    );
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    assert!(cancelled.is_err());
    waited.unwrap();
    assert_eq!(reads.cached_market_tick("123456"), Some(Decimal::new(1, 2)));
}

type RecordingVenue = (
    String,
    Arc<std::sync::Mutex<Vec<String>>>,
    Arc<std::sync::atomic::AtomicBool>,
    std::thread::JoinHandle<()>,
);

/// Loopback venue that records request paths and answers after `delay`, each
/// connection on its own thread so concurrent requests really overlap.
fn spawn_recording_venue(delay: std::time::Duration) -> RecordingVenue {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let paths = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (seen, finished) = (paths.clone(), stop.clone());
    let server = std::thread::spawn(move || {
        while !finished.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            };
            let seen = seen.clone();
            std::thread::spawn(move || {
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                    .unwrap();
                let Ok(bytes) = read_request_headers(&mut stream) else {
                    return;
                };
                let request = String::from_utf8_lossy(&bytes);
                let path = request.split_whitespace().nth(1).unwrap().to_owned();
                seen.lock().unwrap().push(path.clone());
                std::thread::sleep(delay);
                let condition = format!("0x{}", "11".repeat(32));
                let body = if path.starts_with("/tick-size") {
                    serde_json::json!({"minimum_tick_size":"0.01"})
                } else if path.starts_with("/neg-risk") {
                    serde_json::json!({"neg_risk":false})
                } else if path.starts_with("/version") {
                    serde_json::json!({"version":2})
                } else if path.starts_with("/markets-by-token") {
                    serde_json::json!({"condition_id":condition,"primary_token_id":"123456","secondary_token_id":"654321"})
                } else {
                    serde_json::json!({"c":condition,"t":[{"t":"123456","o":"Yes"},{"t":"654321","o":"No"}],"mts":"0.01","mos":"5","nr":false,"fd":{"r":0,"e":0,"to":false}})
                }
                .to_string();
                // A cancelled client has already gone away.
                let _ = write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body);
            });
        }
    });
    (host, paths, stop, server)
}

/// Minimal venue for EXEC-30: `/clob-markets` reports `market_version`.
fn spawn_versioned_venue(
    market_version: &'static str,
) -> (
    String,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::atomic::AtomicBool>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (count, finished) = (calls.clone(), stop.clone());
    let server = std::thread::spawn(move || {
        while !finished.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            };
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                .unwrap();
            let bytes = read_request_headers(&mut stream).expect("complete HTTP request headers");
            let request = String::from_utf8_lossy(&bytes);
            let path = request.split_whitespace().nth(1).unwrap().to_owned();
            count.fetch_add(1, Ordering::SeqCst);
            let condition = format!("0x{}", "22".repeat(32));
            let body = if path.starts_with("/tick-size") {
                serde_json::json!({"minimum_tick_size":"0.01"})
            } else if path.starts_with("/neg-risk") {
                serde_json::json!({"neg_risk":true})
            } else if path.starts_with("/version") {
                serde_json::json!({"version":2})
            } else if path.starts_with("/markets-by-token") {
                serde_json::json!({"condition_id":condition,"primary_token_id":"123456","secondary_token_id":"123457"})
            } else if path.starts_with("/clob-markets") {
                serde_json::json!({"c":condition,"t":[{"t":"123456","o":"Yes"},{"t":"123457","o":"No"}],"mts":"0.01","mos":"5","nr":true,"fd":{"r":0,"e":0,"to":false},"v":market_version})
            } else {
                panic!("unexpected venue request: {path}")
            };
            let body = body.to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        }
    });
    (host, calls, stop, server)
}

async fn versioned_adapter(host: &str) -> IntlClobCopyAdapter {
    // Ephemeral test key only. Explicit credentials avoid authentication I/O.
    let signer = PrivateKeySigner::random().with_chain_id(Some(POLYGON));
    let credentials = Credentials::new(
        Default::default(),
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
        "test".to_owned(),
    );
    let client = Client::new(host, Config::default())
        .unwrap()
        .authentication_builder(&signer)
        .credentials(credentials)
        .authenticate()
        .await
        .unwrap();
    IntlClobCopyAdapter {
        read: IntlClobReadAdapter::new(client.clone()),
        client,
        signer,
        funder: None,
        signature_type: polymarket_client_sdk_v2::clob::types::SignatureType::Eoa,
        v2_order_cap: None,
        markets: Default::default(),
    }
}

/// EXEC-30 regression: 2026-12-02 a Polymarket V2 market (`/clob-markets`
/// `"v":"v2"`) was signed for the V1/V2 exchange; the venue refused five
/// attempts as an invalid signature and the retry budget opened the fuse.
/// Such a market must be refused before signing, from the warmed cache, for
/// both the FAK and the post-only GTD builders; a v1 market still signs.
#[tokio::test]
async fn v2_markets_are_refused_before_signing_without_extra_requests() {
    use crate::copytrading::orchestrate::EnvelopeFactory;
    for (market_version, supported) in [("v2", false), ("v1", true)] {
        let (host, calls, stop, server) = spawn_versioned_venue(market_version);
        let result = async {
            let adapter = versioned_adapter(&host).await;
            let condition = format!("0x{}", "22".repeat(32));
            adapter
                .warm_token_metadata("123456", Some(&condition))
                .await
                .unwrap();
            let warmed = calls.load(Ordering::SeqCst);
            let decision = crate::copytrading::SizedDecision {
                intent_id: 1,
                token_id: "123456".to_owned(),
                side: crate::copytrading::Side::Buy,
                qty: Decimal::new(5, 0),
                limit_price: Decimal::new(50, 2),
                buy_budget: Some(Decimal::new(250, 2)),
                buy_shares_exact: true,
                maker_only: false,
                tick_size: None,
            };
            let fak = adapter.prepare(&decision).await;
            let gtd = adapter
                .prepare_post_only_gtd_buy(
                    &decision,
                    chrono::Utc::now() + chrono::Duration::minutes(5),
                )
                .await;
            if supported {
                assert_eq!(fak.unwrap().order_type, "FAK");
                assert_eq!(gtd.unwrap().order_type, "GTD");
            } else {
                for error in [fak.unwrap_err(), gtd.unwrap_err()] {
                    assert!(
                        error
                            .to_string()
                            .contains("market version v2 is not supported"),
                        "{error}"
                    );
                }
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                warmed,
                "the version check uses the warmed market cache, no extra request"
            );
        };
        let result =
            futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }
}

/// Fails the test if consulted: Exchange V3 position orders carry no neg-risk
/// distinction, so preparing one must not look neg-risk up.
struct NoNegRiskLookup;

#[async_trait::async_trait]
impl crate::copytrading::prepare::NegRiskResolver for NoNegRiskLookup {
    async fn resolve(
        &self,
        _token_id: alloy::primitives::U256,
    ) -> Result<crate::copytrading::prepare::NegRiskResponse, polymarket_client_sdk_v2::error::Error>
    {
        panic!("a V3 position order must not resolve neg-risk")
    }
}

/// EXEC-31: under `SignPositionOrders`, a Polymarket V2 market's asset ID is
/// signed as an Exchange V3 position order for every builder (FAK BUY by
/// budget, fixed-share FAK BUY, FAK SELL, post-only GTD). The persisted
/// `expected_taker_order_id` is the exact digest the SDK signed (the
/// signature recovers the signer from it) under the V3 domain, and no request
/// is made beyond metadata warming.
#[tokio::test]
async fn v2_markets_sign_exchange_v3_position_orders_when_enabled() {
    use crate::copytrading::prepare::{EnvelopePreparer, V2MarketPolicy};
    use polymarket_client_sdk_v2::clob::types::{OrderPayload, OrderSignature};
    let (host, calls, stop, server) = spawn_versioned_venue("v2");
    let result = async {
        let adapter = versioned_adapter(&host).await;
        let condition = format!("0x{}", "22".repeat(32));
        adapter
            .warm_token_metadata("123456", Some(&condition))
            .await
            .unwrap();
        let warmed = calls.load(Ordering::SeqCst);
        let preparer = EnvelopePreparer {
            client: &adapter.client,
            signer: &adapter.signer,
            neg_risk_resolver: &NoNegRiskLookup,
            v2_markets: V2MarketPolicy::SignPositionOrders,
        };
        let decision = |side, buy_budget, buy_shares_exact| crate::copytrading::SizedDecision {
            intent_id: 1,
            token_id: "123456".to_owned(),
            side,
            qty: Decimal::new(5, 0),
            limit_price: Decimal::new(50, 2),
            buy_budget,
            buy_shares_exact,
            maker_only: false,
            tick_size: None,
        };
        use crate::copytrading::Side;
        let fixed_buy = decision(Side::Buy, Some(Decimal::new(250, 2)), true);
        let prepared = [
            preparer
                .prepare(&decision(Side::Buy, Some(Decimal::new(250, 2)), false))
                .await
                .unwrap(),
            preparer.prepare(&fixed_buy).await.unwrap(),
            preparer
                .prepare(&decision(Side::Sell, None, false))
                .await
                .unwrap(),
            preparer
                .prepare_post_only_gtd_buy(
                    &fixed_buy,
                    chrono::Utc::now() + chrono::Duration::minutes(5),
                )
                .await
                .unwrap(),
        ];
        let v3_domain = alloy::dyn_abi::Eip712Domain {
            name: Some("Polymarket CTF Exchange".into()),
            version: Some("3".into()),
            chain_id: Some(alloy::primitives::U256::from(POLYGON)),
            verifying_contract: Some(
                "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa"
                    .parse()
                    .unwrap(),
            ),
            salt: None,
        };
        for prepared in prepared {
            let OrderPayload::V3(payload) = &prepared.signed_order.payload else {
                panic!("expected an Exchange V3 payload");
            };
            assert_eq!(
                payload.order.tokenId,
                alloy::primitives::U256::from(123_456u64)
            );
            let digest =
                alloy::sol_types::SolStruct::eip712_signing_hash(&payload.order, &v3_domain);
            assert_eq!(
                prepared.envelope.expected_taker_order_id,
                format!("{digest:#x}")
            );
            let OrderSignature::Ecdsa(signature) = &prepared.signed_order.signature else {
                panic!("expected an ECDSA signature");
            };
            assert_eq!(
                signature.recover_address_from_prehash(&digest).unwrap(),
                adapter.signer.address()
            );
            // The persisted body is what gets submitted: it carries the
            // position ID in the protocol's `tokenId` field.
            let body: serde_json::Value =
                serde_json::from_str(&prepared.envelope.signed_order_json).unwrap();
            assert_eq!(body["order"]["tokenId"], "123456");
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            warmed,
            "V3 preparation uses the warmed cache and makes no neg-risk request"
        );
    };
    let result = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

/// 2026-12-04/05 production (intents 238, 256): a V2 market's tick moved from
/// 0.01 to 0.001 after the signing client had cached 0.01. The maker-only path
/// priced and persisted against the fresh 0.001 tick, then the SDK refused the
/// order locally ("Price 0.251 has 3 decimal places", and "Price 0.760 …" for a
/// price that only carried a trailing zero). The preparer must validate against
/// the tick the decision was persisted with, and a trailing zero must never
/// count as an extra decimal place; the persisted envelope keeps the decision's
/// price verbatim and no request is made beyond metadata warming.
#[tokio::test]
async fn maker_prices_follow_the_persisted_tick_not_a_stale_sdk_cache() {
    use crate::copytrading::prepare::{EnvelopePreparer, V2MarketPolicy};
    use crate::copytrading::Side;
    let (host, calls, stop, server) = spawn_versioned_venue("v2");
    let result = async {
        let adapter = versioned_adapter(&host).await;
        let condition = format!("0x{}", "22".repeat(32));
        adapter
            .warm_token_metadata("123456", Some(&condition))
            .await
            .unwrap();
        let warmed = calls.load(Ordering::SeqCst);
        let preparer = EnvelopePreparer {
            client: &adapter.client,
            signer: &adapter.signer,
            neg_risk_resolver: &NoNegRiskLookup,
            v2_markets: V2MarketPolicy::SignPositionOrders,
        };
        let expires = chrono::Utc::now() + chrono::Duration::minutes(5);
        let maker =
            |side, price: Decimal, tick: Option<Decimal>| crate::copytrading::SizedDecision {
                intent_id: 1,
                token_id: "123456".to_owned(),
                side,
                qty: Decimal::new(2776, 2),
                limit_price: price,
                buy_budget: (side == Side::Buy)
                    .then(|| (Decimal::new(2776, 2) * price).round_dp(6)),
                buy_shares_exact: side == Side::Buy,
                maker_only: true,
                tick_size: tick,
            };
        // A trailing zero is not an extra decimal place, whatever the tick.
        let trailing = preparer
            .prepare_post_only_gtd(&maker(Side::Buy, Decimal::new(760, 3), None), expires)
            .await
            .expect("0.760 equals 0.76 and fits a 0.01 tick");
        assert_eq!(trailing.envelope.price, "0.760");
        // A real sub-cent price signs under the tick it was persisted with.
        for side in [Side::Sell, Side::Buy] {
            let fine = preparer
                .prepare_post_only_gtd(
                    &maker(side, Decimal::new(251, 3), Some(Decimal::new(1, 3))),
                    expires,
                )
                .await
                .expect("0.251 is valid for the persisted 0.001 tick");
            assert_eq!(fine.envelope.price, "0.251");
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            warmed,
            "aligning the tick uses no request beyond metadata warming"
        );
    };
    let result = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

/// ADR 0006 routing: a V2-market token never reaches the CLOB balance
/// endpoint (which answers zero for assets it does not track).
mod v2_position_routing {
    use super::*;
    use crate::venue::{
        intl_clob::{OutcomeTokenId, StrictPositionError, StrictTokenBalanceReader},
        v2_position::{JsonRpc, V2PositionReader},
    };
    use polymarket_client_sdk_v2::types::U256;
    use std::sync::Mutex;

    struct ChainFake;

    #[async_trait::async_trait]
    impl JsonRpc for ChainFake {
        fn endpoints(&self) -> usize {
            1
        }
        async fn call(
            &self,
            _: usize,
            method: &str,
            _: serde_json::Value,
        ) -> Result<serde_json::Value, String> {
            Ok(match method {
                "eth_chainId" => serde_json::json!("0x89"),
                _ => serde_json::json!(format!("0x{:064x}", 7_000_000u64)),
            })
        }
    }

    /// Serves `requests` HTTP requests and records each request line.
    fn venue(
        requests: usize,
        version: Option<&'static str>,
        market_found: bool,
    ) -> (String, std::thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let seen = Mutex::new(Vec::new());
            // A regression that skips an expected request must fail the test,
            // not hang it: stop waiting after a bounded idle period.
            listener.set_nonblocking(true).unwrap();
            for _ in 0..requests {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break Some(stream),
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            if std::time::Instant::now() > deadline {
                                break None;
                            }
                            std::thread::sleep(std::time::Duration::from_millis(10));
                        }
                        Err(error) => panic!("{error}"),
                    }
                };
                let Some(mut stream) = stream.take() else {
                    break;
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let bytes = read_request_headers(&mut stream).unwrap();
                let request = String::from_utf8_lossy(&bytes).to_string();
                let line = request.lines().next().unwrap_or_default().to_owned();
                let condition = format!("0x{}", "11".repeat(32));
                let token = v2_token().to_string();
                let (status, body) = if line.contains("/markets-by-token") {
                    if market_found {
                        (
                            "200 OK",
                            serde_json::json!({"condition_id":condition,"primary_token_id":token,"secondary_token_id":"654321"}),
                        )
                    } else {
                        (
                            "404 Not Found",
                            serde_json::json!({"error":"market not found"}),
                        )
                    }
                } else if line.contains("/clob-markets") {
                    let mut info = serde_json::json!({"c":condition,"t":[{"t":token,"o":"Yes"}],"mts":"0.01","mos":"5","nr":false});
                    if let Some(version) = version {
                        info["v"] = serde_json::json!(version);
                    }
                    ("200 OK", info)
                } else if line.contains("/balance-allowance") {
                    (
                        "200 OK",
                        serde_json::json!({"balance":"3000000","allowances":{}}),
                    )
                } else {
                    ("404 Not Found", serde_json::json!({"error":"unexpected"}))
                };
                let body = body.to_string();
                write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                seen.lock().unwrap().push(line);
            }
            seen.into_inner().unwrap()
        });
        (host, server)
    }

    fn v2_token() -> U256 {
        (U256::from(1u8) << 248usize) | (U256::from(0x5eedu64) << 8) | U256::from(1u8)
    }

    async fn adapter(host: &str, chain: bool) -> IntlClobReadAdapter {
        let signer = PrivateKeySigner::random().with_chain_id(Some(POLYGON));
        let credentials = Credentials::new(
            Default::default(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
            "test".to_owned(),
        );
        let client = Client::new(host, Config::default())
            .unwrap()
            .authentication_builder(&signer)
            .credentials(credentials)
            .authenticate()
            .await
            .unwrap();
        let read = IntlClobReadAdapter::new(client);
        if chain {
            read.with_v2_positions(V2PositionReader::with_rpc(
                std::sync::Arc::new(ChainFake),
                signer.address(),
            ))
        } else {
            read
        }
    }

    fn token(raw: U256) -> OutcomeTokenId {
        OutcomeTokenId::from_str(&raw.to_string()).unwrap()
    }

    fn hit_balance(lines: &[String]) -> bool {
        lines.iter().any(|line| line.contains("/balance-allowance"))
    }

    #[tokio::test]
    async fn a_v2_market_token_reads_the_position_manager_not_the_clob() {
        let (host, server) = venue(2, Some("v2"), true);
        let read = adapter(&host, true).await;
        let balance = read.position_for_token_strict(&token(v2_token())).await;
        assert_eq!(balance.unwrap(), Decimal::from(7));
        assert!(!hit_balance(&server.join().unwrap()));
    }

    #[tokio::test]
    async fn a_v2_market_token_without_a_chain_reader_is_an_error_not_zero() {
        let (host, server) = venue(2, Some("v2"), true);
        let read = adapter(&host, false).await;
        let result = read.position_for_token_strict(&token(v2_token())).await;
        assert!(matches!(
            result,
            Err(StrictPositionError::V2SourceUnavailable { .. })
        ));
        assert!(!hit_balance(&server.join().unwrap()));
    }

    #[tokio::test]
    async fn a_v2_shaped_v1_market_token_keeps_the_clob_balance() {
        for version in [Some("v1"), None] {
            let (host, server) = venue(3, version, true);
            let read = adapter(&host, true).await;
            let balance = read.position_for_token_strict(&token(v2_token())).await;
            assert_eq!(balance.unwrap(), Decimal::from(3), "{version:?}");
            assert!(hit_balance(&server.join().unwrap()));
        }
    }

    #[tokio::test]
    async fn an_unknown_or_unsupported_version_is_an_error_not_zero() {
        let (host, server) = venue(1, None, false);
        let read = adapter(&host, true).await;
        let result = read.position_for_token_strict(&token(v2_token())).await;
        assert!(matches!(
            result,
            Err(StrictPositionError::MarketVersion { .. })
        ));
        assert!(!hit_balance(&server.join().unwrap()));

        let (host, server) = venue(2, Some("v3"), true);
        let read = adapter(&host, true).await;
        let result = read.position_for_token_strict(&token(v2_token())).await;
        assert!(matches!(
            result,
            Err(StrictPositionError::UnsupportedMarketVersion { .. })
        ));
        assert!(!hit_balance(&server.join().unwrap()));
    }

    /// EXEC-31 phase 3: the V2 BUY cap follows the same routing as the
    /// strict position read and is absent while V2 orders are refused.
    #[tokio::test]
    async fn the_v2_buy_cap_applies_only_to_v2_markets_while_enabled() {
        use crate::venue::intl_clob::{StrictAccountBalanceReader, TickCollateralCache};
        let cap = Decimal::from(2);
        let token = v2_token().to_string();

        let (host, server) = venue(2, Some("v2"), true);
        let read = adapter(&host, true).await.with_v2_order_cap(cap);
        // Through the per-tick cache the runner actually hands to sizing.
        let cached = TickCollateralCache::new(&read);
        assert_eq!(cached.v2_buy_cap(&token).await.unwrap(), Some(cap));
        server.join().unwrap();

        let (host, server) = venue(2, Some("v1"), true);
        let read = adapter(&host, true).await.with_v2_order_cap(cap);
        assert_eq!(read.v2_buy_cap(&token).await.unwrap(), None);
        server.join().unwrap();

        let (host, server) = venue(1, None, false);
        let read = adapter(&host, true).await.with_v2_order_cap(cap);
        assert!(read.v2_buy_cap(&token).await.is_err());
        server.join().unwrap();

        // Disabled, or a plain V1 ID: no venue request at all.
        let (host, server) = venue(0, Some("v2"), true);
        let read = adapter(&host, true).await;
        assert_eq!(read.v2_buy_cap(&token).await.unwrap(), None);
        let read = read.with_v2_order_cap(cap);
        assert_eq!(read.v2_buy_cap("123456").await.unwrap(), None);
        assert!(server.join().unwrap().is_empty());
    }

    #[test]
    fn v2_order_config_defaults_to_refuse_and_requires_a_small_cent_cap() {
        use crate::venue::intl_clob_exec::v2_order_cap_from_values as parse;
        assert_eq!(parse(None, None), Ok(None));
        assert_eq!(parse(Some("refuse"), Some("2")), Ok(None));
        assert_eq!(parse(Some("sign"), Some("2")), Ok(Some(Decimal::from(2))));
        assert_eq!(
            parse(Some(" sign "), Some("2.50")),
            Ok(Some(Decimal::new(25, 1)))
        );
        for (markets, cap) in [
            (Some("sign"), None),
            (Some("sign"), Some("0.5")),
            (Some("sign"), Some("2.001")),
            (Some("sign"), Some("1001")),
            (Some("sign"), Some("two")),
            (Some("SIGN"), Some("2")),
            (Some("yes"), Some("2")),
        ] {
            assert!(parse(markets, cap).is_err(), "{markets:?} {cap:?}");
        }
    }

    #[tokio::test]
    async fn an_ordinary_v1_token_skips_the_version_lookup() {
        let (host, server) = venue(1, None, true);
        let read = adapter(&host, true).await;
        let balance = read
            .position_for_token_strict(&token(U256::from(123_456u64)))
            .await;
        assert_eq!(balance.unwrap(), Decimal::from(3));
        let lines = server.join().unwrap();
        assert_eq!(lines.len(), 1);
        assert!(hit_balance(&lines));
    }
}
