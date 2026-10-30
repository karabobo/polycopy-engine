use super::*;
use chrono::TimeZone;
use std::sync::Mutex;

struct FakeRpc {
    failure: Option<&'static str>,
    calls: Mutex<Vec<(String,String,Value)>>,
}
#[async_trait::async_trait]
impl RpcTransport for FakeRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value,String> {
        self.calls.lock().unwrap().push((url.to_owned(),method.to_owned(),params.clone()));
        if self.failure==Some("timeout") && method=="eth_getLogs" {return Err("timeout".into());}
        let result=match method {
            "eth_blockNumber"=>json!("0x100"),
            "eth_getBlockByNumber"=>{
                let n=u64::from_str_radix(params[0].as_str().unwrap().trim_start_matches("0x"),16).unwrap();
                if self.failure==Some("null-head") && n==256 {
                    return Ok(json!({"jsonrpc":"2.0","id":1,"result":null}));
                }
                let digest=if self.failure==Some("disagree") && url=="https://rpc-b" {"b"} else {"a"};
                json!({"number":format!("0x{n:x}"),"hash":format!("0x{}",digest.repeat(64)),"timestamp":format!("0x{:x}",n*10)})
            }
            "eth_getLogs"=>{
                if self.failure==Some("null") {return Ok(json!({"jsonrpc":"2.0","id":1,"result":null}));}
                let address=params[0]["address"].as_str().unwrap();
                let exact=params[0]["topics"].as_array().unwrap().len()>1;
                if !exact && self.failure==Some("empty-control") {json!([])}
                else if exact && self.failure==Some("hash-fill") {json!([log(address,true)])}
                else if exact {json!([])} else {json!([log(address,false)])}
            }
            other=>panic!("unexpected RPC method {other}"),
        };
        Ok(json!({"jsonrpc":"2.0","id":1,"result":result}))
    }
}
fn log(address:&str,target:bool)->Value {
    let topic=if target {format!("0x{}","c".repeat(64))} else {format!("0x{}","f".repeat(64))};
    json!({"removed":false,"address":address,"blockNumber":"0xa","blockHash":format!("0x{}","a".repeat(64)),
        "transactionHash":format!("0x{}","d".repeat(64)),"logIndex":"0x0","topics":[TOPIC,topic],"data":"0x"})
}
fn setup(failure:Option<&'static str>)->(Rpc,Arc<FakeRpc>) {
    let fake=Arc::new(FakeRpc{failure,calls:Mutex::new(Vec::new())});
    (Rpc{transport:fake.clone(),endpoints:vec!["https://rpc-a".into(),"https://rpc-b".into()]},fake)
}
async fn scan(failure:Option<&'static str>)->(Result<ZeroProof,String>,Arc<FakeRpc>) {
    let (rpc,fake)=setup(failure);
    let outcome=rpc.prove_zero(ScanRequest{order_hash:&format!("0x{}","c".repeat(64)),
        maker:&format!("0x{}","b".repeat(40)),token:"123456",start:10,end:11,
        submitted:Utc.timestamp_opt(100,0).unwrap(),settled:Utc.timestamp_opt(110,0).unwrap()}).await;
    (outcome,fake)
}
#[tokio::test]
async fn zero_requires_two_nodes_two_exchanges_and_unfiltered_controls() {
    let (result,fake)=scan(None).await;
    assert!(result.is_ok(),"{result:?}");
    let calls=fake.calls.lock().unwrap();
    let logs:Vec<_>=calls.iter().filter(|(_,method,_)| method=="eth_getLogs").collect();
    assert_eq!(logs.len(),8);
    assert_eq!(logs.iter().filter(|(_,_,p)|p[0]["topics"].as_array().unwrap().len()==1).count(),4);
    assert!(EXCHANGES.iter().all(|address| logs.iter().any(|(_,_,p)|p[0]["address"]==*address)));
}
#[tokio::test]
async fn every_ambiguous_rpc_result_refuses_zero() {
    for failure in ["timeout","null","disagree","empty-control","hash-fill"] {
        let (result,_)=scan(Some(failure)).await;
        assert!(result.is_err(),"{failure} became zero evidence");
    }
}
#[tokio::test]
async fn binary_search_uses_finalized_upper_bound_when_latest_block_is_null() {
    let (rpc,fake)=setup(Some("null-head"));
    assert_eq!(rpc.first_block_at(110).await.unwrap(),11);
    let calls=fake.calls.lock().unwrap();
    assert!(!calls.iter().any(|(_,method,params)|method=="eth_getBlockByNumber" && params[0]=="0x100"));
}

#[tokio::test]
async fn binary_search_rejects_target_after_latest_finalized_block() {
    let (rpc,_)=setup(None);
    assert!(rpc.first_block_at(1281).await.unwrap_err().contains("尚未达到最终确认"));
}

#[tokio::test]
async fn insufficient_finality_refuses_zero_before_log_queries() {
    let (rpc,fake)=setup(None);
    let result=rpc.prove_zero(ScanRequest{order_hash:&format!("0x{}","c".repeat(64)),
        maker:&format!("0x{}","b".repeat(40)),token:"123456",start:10,end:129,
        submitted:Utc.timestamp_opt(100,0).unwrap(),settled:Utc.timestamp_opt(110,0).unwrap()}).await;
    assert!(result.unwrap_err().contains("finality"));
    assert!(!fake.calls.lock().unwrap().iter().any(|(_,m,_)|m=="eth_getLogs"));
}

// ---- positive-fill collection (`prove_fills`) ----

fn order_hash() -> String { format!("0x{}", "c".repeat(64)) }
fn maker_address() -> String { format!("0x{}", "b".repeat(40)) }
fn word_hex(value: u128) -> String { format!("{value:064x}") }

/// One synthetic OrderFilled log. The token word carries the whole 256-bit
/// value, exactly as the venue emits it.
fn fill_log(address: &str, token: u128, usdc: u128, shares: u128, tx: &str, index: u64, side: u128) -> Value {
    let data = format!("0x{}{}{}{}{}{}{}", word_hex(side), word_hex(token), word_hex(usdc),
        word_hex(shares), word_hex(0), word_hex(0), word_hex(0));
    json!({
        "removed": false, "address": address, "blockNumber": "0xb",
        "blockHash": format!("0x{}", "a".repeat(64)),
        "transactionHash": tx, "logIndex": format!("0x{index:x}"),
        "topics": [TOPIC, order_hash(), format!("0x{:0>64}", &maker_address()[2..]),
            format!("0x{}", "e".repeat(64))],
        "data": data,
    })
}

fn fill_receipt(log: &Value, status: &str, contains: bool) -> Value {
    let logs = if contains {
        json!([{"logIndex": log["logIndex"], "transactionHash": log["transactionHash"]}])
    } else { json!([]) };
    json!({"status": status, "blockHash": log["blockHash"], "logs": logs})
}

#[derive(Default)]
struct FillRpc {
    logs: Vec<Value>,
    status: &'static str,
    contains: bool,
    disagree: bool,
    head: u64,
    calls: Mutex<Vec<(String,String,Value)>>,
}
#[async_trait::async_trait]
impl RpcTransport for FillRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value,String> {
        self.calls.lock().unwrap().push((url.to_owned(),method.to_owned(),params.clone()));
        let result = match method {
            "eth_blockNumber" => json!(format!("0x{:x}", self.head)),
            "eth_getBlockByNumber" => {
                let n = u64::from_str_radix(params[0].as_str().unwrap().trim_start_matches("0x"),16).unwrap();
                json!({"number":format!("0x{n:x}"),"hash":format!("0x{}", "a".repeat(64)),
                    "timestamp":format!("0x{:x}", n*10)})
            }
            "eth_getLogs" => {
                let address = params[0]["address"].as_str().unwrap();
                if self.disagree && url == "https://rpc-b" { json!([]) }
                else {
                    // A real node filters by the queried address; returning the
                    // same logs for every exchange would let a fixture pass a
                    // check it should fail.
                    let matching = self.logs.iter()
                        .filter(|log| log["address"].as_str()
                            .is_some_and(|value| value.eq_ignore_ascii_case(address)))
                        .cloned().collect::<Vec<_>>();
                    json!(matching)
                }
            }
            "eth_getTransactionReceipt" => {
                let tx = params[0].as_str().unwrap();
                let log = self.logs.iter()
                    .find(|log| log["transactionHash"].as_str() == Some(tx))
                    .ok_or_else(|| "unexpected receipt query".to_owned())?;
                fill_receipt(log, self.status, self.contains)
            }
            other => panic!("unexpected RPC method {other}"),
        };
        Ok(json!({"jsonrpc":"2.0","id":1,"result":result}))
    }
}

fn filled_rpc() -> FillRpc {
    FillRpc {
        logs: vec![
            fill_log(EXCHANGES[0], 123456, 3_240_000, 6_000_000, &format!("0x{}", "1".repeat(64)), 0, 0),
            fill_log(EXCHANGES[0], 123456, 108_000, 200_000, &format!("0x{}", "2".repeat(64)), 1, 0),
        ],
        status: "0x1", contains: true, disagree: false, head: 256,
        calls: Mutex::new(Vec::new()),
    }
}

async fn fill_scan(fake: FillRpc) -> (Result<FillProof,String>, Arc<FillRpc>) {
    let fake = Arc::new(fake);
    let rpc = Rpc { transport: fake.clone(), endpoints: vec!["https://rpc-a".into(),"https://rpc-b".into()] };
    let outcome = rpc.prove_fills(FillScanRequest {
        order_hash:&order_hash(), maker:&maker_address(), token:"123456", start:10, end:11,
        submitted:Utc.timestamp_opt(100,0).unwrap(), settled:Utc.timestamp_opt(110,0).unwrap(),
        limit_price:Decimal::new(54,2),
    }).await;
    (outcome, fake)
}

#[tokio::test]
async fn positive_fill_sums_exact_amounts_from_agreeing_nodes() {
    let (result,_) = fill_scan(filled_rpc()).await;
    let proof = result.expect("two agreeing nodes with successful receipts must yield a fill proof");
    assert_eq!(proof.fills().len(), 2);
    assert_eq!(proof.shares(), Decimal::new(62, 1));
    assert_eq!(proof.usdc(), Decimal::new(3348, 3));
    assert_eq!(proof.order_hash(), order_hash());
    assert_eq!(proof.maker(), maker_address());
}

#[tokio::test]
async fn every_incomplete_or_contradictory_fill_scan_refuses() {
    let cases: Vec<(&str, FillRpc)> = vec![
        ("zero logs", FillRpc { logs: vec![], ..filled_rpc() }),
        ("nodes disagree", FillRpc { disagree: true, ..filled_rpc() }),
        ("reverted receipt", FillRpc { status: "0x0", ..filled_rpc() }),
        ("receipt without the log", FillRpc { contains: false, ..filled_rpc() }),
        ("insufficient finality", FillRpc { head: 12, ..filled_rpc() }),
        ("fill worse than the limit",
            FillRpc { logs: vec![fill_log(EXCHANGES[0],123456,3_300_000,6_000_000,
                &format!("0x{}","1".repeat(64)),0,0)], ..filled_rpc() }),
        ("a SELL", FillRpc { logs: vec![fill_log(EXCHANGES[0],123456,3_240_000,6_000_000,
            &format!("0x{}","1".repeat(64)),0,1)], ..filled_rpc() }),
    ];
    for (label, fake) in cases {
        let (result,_) = fill_scan(fake).await;
        assert!(result.is_err(), "{label} must refuse, not become a fill");
    }
}

#[tokio::test]
async fn a_fill_for_another_maker_is_refused() {
    let mut fake = filled_rpc();
    fake.logs = vec![fill_log(EXCHANGES[0],123456,3_240_000,6_000_000,&format!("0x{}","1".repeat(64)),0,0)];
    fake.logs[0]["topics"][2] = json!(format!("0x{}", "9".repeat(64)));
    let (result,_) = fill_scan(fake).await;
    assert!(result.unwrap_err().contains("this order and maker"));
}

#[tokio::test]
async fn a_single_endpoint_can_never_produce_a_fill_proof() {
    assert!(Rpc::new(vec!["https://rpc-a".into()]).is_err());
    assert!(Rpc::new(vec!["https://rpc-a".into(),"https://rpc-a".into()]).is_err());
}

#[tokio::test]
async fn rpc_http_failure_retains_status_without_exposing_endpoint_or_body() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/private-key", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = [0; 4096];
        let _ = socket.read(&mut request).unwrap();
        socket.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 11\r\nConnection: close\r\n\r\nsecret-body").unwrap();
    });
    let transport = HttpTransport(reqwest::Client::new());
    let error = transport.call(&url, "eth_getTransactionReceipt", json!([])).await.unwrap_err();
    server.join().unwrap();
    assert!(error.contains("HTTP 403"), "{error}");
    assert!(!error.contains("private-key"));
    assert!(!error.contains("secret-body"));
}

#[tokio::test]
async fn rpc_read_retries_rate_limit_but_remains_bounded() {
    use std::io::{Read, Write};
    for succeeds in [true, false] {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server_stop = stop.clone();
        let server = std::thread::spawn(move || {
            let mut count = 0;
            while !server_stop.load(std::sync::atomic::Ordering::SeqCst) {
                let Ok((mut socket, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                };
                // Accepted sockets can inherit the listener nonblocking mode on macOS.
                socket.set_nonblocking(false).unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                let mut request = [0; 4096];
                let _ = socket.read(&mut request).unwrap();
                count += 1;
                let (status, body) = if succeeds && count == 2 {
                    ("200 OK", r#"{"jsonrpc":"2.0","id":1,"result":{"status":"0x1"}}"#)
                } else { ("429 Too Many Requests", "{}") };
                write!(socket, "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
            count
        });
        let transport = HttpTransport(reqwest::Client::new());
        let started = std::time::Instant::now();
        let result = transport.call(&url, "eth_getTransactionReceipt", json!([])).await;
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let count = server.join().unwrap();
        if succeeds {
            assert!(result.is_ok(), "{result:?}");
            assert_eq!(count, 2);
            assert!(started.elapsed() >= Duration::from_secs(1));
        } else {
            assert!(result.unwrap_err().contains("HTTP 429"));
            assert_eq!(count, 3);
        }
    }
}
