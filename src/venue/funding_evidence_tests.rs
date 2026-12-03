use super::*;
use crate::venue::gtd_chain_evidence::RpcTransport;
use std::sync::Arc;

fn binding() -> FundingBinding {
    FundingBinding {
        chain_id: 137,
        signer: format!("0x{}", "a".repeat(40)),
        holder: format!("0x{}", "a".repeat(40)),
        signature_type: "eoa".into(),
        collateral: format!("0x{}", "b".repeat(40)),
        history_start_block: 100,
    }
}
fn request() -> ReconciliationRequest {
    ReconciliationRequest {
        account_id: 1,
        epoch: 0,
        revision: 0,
        binding: binding(),
        previous_anchor: None,
        obligations: vec![],
        tracked_positions: BTreeMap::new(),
        inventory_digest: String::new(),
        cash_cutover: false,
        cutover_fees: BTreeMap::new(),
    }
}
struct QuietVenue;
#[async_trait::async_trait]
impl FundingVenueAudit for QuietVenue {
    async fn audit_quiescent(
        &self,
        _: &ReconciliationRequest,
    ) -> Result<(Decimal, Decimal), String> {
        Ok((Decimal::from(1000), Decimal::from(1000)))
    }
}
struct FakeRpc {
    failure: &'static str,
    now: i64,
}
#[async_trait::async_trait]
impl RpcTransport for FakeRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        let result = match method {
            "eth_chainId" => json!(if self.failure == "wrong-chain" {
                "0x1"
            } else {
                "0x89"
            }),
            "eth_getBlockByNumber" => {
                let n = match params[0].as_str().unwrap() {
                    "finalized" => 102,
                    "latest" => 103,
                    _ => hex(&params[0])?,
                };
                let hash = if self.failure == "fork" && url.ends_with('b') {
                    format!("0x{:064x}", n + 1000)
                } else {
                    format!("0x{n:064x}")
                };
                json!({"number":format!("0x{n:x}"),"hash":hash,"timestamp":format!("0x{:x}",self.now-5+(n as i64-102)*2)})
            }
            "eth_call" => {
                assert_eq!(
                    params[1]["requireCanonical"], true,
                    "never downgrade EIP-1898"
                );
                let hash = params[1]["blockHash"].as_str().expect("hash-pinned call");
                if hash == format!("0x{}", "0".repeat(64)) && self.failure != "ignored-hash" {
                    return Err("unknown block".into());
                }
                if self.failure == "unsupported-hash" {
                    return Err("block hash unsupported".into());
                }
                let data = params[0]["data"].as_str().unwrap();
                if data == selector("decimals()") {
                    json!("0x6")
                } else if data
                    == selector(crate::venue::gtd_chain_evidence::collateral_getter(
                        params[0]["to"].as_str().unwrap(),
                    ))
                {
                    // Exchange V3 answers only `COLLATERAL_TOKEN()`, the V2
                    // exchanges only `getCollateral()`.
                    json!(address_topic(&binding().collateral)?)
                } else if data.starts_with(&selector("allowance(address,address)")) {
                    json!(if self.failure == "allowance" {
                        format!("0x{:064x}", 0)
                    } else {
                        format!("0x{}", "f".repeat(64))
                    })
                } else if data.starts_with(&selector("balanceOf(address)")) {
                    let cash = if (self.failure == "missing-transfer"
                        && hash == format!("0x{:064x}", 102))
                        || (self.failure == "after-anchor" && hash == format!("0x{:064x}", 103))
                    {
                        90_000_000
                    } else {
                        100_000_000
                    };
                    json!(format!("0x{cash:064x}"))
                } else {
                    return Err("unexpected call".into());
                }
            }
            "eth_getLogs" => {
                if self.failure == "logs-error" {
                    return Err("provider rate limit".into());
                }
                json!([])
            }
            _ => return Err(format!("unexpected RPC {method}")),
        };
        Ok(json!({"jsonrpc":"2.0","id":1,"result":result}))
    }
}
fn rpc(failure: &'static str) -> Rpc {
    Rpc {
        transport: Arc::new(FakeRpc {
            failure,
            now: chrono::Utc::now().timestamp(),
        }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    }
}
#[tokio::test]
async fn agreeing_finalized_hash_pinned_reads_can_prove_an_initial_baseline() {
    let proof = rpc("").prove_funding(request(), &QuietVenue).await.unwrap();
    assert_eq!(proof.balance().unwrap(), Decimal::from(100));
    assert_eq!(proof.anchor().number, 102);
}
#[tokio::test]
async fn rpc_errors_forks_missing_transfers_and_post_anchor_changes_refuse_rebase() {
    for failure in [
        "wrong-chain",
        "unsupported-hash",
        "fork",
        "allowance",
        "missing-transfer",
        "after-anchor",
        "logs-error",
    ] {
        assert!(
            rpc(failure)
                .prove_funding(request(), &QuietVenue)
                .await
                .is_err(),
            "{failure}"
        );
    }
}
#[tokio::test]
async fn an_endpoint_ignoring_block_hash_cannot_prove_a_baseline() {
    assert!(rpc("ignored-hash")
        .prove_funding(request(), &QuietVenue)
        .await
        .is_err());
}

fn envelope(side: &str) -> PreparedOrderEnvelope {
    let raw = json!({"order":{"salt":42,"maker":binding().holder,"signer":binding().signer,"tokenId":"900001",
        "makerAmount":if side=="BUY" {"28000000"} else {"56000000"},"takerAmount":if side=="BUY" {"56000000"} else {"28000000"},"side":side,
        "signatureType":0,"signature":format!("0x{}{}1b","1".repeat(64),"2".repeat(64)),"expiration":"0","timestamp":"1700000000",
        "metadata":format!("0x{}","0".repeat(64)),"builder":format!("0x{}","0".repeat(64))},
        "orderType":"FAK","owner":"550e8400-e29b-41d4-a716-446655440000","postOnly":false});
    let signed = crate::venue::signed_order::reconstruct_signed_order(&raw.to_string()).unwrap();
    let config = polymarket_client_sdk_v2::contract_config(137, false).unwrap();
    let hash = crate::venue::order_hash::expected_order_id(
        &signed.payload,
        &crate::venue::order_hash::ExchangeAddresses::from_config(config),
        137,
    )
    .unwrap();
    PreparedOrderEnvelope {
        token_id: "900001".into(),
        side: side.into(),
        price: "0.5".into(),
        size: "56".into(),
        buy_budget_usdc: (side == "BUY").then(|| "28".into()),
        buy_shares_exact: true,
        salt: 42,
        order_type: "FAK".into(),
        expires_at: None,
        post_only: false,
        expected_taker_order_id: format!("{hash:#x}"),
        signed_order_json: raw.to_string(),
    }
}
/// A V2-market position order has the same wire JSON; only its EIP-712
/// domain (version "3", Exchange V3) differs. The persisted order ID decides
/// which exchange settles it, and a mismatched ID is still refused.
#[test]
fn funding_binding_names_exchange_v3_for_a_v3_signed_order() {
    let v2 = envelope("BUY");
    let v2_exchange = verify_envelope_binding(&v2, &binding()).unwrap().exchange;
    assert_eq!(v2_exchange, crate::venue::gtd_chain_evidence::EXCHANGES[0]);

    let signed =
        crate::venue::signed_order::reconstruct_signed_order(&v2.signed_order_json).unwrap();
    let polymarket_client_sdk_v2::clob::types::OrderPayload::V2(payload) = &signed.payload else {
        panic!("wire orders reconstruct as V2 payloads");
    };
    let v3_payload = polymarket_client_sdk_v2::clob::types::OrderPayload::new_v3(
        payload.order.clone(),
        payload.expiration,
    );
    let config = polymarket_client_sdk_v2::contract_config(137, false).unwrap();
    let v3_hash = crate::venue::order_hash::expected_order_id(
        &v3_payload,
        &crate::venue::order_hash::ExchangeAddresses::from_config(config),
        137,
    )
    .unwrap();
    let mut v3 = v2.clone();
    v3.expected_taker_order_id = format!("{v3_hash:#x}");
    assert_eq!(
        verify_envelope_binding(&v3, &binding()).unwrap().exchange,
        crate::venue::gtd_chain_evidence::EXCHANGE_V3
    );

    let mut unknown = v2;
    unknown.expected_taker_order_id = format!("0x{}", "9".repeat(64));
    assert!(verify_envelope_binding(&unknown, &binding()).is_err());
}

#[test]
fn funding_proof_rejects_unsigned_tif_and_expiry_metadata() {
    let original = envelope("BUY");
    verify_envelope_binding(&original, &binding()).unwrap();
    let mut changed = original.clone();
    changed.order_type = "GTD".into();
    changed.post_only = true;
    changed.expires_at = Some(chrono::Utc::now().to_rfc3339());
    assert!(verify_envelope_binding(&changed, &binding()).is_err());
    let mut changed = original;
    changed.price = "0.9".into();
    assert!(verify_envelope_binding(&changed, &binding()).is_err());
}

struct SettlementRpc {
    base: FakeRpc,
    env: PreparedOrderEnvelope,
    bad_transfer: bool,
    wrong_exchange: bool,
    fill_amounts: Option<(u64, u64)>,
}
impl SettlementRpc {
    fn logs(&self) -> Vec<Value> {
        let buy = self.env.side == "BUY";
        let exchange = if self.wrong_exchange {
            EXCHANGES[1]
        } else {
            EXCHANGES[0]
        };
        let (shares, principal) = self.fill_amounts.unwrap_or((28_000_000, 14_000_000));
        let fill = |index: u64| {
            json!({"address":exchange,"topics":[TOPIC,self.env.expected_taker_order_id,address_topic(&binding().holder).unwrap(),format!("0x{}","d".repeat(64))],
            "data":format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}{:064x}{:064x}",if buy{0}else{1},900001,if buy{principal}else{shares},if buy{shares}else{principal},250_000,0,0),
            "transactionHash":format!("0x{:064x}",500),"blockHash":format!("0x{:064x}",101),"blockNumber":"0x65","logIndex":format!("0x{index:x}"),"removed":false})
        };
        let mut transfer = fill(3);
        transfer["address"] = json!(binding().collateral);
        let holder = address_topic(&binding().holder).unwrap();
        let other = address_topic(&format!("0x{}", "c".repeat(40))).unwrap();
        transfer["topics"] = if buy {
            json!([transfer_topic(), holder, other])
        } else {
            json!([transfer_topic(), other, holder])
        };
        let cash = if self.bad_transfer {
            28_000_000
        } else if buy {
            2 * principal + 500_000
        } else {
            2 * principal - 500_000
        };
        transfer["data"] = json!(format!("0x{cash:064x}"));
        vec![fill(1), fill(2), transfer]
    }
}
#[async_trait::async_trait]
impl RpcTransport for SettlementRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        let logs = self.logs();
        let result = match method {
            "eth_getLogs" => {
                let filter = &params[0];
                let found: Vec<_> = logs
                    .iter()
                    .filter(|log| {
                        log["address"] == filter["address"]
                            && log["topics"][0] == filter["topics"][0]
                            && filter["topics"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .enumerate()
                                .all(|(i, t)| t.is_null() || t == &log["topics"][i])
                    })
                    .cloned()
                    .collect();
                json!(found)
            }
            "eth_getTransactionReceipt" => {
                json!({"status":"0x1","transactionHash":format!("0x{:064x}",500),"blockHash":format!("0x{:064x}",101),"blockNumber":"0x65","logs":logs})
            }
            "eth_call"
                if params[0]["data"]
                    .as_str()
                    .unwrap()
                    .starts_with(&selector("balanceOf(address)"))
                    && params[1]["blockHash"] != format!("0x{}", "0".repeat(64)) =>
            {
                let initial = params[1]["blockHash"] == format!("0x{:064x}", 100);
                let balance = if initial {
                    100_000_000
                } else if self.env.side == "BUY" {
                    100_000_000
                        - (2 * self.fill_amounts.unwrap_or((28_000_000, 14_000_000)).1 + 500_000)
                } else {
                    100_000_000
                        + (2 * self.fill_amounts.unwrap_or((28_000_000, 14_000_000)).1 - 500_000)
                };
                json!(format!("0x{balance:064x}"))
            }
            _ => return self.base.call(url, method, params).await,
        };
        Ok(json!({"jsonrpc":"2.0","id":1,"result":result}))
    }
}
#[tokio::test]
async fn same_block_partial_buy_and_sell_use_exact_net_cash_and_order_membership() {
    for side in ["BUY", "SELL"] {
        for failure in ["", "transfer", "exchange"] {
            let env = envelope(side);
            let now = chrono::Utc::now().timestamp();
            let mut req = request();
            req.obligations.push(CashObligation {
                attempt_id: 1,
                intent_id: 1,
                envelope: env.clone(),
                filled_qty: "56".into(),
                debit: if side == "BUY" {
                    "28".into()
                } else {
                    "0".into()
                },
                submitted_ms: (now - 8) * 1000,
                mature_after_ms: (now - 8) * 1000,
            });
            let rpc = Rpc {
                transport: Arc::new(SettlementRpc {
                    base: FakeRpc { failure: "", now },
                    env,
                    bad_transfer: failure == "transfer",
                    wrong_exchange: failure == "exchange",
                    fill_amounts: None,
                }),
                endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
            };
            let result = rpc.prove_funding(req, &QuietVenue).await;
            if failure.is_empty() {
                let proof = result.unwrap();
                assert_eq!(proof.settlements().len(), 2);
                assert_eq!(
                    proof.balance().unwrap(),
                    if side == "BUY" {
                        Decimal::new(715, 1)
                    } else {
                        Decimal::new(1275, 1)
                    }
                );
                assert_eq!(
                    proof
                        .settlements()
                        .iter()
                        .map(|s| s.fee.parse::<Decimal>().unwrap())
                        .sum::<Decimal>(),
                    Decimal::new(5, 1)
                );
            } else {
                assert!(result.is_err(), "{side}: {failure}");
            }
        }
    }
}

fn rehash_envelope(env: &mut PreparedOrderEnvelope, raw: Value) {
    let signed = crate::venue::signed_order::reconstruct_signed_order(&raw.to_string()).unwrap();
    let config = polymarket_client_sdk_v2::contract_config(137, false).unwrap();
    let hash = crate::venue::order_hash::expected_order_id(
        &signed.payload,
        &crate::venue::order_hash::ExchangeAddresses::from_config(config),
        137,
    )
    .unwrap();
    env.expected_taker_order_id = format!("{hash:#x}");
    env.signed_order_json = raw.to_string();
}
fn budget_fak(target: &str) -> PreparedOrderEnvelope {
    let mut env = envelope("BUY");
    let mut raw: Value = serde_json::from_str(&env.signed_order_json).unwrap();
    // SDK market BUY with budget 5, limit .60, and .01 tick.
    raw["order"]["makerAmount"] = json!("5000000");
    raw["order"]["takerAmount"] = json!("8333300");
    rehash_envelope(&mut env, raw);
    env.price = "0.60".into();
    env.size = target.into();
    env.buy_budget_usdc = Some("5".into());
    env.buy_shares_exact = false;
    env
}
#[test]
fn funding_boundary_budget_fak_accepts_truncation_and_ratio_target() {
    for target in ["8.3333", "10"] {
        verify_envelope_binding(&budget_fak(target), &binding()).unwrap();
    }
}
#[test]
fn funding_boundary_budget_fak_rejects_changed_amounts_and_metadata() {
    for change in [
        "budget",
        "price",
        "shares",
        "principal",
        "hash",
        "exact",
        "missing",
        "zero",
    ] {
        let mut env = budget_fak("10");
        let mut raw: Value = serde_json::from_str(&env.signed_order_json).unwrap();
        match change {
            "budget" => env.buy_budget_usdc = Some("6".into()),
            "price" => env.price = "0.61".into(),
            "shares" => {
                raw["order"]["takerAmount"] = json!("8333200");
                rehash_envelope(&mut env, raw);
            }
            "principal" => {
                raw["order"]["makerAmount"] = json!("5000001");
                rehash_envelope(&mut env, raw);
            }
            "hash" => env.expected_taker_order_id = format!("0x{}", "e".repeat(64)),
            "exact" => env.buy_shares_exact = true,
            "missing" => env.buy_budget_usdc = None,
            "zero" => env.size = "0".into(),
            _ => unreachable!(),
        }
        assert!(
            verify_envelope_binding(&env, &binding()).is_err(),
            "{change}"
        );
    }
}
#[tokio::test]
async fn funding_boundary_budget_fak_settlements_use_signed_ratio() {
    for bad_price in [false, true] {
        let env = budget_fak("10");
        let now = chrono::Utc::now().timestamp();
        let mut req = request();
        req.obligations.push(CashObligation {
            attempt_id: 1,
            intent_id: 1,
            envelope: env.clone(),
            filled_qty: "8.3333".into(),
            debit: "5".into(),
            submitted_ms: (now - 8) * 1000,
            mature_after_ms: (now - 8) * 1000,
        });
        let rpc = Rpc {
            transport: Arc::new(SettlementRpc {
                base: FakeRpc { failure: "", now },
                env,
                bad_transfer: false,
                wrong_exchange: false,
                fill_amounts: Some((4_166_650, if bad_price { 2_500_100 } else { 2_500_000 })),
            }),
            endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
        };
        let result = rpc.prove_funding(req, &QuietVenue).await;
        if bad_price {
            assert!(result
                .err()
                .unwrap()
                .contains("settlement violates signed price"));
        } else {
            let proof = result.unwrap();
            assert_eq!(proof.balance().unwrap(), Decimal::new(945, 1));
            assert_eq!(proof.settlements().len(), 2);
        }
    }
}

#[tokio::test]
async fn funding_boundary_accepts_sdk_signed_budget_fak_for_all_ticks() {
    use alloy::signers::local::PrivateKeySigner;
    use polymarket_client_sdk_v2::{
        auth::{Credentials, Signer as _},
        clob::{
            types::{Amount, OrderType, Side, TickSize},
            Client, Config,
        },
        POLYGON,
    };
    use std::io::{Read, Write};
    // Only a local version endpoint; all order metadata is cached and no order is posted.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut headers = Vec::new();
        let mut byte = [0];
        while !headers.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            headers.push(byte[0]);
            assert!(headers.len() < 8192);
        }
        assert!(String::from_utf8(headers)
            .unwrap()
            .starts_with("GET /version "));
        let body = r#"{"version":2}"#;
        write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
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
    assert_eq!(client.version().await.unwrap(), 2);
    server.join().unwrap();
    let token = U256::from(900001);
    client.set_neg_risk(token, false);
    let mut account = binding();
    account.holder = format!("{:#x}", signer.address());
    account.signer = account.holder.clone();
    for tick in [
        TickSize::Tenth,
        TickSize::Hundredth,
        TickSize::HalfCent,
        TickSize::QuarterCent,
        TickSize::Thousandth,
        TickSize::TenThousandth,
    ] {
        client.set_tick_size(token, tick);
        let order = client
            .market_order()
            .token_id(token)
            .side(Side::Buy)
            .price(Decimal::new(6, 1))
            .amount(Amount::usdc(Decimal::from(5)).unwrap())
            .order_type(OrderType::FAK)
            .build()
            .await
            .unwrap();
        let signed = client.sign(&signer, order).await.unwrap();
        let mut env = budget_fak("10");
        rehash_envelope(&mut env, serde_json::to_value(signed).unwrap());
        verify_envelope_binding(&env, &account).unwrap();
    }
}

#[test]
fn funding_boundary_exact_share_fak_and_gtd_keep_strict_amount_binding() {
    for side in ["BUY", "SELL"] {
        for gtd in [false, true] {
            let mut env = envelope(side);
            if gtd {
                let expiry = chrono::DateTime::parse_from_rfc3339("2099-01-01T00:00:00Z").unwrap();
                let mut raw: Value = serde_json::from_str(&env.signed_order_json).unwrap();
                raw["orderType"] = json!("GTD");
                raw["postOnly"] = json!(true);
                raw["order"]["expiration"] = json!(expiry.timestamp().to_string());
                rehash_envelope(&mut env, raw);
                env.order_type = "GTD".into();
                env.post_only = true;
                env.expires_at = Some(expiry.to_rfc3339());
                // GTD does not use a budget-denominated market BUY.
                env.buy_shares_exact = false;
            }
            verify_envelope_binding(&env, &binding()).unwrap();
            let mut wrong_size = env.clone();
            wrong_size.size = "57".into();
            assert!(verify_envelope_binding(&wrong_size, &binding()).is_err());
            env.price = "0.51".into();
            assert!(verify_envelope_binding(&env, &binding()).is_err());
        }
    }
}

// A fresh finalized cash anchor, with an older completed order lifetime.
struct ZeroFundingRpc {
    base: FakeRpc,
    head: u64,
    env: PreparedOrderEnvelope,
    failure: &'static str,
}
impl ZeroFundingRpc {
    fn timestamp(&self, number: u64) -> i64 {
        self.base.now - 25 + (number as i64 - (self.head - 1) as i64) * 20
    }
}
#[async_trait::async_trait]
impl RpcTransport for ZeroFundingRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        let result = match method {
            "eth_blockNumber" => json!(format!("0x{:x}", self.head)),
            "eth_getBlockByNumber" => {
                let n = match params[0].as_str().unwrap() {
                    "finalized" => self.head - 1,
                    "latest" => self.head,
                    _ => hex(&params[0])?,
                };
                let hash_number =
                    if self.failure == "boundary-fork" && url.ends_with('b') && n == 201 {
                        n + 1000
                    } else {
                        n
                    };
                json!({"number":format!("0x{n:x}"),"hash":format!("0x{hash_number:064x}"),
                    "timestamp":format!("0x{:x}",self.timestamp(n))})
            }
            "eth_getLogs" => {
                let filter = &params[0];
                let topics = filter["topics"].as_array().unwrap();
                let exact = topics.len() == 2 && topics[0] == TOPIC;
                let control = topics.len() == 1 && topics[0] == TOPIC;
                if self.failure == "zero-rpc-error" && (exact || control) {
                    return Err("injected zero scan failure".into());
                }
                let target = exact
                    && matches!(
                        self.failure,
                        "hidden-target" | "post-submission-target" | "late-target"
                    );
                // Controls must exist inside the actual order lifetime, including narrow FAK windows.
                let event_block = if target && self.failure == "post-submission-target" {
                    250
                } else if target && self.failure == "late-target" {
                    6_000
                } else {
                    201
                };
                let first = hex(&filter["fromBlock"])?;
                let last = hex(&filter["toBlock"])?;
                if ((control && self.failure != "empty-control") || target)
                    && first <= event_block
                    && last >= event_block
                {
                    json!([{"address":filter["address"],"topics":[TOPIC,
                        if target {self.env.expected_taker_order_id.clone()} else {format!("0x{}","e".repeat(64))},
                        address_topic(&binding().holder)?,format!("0x{}","d".repeat(64))],
                        "data":format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}{:064x}{:064x}",0,900001,1,2,0,0,0),
                        "transactionHash":format!("0x{:064x}",500),"blockHash":format!("0x{event_block:064x}"),
                        "blockNumber":format!("0x{event_block:x}"),"logIndex":"0x1","removed":false}])
                } else {
                    json!([])
                }
            }
            _ => return self.base.call(url, method, params).await,
        };
        Ok(json!({"jsonrpc":"2.0","id":1,"result":result}))
    }
}
fn zero_funding_fixture(
    head: u64,
    side: &str,
    gtd: bool,
    failure: &'static str,
) -> (Rpc, ReconciliationRequest) {
    let now = chrono::Utc::now().timestamp();
    let mut fake = ZeroFundingRpc {
        base: FakeRpc { failure: "", now },
        head,
        env: envelope(side),
        failure,
    };
    let submitted = fake.timestamp(if gtd { 100 } else { 200 }) + 1;
    let settled = if gtd {
        fake.timestamp(if failure == "immature-lifetime" {
            head - 2
        } else {
            201
        })
    } else {
        submitted
    };
    if gtd {
        let expiry = chrono::DateTime::from_timestamp(
            settled - crate::copytrading::persistent::GTD_SETTLEMENT_MARGIN_MINUTES * 60,
            0,
        )
        .unwrap();
        assert!(expiry.timestamp() > submitted);
        let mut raw: Value = serde_json::from_str(&fake.env.signed_order_json).unwrap();
        raw["orderType"] = json!("GTD");
        raw["postOnly"] = json!(true);
        raw["order"]["expiration"] = json!(expiry.timestamp().to_string());
        rehash_envelope(&mut fake.env, raw);
        fake.env.order_type = "GTD".into();
        fake.env.post_only = true;
        fake.env.expires_at = Some(expiry.to_rfc3339());
        fake.env.buy_shares_exact = false;
    }
    let mut req = request();
    req.obligations.push(CashObligation {
        attempt_id: 1,
        intent_id: 1,
        envelope: fake.env.clone(),
        filled_qty: "0".into(),
        debit: "0".into(),
        submitted_ms: submitted * 1000,
        mature_after_ms: settled * 1000,
    });
    (
        Rpc {
            transport: Arc::new(fake),
            endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
        },
        req,
    )
}

#[tokio::test]
async fn zero_funding_proof_uses_mature_order_end_with_fresh_cash_anchor() {
    for head in [329, 401] {
        for (side, gtd) in [("BUY", true), ("SELL", true), ("BUY", false)] {
            let (rpc, req) = zero_funding_fixture(head, side, gtd, "");
            for _ in 0..2 {
                let proof = rpc.prove_funding(req.clone(), &QuietVenue).await.unwrap();
                assert_eq!(
                    proof.anchor().number,
                    head - 1,
                    "cash stays at fresh finalized anchor"
                );
                assert_eq!(proof.balance().unwrap(), Decimal::from(100));
                assert!(proof.proves_zero(1));
                assert!(proof.settlements().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn zero_funding_proof_keeps_finality_controls_and_error_barriers() {
    for (head, failure) in [
        (328, ""),
        (401, "immature-lifetime"),
        (401, "boundary-fork"),
        (401, "zero-rpc-error"),
        (401, "empty-control"),
        (401, "hidden-target"),
    ] {
        let (rpc, req) = zero_funding_fixture(head, "BUY", true, failure);
        assert!(
            rpc.prove_funding(req, &QuietVenue).await.is_err(),
            "{head}: {failure}"
        );
    }
}

/// `prove_funding` refuses a provider that ignores EIP-1898 blockHash state
/// requests, but `prove_funding_health` did not: a node could return latest
/// state while the health proof claims the adopted finalized anchor. The same
/// invalid-hash negative control must gate every hash-pinned balance read.
#[tokio::test]
async fn health_proof_requires_the_invalid_hash_negative_control() {
    let now = chrono::Utc::now().timestamp();
    let request = HealthRequest {
        account_id: 1,
        epoch: 0,
        revision: 0,
        binding: binding(),
        anchor: Anchor {
            number: 102,
            hash: format!("0x{:064x}", 102),
            timestamp_ms: (now - 5) * 1000,
        },
        minimum_balance: "1".into(),
        required_allowance: "1".into(),
    };
    struct HealthyReader;
    #[async_trait::async_trait]
    impl crate::venue::intl_clob::StrictTokenBalanceReader for HealthyReader {
        async fn position_for_token_strict(
            &self,
            _: &crate::venue::intl_clob::OutcomeTokenId,
        ) -> Result<Decimal, crate::venue::intl_clob::StrictPositionError> {
            unreachable!("health proof must not read token positions")
        }
    }
    #[async_trait::async_trait]
    impl crate::venue::intl_clob::StrictAccountBalanceReader for HealthyReader {
        async fn collateral_balance_strict(
            &self,
        ) -> Result<Decimal, crate::venue::intl_clob::StrictCollateralError> {
            Ok(Decimal::from(1000))
        }
        async fn collateral_allowance_strict(
            &self,
        ) -> Result<Decimal, crate::venue::intl_clob::StrictCollateralError> {
            Ok(Decimal::from(1000))
        }
    }
    let healthy = Rpc {
        transport: Arc::new(FakeRpc { failure: "", now }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    healthy
        .prove_funding_health(request.clone(), &HealthyReader)
        .await
        .expect("a hash-honouring provider must prove health");
    let ignoring = Rpc {
        transport: Arc::new(FakeRpc {
            failure: "ignored-hash",
            now,
        }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    let error = match ignoring.prove_funding_health(request, &HealthyReader).await {
        Ok(_) => panic!("a provider that ignores blockHash must be rejected"),
        Err(error) => error,
    };
    assert!(error.contains("ignores hash-pinned"), "{error}");
}

// Exercise the production ledger-to-proof path, not a hand-written maturity
// field: a zero FAK must cover post-submission settlement before retiring it.
async fn captured_zero_fak_fixture(
    head: u64,
    side: &str,
    failure: &'static str,
) -> (Rpc, ReconciliationRequest) {
    let (rpc, request) = zero_funding_fixture(head, side, false, failure);
    let obligation = &request.obligations[0];
    let path = std::env::temp_dir().join(format!(
        "fund03-{}-{}-{}-{head}-{side}.sqlite",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap(),
        failure,
    ));
    let pool = crate::copytrading::open_and_migrate(&path).await.unwrap();
    sqlx::query("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'synthetic',?,'eoa')")
        .bind(&request.binding.signer).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json) VALUES(1,'reconcile','synthetic audit',?)")
        .bind(serde_json::to_string(&request.binding).unwrap()).execute(&pool).await.unwrap();
    sqlx::raw_sql("INSERT INTO leader_config(id,label) VALUES(1,'synthetic');
        INSERT INTO leader_events(id,leader_id,canonical_event_key,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at)
        VALUES(1,1,'fund03-event','synthetic-condition','900001',0,'BUY','56','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z');
        INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status)
        VALUES(1,1,1,1,'900001','BUY','{}','synthetic',1,3,0,'rejected');")
        .execute(&pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET side=? WHERE id=1")
        .bind(side)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty,status,accounted_filled_qty,submission_started_at) VALUES(1,1,1,?,'56','finalized','0',?)")
        .bind(serde_json::to_string(&obligation.envelope).unwrap())
        .bind(chrono::DateTime::from_timestamp_millis(obligation.submitted_ms).unwrap().to_rfc3339())
        .execute(&pool).await.unwrap();
    let captured = crate::copytrading::shared_funding::capture_reconciliation(&pool, 1)
        .await
        .unwrap();
    pool.close().await;
    for suffix in ["", "-wal", "-shm", ".ready"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
    (rpc, captured)
}

#[tokio::test]
async fn fund03_zero_fak_covers_post_submission_events() {
    for side in ["BUY", "SELL"] {
        let (rpc, request) = captured_zero_fak_fixture(419, side, "post-submission-target").await;
        // The injected target is at block 250, after submission (block 200)
        // but before submission + 30 minutes (block 291). The old window
        // ended at block 201 and incorrectly proved absence in this scan.
        let error = rpc
            .prove_funding(request, &QuietVenue)
            .await
            .expect_err("a post-submission target must forbid the zero-fill proof");
        assert!(error.contains("no-fill forbidden"), "{side}: {error}");
    }
}

#[tokio::test]
async fn fund03_zero_fak_waits_for_the_extended_boundary_to_be_final() {
    for side in ["BUY", "SELL"] {
        for head in [250, 418] {
            let (rpc, request) = captured_zero_fak_fixture(head, side, "").await;
            assert!(
                rpc.prove_funding(request, &QuietVenue).await.is_err(),
                "{side}: head {head} cannot finalize the full settlement window"
            );
        }
        let (rpc, request) = captured_zero_fak_fixture(419, side, "").await;
        assert_eq!(
            request.obligations[0].mature_after_ms - request.obligations[0].submitted_ms,
            30 * 60_000
        );
        // Replaying a mature audit retains the older fixed absence endpoint
        // while cash uses the fresh finalized anchor.
        for _ in 0..2 {
            let proof = rpc
                .prove_funding(request.clone(), &QuietVenue)
                .await
                .unwrap();
            assert!(proof.proves_zero(1));
            assert_eq!(proof.anchor().number, 418);
            assert!(proof.settlements().is_empty());
        }
    }
}

struct HistoricalRpc {
    base: FakeRpc,
    head: u64,
    ranges: std::sync::Mutex<Vec<(u64, u64)>>,
}
#[async_trait::async_trait]
impl RpcTransport for HistoricalRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        if method == "eth_getBlockByNumber" {
            let n = match params[0].as_str().unwrap() {
                "finalized" => self.head,
                "latest" => self.head + 1,
                _ => hex(&params[0])?,
            };
            let time = self.base.now - 5 + (n as i64 - self.head as i64) * 2;
            return Ok(json!({"jsonrpc":"2.0","id":1,"result":{
                "number":format!("0x{n:x}"),"hash":format!("0x{n:064x}"),
                "timestamp":format!("0x{time:x}")}}));
        }
        if method == "eth_getLogs" {
            let first = hex(&params[0]["fromBlock"])?;
            let last = hex(&params[0]["toBlock"])?;
            assert!(last - first < 100, "RPC log batches must remain bounded");
            self.ranges.lock().unwrap().push((first, last));
        }
        self.base.call(url, method, params).await
    }
}
#[tokio::test]
async fn complete_history_crosses_cash_segments_without_skipping_the_opening_boundary() {
    let transport = Arc::new(HistoricalRpc {
        base: FakeRpc {
            failure: "",
            now: chrono::Utc::now().timestamp(),
        },
        head: 40_102,
        ranges: Default::default(),
    });
    let rpc = Rpc {
        transport: transport.clone(),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    let proof = rpc.prove_funding(request(), &QuietVenue).await.unwrap();
    assert_eq!(proof.balance().unwrap(), Decimal::from(100));
    assert_eq!(proof.anchor().number, 40_102);
    let ranges = transport.ranges.lock().unwrap();
    for block in 101..=40_102 {
        assert!(
            ranges
                .iter()
                .any(|(first, last)| *first <= block && block <= *last),
            "uncovered historical block {block}"
        );
    }
}

#[tokio::test]
async fn historical_zero_covers_a_long_order_lifetime_with_complete_controls() {
    let (base, mut req) = zero_funding_fixture(7_500, "BUY", true, "");
    let submitted = req.obligations[0].submitted_ms;
    let settled = submitted + 6_000 * 20_000;
    let expiry = chrono::DateTime::from_timestamp_millis(settled - 30 * 60_000).unwrap();
    let env = &mut req.obligations[0].envelope;
    let mut raw: Value = serde_json::from_str(&env.signed_order_json).unwrap();
    raw["order"]["expiration"] = json!(expiry.timestamp().to_string());
    rehash_envelope(env, raw);
    env.expires_at = Some(expiry.to_rfc3339());
    req.obligations[0].mature_after_ms = settled;
    let _ = base;
    for failure in ["", "late-target", "empty-control", "zero-rpc-error"] {
        let rpc = Rpc {
            transport: Arc::new(ZeroFundingRpc {
                base: FakeRpc {
                    failure: "",
                    now: chrono::Utc::now().timestamp(),
                },
                head: 7_500,
                env: req.obligations[0].envelope.clone(),
                failure,
            }),
            endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
        };
        let result = rpc.prove_funding(req.clone(), &QuietVenue).await;
        if failure.is_empty() {
            assert_eq!(result.unwrap().zero_fill_attempts(), &[1]);
        } else {
            assert!(
                result.is_err(),
                "{failure} must veto the whole zero-fill aggregate"
            );
        }
    }
}

#[derive(Default)]
struct TestProgress {
    saved: std::sync::Mutex<Vec<CashCheckpoint>>,
    fail_at: std::sync::Mutex<Option<u64>>,
}
#[async_trait::async_trait]
impl FundingProgress for TestProgress {
    async fn load(&self, _: &ReconciliationRequest) -> Result<Vec<CashCheckpoint>, String> {
        Ok(self.saved.lock().unwrap().clone())
    }
    async fn save(
        &self,
        _: &ReconciliationRequest,
        checkpoint: &CashCheckpoint,
    ) -> Result<(), String> {
        if *self.fail_at.lock().unwrap() == Some(checkpoint.start.number) {
            return Err("injected checkpoint interruption".into());
        }
        let mut saved = self.saved.lock().unwrap();
        if !saved.contains(checkpoint) {
            saved.push(checkpoint.clone());
        }
        Ok(())
    }
    async fn invalidate(&self, _: &ReconciliationRequest, from: u64) -> Result<(), String> {
        self.saved.lock().unwrap().retain(|c| c.start.number < from);
        Ok(())
    }
}
#[tokio::test]
async fn interrupted_cash_collection_retains_only_verified_progress_and_revalidates_it() {
    let transport = Arc::new(HistoricalRpc {
        base: FakeRpc {
            failure: "",
            now: chrono::Utc::now().timestamp(),
        },
        head: 40_102,
        ranges: Default::default(),
    });
    let rpc = Rpc {
        transport,
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    let progress = TestProgress::default();
    *progress.fail_at.lock().unwrap() = Some(20_100);
    assert!(rpc
        .prove_funding_with_progress(request(), &QuietVenue, &progress)
        .await
        .is_err());
    assert_eq!(progress.saved.lock().unwrap().len(), 1);
    *progress.fail_at.lock().unwrap() = None;
    let proof = rpc
        .prove_funding_with_progress(request(), &QuietVenue, &progress)
        .await
        .unwrap();
    assert_eq!(proof.anchor().number, 40_102);
    assert_eq!(progress.saved.lock().unwrap().len(), 3);
    progress.saved.lock().unwrap()[0].evidence_digest = "synthetic-corrupt-progress".into();
    assert!(
        rpc.prove_funding_with_progress(request(), &QuietVenue, &progress)
            .await
            .is_err(),
        "saved progress must be independently revalidated, never imported as authority"
    );
    assert!(
        progress.saved.lock().unwrap().is_empty(),
        "invalidate descendants of a corrupt segment"
    );
}

struct DiscontinuousCashRpc {
    base: HistoricalRpc,
    reads: std::sync::Mutex<BTreeMap<String, u64>>,
}
#[async_trait::async_trait]
impl RpcTransport for DiscontinuousCashRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        if method == "eth_call"
            && params[0]["data"]
                .as_str()
                .unwrap()
                .starts_with(&selector("balanceOf(address)"))
        {
            let number = u64::from_str_radix(
                params[1]["blockHash"]
                    .as_str()
                    .unwrap()
                    .trim_start_matches("0x"),
                16,
            )
            .unwrap();
            if number >= 20_100 {
                let mut reads = self.reads.lock().unwrap();
                let count = reads.entry(url.to_owned()).or_default();
                if number == 20_100 {
                    *count += 1;
                }
                let value = if number == 20_100 && *count == 1 {
                    100_000_000u64
                } else {
                    90_000_000
                };
                return Ok(json!({"jsonrpc":"2.0","id":1,"result":format!("0x{value:064x}")}));
            }
        }
        self.base.call(url, method, params).await
    }
}
#[tokio::test]
async fn cash_segments_must_share_the_exact_same_boundary_balance() {
    let rpc = Rpc {
        transport: Arc::new(DiscontinuousCashRpc {
            base: HistoricalRpc {
                base: FakeRpc {
                    failure: "",
                    now: chrono::Utc::now().timestamp(),
                },
                head: 40_102,
                ranges: Default::default(),
            },
            reads: Default::default(),
        }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    assert!(
        rpc.prove_funding(request(), &QuietVenue).await.is_err(),
        "a checkpoint cannot bridge different cash values for the same canonical block"
    );
}

#[tokio::test]
async fn malformed_checkpoint_chain_is_invalidated_without_becoming_authority() {
    let rpc = Rpc {
        transport: Arc::new(HistoricalRpc {
            base: FakeRpc {
                failure: "",
                now: chrono::Utc::now().timestamp(),
            },
            head: 40_102,
            ranges: Default::default(),
        }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    let progress = TestProgress::default();
    rpc.prove_funding_with_progress(request(), &QuietVenue, &progress)
        .await
        .unwrap();
    progress.saved.lock().unwrap()[0].end.hash = format!("0x{}", "f".repeat(64));
    assert!(rpc
        .prove_funding_with_progress(request(), &QuietVenue, &progress)
        .await
        .is_err());
    assert!(
        progress.saved.lock().unwrap().is_empty(),
        "invalidate malformed manifest and descendants before retry"
    );
    assert!(rpc
        .prove_funding_with_progress(request(), &QuietVenue, &progress)
        .await
        .is_ok());
}

#[path = "funding_history_tests.rs"]
mod historical_cases;

#[cfg(test)]
#[path = "funding_cutover_tests.rs"]
mod cutover_cases;

#[async_trait::async_trait]
impl CashOrderReader for QuietVenue {
    async fn cash_order(
        &self,
        _: &FundingBinding,
        _: &PreparedOrderEnvelope,
    ) -> Result<CashOrderObservation, String> {
        Err("no exact orders in legacy quiet fixture".into())
    }
}
