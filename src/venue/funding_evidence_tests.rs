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
                } else if data == selector("getCollateral()") {
                    json!(address_topic(&binding().collateral)?)
                } else if data.starts_with(&selector("allowance(address,address)")) {
                    json!(if self.failure == "allowance" {
                        format!("0x{:064x}", 0)
                    } else {
                        format!("0x{}", "f".repeat(64))
                    })
                } else if data.starts_with(&selector("balanceOf(address)")) {
                    let cash = if (self.failure == "missing-transfer" && hash == format!("0x{:064x}", 102))
                        || (self.failure == "after-anchor" && hash == format!("0x{:064x}", 103)) {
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

fn envelope(side:&str)->PreparedOrderEnvelope {
    let raw=json!({"order":{"salt":42,"maker":binding().holder,"signer":binding().signer,"tokenId":"900001",
        "makerAmount":if side=="BUY" {"28000000"} else {"56000000"},"takerAmount":if side=="BUY" {"56000000"} else {"28000000"},"side":side,
        "signatureType":0,"signature":format!("0x{}{}1b","1".repeat(64),"2".repeat(64)),"expiration":"0","timestamp":"1700000000",
        "metadata":format!("0x{}","0".repeat(64)),"builder":format!("0x{}","0".repeat(64))},
        "orderType":"FAK","owner":"550e8400-e29b-41d4-a716-446655440000","postOnly":false});
    let signed=crate::venue::signed_order::reconstruct_signed_order(&raw.to_string()).unwrap();
    let config=polymarket_client_sdk_v2::contract_config(137,false).unwrap();
    let hash=crate::venue::order_hash::expected_order_id(&signed.payload,&crate::venue::order_hash::ExchangeAddresses{v1:config.exchange,v2:config.exchange_v2},137).unwrap();
    PreparedOrderEnvelope{token_id:"900001".into(),side:side.into(),price:"0.5".into(),size:"56".into(),buy_budget_usdc:(side=="BUY").then(||"28".into()),buy_shares_exact:true,salt:42,order_type:"FAK".into(),expires_at:None,post_only:false,expected_taker_order_id:format!("{hash:#x}"),signed_order_json:raw.to_string()}
}
#[test]
fn funding_proof_rejects_unsigned_tif_and_expiry_metadata() {
    let original=envelope("BUY");
    verify_envelope_binding(&original,&binding()).unwrap();
    let mut changed=original.clone();changed.order_type="GTD".into();changed.post_only=true;changed.expires_at=Some(chrono::Utc::now().to_rfc3339());
    assert!(verify_envelope_binding(&changed,&binding()).is_err());
    let mut changed=original;changed.price="0.9".into();
    assert!(verify_envelope_binding(&changed,&binding()).is_err());
}
