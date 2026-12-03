use crate::venue::gtd_chain_evidence::{Rpc, RpcTransport, EXCHANGES, TOPIC};
use serde_json::{json, Value};
use std::sync::Arc;
fn h(byte: u8) -> String {
    format!("0x{}", format!("{byte:02x}").repeat(32))
}
fn wallet() -> String {
    format!("0x{}", "ab".repeat(20))
}
fn log(exchange: &str, index: u64, side: u64) -> Value {
    let data = format!(
        "0x{side:064x}{:064x}{:064x}{:064x}{:064x}{:064x}{:064x}",
        980001, 10_000_000, 20_000_000, 100_000, 0, 0
    );
    json!({"address":exchange,"transactionHash":h(1),"blockHash":h(2),"blockNumber":"0x10","logIndex":format!("0x{index:x}"),"removed":false,
        "topics":[TOPIC,h(3),format!("0x{}{}","0".repeat(24),"ab".repeat(20)),h(4)],"data":data})
}
struct Fake {
    fault: &'static str,
}
#[async_trait::async_trait]
impl RpcTransport for Fake {
    async fn call(&self, url: &str, method: &str, _params: Value) -> Result<Value, String> {
        let mut receipt = json!({"status":"0x1","transactionHash":h(1),"blockHash":h(2),"blockNumber":"0x10","logs":[log(EXCHANGES[0],0,0),log(EXCHANGES[1],1,0)]});
        match self.fault {
            "failed" => receipt["status"] = json!("0x0"),
            "wrong-tx" => receipt["transactionHash"] = json!(h(9)),
            "wrong-log-tx" => receipt["logs"][0]["transactionHash"] = json!(h(9)),
            "removed" => receipt["logs"][0]["removed"] = json!(true),
            "duplicate" => receipt["logs"][1] = receipt["logs"][0].clone(),
            "bad-abi" => receipt["logs"][0]["data"] = json!("0x1234"),
            "disagree" if url.ends_with('b') => receipt["logs"] = json!([log(EXCHANGES[0], 0, 0)]),
            "null" => receipt = Value::Null,
            _ => {}
        }
        let value = match method {
            "eth_chainId" => json!(if self.fault == "wrong-chain" {
                "0x1"
            } else {
                "0x89"
            }),
            "eth_getTransactionReceipt" => receipt,
            "eth_getBlockByNumber" => {
                json!({"number":"0x10","hash":if self.fault=="reorg" {h(9)} else {h(2)},"transactions":[h(1)]})
            }
            _ => panic!("unexpected method {method}"),
        };
        Ok(json!({"jsonrpc":"2.0","id":1,"result":value}))
    }
}
fn rpc(fault: &'static str) -> Rpc {
    Rpc {
        transport: Arc::new(Fake { fault }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    }
}
#[tokio::test]
async fn verifies_both_exchanges_and_keeps_same_order_partial_fill_logs() {
    let p = rpc("")
        .prove_signal_group(&h(1), &wallet(), "980001", "BUY")
        .await
        .unwrap();
    assert_eq!(p.members.len(), 2);
    assert_eq!(p.members[0].order_hash, p.members[1].order_hash);
    assert_eq!(
        (
            &p.members[0].shares,
            &p.members[0].principal,
            &p.members[0].fee
        ),
        (&"20".into(), &"10".into(), &"0.1".into())
    );
}
#[tokio::test]
async fn refuses_failed_inconsistent_or_unbound_receipts() {
    for f in [
        "failed",
        "wrong-tx",
        "wrong-log-tx",
        "removed",
        "duplicate",
        "bad-abi",
        "disagree",
        "null",
        "wrong-chain",
        "reorg",
    ] {
        assert!(
            rpc(f)
                .prove_signal_group(&h(1), &wallet(), "980001", "BUY")
                .await
                .is_err(),
            "fault {f}"
        );
    }
}

#[tokio::test]
async fn sell_receipt_decodes_shares_principal_and_fee_in_the_correct_direction() {
    struct Sell;
    #[async_trait::async_trait]
    impl RpcTransport for Sell {
        async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
            let mut v = Fake { fault: "" }.call(url, method, params).await?;
            if method == "eth_getTransactionReceipt" {
                v["result"]["logs"] = json!([log(EXCHANGES[1], 0, 1)]);
            }
            Ok(v)
        }
    }
    let r = Rpc {
        transport: Arc::new(Sell),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    let p = r
        .prove_signal_group(&h(1), &wallet(), "980001", "SELL")
        .await
        .unwrap();
    assert_eq!(
        (
            &p.members[0].shares,
            &p.members[0].principal,
            &p.members[0].fee
        ),
        (&"10".into(), &"20".into(), &"0.1".into())
    );
}

/// V2-market fills settle on Exchange V3. Its `OrderFilled` ABI is the same,
/// so the leader's V3 log is a group member like a V2-exchange log. The V3
/// taker topic of a taker fill is the exchange itself; only the maker binds.
#[tokio::test]
async fn an_exchange_v3_receipt_log_is_a_group_member() {
    use crate::venue::gtd_chain_evidence::EXCHANGE_V3;
    struct V3;
    #[async_trait::async_trait]
    impl RpcTransport for V3 {
        async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
            let mut v = Fake { fault: "" }.call(url, method, params).await?;
            if method == "eth_getTransactionReceipt" {
                let mut member = log(EXCHANGE_V3, 0, 0);
                member["topics"][3] = json!(format!("0x{}{}", "0".repeat(24), &EXCHANGE_V3[2..]));
                // An unrelated exchange log in the same receipt is ignored.
                let mut other = log(EXCHANGE_V3, 1, 0);
                other["topics"][2] = json!(format!("0x{}{}", "0".repeat(24), "cd".repeat(20)));
                v["result"]["logs"] = json!([member, other]);
            }
            Ok(v)
        }
    }
    let r = Rpc {
        transport: Arc::new(V3),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    let p = r
        .prove_signal_group(&h(1), &wallet(), "980001", "BUY")
        .await
        .unwrap();
    assert_eq!(p.members.len(), 1);
    assert_eq!(p.members[0].exchange, EXCHANGE_V3);
    assert_eq!(
        (&p.members[0].shares, &p.members[0].principal),
        (&"20".into(), &"10".into())
    );
}
