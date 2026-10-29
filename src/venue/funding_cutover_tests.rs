use super::*;

struct ClosedVenue { env: PreparedOrderEnvelope }
#[async_trait::async_trait]
impl CashOrderReader for ClosedVenue {
    async fn cash_order(&self, _: &FundingBinding, _: &PreparedOrderEnvelope) -> Result<CashOrderObservation, String> {
        let order = serde_json::from_value(json!({
            "id":self.env.expected_taker_order_id,"status":"MATCHED","owner":"00000000-0000-0000-0000-000000000001",
            "maker_address":binding().holder,"market":format!("0x{}","0".repeat(64)),"asset_id":"900001","side":self.env.side,
            "original_size":"56","size_matched":"56","price":"0.5","associate_trades":["synthetic-trade"],
            "outcome":"YES","created_at":1700000000,"expiration":"0","order_type":"FAK"
        })).unwrap();
        let trade = serde_json::from_value(json!({
            "id":"synthetic-trade","taker_order_id":self.env.expected_taker_order_id,
            "market":format!("0x{}","0".repeat(64)),"asset_id":"900001","side":self.env.side,
            "size":"56","fee_rate_bps":"0","price":"0.5","status":"CONFIRMED","match_time":"1700000000","last_update":"1700000000",
            "outcome":"YES","bucket_index":0,"owner":"00000000-0000-0000-0000-000000000001","maker_address":binding().holder,
            "maker_orders":[],"transaction_hash":format!("0x{:064x}",500),"trader_side":"TAKER"
        })).unwrap();
        Ok(CashOrderObservation { order, trades: vec![trade] })
    }
}
struct DirectRpc { inner: SettlementRpc }
#[async_trait::async_trait]
impl RpcTransport for DirectRpc {
    async fn call(&self, url:&str, method:&str, params:Value)->Result<Value,String> {
        assert_ne!(method,"eth_getLogs","cutover uses exact receipts, never a historical block scan");
        if method=="eth_getBlockByNumber" && matches!(params[0].as_str(),Some("latest"|"finalized")) {
            return Ok(json!({"jsonrpc":"2.0","id":1,"result":{"number":"0x12c","hash":format!("0x{:064x}",300),"timestamp":format!("0x{:x}",self.inner.base.now)}}));
        }
        self.inner.call(url,method,params).await
    }
}
#[tokio::test]
async fn cutover_proves_settled_cash_from_exact_receipts_without_log_scanning() {
    for side in ["BUY","SELL"] {
        let now=chrono::Utc::now().timestamp();
        let env=envelope(side);
        let rpc=Rpc { transport:Arc::new(DirectRpc { inner:SettlementRpc { base:FakeRpc { failure:"",now },env:env.clone(),bad_transfer:false,wrong_exchange:false,fill_amounts:None }}),endpoints:vec!["https://synthetic-a".into(),"https://synthetic-b".into()] };
        let anchor=Anchor { number:102,hash:format!("0x{:064x}",102),timestamp_ms:(now-5)*1000 };
        let proof=rpc.prove_closed_order_cash(&binding(),&env,&anchor,&ClosedVenue { env:env.clone() }).await.unwrap();
        assert_eq!(proof.shares(),Decimal::from(56));
        assert_eq!(proof.principal(),Decimal::from(28));
        assert_eq!(proof.fee(),Decimal::new(5,1));
        assert_eq!(proof.cash_delta(),if side=="BUY" { Decimal::new(-285,1) }else{Decimal::new(275,1)});
        assert_eq!(proof.anchor(),&anchor);
    }
}
