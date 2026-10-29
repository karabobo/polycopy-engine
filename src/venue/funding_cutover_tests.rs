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

struct ChangedVenue { base:ClosedVenue, failure:&'static str }
#[async_trait::async_trait]
impl CashOrderReader for ChangedVenue {
    async fn cash_order(&self,b:&FundingBinding,e:&PreparedOrderEnvelope)->Result<CashOrderObservation,String> {
        let mut v=self.base.cash_order(b,e).await?;
        match self.failure {
            "expiry"=>v.order.expiration=chrono::DateTime::from_timestamp(1700000001,0).unwrap(),
            "pending"=>v.trades[0].status=serde_json::from_value(json!("MINED")).unwrap(),
            "failed"=>v.trades[0].status=serde_json::from_value(json!("FAILED")).unwrap(),
            "missing"=>v.trades.clear(),
            "unrelated"=>v.order.id="unrelated".into(),
            "open"=>v.order.status=serde_json::from_value(json!("LIVE")).unwrap(),
            "zero"=>{v.order.size_matched=Decimal::ZERO;v.order.associate_trades.clear();v.trades.clear();},
            "duplicate"=>v.trades.push(v.trades[0].clone()),
            "conflict"=>{let mut t=v.trades[0].clone();t.size=Decimal::ONE;v.trades.push(t);},
            _=>{}
        }
        Ok(v)
    }
}
fn direct_rpc(env:&PreparedOrderEnvelope,now:i64)->Rpc {
    Rpc { transport:Arc::new(DirectRpc {inner:SettlementRpc{base:FakeRpc{failure:"",now},env:env.clone(),bad_transfer:false,wrong_exchange:false,fill_amounts:None}}),endpoints:vec!["https://synthetic-a".into(),"https://synthetic-b".into()] }
}
#[tokio::test]
async fn cutover_rejects_order_expiry_different_from_signed_envelope() {
    let now=chrono::Utc::now().timestamp();let env=envelope("BUY");
    let anchor=Anchor{number:102,hash:format!("0x{:064x}",102),timestamp_ms:(now-5)*1000};
    assert!(direct_rpc(&env,now).prove_closed_order_cash(&binding(),&env,&anchor,&ChangedVenue{base:ClosedVenue{env:env.clone()},failure:"expiry"}).await.is_err());
}
