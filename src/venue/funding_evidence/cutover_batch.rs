//! Request-local acceleration only. Final venue and chain audits bypass both caches.
use super::cutover::historical_closure;
use super::*;
use crate::venue::gtd_chain_evidence::RpcTransport;
use polymarket_client_sdk_v2::clob::types::response::TradeResponse;
use std::sync::{Arc, Mutex};

pub(super) struct TradeIndex(BTreeMap<String, Vec<TradeResponse>>);
impl TradeIndex {
    pub(super) fn new(trades: Vec<TradeResponse>) -> Result<Self, String> {
        let mut unique = BTreeMap::new();
        for trade in trades {
            if trade.id.is_empty() {
                return Err("empty batch trade identity".into());
            }
            if unique.get(&trade.id).is_some_and(|old| old != &trade) {
                return Err("contradictory batch trade".into());
            }
            unique.insert(trade.id.clone(), trade);
        }
        let mut index: BTreeMap<String, Vec<TradeResponse>> = BTreeMap::new();
        for trade in unique.into_values() {
            let keys: BTreeSet<_> = std::iter::once(trade.taker_order_id.to_ascii_lowercase())
                .chain(
                    trade
                        .maker_orders
                        .iter()
                        .map(|m| m.order_id.to_ascii_lowercase()),
                )
                .collect();
            for key in keys {
                index.entry(key).or_default().push(trade.clone());
            }
        }
        Ok(Self(index))
    }
    fn trades(&self, env: &PreparedOrderEnvelope) -> Vec<TradeResponse> {
        self.0
            .get(&env.expected_taker_order_id.to_ascii_lowercase())
            .cloned()
            .unwrap_or_default()
    }
}
pub(super) struct IndexedReader<'a, V> {
    pub venue: &'a V,
    pub index: Option<TradeIndex>,
    pub anchor: &'a Anchor,
}
impl<V> IndexedReader<'_, V> {
    pub(super) fn recheck(
        &self,
        final_index: &TradeIndex,
        request: &ReconciliationRequest,
        members: &[CashCutoverMember],
    ) -> Result<(), String> {
        let Some(initial) = &self.index else {
            return Ok(());
        };
        for (o, m) in request.obligations.iter().zip(members) {
            if !m.included {
                continue;
            }
            if let Ok(before) = historical_closure(
                &request.binding,
                &o.envelope,
                initial.trades(&o.envelope),
                self.anchor,
            ) {
                let after = historical_closure(
                    &request.binding,
                    &o.envelope,
                    final_index.trades(&o.envelope),
                    self.anchor,
                )?;
                if before != after || initial.trades(&o.envelope) != final_index.trades(&o.envelope)
                {
                    return Err("closed batch order changed during proof".into());
                }
            }
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl<V: CashOrderReader> CashOrderReader for IndexedReader<'_, V> {
    async fn cash_order(
        &self,
        b: &FundingBinding,
        e: &PreparedOrderEnvelope,
    ) -> Result<CashOrderObservation, String> {
        if let Some(index) = &self.index {
            let trades = index.trades(e);
            if historical_closure(b, e, trades.clone(), self.anchor).is_ok() {
                return Ok(CashOrderObservation {
                    order: None,
                    trades,
                });
            }
        }
        self.venue.cash_order(b, e).await
    }
}

struct FixedReads {
    inner: Arc<dyn RpcTransport>,
    values: Mutex<BTreeMap<String, Value>>,
}
#[async_trait::async_trait]
impl RpcTransport for FixedReads {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        let cacheable = match method {
            "eth_call" => {
                params[1]["blockHash"].is_string() && params[1]["requireCanonical"] == true
            }
            "eth_getBlockByNumber" => params[0].as_str().is_some_and(|tag| tag.starts_with("0x")),
            "eth_getTransactionReceipt" => true,
            _ => false,
        };
        let key = serde_json::to_string(&(url, method, &params))
            .map_err(|_| "invalid proof cache key")?;
        if cacheable {
            if let Some(value) = self
                .values
                .lock()
                .map_err(|_| "proof cache lock failed")?
                .get(&key)
                .cloned()
            {
                return Ok(value);
            }
        }
        let value = self.inner.call(url, method, params).await?;
        if cacheable
            && value["jsonrpc"] == "2.0"
            && value["id"] == 1
            && value.get("error").is_none_or(Value::is_null)
            && value.get("result").is_some_and(|v| !v.is_null())
        {
            let mut cache = self.values.lock().map_err(|_| "proof cache lock failed")?;
            if cache.len() < 100_000 {
                cache.insert(key, value.clone());
            }
        }
        Ok(value)
    }
}
impl Rpc {
    pub(super) fn cash_proof_scope(&self) -> Self {
        Self {
            endpoints: self.endpoints.clone(),
            transport: Arc::new(FixedReads {
                inner: self.transport.clone(),
                values: Mutex::new(BTreeMap::new()),
            }),
        }
    }
}
