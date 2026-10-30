//! Exact-order evidence for cash cutover. This is not baseline authority.
use super::*;
use crate::venue::funding_progress::{self, measure_funding_stage as measured, FundingStage};
use polymarket_client_sdk_v2::clob::types::response::{OpenOrderResponse, TradeResponse};

pub struct CashOrderObservation {
    /// None means HTTP 404, never proof of terminality or zero fill.
    pub order: Option<OpenOrderResponse>,
    pub trades: Vec<TradeResponse>,
}
#[async_trait::async_trait]
pub trait CashOrderReader: Send + Sync {
    /// Complete authenticated account history. None keeps the single-order path.
    /// Each call must fetch a fresh snapshot; failures never mean empty history.
    async fn cash_trade_snapshot(&self, _: &FundingBinding) -> Result<Option<Vec<TradeResponse>>, String> { Ok(None) }

    async fn cash_order(
        &self,
        binding: &FundingBinding,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<CashOrderObservation, String>;
}

/// Only the exact-order verifier can construct this value. It establishes
/// included cash for this closed order, not completeness of an account inventory.
#[derive(Debug, Serialize)]
pub struct VerifiedClosedOrderCash {
    binding: FundingBinding,
    envelope: PreparedOrderEnvelope,
    anchor: Anchor,
    shares: Decimal,
    principal: Decimal,
    fee: Decimal,
    cash_delta: Decimal,
    settlements: Vec<CashSettlement>,
}
impl VerifiedClosedOrderCash {
    pub fn anchor(&self) -> &Anchor {
        &self.anchor
    }
    pub fn binding(&self) -> &FundingBinding {
        &self.binding
    }
    pub fn envelope(&self) -> &PreparedOrderEnvelope {
        &self.envelope
    }
    pub fn shares(&self) -> Decimal {
        self.shares
    }
    pub fn principal(&self) -> Decimal {
        self.principal
    }
    pub fn fee(&self) -> Decimal {
        self.fee
    }
    pub fn cash_delta(&self) -> Decimal {
        self.cash_delta
    }
    pub fn settlements(&self) -> &[CashSettlement] {
        &self.settlements
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Closure {
    shares: Decimal,
    transactions: BTreeSet<String>,
    trade_ids: BTreeSet<String>,
    status: String,
}
fn closure(
    binding: &FundingBinding,
    env: &PreparedOrderEnvelope,
    observed: CashOrderObservation,
    anchor: &Anchor,
) -> Result<Closure, String> {
    if observed.order.is_none() {
        return historical_closure(binding, env, observed.trades, anchor);
    }
    let signed = verify_envelope_binding(env, binding)?;
    let o = observed.order.ok_or("historical order needs trade closure evidence")?;
    let status = o.status.to_string().to_ascii_lowercase();
    let expiry = env
        .expires_at
        .as_deref()
        .map(|raw| chrono::DateTime::parse_from_rfc3339(raw).map(|t| t.timestamp()))
        .transpose()
        .map_err(|_| "invalid signed expiry")?
        .unwrap_or(0);
    let terminal = matches!(status.as_str(), "canceled" | "cancelled" | "expired")
        || (matches!(status.as_str(), "matched" | "filled")
            && (env.order_type == "FAK" || o.size_matched == o.original_size));
    if !terminal
        || !o.id.eq_ignore_ascii_case(&env.expected_taker_order_id)
        || o.maker_address != Address::from_str(&binding.holder).map_err(|_| "invalid holder")?
        || o.asset_id.to_string() != env.token_id
        || o.side.to_string() != env.side
        || o.order_type.to_string() != env.order_type
        || o.expiration.timestamp() != expiry
        || o.price != amount(&env.price)?
        || o.size_matched <= Decimal::ZERO
        || o.original_size != signed.shares
        || (o.size_matched > o.original_size && !(env.side == "BUY" && env.order_type == "FAK"))
    {
        return Err("order is not an exact closed positive-fill order".into());
    }
    let ids: BTreeSet<_> = o.associate_trades.iter().cloned().collect();
    if ids.is_empty() || ids.contains("") || ids.len() != o.associate_trades.len() {
        return Err("incomplete or duplicate order trade associations".into());
    }
    let mut seen = BTreeMap::new();
    let mut transactions = BTreeSet::new();
    let mut shares = Decimal::ZERO;
    for trade in observed.trades {
        if !ids.contains(&trade.id)
            || trade.status.to_string() != "CONFIRMED"
            || trade.transaction_hash.is_zero()
        {
            return Err("unconfirmed or unrelated associated trade".into());
        }
        if let Some(old) = seen.get(&trade.id) {
            if old != &trade {
                return Err("contradictory repeated trade".into());
            }
            continue;
        }
        let qty = if trade.taker_order_id.eq_ignore_ascii_case(&o.id) {
            if trade.trader_side != polymarket_client_sdk_v2::clob::types::TraderSide::Taker
                || trade.asset_id != o.asset_id
                || trade.side != o.side
            {
                return Err("taker trade identity differs".into());
            }
            trade.size
        } else {
            let members: Vec<_> = trade
                .maker_orders
                .iter()
                .filter(|m| m.order_id.eq_ignore_ascii_case(&o.id))
                .collect();
            if trade.trader_side != polymarket_client_sdk_v2::clob::types::TraderSide::Maker
                || members.len() != 1
                || members[0].maker_address != o.maker_address
                || members[0].asset_id != o.asset_id
                || members[0].side != o.side
            {
                return Err("maker trade identity differs".into());
            }
            members[0].matched_amount
        };
        if qty <= Decimal::ZERO {
            return Err("invalid trade shares".into());
        }
        shares = shares.checked_add(qty).ok_or("trade shares overflow")?;
        transactions.insert(format!("{:#x}", trade.transaction_hash));
        seen.insert(trade.id.clone(), trade);
    }
    if seen.keys().cloned().collect::<BTreeSet<_>>() != ids || shares != o.size_matched {
        return Err("associated trades do not cover closed order".into());
    }
    Ok(Closure {
        shares,
        transactions,
        trade_ids: ids,
        status,
    })
}
// An unavailable detail resource does not erase authenticated settled trades.
// This only covers positive, mature cash; it never proves zero fill or changes lots.
pub(super) fn historical_closure(
    binding: &FundingBinding,
    env: &PreparedOrderEnvelope,
    trades: Vec<TradeResponse>,
    anchor: &Anchor,
) -> Result<Closure, String> {
    use polymarket_client_sdk_v2::clob::types::TraderSide;
    let signed = verify_envelope_binding(env, binding)?;
    let margin = crate::venue::execution_contract::GTD_SETTLEMENT_MARGIN_MINUTES * 60_000;
    match env.order_type.as_str() {
        "FAK" => {} // Immediate-or-cancel cannot leave a resting remainder.
        "GTD" => {
            let expiry = chrono::DateTime::parse_from_rfc3339(
                env.expires_at.as_deref().ok_or("missing historical expiry")?
            ).map_err(|_| "invalid historical expiry")?.timestamp_millis();
            if expiry.checked_add(margin).is_none_or(|t| t > anchor.timestamp_ms) {
                return Err("historical GTD may still have unsettled obligations".into());
            }
        }
        _ => return Err("unsupported historical order type".into()),
    }
    let mut seen = BTreeMap::new();
    let mut transactions = BTreeSet::new();
    let mut shares = Decimal::ZERO;
    let holder = Address::from_str(&binding.holder).map_err(|_| "invalid holder")?;
    for trade in trades {
        if trade.id.is_empty() || trade.status.to_string() != "CONFIRMED" || trade.transaction_hash.is_zero() {
            return Err("historical trade is not confirmed".into());
        }
        // Keep recent fills reserved even if an index already reports confirmed.
        let last = trade.match_time.max(trade.last_update).timestamp_millis();
        if last <= 0 || last.checked_add(margin).is_none_or(|t| t > anchor.timestamp_ms) {
            return Err("historical trade is not mature".into());
        }
        if let Some(old) = seen.get(&trade.id) {
            if old != &trade { return Err("contradictory historical trade".into()); }
            continue;
        }
        let qty = if trade.taker_order_id.eq_ignore_ascii_case(&env.expected_taker_order_id) {
            if trade.trader_side != TraderSide::Taker || trade.asset_id.to_string() != env.token_id
                || trade.side.to_string() != env.side {
                return Err("historical taker identity differs".into());
            }
            trade.size
        } else {
            let members: Vec<_> = trade.maker_orders.iter()
                .filter(|m| m.order_id.eq_ignore_ascii_case(&env.expected_taker_order_id)).collect();
            if trade.trader_side != TraderSide::Maker || members.len() != 1
                || members[0].maker_address != holder || members[0].asset_id.to_string() != env.token_id
                || members[0].side.to_string() != env.side {
                return Err("historical maker identity differs".into());
            }
            members[0].matched_amount
        };
        if qty <= Decimal::ZERO { return Err("invalid historical shares".into()); }
        shares = shares.checked_add(qty).ok_or("historical shares overflow")?;
        transactions.insert(format!("{:#x}", trade.transaction_hash));
        seen.insert(trade.id.clone(), trade);
    }
    let buy_fak = env.side == "BUY" && env.order_type == "FAK";
    if shares <= Decimal::ZERO || (!buy_fak && shares > signed.shares) {
        return Err("historical trades do not establish covered positive cash".into());
    }
    Ok(Closure { shares, transactions, trade_ids: seen.into_keys().collect(), status: "mature_trade_history".into() })
}

impl Rpc {
    pub async fn prove_closed_order_cash<V: CashOrderReader>(
        &self,
        binding: &FundingBinding,
        env: &PreparedOrderEnvelope,
        anchor: &Anchor,
        venue: &V,
    ) -> Result<VerifiedClosedOrderCash, String> {
        if binding.chain_id != 137 || anchor.number == 0 {
            return Err("invalid cutover chain/anchor".into());
        }
        let signed = verify_envelope_binding(env, binding)?;
        let observation = measured(FundingStage::VenueOrder, venue.cash_order(binding, env)).await?;
        let expected = closure(binding, env, observation, anchor)?;
        if self.agreed_funding_anchor(anchor.number).await? != *anchor {
            return Err("cutover anchor changed".into());
        }
        let holder = address_topic(&binding.holder)?;
        let mut consensus = None;
        for url in &self.endpoints {
            if hex(&self.call(url, "eth_chainId", json!([])).await?)? != binding.chain_id {
                return Err("cutover chain mismatch".into());
            }
            let finalized = self.funding_anchor(url, json!("finalized")).await?;
            let head = self.funding_anchor(url, json!("latest")).await?;
            if finalized.number < anchor.number {
                return Err("cutover anchor is not finalized".into());
            }
            let collateral = self
                .funding_call(url, &signed.exchange, &selector("getCollateral()"), anchor)
                .await?;
            if collateral.as_str().is_none_or(|v| {
                !v.eq_ignore_ascii_case(&address_topic(&binding.collateral).unwrap_or_default())
            }) {
                return Err("cutover collateral binding mismatch".into());
            }
            let mut settlements = BTreeMap::new();
            let mut receipts = BTreeMap::new();
            for transaction in &expected.transactions {
                let receipt = self
                    .call(url, "eth_getTransactionReceipt", json!([transaction]))
                    .await?;
                if hex(&receipt["status"])? != 1
                    || digest(&receipt["transactionHash"])? != *transaction
                {
                    return Err("trade has no successful exact receipt".into());
                }
                let number = hex(&receipt["blockNumber"])?;
                if number > anchor.number || head.number < number.saturating_add(128) {
                    return Err("settlement is outside mature cutover anchor".into());
                }
                let block = self
                    .funding_anchor(url, json!(format!("0x{number:x}")))
                    .await?;
                if digest(&receipt["blockHash"])? != block.hash {
                    return Err("settlement is not canonical".into());
                }
                let mut members = BTreeMap::new();
                for log in receipt["logs"].as_array().ok_or("missing receipt logs")? {
                    if digest(&log["transactionHash"])? != *transaction
                        || digest(&log["blockHash"])? != block.hash
                        || hex(&log["blockNumber"])? != number
                        || log["removed"] == true
                    {
                        return Err("receipt member identity differs".into());
                    }
                    let index = hex(&log["logIndex"])?;
                    let normalized: Value = [
                        "address",
                        "topics",
                        "data",
                        "transactionHash",
                        "blockHash",
                        "blockNumber",
                        "logIndex",
                    ]
                    .into_iter()
                    .map(|k| (k.to_owned(), log[k].clone()))
                    .collect::<serde_json::Map<_, _>>()
                    .into();
                    if members.insert(index, normalized).is_some() {
                        return Err("duplicate receipt member".into());
                    }
                }
                receipts.insert(transaction.clone(), members);
                verify_receipt_cash(&receipt, binding)?;
                let mut found = false;
                for log in receipt["logs"].as_array().ok_or("missing receipt logs")? {
                    if log["topics"][0] != TOPIC
                        || log["topics"][2] != holder
                        || log["topics"][1]
                            .as_str()
                            .is_none_or(|h| !h.eq_ignore_ascii_case(&env.expected_taker_order_id))
                    {
                        continue;
                    }
                    validate_log(log, &signed.exchange, TOPIC, number, number)?;
                    if digest(&log["transactionHash"])? != *transaction
                        || digest(&log["blockHash"])? != block.hash
                    {
                        return Err("receipt member identity differs".into());
                    }
                    let data = log["data"].as_str().ok_or("missing fill data")?;
                    let (qty, principal, fee, cash) = decode_cash(data)?;
                    if U256::from_str_radix(&data[66..130], 16)
                        .map_err(|_| "invalid fill token")?
                        .to_string()
                        != env.token_id
                        || (if cash < Decimal::ZERO { "BUY" } else { "SELL" }) != env.side
                    {
                        return Err("receipt member token/side differs".into());
                    }
                    let limit = qty
                        .checked_mul(signed.principal)
                        .and_then(|x| x.checked_div(signed.shares))
                        .ok_or("fill price overflow")?;
                    let epsilon = Decimal::new(1, 6);
                    if (env.side == "BUY"
                        && principal > limit.checked_add(epsilon).ok_or("price overflow")?)
                        || (env.side == "SELL"
                            && principal.checked_add(epsilon).ok_or("price overflow")? < limit)
                    {
                        return Err("receipt violates signed price".into());
                    }
                    let index = hex(&log["logIndex"])?;
                    let value = CashSettlement {
                        attempt_id: 0,
                        transaction_hash: transaction.clone(),
                        log_index: index,
                        block_hash: block.hash.clone(),
                        shares: qty.to_string(),
                        principal: principal.to_string(),
                        fee: fee.to_string(),
                        cash_delta: cash.to_string(),
                    };
                    if settlements
                        .insert((transaction.clone(), index), value)
                        .is_some()
                    {
                        return Err("duplicate receipt member".into());
                    }
                    found = true;
                }
                if !found {
                    return Err("transaction does not settle exact order".into());
                }
            }
            let values: Vec<_> = settlements.into_values().collect();
            let snapshot = (values, receipts);
            if consensus.as_ref().is_some_and(|old| old != &snapshot) {
                return Err("cutover providers disagree".into());
            }
            consensus = Some(snapshot);
        }
        let (settlements, _) = consensus.ok_or("missing cutover providers")?;
        let mut shares = Decimal::ZERO;
        let mut principal = Decimal::ZERO;
        let mut fee = Decimal::ZERO;
        let mut cash = Decimal::ZERO;
        for s in &settlements {
            shares = shares
                .checked_add(amount(&s.shares)?)
                .ok_or("shares overflow")?;
            principal = principal
                .checked_add(amount(&s.principal)?)
                .ok_or("principal overflow")?;
            fee = fee.checked_add(amount(&s.fee)?).ok_or("fee overflow")?;
            cash = cash
                .checked_add(Decimal::from_str(&s.cash_delta).map_err(|_| "invalid cash")?)
                .ok_or("cash overflow")?;
        }
        if env.side == "BUY" && principal > signed.principal {
            return Err("settled principal exceeds signed BUY budget".into());
        }
        if shares != expected.shares {
            return Err("chain fills do not cover closed order".into());
        }
        if closure(binding, env, measured(FundingStage::VenueOrderRecheck, venue.cash_order(binding, env)).await?, anchor)? != expected {
            return Err("closed order changed during proof".into());
        }
        if self.agreed_funding_anchor(anchor.number).await? != *anchor {
            return Err("cutover anchor changed during proof".into());
        }
        Ok(VerifiedClosedOrderCash {
            binding: binding.clone(),
            envelope: env.clone(),
            anchor: anchor.clone(),
            shares,
            principal,
            fee,
            cash_delta: cash,
            settlements,
        })
    }
}

#[async_trait::async_trait]
impl CashOrderReader for super::super::intl_clob_exec::IntlClobCopyAdapter {
    async fn cash_trade_snapshot(&self, binding: &FundingBinding) -> Result<Option<Vec<TradeResponse>>, String> {
        use polymarket_client_sdk_v2::clob::types::request::TradesRequest;
        let identity=self.authenticated_identity().map_err(str::to_owned)?;
        if !identity.signer.eq_ignore_ascii_case(&binding.signer)
            || !identity.funder.as_deref().unwrap_or(&identity.signer).eq_ignore_ascii_case(&binding.holder)
            || identity.signature_type != binding.signature_type {return Err("authenticated cutover identity mismatch".into());}
        let request=TradesRequest::builder().build();
        let mut cursor=None;
        let mut seen=BTreeSet::new();
        let mut trades=Vec::new();
        for page_index in 1..=1000 {
            let page=funding_progress::trade_page(page_index,self.client().trades(&request,cursor.clone())).await
                .map_err(|_|"cutover batch history lookup failed")?;
            trades.extend(page.data);
            if trades.len()>100_000 {return Err("cutover batch history result limit reached".into());}
            if page.next_cursor=="LTE=" {return Ok(Some(trades));}
            if page.next_cursor.is_empty() || !seen.insert(page.next_cursor.clone()) {return Err("incomplete cutover batch pagination".into());}
            cursor=Some(page.next_cursor);
        }
        Err("cutover batch pagination limit reached".into())
    }

    async fn cash_order(
        &self,
        binding: &FundingBinding,
        env: &PreparedOrderEnvelope,
    ) -> Result<CashOrderObservation, String> {
        use polymarket_client_sdk_v2::clob::types::request::TradesRequest;
        let identity = self.authenticated_identity().map_err(str::to_owned)?;
        if !identity.signer.eq_ignore_ascii_case(&binding.signer)
            || !identity
                .funder
                .as_deref()
                .unwrap_or(&identity.signer)
                .eq_ignore_ascii_case(&binding.holder)
            || identity.signature_type != binding.signature_type
        {
            return Err("authenticated cutover identity mismatch".into());
        }
        let order = match measured(FundingStage::VenueOrderDetail, self.client().order(&env.expected_taker_order_id)).await {
            Ok(order) => order,
            Err(error) if error.downcast_ref::<polymarket_client_sdk_v2::error::Status>()
                .is_some_and(|s| s.status_code == polymarket_client_sdk_v2::error::StatusCode::NOT_FOUND) => {
                // Read complete authenticated token history. A 404 or empty history
                // does not establish closure; the evidence verifier decides that.
                let token = U256::from_str(&env.token_id).map_err(|_| "invalid cash token")?;
                let request = TradesRequest::builder().asset_id(token).build();
                let mut cursor = None;
                let mut seen = BTreeSet::new();
                let mut trades = Vec::new();
                for page_index in 1..=1000 {
                    let page = funding_progress::trade_page(page_index, self.client().trades(&request, cursor.clone())).await
                        .map_err(|_| "cutover history lookup failed")?;
                    trades.extend(page.data.into_iter().filter(|t| {
                        t.taker_order_id.eq_ignore_ascii_case(&env.expected_taker_order_id)
                            || t.maker_orders.iter().any(|m| m.order_id.eq_ignore_ascii_case(&env.expected_taker_order_id))
                    }));
                    if trades.len() > 10_000 { return Err("cutover history result limit reached".into()); }
                    if page.next_cursor == "LTE=" {
                        return Ok(CashOrderObservation { order: None, trades });
                    }
                    if page.next_cursor.is_empty() || !seen.insert(page.next_cursor.clone()) {
                        return Err("incomplete cutover history pagination".into());
                    }
                    cursor = Some(page.next_cursor);
                }
                return Err("cutover history pagination limit reached".into());
            }
            Err(_) => return Err("exact cutover order lookup failed".into()),
        };
        if order.associate_trades.len() > 1000 {
            return Err("cutover trade association limit reached".into());
        }
        let mut trades = Vec::new();
        for id in &order.associate_trades {
            let request = TradesRequest::builder().id(id.clone()).build();
            let mut cursor = None;
            let mut seen = BTreeSet::new();
            let mut complete = false;
            for page_index in 1..=1000 {
                let page = funding_progress::trade_page(page_index,
                    self.client().trades(&request, cursor.clone()))
                    .await
                    .map_err(|_| "exact cutover trade lookup failed")?;
                if page.data.iter().any(|trade| &trade.id != id) {
                    return Err("cutover trade filter returned unrelated data".into());
                }
                trades.extend(page.data);
                if trades.len() > 10_000 {
                    return Err("cutover trade result limit reached".into());
                }
                if page.next_cursor == "LTE=" {
                    complete = true;
                    break;
                }
                if page.next_cursor.is_empty() || !seen.insert(page.next_cursor.clone()) {
                    return Err("incomplete cutover trade pagination".into());
                }
                cursor = Some(page.next_cursor);
            }
            if !complete {
                return Err("cutover trade pagination limit reached".into());
            }
        }
        Ok(CashOrderObservation { order: Some(order), trades })
    }
}
