//! Read-only cash evidence. A balance is usable only at the same verified
//! canonical finalized anchor as each retired order's settlement.
use super::{
    execution_contract::PreparedOrderEnvelope,
    gtd_chain_evidence::{collateral_getter, Rpc, EXCHANGES, TOPIC},
};
use alloy::primitives::{Address, U256};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
};
mod cash_audit;
mod cutover;
mod cutover_allocation;
mod cutover_proof;
mod history;
#[cfg(test)]
#[path = "funding_evidence_tests.rs"]
mod protocol_tests;
mod rpc;
pub use cash_audit::{CashHistoryAudit, CashOrderAudit};
pub use cutover::{CashOrderObservation, CashOrderReader, VerifiedClosedOrderCash};
pub use cutover_allocation::{
    allocate_cutover_cash, CutoverCashAllocation, CutoverOrder, CutoverOrderAllocation,
    CutoverTreatment,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingBinding {
    pub chain_id: u64,
    pub signer: String,
    pub holder: String,
    pub signature_type: String,
    pub collateral: String,
    /// Initial complete audit lower bound; never inferred from empty history.
    pub history_start_block: u64,
}

impl FundingBinding {
    fn validate_history_boundary(&self) -> Result<(), String> {
        if self.chain_id != 137 || self.history_start_block == 0 {
            return Err("unsupported chain or missing audit boundary".into());
        }
        for address in [&self.signer, &self.holder, &self.collateral] {
            address_topic(address)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Anchor {
    pub number: u64,
    pub hash: String,
    pub timestamp_ms: i64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CashObligation {
    pub attempt_id: i64,
    pub intent_id: i64,
    pub envelope: PreparedOrderEnvelope,
    pub filled_qty: String,
    pub debit: String,
    pub submitted_ms: i64,
    pub mature_after_ms: i64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReconciliationRequest {
    pub account_id: i64,
    pub epoch: i64,
    pub revision: i64,
    pub binding: FundingBinding,
    pub previous_anchor: Option<Anchor>,
    pub obligations: Vec<CashObligation>,
    pub tracked_positions: BTreeMap<String, String>,
    /// Digest of the complete ledger inventory, including retained cash holds.
    #[serde(default)]
    pub inventory_digest: String,
    #[serde(default)]
    pub cash_cutover: bool,
    /// Persisted decision fee parameters, captured with the inventory.
    #[serde(default)]
    pub cutover_fees: BTreeMap<i64, (String, u32, String)>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CashSettlement {
    pub attempt_id: i64,
    pub transaction_hash: String,
    pub log_index: u64,
    pub block_hash: String,
    pub shares: String,
    pub principal: String,
    pub fee: String,
    pub cash_delta: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CashCutoverMember {
    pub attempt_id: i64,
    pub owner_attempt_id: i64,
    pub included: bool,
    pub retained: String,
    pub covered_qty: String,
    pub covered_principal: String,
}
/// Only a completed verifier constructs this type; no JSON import or
/// operator boolean can manufacture a settlement proof.
#[derive(Debug, Serialize)]
pub struct VerifiedReconciliation {
    request: ReconciliationRequest,
    anchor: Anchor,
    balance: String,
    settlements: Vec<CashSettlement>,
    transfer_evidence: Vec<Value>,
    zero_fill_attempts: Vec<i64>,
    cash_members: Option<Vec<CashCutoverMember>>,
    verified_at_ms: i64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HealthRequest {
    pub account_id: i64,
    pub epoch: i64,
    pub revision: i64,
    pub binding: FundingBinding,
    pub anchor: Anchor,
    pub minimum_balance: String,
    pub required_allowance: String,
}
pub struct VerifiedHealth {
    request: HealthRequest,
    verified_at_ms: i64,
}
impl VerifiedHealth {
    pub fn request(&self) -> &HealthRequest {
        &self.request
    }
    pub fn verified_at_ms(&self) -> i64 {
        self.verified_at_ms
    }
    #[cfg(test)]
    pub(crate) fn fixture(request: HealthRequest) -> Self {
        Self {
            request,
            verified_at_ms: chrono::Utc::now().timestamp_millis(),
        }
    }
}
impl VerifiedReconciliation {
    pub fn cash_members(&self) -> Option<&[CashCutoverMember]> {
        self.cash_members.as_deref()
    }
    #[cfg(test)]
    pub(crate) fn fixture_cutover(mut self, members: Vec<CashCutoverMember>) -> Self {
        self.cash_members = Some(members);
        self
    }
    pub fn request(&self) -> &ReconciliationRequest {
        &self.request
    }
    pub fn anchor(&self) -> &Anchor {
        &self.anchor
    }
    pub fn balance(&self) -> Result<Decimal, String> {
        amount(&self.balance)
    }
    pub fn proves_zero(&self, attempt: i64) -> bool {
        self.zero_fill_attempts.contains(&attempt)
    }
    pub fn settlements(&self) -> &[CashSettlement] {
        &self.settlements
    }

    /// Attempt ids whose exact-hash absence proof is part of this evidence.
    pub fn zero_fill_attempts(&self) -> &[i64] {
        &self.zero_fill_attempts
    }
    pub fn verified_at_ms(&self) -> i64 {
        self.verified_at_ms
    }
    #[cfg(test)]
    pub(crate) fn fixture_at(mut self, verified_at_ms: i64) -> Self {
        self.verified_at_ms = verified_at_ms;
        self
    }
    #[cfg(test)]
    pub(crate) fn fixture(
        request: ReconciliationRequest,
        balance: &str,
        anchor: Anchor,
        settlements: Vec<CashSettlement>,
    ) -> Self {
        Self {
            request,
            anchor,
            balance: balance.into(),
            settlements,
            transfer_evidence: vec![],
            zero_fill_attempts: vec![],
            cash_members: None,
            verified_at_ms: chrono::Utc::now().timestamp_millis(),
        }
    }
}
fn amount(value: &str) -> Result<Decimal, String> {
    let value = Decimal::from_str(value).map_err(|_| "invalid evidence amount")?;
    if value < Decimal::ZERO {
        return Err("negative evidence amount".into());
    }
    Ok(value)
}
fn hex(value: &Value) -> Result<u64, String> {
    u64::from_str_radix(
        value
            .as_str()
            .and_then(|s| s.strip_prefix("0x"))
            .ok_or("missing RPC hex integer")?,
        16,
    )
    .map_err(|_| "invalid RPC hex integer".into())
}
fn digest(value: &Value) -> Result<String, String> {
    let value = value.as_str().ok_or("missing evidence hash")?;
    if value.len() != 66
        || !value.starts_with("0x")
        || !value[2..].bytes().all(|c| c.is_ascii_hexdigit())
    {
        return Err("invalid evidence hash".into());
    }
    Ok(value.to_ascii_lowercase())
}
fn atomic(value: &str) -> Result<Decimal, String> {
    if value.len() != 64 || !value.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err("invalid ABI amount".into());
    }
    let raw = U256::from_str_radix(value, 16).map_err(|_| "invalid ABI amount")?;
    Ok(amount(&raw.to_string())? / Decimal::from(1_000_000u64))
}

/// OrderFilled V2 amounts: (shares, principal, fee, signed holder cash delta).
fn decode_cash(data: &str) -> Result<(Decimal, Decimal, Decimal, Decimal), String> {
    if data.len() != 450
        || !data.starts_with("0x")
        || !data[2..].bytes().all(|c| c.is_ascii_hexdigit())
    {
        return Err("invalid V2 OrderFilled encoding".into());
    }
    let side = u64::from_str_radix(&data[2..66], 16).map_err(|_| "invalid settlement side")?;
    let maker = atomic(&data[130..194])?;
    let taker = atomic(&data[194..258])?;
    let fee = atomic(&data[258..322])?;
    if maker <= Decimal::ZERO || taker <= Decimal::ZERO {
        return Err("zero settlement amount".into());
    }
    match side {
        0 => Ok((
            taker,
            maker,
            fee,
            -maker.checked_add(fee).ok_or("cash overflow")?,
        )),
        1 if fee <= taker => Ok((maker, taker, fee, taker - fee)),
        _ => Err("invalid side or SELL fee exceeds principal".into()),
    }
}

fn address_topic(address: &str) -> Result<String, String> {
    let address = Address::from_str(address).map_err(|_| "invalid funding address")?;
    Ok(format!("0x{:0>64}", format!("{address:x}")))
}
fn transfer_topic() -> String {
    format!(
        "{:#x}",
        alloy::primitives::keccak256("Transfer(address,address,uint256)")
    )
}
fn selector(signature: &str) -> String {
    format!(
        "0x{}",
        alloy::hex::encode(&alloy::primitives::keccak256(signature)[..4])
    )
}

/// Authenticated absence of live orders is checked before and after the chain
/// audit. The agreed no-manual-operation window is a separate precondition.
#[async_trait::async_trait]
pub trait FundingVenueAudit: Send + Sync {
    async fn audit_quiescent(
        &self,
        request: &ReconciliationRequest,
    ) -> Result<(Decimal, Decimal), String>;
}
#[async_trait::async_trait]
impl FundingVenueAudit for super::intl_clob_exec::IntlClobCopyAdapter {
    async fn audit_quiescent(
        &self,
        request: &ReconciliationRequest,
    ) -> Result<(Decimal, Decimal), String> {
        use super::intl_clob::{
            OutcomeTokenId, StrictAccountBalanceReader, StrictTokenBalanceReader,
        };
        let identity = self.authenticated_identity().map_err(str::to_owned)?;
        let holder = identity.funder.as_deref().unwrap_or(&identity.signer);
        if !identity
            .signer
            .eq_ignore_ascii_case(&request.binding.signer)
            || !holder.eq_ignore_ascii_case(&request.binding.holder)
            || identity.signature_type != request.binding.signature_type
        {
            return Err("authenticated funding identity mismatch".into());
        }
        let mut cursor = None;
        let mut seen = BTreeSet::new();
        for _ in 0..1000 {
            let page = self
                .client()
                .orders(&Default::default(), cursor.clone())
                .await
                .map_err(|_| "funding open-order audit failed")?;
            if !page.data.is_empty() {
                return Err("account has external or engine open orders".into());
            }
            if page.next_cursor == "LTE=" {
                for (token, qty) in &request.tracked_positions {
                    let token =
                        OutcomeTokenId::from_str(token).map_err(|_| "invalid tracked token")?;
                    let actual = self
                        .read_adapter()
                        .position_for_token_strict(&token)
                        .await
                        .map_err(|_| "strict funding position audit failed")?;
                    if actual < amount(qty)? {
                        return Err(
                            "manual SELL/transfer conflicts with tracked virtual lots".into()
                        );
                    }
                }
                return self
                    .read_adapter()
                    .collateral_snapshot_strict()
                    .await
                    .map_err(|_| "strict funding collateral audit failed".into());
            }
            if page.next_cursor.is_empty() || !seen.insert(page.next_cursor.clone()) {
                return Err("incomplete open-order pagination".into());
            }
            cursor = Some(page.next_cursor);
        }
        Err("open-order pagination limit reached".into())
    }
}

fn same_log(a: &Value, b: &Value) -> bool {
    [
        "address",
        "topics",
        "data",
        "transactionHash",
        "blockHash",
        "blockNumber",
        "logIndex",
    ]
    .iter()
    .all(|key| a[key] == b[key])
        && a["removed"] != true
}
fn validate_log(
    log: &Value,
    address: &str,
    topic: &str,
    start: u64,
    end: u64,
) -> Result<(), String> {
    if log["removed"] == true
        || log["address"]
            .as_str()
            .is_none_or(|v| !v.eq_ignore_ascii_case(address))
        || log["topics"][0]
            .as_str()
            .is_none_or(|v| !v.eq_ignore_ascii_case(topic))
        || hex(&log["blockNumber"])? < start
        || hex(&log["blockNumber"])? > end
    {
        return Err("malformed or out-of-range funding log".into());
    }
    Ok(())
}
fn insert_log(
    map: &mut BTreeMap<(String, u64), Value>,
    log: &Value,
    overlap: bool,
) -> Result<(), String> {
    let key = (digest(&log["transactionHash"])?, hex(&log["logIndex"])?);
    if let Some(old) = map.insert(key, log.clone()) {
        if !overlap || !same_log(&old, log) {
            return Err("duplicate or contradictory funding log".into());
        }
    }
    Ok(())
}
fn transfer_delta(log: &Value, holder: &str) -> Result<Decimal, String> {
    if log["topics"].as_array().is_none_or(|v| v.len() != 3) {
        return Err("invalid Transfer topic count".into());
    }
    let value = atomic(
        log["data"]
            .as_str()
            .and_then(|v| v.strip_prefix("0x"))
            .ok_or("missing Transfer amount")?,
    )?;
    let incoming = if log["topics"][2] == holder {
        value
    } else {
        Decimal::ZERO
    };
    let outgoing = if log["topics"][1] == holder {
        value
    } else {
        Decimal::ZERO
    };
    Ok(incoming - outgoing)
}
fn verify_receipt_cash(receipt: &Value, binding: &FundingBinding) -> Result<(), String> {
    let holder = address_topic(&binding.holder)?;
    let mut event_cash = Decimal::ZERO;
    let mut transfer_cash = Decimal::ZERO;
    for log in receipt["logs"].as_array().ok_or("missing receipt logs")? {
        if log["removed"] == true {
            return Err("removed receipt log".into());
        }
        if log["address"]
            .as_str()
            .is_some_and(|v| v.eq_ignore_ascii_case(&binding.collateral))
            && log["topics"][0] == transfer_topic()
        {
            transfer_cash = transfer_cash
                .checked_add(transfer_delta(log, &holder)?)
                .ok_or("receipt cash overflow")?;
        }
        if log["address"]
            .as_str()
            .is_some_and(|v| EXCHANGES.iter().any(|e| v.eq_ignore_ascii_case(e)))
            && log["topics"][0] == TOPIC
            && log["topics"][2] == holder
        {
            event_cash = event_cash
                .checked_add(
                    decode_cash(log["data"].as_str().ok_or("missing receipt settlement")?)?.3,
                )
                .ok_or("receipt cash overflow")?;
        }
    }
    if transfer_cash != event_cash {
        return Err(
            "order cash and actual holder Transfer flow disagree; ambiguous netting refused".into(),
        );
    }
    Ok(())
}
#[derive(Debug)]
struct VerifiedFundingOrder {
    exchange: String,
    shares: Decimal,
    principal: Decimal,
    budget_buy: bool,
}

fn verify_envelope_binding(
    envelope: &PreparedOrderEnvelope,
    binding: &FundingBinding,
) -> Result<VerifiedFundingOrder, String> {
    let signed = super::signed_order::reconstruct_signed_order(&envelope.signed_order_json)
        .map_err(|_| "invalid funding signed envelope")?;
    // The wire format is shared by V2 and V3 (V2-market position) orders, so
    // reconstruction yields a V2 payload; the digest match below decides
    // which domain, and therefore which exchange, actually signed it.
    let polymarket_client_sdk_v2::clob::types::OrderPayload::V2(payload) = &signed.payload else {
        return Err("funding supports V2/V3 wire orders only".into());
    };
    let order = &payload.order;
    let kind = match binding.signature_type.as_str() {
        "eoa" => 0,
        "proxy" => 1,
        "gnosis_safe" => 2,
        _ => return Err("unsupported funding signature type".into()),
    };
    if order.maker != Address::from_str(&binding.holder).map_err(|_| "invalid holder")?
        || order.signer != Address::from_str(&binding.signer).map_err(|_| "invalid signer")?
        || order.signatureType != kind
        || order.tokenId.to_string() != envelope.token_id
        || order.side > 1
        || (if order.side == 0 { "BUY" } else { "SELL" }) != envelope.side
    {
        return Err("signed funding identity mismatch".into());
    }
    if signed.order_type.to_string() != envelope.order_type
        || signed.post_only.unwrap_or(false) != envelope.post_only
    {
        return Err("funding wire TIF/post-only metadata mismatch".into());
    }
    let expiry = match envelope.expires_at.as_deref() {
        Some(value) => chrono::DateTime::parse_from_rfc3339(value)
            .map_err(|_| "invalid funding expiry")?
            .timestamp(),
        None => 0,
    };
    if expiry < 0
        || payload.expiration != U256::from(expiry as u64)
        || (envelope.order_type == "GTD" && (expiry == 0 || !envelope.post_only))
    {
        return Err("funding wire expiry mismatch".into());
    }
    let maker = amount(&order.makerAmount.to_string())? / Decimal::from(1_000_000);
    let taker = amount(&order.takerAmount.to_string())? / Decimal::from(1_000_000);
    let (shares, principal) = if order.side == 0 {
        (taker, maker)
    } else {
        (maker, taker)
    };
    let price = amount(&envelope.price)?;
    let target = amount(&envelope.size)?;
    let budget_buy =
        envelope.side == "BUY" && envelope.order_type == "FAK" && !envelope.buy_shares_exact;
    if shares == Decimal::ZERO
        || principal == Decimal::ZERO
        || target == Decimal::ZERO
        || price == Decimal::ZERO
        || price >= Decimal::ONE
    {
        return Err("funding signed amount/price mismatch".into());
    }
    if budget_buy {
        let budget = amount(
            envelope
                .buy_budget_usdc
                .as_deref()
                .ok_or("missing FAK buy budget")?,
        )?;
        polymarket_client_sdk_v2::clob::types::Amount::usdc(budget)
            .map_err(|_| "invalid FAK buy budget")?;
        // The budget is maker USDC; size may instead be a ratio strategy's
        // target at the leader price. The SDK truncates budget / limit using
        // tick decimals + 2. Legacy envelopes omit the tick, so accept only an
        // exact SDK construction for a supported tick compatible with price.
        // The signed digest below still binds the actual executed amounts.
        use polymarket_client_sdk_v2::clob::types::TickSize;
        let unrounded = budget.checked_div(price).ok_or("signed shares overflow")?;
        let matches_tick = [
            TickSize::Tenth,
            TickSize::Hundredth,
            TickSize::HalfCent,
            TickSize::QuarterCent,
            TickSize::Thousandth,
            TickSize::TenThousandth,
        ]
        .into_iter()
        .any(|tick| {
            let tick = tick.as_decimal();
            price >= tick
                && price <= Decimal::ONE - tick
                && price % tick == Decimal::ZERO
                && shares == unrounded.trunc_with_scale(tick.scale() + 2)
        });
        if principal != budget || !matches_tick {
            return Err("funding signed amount/price mismatch".into());
        }
    } else if shares != target
        || (principal - shares.checked_mul(price).ok_or("signed cost overflow")?).abs()
            > Decimal::new(1, 6)
    {
        return Err("funding signed amount/price mismatch".into());
    }
    let mut matched = None;

    let v3 = polymarket_client_sdk_v2::clob::types::OrderPayload::new_v3(
        payload.order.clone(),
        payload.expiration,
    );
    for neg_risk in [false, true] {
        let config = polymarket_client_sdk_v2::contract_config(binding.chain_id, neg_risk)
            .ok_or("missing exchange config")?;
        let addresses = super::order_hash::ExchangeAddresses::from_config(config);
        for (candidate, exchange) in [
            (&signed.payload, config.exchange_v2),
            (&v3, config.exchange_v3),
        ] {
            let Some(exchange) = exchange else { continue };
            let hash =
                super::order_hash::expected_order_id(candidate, &addresses, binding.chain_id)
                    .map_err(|_| "invalid funding order digest")?;
            if format!("{hash:#x}").eq_ignore_ascii_case(&envelope.expected_taker_order_id) {
                matched = Some(format!("{exchange:#x}"));
            }
        }
    }
    Ok(VerifiedFundingOrder {
        exchange: matched.ok_or("funding order digest mismatch")?,
        shares,
        principal,
        budget_buy,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn data(side: u64, maker: u64, taker: u64, fee: u64) -> String {
        format!(
            "0x{side:064x}{:064x}{maker:064x}{taker:064x}{fee:064x}{:064x}{:064x}",
            900001, 0, 0
        )
    }
    #[test]
    fn buy_cash_includes_fee_once_and_sell_cash_is_net_of_fee() {
        let buy = decode_cash(&data(0, 28_000_000, 56_000_000, 250_000)).unwrap();
        assert_eq!(
            buy,
            (
                Decimal::from(56),
                Decimal::from(28),
                Decimal::new(25, 2),
                Decimal::new(-2825, 2)
            )
        );
        let sell = decode_cash(&data(1, 2_000_000, 860_000, 34_310)).unwrap();
        assert_eq!(
            sell,
            (
                Decimal::from(2),
                Decimal::new(86, 2),
                Decimal::new(3431, 5),
                Decimal::new(82569, 5)
            )
        );
    }
    #[test]
    fn malformed_or_negative_net_settlement_is_never_zero_cash() {
        for malformed in [
            "0x".into(),
            data(3, 1, 1, 0),
            data(1, 1, 10, 11),
            data(0, 0, 10, 0),
            format!("0x{}", "f".repeat(448)),
        ] {
            assert!(decode_cash(&malformed).is_err());
        }
    }
}

/// Audit progress only. Loading this value never constructs a verified proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CashCheckpoint {
    pub start: Anchor,
    pub end: Anchor,
    pub evidence_digest: String,
}
#[async_trait::async_trait]
pub trait FundingProgress: Send + Sync {
    async fn load(&self, request: &ReconciliationRequest) -> Result<Vec<CashCheckpoint>, String>;
    async fn save(
        &self,
        request: &ReconciliationRequest,
        checkpoint: &CashCheckpoint,
    ) -> Result<(), String>;
    async fn invalidate(&self, request: &ReconciliationRequest, from: u64) -> Result<(), String>;
}
