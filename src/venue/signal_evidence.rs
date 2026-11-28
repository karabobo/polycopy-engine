//! Read-only successful-receipt evidence for existing Activity groups.
//! This is not finality, a balance proof, or authorization to execute pending.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SignalMember {
    pub exchange: String,
    pub log_index: i64,
    pub order_hash: String,
    pub shares: String,
    pub principal: String,
    pub fee: String,
}
/// Fields are private: only the RPC verifier can issue this capability.
#[derive(Debug, Clone)]
pub struct SignalGroupProof {
    tx_hash: String,
    wallet: String,
    token: String,
    side: String,
    block_hash: String,
    members: Vec<SignalMember>,
}

impl SignalGroupProof {
    pub fn tx_hash(&self) -> &str {
        &self.tx_hash
    }
    pub fn wallet(&self) -> &str {
        &self.wallet
    }
    pub fn token(&self) -> &str {
        &self.token
    }
    pub fn side(&self) -> &str {
        &self.side
    }
    pub fn block_hash(&self) -> &str {
        &self.block_hash
    }
    pub fn members(&self) -> &[SignalMember] {
        &self.members
    }
    #[cfg(all(test, feature = "ingest"))]
    pub(crate) fn fixture(
        tx_hash: String,
        wallet: String,
        token: String,
        side: String,
        block_hash: String,
        members: Vec<SignalMember>,
    ) -> Self {
        Self {
            tx_hash,
            wallet,
            token,
            side,
            block_hash,
            members,
        }
    }
    #[cfg(all(test, feature = "ingest"))]
    pub(crate) fn members_mut(&mut self) -> &mut Vec<SignalMember> {
        &mut self.members
    }
    #[cfg(all(test, feature = "ingest"))]
    pub(crate) fn set_tx_hash(&mut self, tx: String) {
        self.tx_hash = tx;
    }
}

#[cfg(test)]
#[path = "signal_evidence_tests.rs"]
mod tests;

use super::gtd_chain_evidence::{Rpc, EXCHANGES, TOPIC};
use alloy::primitives::U256;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::{collections::BTreeSet, str::FromStr};
fn hex(s: &str, bytes: usize) -> Result<String, String> {
    if s.len() != 2 + bytes * 2
        || !s.starts_with("0x")
        || !s[2..].bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err("invalid signal evidence identifier".into());
    }
    Ok(s.to_ascii_lowercase())
}
fn text(v: &Value) -> Result<&str, String> {
    v.as_str().ok_or("missing signal receipt field".into())
}
fn number(v: &Value) -> Result<u64, String> {
    u64::from_str_radix(
        text(v)?
            .strip_prefix("0x")
            .ok_or("non-hex receipt number")?,
        16,
    )
    .map_err(|_| "invalid receipt number".into())
}
fn atomic(s: &str) -> Result<String, String> {
    let n = U256::from_str_radix(s, 16).map_err(|_| "invalid ABI word")?;
    let n =
        Decimal::from_str(&n.to_string()).map_err(|_| "ABI amount exceeds exact decimal range")?;
    Ok((n / Decimal::from(1_000_000u64)).normalize().to_string())
}
impl Rpc {
    /// Fetch outside the signal-to-submit path. Every endpoint must independently
    /// agree on a successful Polygon receipt and its current canonical block.
    /// No receipt/failure response is interpreted as zero fills.
    pub async fn prove_signal_group(
        &self,
        tx: &str,
        wallet: &str,
        token: &str,
        side: &str,
    ) -> Result<SignalGroupProof, String> {
        let tx = hex(tx, 32)?;
        let wallet = hex(wallet, 20)?;
        let token = U256::from_str(token)
            .map_err(|_| "invalid signal token")?
            .to_string();
        if !matches!(side, "BUY" | "SELL") {
            return Err("invalid signal side".into());
        }
        let mut agreement: Option<(String, Vec<SignalMember>)> = None;
        for endpoint in &self.endpoints {
            if number(&self.call(endpoint, "eth_chainId", json!([])).await?)? != 137 {
                return Err("signal RPC is not Polygon".into());
            }
            let receipt = self
                .call(endpoint, "eth_getTransactionReceipt", json!([tx]))
                .await?;
            if number(&receipt["status"])? != 1
                || hex(text(&receipt["transactionHash"])?, 32)? != tx
            {
                return Err("unsuccessful or mismatched signal receipt".into());
            }
            let block = hex(text(&receipt["blockHash"])?, 32)?;
            let height = number(&receipt["blockNumber"])?;
            let header = self
                .call(
                    endpoint,
                    "eth_getBlockByNumber",
                    json!([format!("0x{height:x}"), false]),
                )
                .await?;
            if number(&header["number"])? != height || hex(text(&header["hash"])?, 32)? != block {
                return Err("signal receipt block is not canonical".into());
            }
            let transactions = header["transactions"]
                .as_array()
                .ok_or("missing block transaction list")?;
            if !transactions
                .iter()
                .any(|t| t.as_str().is_some_and(|s| s.eq_ignore_ascii_case(&tx)))
            {
                return Err("signal transaction absent from canonical block".into());
            }
            let logs = receipt["logs"].as_array().ok_or("missing receipt logs")?;
            if logs.len() > 10_000 {
                return Err("signal receipt exceeds log bound".into());
            }
            let mut members = Vec::new();
            let mut indices = BTreeSet::new();
            for log in logs {
                let exchange = hex(text(&log["address"])?, 20)?;
                if !EXCHANGES.contains(&exchange.as_str()) {
                    continue;
                }
                let topics = log["topics"].as_array().ok_or("missing exchange topics")?;
                if topics
                    .first()
                    .and_then(Value::as_str)
                    .is_none_or(|s| !s.eq_ignore_ascii_case(TOPIC))
                {
                    continue;
                }
                if topics.len() != 4 {
                    return Err("unsupported OrderFilled topics".into());
                }
                let owner = hex(text(&topics[2])?, 32)?;
                if owner[2..26] != "0".repeat(24) {
                    return Err("invalid indexed maker address".into());
                }
                if owner[26..] != wallet[2..] {
                    continue;
                }
                if log["removed"].as_bool() == Some(true)
                    || hex(text(&log["transactionHash"])?, 32)? != tx
                    || hex(text(&log["blockHash"])?, 32)? != block
                    || number(&log["blockNumber"])? != height
                {
                    return Err("unbound or removed signal fill".into());
                }
                let index = number(&log["logIndex"])?;
                if index > i64::MAX as u64 || !indices.insert(index) {
                    return Err("duplicate or invalid signal log index".into());
                }
                let data = text(&log["data"])?;
                if data.len() != 450
                    || !data.starts_with("0x")
                    || !data[2..].bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err("unsupported OrderFilled ABI".into());
                }
                let word = |i: usize| &data[2 + i * 64..2 + (i + 1) * 64];
                let side_number =
                    U256::from_str_radix(word(0), 16).map_err(|_| "invalid fill side")?;
                let decoded_side = if side_number == U256::ZERO {
                    "BUY"
                } else if side_number == U256::from(1) {
                    "SELL"
                } else {
                    return Err("unsupported fill side".into());
                };
                let decoded_token = U256::from_str_radix(word(1), 16)
                    .map_err(|_| "invalid fill token")?
                    .to_string();
                if decoded_side != side || decoded_token != token {
                    continue;
                }
                let making = atomic(word(2))?;
                let taking = atomic(word(3))?;
                let (principal, shares) = if side == "BUY" {
                    (making, taking)
                } else {
                    (taking, making)
                };
                let fee = atomic(word(4))?;
                if Decimal::from_str(&shares).map_err(|_| "invalid shares")? <= Decimal::ZERO
                    || Decimal::from_str(&principal).map_err(|_| "invalid principal")?
                        <= Decimal::ZERO
                {
                    return Err("nonpositive signal fill".into());
                }
                if side == "SELL"
                    && Decimal::from_str(&fee).map_err(|_| "invalid fee")?
                        > Decimal::from_str(&principal).map_err(|_| "invalid principal")?
                {
                    return Err("fee exceeds sell proceeds".into());
                }
                members.push(SignalMember {
                    exchange,
                    log_index: index as i64,
                    order_hash: hex(text(&topics[1])?, 32)?,
                    shares,
                    principal,
                    fee,
                });
            }
            if members.is_empty() {
                return Err("no exact-wallet signal members".into());
            }
            members.sort();
            let observation = (block, members);
            if agreement
                .as_ref()
                .is_some_and(|prior| prior != &observation)
            {
                return Err("signal RPC receipt disagreement".into());
            }
            agreement = Some(observation);
        }
        let (block_hash, members) = agreement.ok_or("no signal RPC evidence")?;
        Ok(SignalGroupProof {
            tx_hash: tx,
            wallet,
            token,
            side: side.into(),
            block_hash,
            members,
        })
    }
}
