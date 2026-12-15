//! Strict V2-market position reads from the PositionManager (ADR 0006).
//!
//! Polymarket V2 markets keep outcome positions in the PositionManager
//! ERC-1155, not in the Conditional Tokens contract. The CLOB
//! `balance-allowance` endpoint returns zero, without an error, for assets it
//! does not track, so it cannot be the strict position source for V2 tokens.
//! This reader asks the chain directly with the ERC-1155
//! `balanceOf(owner, positionId)` view.
//!
//! Strictness rules:
//! - every endpoint error, a non-Polygon chain, and any result that is not
//!   exactly one 32-byte word stays an error, never zero (a call to an address
//!   without code returns `0x`);
//! - endpoints are tried cyclically starting with the last successful endpoint and the first valid answer wins;
//! - errors name endpoints by index only, because RPC URLs may embed keys.
use std::{
    fmt,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use polymarket_client_sdk_v2::types::{Address, Decimal, U256};
use serde_json::{json, Value};

/// PositionManager behind Exchange V3 on Polygon. Verified on 2026-12-03:
/// `ExchangeV3.POSITION_MANAGER()` returns this address on both production
/// RPC endpoints.
pub const POSITION_MANAGER: &str = "0x006F54F7f9A22e0000CC2AB60031000000ae9fEF";
/// 1-3 distinct HTTPS JSON-RPC endpoints, comma separated.
pub const RPCS_ENV: &str = "POLYCOPY_POSITION_RPCS";
/// `balanceOf(address,uint256)`.
const BALANCE_OF_SELECTOR: &str = "00fdd58e";
const POLYGON_CHAIN_ID: &str = "0x89";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
/// PositionManager balances use the collateral's six decimals.
const ATOMIC_SCALE: u32 = 6;
const MODULE_SHIFT: usize = 248;
const MODULE_BINARY: u8 = 1;
const MODULE_NEG_RISK: u8 = 2;

/// True when the token has the shape of a binary or neg-risk V2 position ID
/// (`moduleId` in the top byte). V1 conditional-token IDs are hashes, so a
/// few also match; callers confirm with the market version before treating
/// a token as V2.
pub fn has_v2_position_shape(token: U256) -> bool {
    matches!(
        u8::try_from(token >> MODULE_SHIFT).unwrap_or(u8::MAX),
        MODULE_BINARY | MODULE_NEG_RISK
    )
}

#[async_trait]
pub trait JsonRpc: Send + Sync {
    fn endpoints(&self) -> usize;
    async fn call(&self, endpoint: usize, method: &str, params: Value) -> Result<Value, String>;
}

struct HttpJsonRpc {
    client: reqwest::Client,
    urls: Vec<String>,
}

#[async_trait]
impl JsonRpc for HttpJsonRpc {
    fn endpoints(&self) -> usize {
        self.urls.len()
    }

    async fn call(&self, endpoint: usize, method: &str, params: Value) -> Result<Value, String> {
        let url = self.urls.get(endpoint).ok_or("unknown endpoint")?;
        let response = self
            .client
            .post(url)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await
            .map_err(|_| format!("{method} transport failure"))?;
        if !response.status().is_success() {
            return Err(format!("{method} HTTP {}", response.status().as_u16()));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|_| format!("{method} malformed JSON"))?;
        if body.get("error").is_some_and(|error| !error.is_null()) {
            return Err(format!("{method} RPC error"));
        }
        body.get("result")
            .cloned()
            .filter(|value| !value.is_null())
            .ok_or_else(|| format!("{method} missing result"))
    }
}

/// Reads one owner's V2 positions. The owner is the account that holds the
/// positions: the funder for proxy/safe accounts, otherwise the signer.
pub struct V2PositionReader {
    rpc: Arc<dyn JsonRpc>,
    owner: Address,
    preferred_endpoint: AtomicUsize,
    chain_verified: Vec<AtomicBool>,
}

impl fmt::Debug for V2PositionReader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print endpoint URLs; they may embed provider keys.
        formatter
            .debug_struct("V2PositionReader")
            .field("endpoints", &self.rpc.endpoints())
            .finish_non_exhaustive()
    }
}

impl V2PositionReader {
    pub fn with_rpc(rpc: Arc<dyn JsonRpc>, owner: Address) -> Self {
        let chain_verified = (0..rpc.endpoints())
            .map(|_| AtomicBool::new(false))
            .collect();
        Self {
            rpc,
            owner,
            preferred_endpoint: AtomicUsize::new(0),
            chain_verified,
        }
    }

    /// `None` when `POLYCOPY_POSITION_RPCS` is unset: V2 position reads then
    /// fail strictly instead of falling back to the CLOB.
    pub fn from_env(owner: Address) -> Result<Option<Self>, String> {
        Self::from_value(std::env::var(RPCS_ENV).ok().as_deref(), owner)
    }

    pub fn from_value(raw: Option<&str>, owner: Address) -> Result<Option<Self>, String> {
        let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
            return Ok(None);
        };
        let urls: Vec<String> = raw.split(',').map(|url| url.trim().to_owned()).collect();
        let unique: std::collections::HashSet<_> = urls.iter().collect();
        if urls.len() > 3
            || unique.len() != urls.len()
            || urls.iter().any(|url| !url.starts_with("https://"))
        {
            return Err(format!(
                "{RPCS_ENV} needs 1 to 3 distinct HTTPS RPC endpoints"
            ));
        }
        let client = reqwest::Client::builder()
            .user_agent("polycopy-v2-position/1.0")
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|_| "V2 position RPC client setup failed".to_owned())?;
        Ok(Some(Self::with_rpc(
            Arc::new(HttpJsonRpc { client, urls }),
            owner,
        )))
    }

    /// Strict balance in shares. Any failure on every endpoint is an error.
    pub async fn balance(&self, token: U256) -> Result<Decimal, String> {
        if !has_v2_position_shape(token) {
            return Err("token is not a binary or neg-risk V2 position".into());
        }
        let data = format!(
            "0x{BALANCE_OF_SELECTOR}{:0>64}{token:064x}",
            hex_lower(self.owner.as_slice())
        );
        let mut failures = Vec::new();
        let count = self.rpc.endpoints();
        let first = self.preferred_endpoint.load(Ordering::Relaxed);
        for offset in 0..count {
            let endpoint = (first + offset) % count;
            match self.balance_on(endpoint, &data).await {
                Ok(balance) => {
                    self.preferred_endpoint.store(endpoint, Ordering::Relaxed);
                    return Ok(balance);
                }
                Err(error) => failures.push(format!("endpoint {endpoint}: {error}")),
            }
        }
        Err(format!("V2 position query failed: {}", failures.join("; ")))
    }

    async fn balance_on(&self, endpoint: usize, data: &str) -> Result<Decimal, String> {
        if !self.chain_verified[endpoint].load(Ordering::Acquire) {
            let chain = self.rpc.call(endpoint, "eth_chainId", json!([])).await?;
            if chain.as_str() != Some(POLYGON_CHAIN_ID) {
                return Err("endpoint is not Polygon mainnet".into());
            }
            self.chain_verified[endpoint].store(true, Ordering::Release);
        }
        let result = self
            .rpc
            .call(
                endpoint,
                "eth_call",
                json!([{"to": POSITION_MANAGER, "data": data}, "latest"]),
            )
            .await?;
        decode_balance(&result)
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Exactly one 32-byte word. `0x` (no contract code) is an error, not zero.
fn decode_balance(result: &Value) -> Result<Decimal, String> {
    let raw = result
        .as_str()
        .and_then(|raw| raw.strip_prefix("0x"))
        .filter(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or("balanceOf result is not one 32-byte word")?;
    let atomic = U256::from_str_radix(raw, 16).map_err(|_| "invalid balanceOf result")?;
    let atomic = i128::try_from(atomic).map_err(|_| "balanceOf result out of range")?;
    Decimal::try_from_i128_with_scale(atomic, ATOMIC_SCALE)
        .map(|value| value.normalize())
        .map_err(|_| "balanceOf result out of range".into())
}

#[cfg(test)]
#[path = "v2_position_tests.rs"]
mod tests;
