//! Shared signed identity and block interval for operator GTD evidence scans.
use chrono::{DateTime, Duration, Utc};
use polycopy_engine::{
    copytrading::{PersistentError, PreparedOrderEnvelope},
    venue::{
        gtd_chain_evidence::Rpc, gtd_signed_identity::verify_v2_identity,
        intl_clob_exec::IntlClobCopyAdapter,
    },
};
use polymarket_client_sdk_v2::types::U256;
use std::str::FromStr;

pub(super) struct ChainScan {
    pub rpc: Rpc,
    pub signed_exchange: String,
    pub start_time: DateTime<Utc>,
    pub first: u64,
    pub end: u64,
}

impl ChainScan {
    pub async fn prepare(
        adapter: &IntlClobCopyAdapter,
        envelope: &PreparedOrderEnvelope,
        funder: &str,
        submitted: DateTime<Utc>,
        settled: DateTime<Utc>,
    ) -> Result<Self, PersistentError> {
        let refuse = PersistentError::Config;
        let token = U256::from_str(&envelope.token_id)
            .map_err(|_| refuse("invalid token for neg-risk query".into()))?;
        let neg_risk = adapter
            .client()
            .neg_risk(token)
            .await
            .map_err(|_| refuse("neg-risk lookup failed".into()))?
            .neg_risk;
        let signed_exchange = verify_v2_identity(envelope, funder, neg_risk).map_err(refuse)?;
        let endpoints = std::env::var("POLYCOPY_GTD_CHAIN_RPCS").map_err(|_| {
            refuse("set POLYCOPY_GTD_CHAIN_RPCS to two independent HTTPS endpoints".into())
        })?;
        let rpc = Rpc::new(
            endpoints
                .split(',')
                .map(str::trim)
                .map(str::to_owned)
                .collect(),
        )
        .map_err(refuse)?;
        let start_time = submitted
            .checked_sub_signed(Duration::seconds(1))
            .ok_or_else(|| refuse("invalid submission window".into()))?;
        let start_seconds = u64::try_from(start_time.timestamp())
            .map_err(|_| refuse("submission window precedes chain genesis".into()))?;
        let first = rpc.first_block_at(start_seconds).await.map_err(refuse)?;
        // The caller has established submitted <= expires < settled.
        let end = rpc
            .first_block_at(settled.timestamp() as u64)
            .await
            .map_err(refuse)?;
        Ok(Self {
            rpc,
            signed_exchange,
            start_time,
            first,
            end,
        })
    }
}
