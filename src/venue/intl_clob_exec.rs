//! Live `CopyExecution` adapter for the Polymarket Intl CLOB.
//!
//! Read methods delegate to [`IntlClobReadAdapter`]. `submit_exact_envelope`
//! reconstructs the persisted signed order and calls `post_order` once. A
//! transport error is [`SubmitError::Transport`]; a 4xx venue refusal is
//! [`SubmitError::Rejected`]. Tests in this module never contact the venue.

use std::{collections::HashMap, fs, path::PathBuf, str::FromStr};

use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use polymarket_client_sdk_v2::{
    auth::{state::Authenticated, Credentials, LocalSigner, Normal, Signer as _},
    clob::{types::SignatureType, Client, Config},
    types::Decimal,
    POLYGON,
};

use crate::venue::{
    execution_contract::{CopyExecution, PreparedOrderEnvelope, SubmissionFeedback, SubmitError},
    intl_clob::{IntlClobReadAdapter, OutcomeTokenId, StrictTokenBalanceReader},
    signed_order::reconstruct_signed_order,
    trade_history_recovery::{
        lookup_prepared_fak_in_trade_history, TradeHistoryLookup, TradeHistoryWindow,
    },
    types::{OrderId, VenueOrderState},
    OrderReceipt,
};

const CLOB_HOST: &str = "https://clob.polymarket.com";
// Test-only routing for debug binaries. Release builds never read this override.
#[cfg(debug_assertions)]
fn debug_clob_host(raw: &str) -> Result<&str, CopyAdapterError> {
    let invalid = || {
        CopyAdapterError::ClientInitialization(polymarket_client_sdk_v2::error::Error::validation(
            "debug CLOB endpoint must be HTTP loopback with an explicit port",
        ))
    };
    let url = reqwest::Url::parse(raw).map_err(|_| invalid())?;
    if url.scheme() != "http"
        || !matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
        || url.port().is_none_or(|port| port == 0)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(raw)
}

const PRIVATE_KEY_ENV: &str = "POLYCOPY_CLOB_PRIVATE_KEY";
const API_KEY_ENV: &str = "POLYCOPY_CLOB_L2_API_KEY";
const API_SECRET_ENV: &str = "POLYCOPY_CLOB_L2_API_SECRET";
const API_PASSPHRASE_ENV: &str = "POLYCOPY_CLOB_L2_API_PASSPHRASE";
const API_NONCE_ENV: &str = "POLYCOPY_CLOB_L2_NONCE";
const SIGNATURE_TYPE_ENV: &str = "POLYCOPY_CLOB_SIGNATURE_TYPE";
const FUNDER_ENV: &str = "POLYCOPY_CLOB_FUNDER";
/// EXEC-31 phase 3: `refuse` (default) or `sign` for Polymarket V2 markets.
pub const V2_MARKETS_ENV: &str = "POLYCOPY_V2_MARKETS";
/// Per-order USDC cap for V2-market BUYs; required when V2 orders are signed.
pub const V2_MAX_ORDER_USDC_ENV: &str = "POLYCOPY_V2_MAX_ORDER_USDC";
/// Sanity ceiling for the V2 cap: the cap exists to keep first V2 orders small.
const V2_MAX_ORDER_USDC_CEILING: i64 = 1_000;

/// `None` while V2 markets are refused; `Some(cap)` when V2 position orders
/// are signed with a per-order BUY cap. Fails closed on any other value, and
/// signing without a cap is a configuration error.
pub fn v2_order_cap_from_values(
    markets: Option<&str>,
    cap: Option<&str>,
) -> Result<Option<Decimal>, String> {
    match markets.map(str::trim).filter(|v| !v.is_empty()) {
        None | Some("refuse") => Ok(None),
        Some("sign") => {
            let raw = cap
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| format!("{V2_MARKETS_ENV}=sign requires {V2_MAX_ORDER_USDC_ENV}"))?;
            let cap: Decimal = raw
                .parse()
                .map_err(|_| format!("{V2_MAX_ORDER_USDC_ENV} must be a decimal"))?;
            if cap < Decimal::ONE
                || cap > Decimal::from(V2_MAX_ORDER_USDC_CEILING)
                || cap.round_dp(2) != cap
            {
                return Err(format!(
                    "{V2_MAX_ORDER_USDC_ENV} must be a cent amount from 1 to {V2_MAX_ORDER_USDC_CEILING}"
                ));
            }
            Ok(Some(cap.normalize()))
        }
        Some(_) => Err(format!("{V2_MARKETS_ENV} must be refuse or sign")),
    }
}
const SYSTEMD_CREDENTIALS_DIRECTORY_ENV: &str = "CREDENTIALS_DIRECTORY";
const SYSTEMD_SECRET_CREDENTIAL_NAME: &str = "polycopy-copy-secrets";

/// Authenticated CLOB client plus the read-only adapter used for balances
/// and trade-history recovery.
#[derive(Clone, Debug)]
pub struct IntlClobCopyAdapter {
    client: Client<Authenticated<Normal>>,
    read: IntlClobReadAdapter,
    signer: PrivateKeySigner,
    funder: Option<Address>,
    signature_type: SignatureType,
    /// `Some(cap)` when V2-market position orders are signed (EXEC-31).
    v2_order_cap: Option<Decimal>,
    markets: std::sync::Arc<
        tokio::sync::Mutex<
            HashMap<
                String,
                (
                    tokio::time::Instant,
                    polymarket_client_sdk_v2::clob::types::response::MarketResponse,
                ),
            >,
        >,
    >,
}

/// Credential identity exposed only to the application's startup binding check.
/// Deliberately has no Debug implementation: identities should not enter logs.
pub(crate) struct AuthenticatedIdentity {
    pub signer: String,
    pub funder: Option<String>,
    pub signature_type: &'static str,
}

impl IntlClobCopyAdapter {
    pub async fn from_env() -> Result<Self, CopyAdapterError> {
        #[cfg(debug_assertions)]
        let debug_host = std::env::var("POLYCOPY_DEBUG_CLOB_HOST").ok();
        #[cfg(debug_assertions)]
        let host = match debug_host.as_deref() {
            Some(raw) => debug_clob_host(raw)?,
            None => CLOB_HOST,
        };
        #[cfg(not(debug_assertions))]
        let host = CLOB_HOST;
        let systemd_secrets = load_systemd_secret_credential()?;
        let lookup = |name: &str| match &systemd_secrets {
            // When started by systemd, secret material must come exclusively
            // from the service-private credential file. Public runtime bounds
            // (funder, signature type, limits) may remain in EnvironmentFile.
            Some(secrets) if secret_environment_name(name).is_some() => secrets.get(name).cloned(),
            _ => std::env::var(name).ok(),
        };
        let private_key = required(&lookup, PRIVATE_KEY_ENV)?;
        let signer = LocalSigner::from_str(&private_key)
            .map_err(|_| CopyAdapterError::InvalidPrivateKey)?
            .with_chain_id(Some(POLYGON));

        let unauthenticated =
            Client::new(host, Config::default()).map_err(CopyAdapterError::ClientInitialization)?;
        let credentials = match credential_source_from_lookup(&lookup)? {
            CredentialSource::Existing {
                api_key,
                api_secret,
                api_passphrase,
            } => {
                let key_uuid = api_key
                    .parse()
                    .map_err(|_| CopyAdapterError::InvalidApiKey)?;
                Credentials::new(key_uuid, api_secret, api_passphrase)
            }
            CredentialSource::Derive { nonce } => unauthenticated
                .derive_api_key(&signer, nonce)
                .await
                .map_err(CopyAdapterError::CredentialDerivation)?,
        };

        let signature_type = match optional(&lookup, SIGNATURE_TYPE_ENV) {
            Some(raw) => raw
                .parse::<ClobSignatureType>()
                .map_err(|_| CopyAdapterError::InvalidSignatureType)?
                .as_sdk(),
            None => SignatureType::Eoa,
        };
        let funder = match optional(&lookup, FUNDER_ENV) {
            Some(raw) => Some(
                Address::from_str(raw.trim())
                    .map_err(|_| CopyAdapterError::InvalidFunderAddress)?,
            ),
            None => None,
        };
        match (&signature_type, funder) {
            (SignatureType::Eoa, Some(_)) => return Err(CopyAdapterError::UnexpectedFunder),
            (SignatureType::Poly1271 | SignatureType::Proxy | SignatureType::GnosisSafe, None) => {
                return Err(CopyAdapterError::MissingFunder)
            }
            (
                SignatureType::Poly1271 | SignatureType::Proxy | SignatureType::GnosisSafe,
                Some(addr),
            ) if addr.is_zero() => return Err(CopyAdapterError::InvalidFunderAddress),
            _ => {}
        }

        // Validated before authenticating so a bad value fails closed early.
        // Positions live with the funder for proxy/safe accounts (ADR 0006).
        let v2_positions = crate::venue::v2_position::V2PositionReader::from_env(
            funder.unwrap_or_else(|| signer.address()),
        )
        .map_err(CopyAdapterError::V2PositionConfig)?;
        let v2_order_cap = v2_order_cap_from_values(
            optional(&lookup, V2_MARKETS_ENV).as_deref(),
            optional(&lookup, V2_MAX_ORDER_USDC_ENV).as_deref(),
        )
        .map_err(CopyAdapterError::V2PositionConfig)?;
        if v2_order_cap.is_some() && v2_positions.is_none() {
            // Signing V2 orders without a strict V2 position source would
            // leave every V2 SELL unsizeable.
            return Err(CopyAdapterError::V2PositionConfig(format!(
                "{V2_MARKETS_ENV}=sign requires {}",
                crate::venue::v2_position::RPCS_ENV
            )));
        }
        let builder = unauthenticated
            .authentication_builder(&signer)
            .credentials(credentials)
            .signature_type(signature_type);
        let builder = match funder {
            Some(address) => builder.funder(address),
            None => builder,
        };
        let client = builder
            .authenticate()
            .await
            .map_err(CopyAdapterError::Authentication)?;
        let mut read = IntlClobReadAdapter::new(client.clone());
        if let Some(reader) = v2_positions {
            read = read.with_v2_positions(reader);
        }
        if let Some(cap) = v2_order_cap {
            read = read.with_v2_order_cap(cap);
        }
        Ok(Self {
            client,
            read,
            signer,
            funder,
            signature_type,
            v2_order_cap,
            markets: Default::default(),
        })
    }

    /// Read the already authenticated identity without consulting application
    /// policy, the ledger, environment variables, or the network.
    pub(crate) fn authenticated_identity(&self) -> Result<AuthenticatedIdentity, &'static str> {
        let signature_type = match self.signature_type {
            SignatureType::Eoa => "eoa",
            SignatureType::Proxy => "proxy",
            SignatureType::GnosisSafe => "gnosis_safe",
            SignatureType::Poly1271 => "poly1271",
            _ => return Err("unsupported signature type"),
        };
        Ok(AuthenticatedIdentity {
            signer: self.signer.address().to_string(),
            funder: self.funder.map(|value| value.to_string()),
            signature_type,
        })
    }

    /// Populate the signing client's own metadata caches; never builds or signs.
    ///
    /// `condition_id` is the market named by the leader event. When the token
    /// is cold, one `/clob-markets/{condition}` read primes tick size,
    /// neg-risk and fee info for every token of that market, replacing the
    /// per-token reads whose fee path costs two serial round trips
    /// (`/markets-by-token` then `/clob-markets`). It is only a hint: a failed
    /// read, or a market that does not list this token, leaves the normal
    /// per-token lookups below to fetch what is still missing.
    pub async fn warm_token_metadata(
        &self,
        token_id: &str,
        condition_id: Option<&str>,
    ) -> Result<(), String> {
        let token = token_id
            .parse::<polymarket_client_sdk_v2::types::U256>()
            .map_err(|error| error.to_string())?;
        if let Some(condition) =
            condition_id.filter(|_| self.client.cached_tick_size(token).is_none())
        {
            let (_, _) = tokio::join!(
                crate::venue::telemetry::measure(
                    "metadata_market_info",
                    self.client.clob_market_info(condition)
                ),
                crate::venue::telemetry::measure("metadata_version", self.client.version()),
            );
        }
        let (tick, risk, fee, version) = tokio::join!(
            crate::venue::telemetry::measure("metadata_tick", self.client.tick_size(token)),
            crate::venue::telemetry::measure("metadata_neg_risk", self.client.neg_risk(token)),
            crate::venue::telemetry::measure(
                "metadata_fee_exponent",
                self.client.fee_exponent(token)
            ),
            crate::venue::telemetry::measure("metadata_version", self.client.version()),
        );
        tick.map_err(|error| error.to_string())?;
        risk.map_err(|error| error.to_string())?;
        fee.map_err(|error| error.to_string())?;
        if version.map_err(|error| error.to_string())? == 1 {
            crate::venue::telemetry::measure("metadata_fee_rate", self.client.fee_rate_bps(token))
                .await
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    /// Non-blocking advisory lookup: missing, stale or contended means unknown.
    /// Never invokes the client or waits behind a refresh.
    pub(crate) fn cached_market_only(
        &self,
        condition: &str,
    ) -> Option<polymarket_client_sdk_v2::clob::types::response::MarketResponse> {
        let markets = self.markets.try_lock().ok()?;
        let (fetched, market) = markets.get(condition)?;
        (fetched.elapsed() < std::time::Duration::from_secs(60)).then(|| market.clone())
    }

    /// Cache raw responses only. Expiry of the signed order is derived later.
    pub async fn cached_market(
        &self,
        condition: &str,
    ) -> Result<polymarket_client_sdk_v2::clob::types::response::MarketResponse, String> {
        let cache_start = std::time::Instant::now();
        let mut markets = self.markets.lock().await;
        // Recurring markets can report today's midnight as end_date_iso
        // while still trading. Cache freshness depends only on monotonic TTL;
        // derive_gtd_market_spec checks closed/accepting_orders on every use.
        markets.retain(|_, (fetched, _)| fetched.elapsed() < std::time::Duration::from_secs(60));
        if let Some((_, market)) = markets.get(condition) {
            crate::venue::telemetry::record(
                "gtd_market_cache",
                cache_start.elapsed(),
                &[("cache_hit", 1)],
            );
            return Ok(market.clone());
        }
        // Never hold the cache lock over HTTP: a slow advisory warmer must
        // not serialize unrelated execution lookups behind its request.
        drop(markets);
        let market =
            crate::venue::telemetry::measure("gtd_market_fetch", self.client.market(condition))
                .await
                .map_err(|error| format!("market end lookup failed: {error}"))?;
        let mut markets = self.markets.lock().await;
        if markets.len() >= 256 {
            if let Some(oldest) = markets
                .iter()
                .min_by_key(|(_, (time, _))| *time)
                .map(|(key, _)| key.clone())
            {
                markets.remove(&oldest);
            }
        }
        markets.insert(
            condition.to_owned(),
            (tokio::time::Instant::now(), market.clone()),
        );
        Ok(market)
    }

    pub fn read_adapter(&self) -> &IntlClobReadAdapter {
        &self.read
    }

    pub fn client(&self) -> &Client<Authenticated<Normal>> {
        &self.client
    }

    /// Read-only incident diagnostic (SETTLE-01): the exact GTD order fields
    /// and the settlement classification the resting-order poll derives from
    /// them, using the same order lookup and unfiltered trade window.
    pub async fn gtd_settlement_diagnostic(&self, order_id: &str) -> Result<Vec<String>, String> {
        let response = self
            .client
            .order(order_id)
            .await
            .map_err(|error| error.to_string())?;
        let token = OutcomeTokenId::from_str(&response.asset_id.to_string())
            .map_err(|error| error.to_string())?;
        let after = crate::venue::gtd_settlement::history_after(response.created_at)
            .ok_or("invalid GTD creation time")?;
        let trades = self
            .read
            .trades_between_unfiltered(&token, after, chrono::Utc::now())
            .await
            .map_err(|error| error.to_string())?;
        let mut lines = vec![
            format!(
                "exact-order: status={} order_type={:?} side={:?} original_size={} size_matched={} created_at={}",
                response.status, response.order_type, response.side, response.original_size,
                response.size_matched, response.created_at
            ),
            format!("associate_trades={:?}", response.associate_trades),
            format!("window trades={}", trades.len()),
        ];
        for trade in &trades {
            let own: Vec<_> = trade
                .maker_orders
                .iter()
                .filter(|fill| fill.order_id == response.id)
                .collect();
            if own.is_empty() && !response.associate_trades.contains(&trade.trade_id) {
                continue;
            }
            lines.push(format!(
                "trade id={} role={:?} status={:?} own_fills={} amounts={:?}",
                trade.trade_id,
                trade.role,
                trade.status,
                own.len(),
                own.iter()
                    .map(|fill| fill.matched_amount.to_string())
                    .collect::<Vec<_>>()
            ));
        }
        lines.push(format!(
            "classification={:?}",
            crate::venue::gtd_settlement::verify_order_trades(&response, &trades)
        ));
        Ok(lines)
    }

    pub fn signer(&self) -> &PrivateKeySigner {
        &self.signer
    }

    /// True when V2-market position orders may be signed (EXEC-31 phase 3).
    pub fn v2_orders_enabled(&self) -> bool {
        self.v2_order_cap.is_some()
    }
}

/// Convert the CLOB response's maker/taker units to shares and principal.
pub fn receipt_from_submitted_envelope(
    envelope: &PreparedOrderEnvelope,
    making_amount: Decimal,
    taking_amount: Decimal,
) -> Result<OrderReceipt, String> {
    if envelope.side == "BUY" {
        envelope.matched_receipt(taking_amount, making_amount)
    } else {
        envelope.matched_receipt(making_amount, taking_amount)
    }
}

fn feedback_from_post_response(
    envelope: &PreparedOrderEnvelope,
    response: &polymarket_client_sdk_v2::clob::types::response::PostOrderResponse,
) -> Result<SubmissionFeedback, SubmitError> {
    use polymarket_client_sdk_v2::clob::types::OrderStatusType;
    if !response.success {
        return Err(SubmitError::Rejected(
            response.error_msg.clone().unwrap_or_default(),
        ));
    }
    if response.order_id.is_empty()
        || response.order_id != envelope.expected_taker_order_id
        || response.making_amount < Decimal::ZERO
        || response.taking_amount < Decimal::ZERO
    {
        return Err(SubmitError::Transport(
            "submission identity or quantities invalid".into(),
        ));
    }
    if envelope.order_type == "FAK" && response.status == OrderStatusType::Delayed {
        return Err(SubmitError::Delayed(
            "exact FAK accepted with DELAYED status".into(),
        ));
    }
    if response.status == OrderStatusType::Matched {
        if response.making_amount <= Decimal::ZERO || response.taking_amount <= Decimal::ZERO {
            return Err(SubmitError::Transport(
                "matched response lacks positive amounts".into(),
            ));
        }
        return receipt_from_submitted_envelope(
            envelope,
            response.making_amount,
            response.taking_amount,
        )
        .map(SubmissionFeedback::Matched)
        .map_err(SubmitError::Transport);
    }
    if envelope.order_type == "GTD" {
        return Ok(SubmissionFeedback::Accepted);
    }
    Err(SubmitError::Transport(format!(
        "FAK execution unresolved: status={}",
        response.status
    )))
}

// Legacy receipt consumers cannot mistake a match for confirmed settlement.
#[cfg(test)]
fn receipt_from_post_response(
    envelope: &PreparedOrderEnvelope,
    response: &polymarket_client_sdk_v2::clob::types::response::PostOrderResponse,
) -> Result<OrderReceipt, SubmitError> {
    match feedback_from_post_response(envelope, response)? {
        SubmissionFeedback::Matched(_) => {
            Err(SubmitError::Delayed("matched, settlement pending".into()))
        }
        SubmissionFeedback::Accepted => {
            receipt_from_submitted_envelope(envelope, Decimal::ZERO, Decimal::ZERO)
                .map_err(SubmitError::Transport)
        }
        SubmissionFeedback::Settled(receipt) => Ok(receipt),
    }
}

/// Classifies an SDK `post_order` error. HTTP 4xx is a definitive rejection;
/// anything else (5xx, transport, internal) is treated as possibly-sent.
pub fn classify_sdk_submit_error(error: &polymarket_client_sdk_v2::error::Error) -> SubmitError {
    if let Some(status) = error.downcast_ref::<polymarket_client_sdk_v2::error::Status>() {
        if status.status_code.is_client_error() {
            return SubmitError::Rejected(error.to_string());
        }
    }
    SubmitError::Transport(error.to_string())
}

#[allow(clippy::manual_async_fn)]
impl CopyExecution for IntlClobCopyAdapter {
    async fn cancel_order(&self, order_id: &OrderId) -> Result<OrderId, String> {
        let response = self
            .client
            .cancel_order(&order_id.0)
            .await
            .map_err(|e| e.to_string())?;
        if response.canceled.iter().any(|id| id == &order_id.0)
            && !response.not_canceled.contains_key(&order_id.0)
        {
            Ok(order_id.clone())
        } else {
            Err("venue did not acknowledge cancellation of the exact order".into())
        }
    }

    fn position_for_token_strict(
        &self,
        token_id: &str,
    ) -> impl std::future::Future<Output = Result<Decimal, String>> + Send {
        let token = OutcomeTokenId::from_str(token_id);
        let read = self.read.clone();
        async move {
            let token = token.map_err(|error| error.to_string())?;
            read.position_for_token_strict(&token)
                .await
                .map_err(|error| error.to_string())
        }
    }

    fn order_for_receipt(
        &self,
        order_id: &OrderId,
    ) -> impl std::future::Future<Output = Result<VenueOrderState, String>> + Send {
        let client = self.client.clone();
        let read = self.read.clone();
        let order_id_owned = order_id.0.clone();
        async move {
            let response = client
                .order(&order_id_owned)
                .await
                .map_err(|error| error.to_string())?;
            let mut gtd_settlement = crate::venue::types::GtdSettlement::Unverified;
            // Only resting-order polling/recovery reaches this read. The
            // signal-to-submit path and FAK submit response remain unchanged.
            if response.order_type == polymarket_client_sdk_v2::clob::types::OrderType::GTD
                && matches!(
                    response.status.to_string().to_ascii_lowercase().as_str(),
                    "matched"
                        | "filled"
                        | "confirmed"
                        | "mined"
                        | "canceled"
                        | "cancelled"
                        | "expired"
                )
            {
                let token = OutcomeTokenId::from_str(&response.asset_id.to_string())
                    .map_err(|error| error.to_string())?;
                let after = crate::venue::gtd_settlement::history_after(response.created_at)
                    .ok_or("invalid GTD creation time")?;
                let trades = read
                    .trades_between_unfiltered(&token, after, chrono::Utc::now())
                    .await
                    .map_err(|error| error.to_string())?;
                gtd_settlement =
                    crate::venue::gtd_settlement::verify_order_trades(&response, &trades);
            }
            Ok(VenueOrderState {
                gtd_settlement,
                order_id: OrderId(response.id),
                status: format!("{}", response.status),
                size_matched: response.size_matched,
            })
        }
    }

    fn query_prepared_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        let strict_fak = self.query_delayed_fak(envelope);
        let read = self.read.clone();
        let envelope = envelope.clone();
        async move {
            if envelope.order_type == "FAK" {
                return strict_fak.await;
            }
            let now = chrono::Utc::now();
            let window = TradeHistoryWindow::new(now - chrono::Duration::hours(24), now)
                .map_err(|error| error.to_string())?;
            match lookup_prepared_fak_in_trade_history(&read, &envelope, window).await {
                Ok(TradeHistoryLookup::Recovered {
                    filled_qty,
                    maker_notional_usdc,
                    ..
                }) => {
                    let receipt = envelope.matched_receipt(filled_qty, maker_notional_usdc)?;
                    Ok(Some(receipt))
                }
                Ok(TradeHistoryLookup::NotFound) => Ok(None),
                Err(error) => Err(error.to_string()),
            }
        }
    }

    fn query_delayed_fak(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        let client = self.client.clone();
        let read = self.read.clone();
        let envelope = envelope.clone();
        async move {
            let order = client
                .order(&envelope.expected_taker_order_id)
                .await
                .map_err(|e| e.to_string())?;
            let token = OutcomeTokenId::from_str(&envelope.token_id).map_err(|e| e.to_string())?;
            let after = crate::venue::gtd_settlement::history_after(order.created_at)
                .ok_or("invalid delayed FAK creation time")?;
            let trades = read
                .trades_between_unfiltered(&token, after, chrono::Utc::now())
                .await
                .map_err(|e| e.to_string())?;
            super::delayed_fak::settled_receipt(&envelope, &order, &trades)
        }
    }

    fn recover_delayed_fak(
        &self,
        envelope: &PreparedOrderEnvelope,
        submitted: chrono::DateTime<chrono::Utc>,
        now: chrono::DateTime<chrono::Utc>,
        zero_from: Option<chrono::DateTime<chrono::Utc>>,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        async move {
            let token = OutcomeTokenId::from_str(&envelope.token_id)
                .map_err(|_| "invalid delayed token")?;
            let after = submitted
                .checked_sub_signed(chrono::Duration::seconds(1))
                .ok_or("invalid submission time")?;
            super::delayed_fak::recover(
                envelope,
                submitted,
                now,
                zero_from,
                async {
                    self.client
                        .order(&envelope.expected_taker_order_id)
                        .await
                        .map_err(|_| "exact order unavailable".into())
                },
                async {
                    self.read
                        .trades_between_unfiltered(&token, after, now)
                        .await
                        .map_err(|_| "delayed FAK complete history unavailable".into())
                },
                // ADR 0003 (2026-11-16): no automatic chain recovery. With the
                // exact order unavailable, only the complete authenticated
                // history can close it: no trade for the order hash is a zero
                // fill; confirmed fills stay pending (token isolated) for the
                // operator path.
                |history, _settled| {
                    std::future::ready(super::delayed_fak::history_only_zero(envelope, history))
                },
            )
            .await
        }
    }

    fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<OrderReceipt, SubmitError>> + Send {
        async move {
            match self.submit_feedback(envelope).await? {
                SubmissionFeedback::Matched(_) => {
                    Err(SubmitError::Delayed("matched, settlement pending".into()))
                }
                SubmissionFeedback::Accepted => {
                    receipt_from_submitted_envelope(envelope, Decimal::ZERO, Decimal::ZERO)
                        .map_err(SubmitError::Transport)
                }
                SubmissionFeedback::Settled(receipt) => Ok(receipt),
            }
        }
    }

    fn submit_feedback(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<SubmissionFeedback, SubmitError>> + Send {
        let client = self.client.clone();
        let envelope = envelope.clone();
        async move {
            let signed_order = reconstruct_signed_order(&envelope.signed_order_json)
                .map_err(SubmitError::Local)?;
            let sdk_start = std::time::Instant::now();
            let (response, timing) = client.post_order_ack_with_timing(signed_order).await;
            if let Some(at) = timing.http.transport_started {
                crate::venue::telemetry::record_at(
                    "http_transport_start",
                    at,
                    std::time::Duration::ZERO,
                    &[],
                );
            }
            if let Some(at) = timing.http.transport_returned {
                crate::venue::telemetry::record_at(
                    "http_transport_return",
                    at,
                    std::time::Duration::ZERO,
                    &[(
                        "has_response",
                        u128::from(timing.http.status_code.is_some()),
                    )],
                );
            }
            let mut fields = vec![
                ("resolve_requested", u128::from(timing.resolve_requested)),
                ("resolve_queries", u128::from(timing.resolve_query_count)),
                ("resolve_query_us", timing.resolve_query_time.as_micros()),
                ("resolve_sleep_us", timing.resolve_sleep.as_micros()),
            ];
            for (name, value) in [
                ("build_auth_us", timing.build_auth),
                ("http_headers_us", timing.http.send_to_headers),
                ("http_body_us", timing.http.body_read_decode),
                ("typed_decode_us", timing.http.typed_decode),
                ("resolve_us", timing.resolve),
            ] {
                if let Some(value) = value {
                    fields.push((name, value.as_micros()));
                }
            }
            if let Some(status) = timing.http.status_code {
                fields.push(("http_status", u128::from(status)));
            }
            crate::venue::telemetry::record("sdk_submit", sdk_start.elapsed(), &fields);
            let response = match response {
                Ok(response) => response,
                Err(error) => return Err(classify_sdk_submit_error(&error)),
            };
            feedback_from_post_response(&envelope, &response)
        }
    }
}

#[derive(Clone, Debug)]
enum CredentialSource {
    Existing {
        api_key: String,
        api_secret: String,
        api_passphrase: String,
    },
    Derive {
        nonce: Option<u32>,
    },
}

fn credential_source_from_lookup<F>(lookup: &F) -> Result<CredentialSource, CopyAdapterError>
where
    F: Fn(&str) -> Option<String>,
{
    let api_key = optional(lookup, API_KEY_ENV);
    let api_secret = optional(lookup, API_SECRET_ENV);
    let api_passphrase = optional(lookup, API_PASSPHRASE_ENV);
    let supplied = [
        api_key.is_some(),
        api_secret.is_some(),
        api_passphrase.is_some(),
    ]
    .into_iter()
    .filter(|flag| *flag)
    .count();
    let nonce = optional(lookup, API_NONCE_ENV)
        .map(|raw| {
            raw.parse::<u32>()
                .map_err(|_| CopyAdapterError::InvalidL2Nonce)
        })
        .transpose()?;
    match supplied {
        0 => Ok(CredentialSource::Derive { nonce }),
        3 if nonce.is_none() => Ok(CredentialSource::Existing {
            api_key: api_key.expect("three supplied values include API key"),
            api_secret: api_secret.expect("three supplied values include API secret"),
            api_passphrase: api_passphrase.expect("three supplied values include API passphrase"),
        }),
        3 => Err(CopyAdapterError::NonceWithExistingCredentials),
        _ => Err(CopyAdapterError::IncompleteL2Credentials),
    }
}

fn required<F>(lookup: &F, name: &'static str) -> Result<String, CopyAdapterError>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .filter(|value| !value.trim().is_empty())
        .ok_or(CopyAdapterError::MissingPrivateKey)
}

fn optional<F>(lookup: &F, name: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name).filter(|value| !value.trim().is_empty())
}

type SystemdSecretValues = HashMap<&'static str, String>;

fn load_systemd_secret_credential() -> Result<Option<SystemdSecretValues>, CopyAdapterError> {
    let Some(directory) = std::env::var_os(SYSTEMD_CREDENTIALS_DIRECTORY_ENV) else {
        return Ok(None);
    };
    if directory.is_empty() {
        return Err(CopyAdapterError::EmptySystemdCredentialsDirectory);
    }
    let path = PathBuf::from(directory).join(SYSTEMD_SECRET_CREDENTIAL_NAME);
    let contents =
        fs::read_to_string(&path).map_err(|source| CopyAdapterError::SystemdCredentialRead {
            path: path.clone(),
            source,
        })?;
    parse_systemd_secret_credential(&contents).map(Some)
}

fn parse_systemd_secret_credential(
    contents: &str,
) -> Result<SystemdSecretValues, CopyAdapterError> {
    let mut values = SystemdSecretValues::new();
    for (index, raw_line) in contents.lines().enumerate() {
        let line = index + 1;
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let (raw_name, raw_value) = raw_line
            .split_once('=')
            .ok_or(CopyAdapterError::InvalidSystemdCredentialEntry { line })?;
        let raw_name = raw_name.trim();
        let name = secret_environment_name(raw_name).ok_or_else(|| {
            CopyAdapterError::UnexpectedSystemdCredentialName {
                line,
                name: raw_name.to_owned(),
            }
        })?;
        if values.insert(name, raw_value.to_owned()).is_some() {
            return Err(CopyAdapterError::DuplicateSystemdCredentialName { line, name });
        }
    }
    Ok(values)
}

fn secret_environment_name(name: &str) -> Option<&'static str> {
    match name {
        PRIVATE_KEY_ENV => Some(PRIVATE_KEY_ENV),
        API_KEY_ENV => Some(API_KEY_ENV),
        API_SECRET_ENV => Some(API_SECRET_ENV),
        API_PASSPHRASE_ENV => Some(API_PASSPHRASE_ENV),
        API_NONCE_ENV => Some(API_NONCE_ENV),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClobSignatureType {
    Eoa,
    Proxy,
    GnosisSafe,
    Poly1271,
}

impl ClobSignatureType {
    fn as_sdk(self) -> SignatureType {
        match self {
            Self::Eoa => SignatureType::Eoa,
            Self::Proxy => SignatureType::Proxy,
            Self::GnosisSafe => SignatureType::GnosisSafe,
            Self::Poly1271 => SignatureType::Poly1271,
        }
    }
}

impl std::str::FromStr for ClobSignatureType {
    type Err = CopyAdapterError;

    fn from_str(raw: &str) -> Result<Self, CopyAdapterError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "eoa" => Ok(Self::Eoa),
            "proxy" => Ok(Self::Proxy),
            "gnosis_safe" => Ok(Self::GnosisSafe),
            "poly1271" => Ok(Self::Poly1271),
            _ => Err(CopyAdapterError::InvalidSignatureType),
        }
    }
}

#[derive(Debug)]
pub enum CopyAdapterError {
    MissingPrivateKey,
    EmptySystemdCredentialsDirectory,
    SystemdCredentialRead {
        path: PathBuf,
        source: std::io::Error,
    },
    InvalidSystemdCredentialEntry {
        line: usize,
    },
    UnexpectedSystemdCredentialName {
        line: usize,
        name: String,
    },
    DuplicateSystemdCredentialName {
        line: usize,
        name: &'static str,
    },
    InvalidPrivateKey,
    InvalidApiKey,
    InvalidFunderAddress,
    UnexpectedFunder,
    MissingFunder,
    InvalidSignatureType,
    IncompleteL2Credentials,
    InvalidL2Nonce,
    NonceWithExistingCredentials,
    ClientInitialization(polymarket_client_sdk_v2::error::Error),
    CredentialDerivation(polymarket_client_sdk_v2::error::Error),
    Authentication(polymarket_client_sdk_v2::error::Error),
    /// `POLYCOPY_POSITION_RPCS` is set but invalid (ADR 0006).
    V2PositionConfig(String),
}

impl std::fmt::Display for CopyAdapterError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingPrivateKey => write!(formatter, "missing POLYCOPY_CLOB_PRIVATE_KEY"),
            Self::EmptySystemdCredentialsDirectory => write!(
                formatter,
                "CREDENTIALS_DIRECTORY is set but empty; copy-engine secret credential cannot be read"
            ),
            Self::SystemdCredentialRead { path, source } => write!(
                formatter,
                "unable to read systemd copy-engine secret credential at {}: {source}",
                path.display()
            ),
            Self::InvalidSystemdCredentialEntry { line } => write!(
                formatter,
                "systemd copy-engine secret credential line {line} must use NAME=VALUE"
            ),
            Self::UnexpectedSystemdCredentialName { line, name } => write!(
                formatter,
                "systemd copy-engine secret credential line {line} has unsupported name {name}"
            ),
            Self::DuplicateSystemdCredentialName { line, name } => write!(
                formatter,
                "systemd copy-engine secret credential line {line} repeats {name}"
            ),
            Self::InvalidPrivateKey => write!(formatter, "invalid CLOB signing key"),
            Self::InvalidApiKey => write!(formatter, "invalid CLOB L2 API key UUID"),
            Self::InvalidFunderAddress => write!(formatter, "invalid CLOB funder address"),
            Self::UnexpectedFunder => write!(formatter, "EOA mode must not set a funder"),
            Self::MissingFunder => write!(formatter, "non-EOA mode requires a funder"),
            Self::InvalidSignatureType => write!(
                formatter,
                "CLOB signature type must be eoa, proxy, gnosis_safe, or poly1271"
            ),
            Self::IncompleteL2Credentials => write!(
                formatter,
                "supply all three L2 credential variables or none to derive an existing credential"
            ),
            Self::InvalidL2Nonce => write!(formatter, "invalid L2 credential derivation nonce"),
            Self::NonceWithExistingCredentials => {
                write!(
                    formatter,
                    "L2 credential nonce is only valid when deriving credentials"
                )
            }
            Self::ClientInitialization(source) => {
                write!(formatter, "unable to initialize the CLOB client: {source}")
            }
            Self::CredentialDerivation(source) => {
                write!(
                    formatter,
                    "unable to derive an existing CLOB L2 API credential: {source}"
                )
            }
            Self::Authentication(source) => {
                write!(
                    formatter,
                    "unable to construct an authenticated CLOB client: {source}"
                )
            }
            Self::V2PositionConfig(reason) => write!(formatter, "{reason}"),
        }
    }
}

impl CopyAdapterError {
    /// True when a venue call failed in a way a later start can pass: a
    /// transport failure, a 5xx, or 429. Credential rejections (4xx), local
    /// configuration and validation errors stay fail-closed (OPS-04).
    pub fn is_transient(&self) -> bool {
        match self {
            Self::ClientInitialization(source)
            | Self::CredentialDerivation(source)
            | Self::Authentication(source) => sdk_error_is_transient(source),
            _ => false,
        }
    }
}

fn sdk_error_is_transient(error: &polymarket_client_sdk_v2::error::Error) -> bool {
    use polymarket_client_sdk_v2::error::{Kind, Status, StatusCode};
    match error.kind() {
        Kind::Status => error.downcast_ref::<Status>().is_some_and(|status| {
            status.status_code.is_server_error()
                || status.status_code == StatusCode::TOO_MANY_REQUESTS
        }),
        Kind::Internal => error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|error| error.is_connect() || error.is_timeout() || error.is_request()),
        _ => false,
    }
}

impl std::error::Error for CopyAdapterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ClientInitialization(source)
            | Self::CredentialDerivation(source)
            | Self::Authentication(source) => Some(source),
            Self::SystemdCredentialRead { source, .. } => Some(source),
            _ => None,
        }
    }
}

#[cfg(test)]
#[path = "metadata_cache_tests.rs"]
mod metadata_cache_tests;

#[cfg(test)]
mod startup_error_tests {
    use super::*;
    use polymarket_client_sdk_v2::error::{Error as SdkError, Method, StatusCode};

    fn status(code: StatusCode) -> SdkError {
        SdkError::status(
            code,
            Method::GET,
            "/auth/derive-api-key".to_owned(),
            "synthetic",
        )
    }

    // 2026-11-14 06:22 CST (OPS-04): an OS upgrade restarted the engine and
    // credential derivation failed with "error sending request". That is a
    // transport failure a later start can pass, not a credential mismatch.
    #[tokio::test]
    async fn transport_failure_during_credential_derivation_is_transient() {
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = closed.local_addr().unwrap().port();
        drop(closed);
        let transport = reqwest::Client::new()
            .get(format!("http://127.0.0.1:{port}/auth/derive-api-key"))
            .send()
            .await
            .unwrap_err();
        let error = CopyAdapterError::CredentialDerivation(SdkError::from(transport));
        assert!(error.is_transient(), "{error}");
    }

    #[test]
    fn venue_overload_is_transient_but_rejection_and_local_errors_are_not() {
        for code in [
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::TOO_MANY_REQUESTS,
        ] {
            assert!(
                CopyAdapterError::CredentialDerivation(status(code)).is_transient(),
                "{code}"
            );
            assert!(
                CopyAdapterError::ClientInitialization(status(code)).is_transient(),
                "{code}"
            );
            assert!(
                CopyAdapterError::Authentication(status(code)).is_transient(),
                "{code}"
            );
        }
        for code in [
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::BAD_REQUEST,
        ] {
            assert!(
                !CopyAdapterError::CredentialDerivation(status(code)).is_transient(),
                "{code}"
            );
        }
        assert!(
            !CopyAdapterError::CredentialDerivation(SdkError::validation("synthetic"))
                .is_transient()
        );
        assert!(!CopyAdapterError::MissingPrivateKey.is_transient());
        assert!(!CopyAdapterError::IncompleteL2Credentials.is_transient());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal as RustDecimal;

    fn envelope(side: &str, size: &str) -> PreparedOrderEnvelope {
        PreparedOrderEnvelope {
            token_id: "123456".to_owned(),
            side: side.to_owned(),
            price: "0.55".to_owned(),
            size: size.to_owned(),
            buy_budget_usdc: (side == "BUY").then(|| size.to_owned()),
            buy_shares_exact: false,
            salt: 1,
            order_type: "FAK".to_owned(),
            expires_at: None,
            post_only: false,
            expected_taker_order_id: "0xabc".to_owned(),
            signed_order_json: "{}".to_owned(),
        }
    }

    fn post_response(
        status: &str,
        making: &str,
        taking: &str,
    ) -> polymarket_client_sdk_v2::clob::types::response::PostOrderResponse {
        serde_json::from_value(serde_json::json!({
            "success": true, "errorMsg": "", "orderID": "0xabc", "status": status,
            "makingAmount": making, "takingAmount": taking, "tradeIDs": [], "transactionsHashes": []
        }))
        .unwrap()
    }

    #[test]
    fn fak_post_response_keeps_zero_or_delayed_results_uncertain() {
        for status in ["live", "unmatched", "matched", "future-status"] {
            for side in ["BUY", "SELL"] {
                assert!(
                    matches!(
                        receipt_from_post_response(
                            &envelope(side, "5"),
                            &post_response(status, "0", "0")
                        ),
                        Err(SubmitError::Transport(_))
                    ),
                    "status={status} side={side}"
                );
            }
        }
        assert!(matches!(
            receipt_from_post_response(&envelope("BUY", "5"), &post_response("delayed", "1", "2")),
            Err(SubmitError::Delayed(_))
        ));
        for (making, taking) in [("0", "2"), ("1", "0"), ("-1", "2"), ("1", "-2")] {
            assert!(matches!(
                receipt_from_post_response(
                    &envelope("BUY", "5"),
                    &post_response("matched", making, taking)
                ),
                Err(SubmitError::Transport(_))
            ));
        }
    }

    #[test]
    fn delayed_fak_ack_requires_exact_identity_and_nonnegative_amounts() {
        let expected = envelope("BUY", "5");
        for id in ["", "another-order"] {
            let mut response = post_response("delayed", "0", "0");
            response.order_id = id.into();
            assert!(matches!(
                receipt_from_post_response(&expected, &response),
                Err(SubmitError::Transport(_))
            ));
        }
        assert!(matches!(
            receipt_from_post_response(&expected, &post_response("delayed", "-1", "0")),
            Err(SubmitError::Transport(_))
        ));
    }

    #[test]
    fn matched_async_response_with_trade_ids_and_no_hashes_is_complete_feedback() {
        // The CLOB async execution pipeline returns tradeIDs without
        // transactionsHashes. Submission feedback only needs status and
        // amounts; settlement confirmation comes from trade history, never
        // from a transaction hash in this response.
        let response: polymarket_client_sdk_v2::clob::types::response::PostOrderResponse =
            serde_json::from_value(serde_json::json!({
                "success": true, "errorMsg": "", "orderID": "0xabc", "status": "matched",
                "makingAmount": "5", "takingAmount": "2.75",
                "tradeIDs": ["trade-a", "trade-b"], "transactionsHashes": []
            }))
            .unwrap();
        assert_eq!(response.trade_ids, vec!["trade-a", "trade-b"]);
        assert!(response.transaction_hashes.is_empty());
        assert!(matches!(
            feedback_from_post_response(&envelope("BUY", "5"), &response),
            Ok(SubmissionFeedback::Matched(_))
        ));
    }

    #[test]
    fn delayed_fak_ack_is_not_a_transport_failure() {
        let mut e = envelope("BUY", "5");
        e.expected_taker_order_id = "0xabc".into();
        let result = receipt_from_post_response(&e, &post_response("delayed", "0", "0"));
        assert!(!matches!(result, Err(SubmitError::Transport(_))));
        assert!(
            result.is_err(),
            "a pending acknowledgement is not a settled receipt"
        );
    }

    #[test]
    fn fak_post_response_preserves_matched_fill_and_explicit_rejection() {
        let SubmissionFeedback::Matched(receipt) =
            feedback_from_post_response(&envelope("BUY", "5"), &post_response("matched", "1", "2"))
                .unwrap()
        else {
            panic!("provisional match expected")
        };
        assert_eq!(receipt.filled_qty(), Decimal::from(2));
        assert_eq!(receipt.executed_principal(), Some(Decimal::ONE));
        let mut rejected = post_response("unmatched", "0", "0");
        rejected.success = false;
        rejected.error_msg = Some("no orders found to match with FAK order".into());
        assert!(matches!(
            receipt_from_post_response(&envelope("BUY", "5"), &rejected),
            Err(SubmitError::Rejected(_))
        ));
        let mut gtd = envelope("BUY", "5");
        gtd.order_type = "GTD".into();
        assert!(receipt_from_post_response(&gtd, &post_response("live", "0", "0")).is_ok());
    }

    #[test]
    fn matched_response_must_name_the_persisted_order() {
        let mut response = post_response("matched", "1", "2");
        response.order_id = "synthetic-other-order".into();
        assert!(matches!(
            feedback_from_post_response(&envelope("BUY", "5"), &response),
            Err(SubmitError::Transport(_))
        ));
    }

    #[test]
    fn matched_http_response_is_not_a_confirmed_settlement_receipt() {
        let result =
            receipt_from_post_response(&envelope("BUY", "5"), &post_response("matched", "1", "2"));
        assert!(
            matches!(result, Err(SubmitError::Delayed(_))),
            "MATCHED must retain an obligation until settlement evidence arrives"
        );
    }

    #[test]
    fn buy_filled_qty_is_taking_amount_not_requested_size() {
        let receipt = receipt_from_submitted_envelope(
            &envelope("BUY", "5"),
            RustDecimal::new(2749999, 6),
            RustDecimal::new(528846, 5),
        )
        .expect("BUY receipt");
        assert_eq!(receipt.requested_qty(), RustDecimal::new(5, 0));
        assert_eq!(receipt.filled_qty(), RustDecimal::new(528846, 5));
        assert_ne!(receipt.filled_qty(), receipt.requested_qty());
    }

    #[test]
    fn fixed_share_buy_receipt_accounts_a_fill_above_the_signed_size() {
        let mut fixed_share = envelope("BUY", "5");
        fixed_share.buy_shares_exact = true;

        let receipt = receipt_from_submitted_envelope(
            &fixed_share,
            RustDecimal::new(270, 2),
            RustDecimal::new(54, 1),
        )
        .expect("a better-priced fixed-share BUY must keep its venue fill");

        assert_eq!(receipt.requested_qty(), RustDecimal::new(5, 0));
        assert_eq!(receipt.filled_qty(), RustDecimal::new(54, 1));
    }

    #[test]
    fn sell_filled_qty_is_making_amount_not_taking_amount() {
        let usdc_received = RustDecimal::new(275, 2);
        let shares_sold = RustDecimal::new(5, 0);
        let receipt =
            receipt_from_submitted_envelope(&envelope("SELL", "5"), shares_sold, usdc_received)
                .expect("SELL receipt");
        assert_eq!(receipt.requested_qty(), shares_sold);
        assert_eq!(receipt.filled_qty(), shares_sold);
        assert_ne!(receipt.filled_qty(), usdc_received);
    }

    #[test]
    fn requested_qty_comes_from_the_persisted_envelope_not_the_response() {
        let receipt = receipt_from_submitted_envelope(
            &envelope("BUY", "5"),
            RustDecimal::new(1, 0),
            RustDecimal::new(2, 0),
        )
        .expect("BUY receipt");
        assert_eq!(receipt.requested_qty(), RustDecimal::new(5, 0));
        assert_ne!(receipt.requested_qty(), RustDecimal::new(1, 0));
        assert_ne!(receipt.requested_qty(), RustDecimal::new(2, 0));
    }

    #[test]
    fn classify_treats_http_400_as_definitive_rejection() {
        let error = polymarket_client_sdk_v2::error::Error::status(
            polymarket_client_sdk_v2::error::StatusCode::BAD_REQUEST,
            polymarket_client_sdk_v2::error::Method::POST,
            "/order".to_owned(),
            r#"{"error":"invalid. Duplicated."}"#,
        );
        assert!(matches!(
            classify_sdk_submit_error(&error),
            SubmitError::Rejected(_)
        ));
    }

    #[test]
    fn a_malformed_envelope_size_is_an_error_not_a_silent_zero() {
        // P2-7 pin: the shared parse must fail closed. The query-first
        // recovery path used to unwrap_or(ZERO) here, which combined with
        // real venue history would have minted a phantom lot.
        let error = envelope("SELL", "not-a-number")
            .matched_receipt(RustDecimal::ONE, RustDecimal::ONE)
            .expect_err("a malformed size must fail closed");
        assert_eq!(error, "invalid envelope size: not-a-number");
        assert_eq!(
            envelope("SELL", "5")
                .matched_receipt(RustDecimal::ONE, RustDecimal::ONE)
                .expect("valid size")
                .requested_qty(),
            RustDecimal::new(5, 0)
        );
    }

    #[test]
    fn receipt_from_submitted_envelope_rejects_a_malformed_size() {
        let error = receipt_from_submitted_envelope(
            &envelope("BUY", "garbage"),
            RustDecimal::ONE,
            RustDecimal::ONE,
        )
        .expect_err("submit path must also fail closed on a malformed size");
        assert_eq!(error, "invalid BUY budget: garbage");
    }

    #[test]
    fn a_zero_size_envelope_with_real_history_cannot_become_a_receipt() {
        // P2-7 end-to-end pin at the receipt boundary: even if some future
        // regression re-introduces a fail-open zero parse, the
        // FillOnZeroRequest receipt guard rejects the combination
        // (requested == 0, filled > 0) that used to mint phantom lots.
        let error = receipt_from_submitted_envelope(
            &envelope("BUY", "0"),
            RustDecimal::new(275, 2),
            RustDecimal::new(5, 0), // real matched shares from venue history
        )
        .expect_err("a zero-size BUY with real fills must be rejected");
        assert!(error.contains("zero-quantity request"), "{error}");
    }

    #[test]
    fn classify_treats_http_503_as_transport_uncertain() {
        let error = polymarket_client_sdk_v2::error::Error::status(
            polymarket_client_sdk_v2::error::StatusCode::SERVICE_UNAVAILABLE,
            polymarket_client_sdk_v2::error::Method::POST,
            "/order".to_owned(),
            r#"{"error":"trading is disabled"}"#,
        );
        assert!(matches!(
            classify_sdk_submit_error(&error),
            SubmitError::Transport(_)
        ));
    }

    #[test]
    fn systemd_copy_secret_allows_only_signing_and_l2_fields() {
        let values = parse_systemd_secret_credential(
            "POLYCOPY_CLOB_PRIVATE_KEY=not-a-real-key\nPOLYCOPY_CLOB_L2_NONCE=7\n",
        )
        .expect("allowed credential fields");
        assert_eq!(
            values.get(PRIVATE_KEY_ENV).map(String::as_str),
            Some("not-a-real-key")
        );
        assert_eq!(values.get(API_NONCE_ENV).map(String::as_str), Some("7"));
    }

    #[test]
    fn systemd_copy_secret_rejects_public_runtime_configuration() {
        let error = parse_systemd_secret_credential("POLYCOPY_ENGINE_EXECUTE=yes\n")
            .expect_err("execution guard must remain public service configuration");
        assert!(matches!(
            error,
            CopyAdapterError::UnexpectedSystemdCredentialName { .. }
        ));
    }

    #[test]
    fn systemd_copy_secret_rejects_duplicate_keys() {
        let error = parse_systemd_secret_credential(
            "POLYCOPY_CLOB_PRIVATE_KEY=one\nPOLYCOPY_CLOB_PRIVATE_KEY=two\n",
        )
        .expect_err("duplicate secret material is ambiguous");
        assert!(matches!(
            error,
            CopyAdapterError::DuplicateSystemdCredentialName { .. }
        ));
    }
}

#[cfg(all(test, debug_assertions))]
mod debug_endpoint_tests {
    use super::debug_clob_host;

    #[test]
    fn debug_endpoint_only_accepts_explicit_http_loopback() {
        for allowed in ["http://127.0.0.1:12345", "http://[::1]:12345/"] {
            assert!(debug_clob_host(allowed).is_ok());
        }
        for denied in [
            "https://example.invalid",
            "http://example.invalid:12345",
            "http://127.0.0.1:0",
            "http://127.0.0.1",
            "http://127.0.0.1:12345/path",
            "http://user@127.0.0.1:12345",
            "http://127.0.0.1:12345/?q=1",
            "https://127.0.0.1:12345",
            "http://127.0.0.1:12345/#fragment",
        ] {
            assert!(debug_clob_host(denied).is_err(), "accepted {denied}");
        }
    }
}
