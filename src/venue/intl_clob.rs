//! Strict, read-only Polymarket Intl CLOB boundary.
//!
//! This adapter exposes strict per-token balances and authenticated trade
//! history reads. It has no order construction, signing, submission,
//! cancellation, retry, or automatic envelope resolution method. Those
//! capabilities remain prohibited until the Phase 0.5 canary proves the
//! necessary submission and reconciliation behavior.

use std::{error::Error, fmt, str::FromStr};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt as _;
use polymarket_client_sdk_v2::{
    auth::{state::Authenticated, Normal},
    clob::{
        types::{
            request::{BalanceAllowanceRequest, TradesRequest},
            response::TradeResponse,
            AssetType, Side as SdkSide, TradeStatusType, TraderSide,
        },
        Client,
    },
    error::Error as SdkError,
    types::{Decimal, U256},
};

use crate::venue::v2_position::{has_v2_position_shape, V2PositionReader};

/// CLOB balance-allowance responses use the collateral/token's six-decimal
/// atomic units even though the SDK deserializes them into `Decimal`. Every
/// ledger, policy, and GHOST value in this project is expressed in human
/// units, so this conversion belongs at the venue boundary.
const CLOB_BALANCE_ATOMIC_SCALE: i64 = 1_000_000;
/// ERC-20's conventional unlimited approval (`type(uint256).max`). The CLOB
/// returns this exact atom-unit string for a fully approved collateral token.
/// It cannot fit in `rust_decimal::Decimal`, but treating it as an unbounded
/// allowance remains conservative because usable funds are still capped by
/// the independently read collateral balance.
const UNLIMITED_ALLOWANCE_ATOMIC: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";

fn from_clob_atomic_units(raw: Decimal) -> Decimal {
    raw / Decimal::from(CLOB_BALANCE_ATOMIC_SCALE)
}

/// An outcome-token ID, not a market-wide condition ID.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct OutcomeTokenId(U256);

impl OutcomeTokenId {
    fn as_sdk_token_id(&self) -> U256 {
        self.0
    }
}

impl fmt::Display for OutcomeTokenId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl FromStr for OutcomeTokenId {
    type Err = OutcomeTokenIdError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(OutcomeTokenIdError::Invalid(raw.to_owned()));
        }

        raw.parse::<U256>()
            .map(Self)
            .map_err(|_| OutcomeTokenIdError::Invalid(raw.to_owned()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutcomeTokenIdError {
    Invalid(String),
}

impl fmt::Display for OutcomeTokenIdError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(raw) => write!(formatter, "invalid Polymarket outcome token ID: {raw}"),
        }
    }
}

impl Error for OutcomeTokenIdError {}

/// A strict position query: any venue error remains an error, never zero.
#[async_trait]
pub trait StrictTokenBalanceReader: Send + Sync {
    async fn position_for_token_strict(
        &self,
        token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError>;
}

/// Strict account-level reads required before an account can leave GHOST mode.
///
/// The collateral query is deliberately separate from outcome-token queries:
/// neither a missing token nor a venue error may be inferred from the other.
#[async_trait]
pub trait StrictAccountBalanceReader: StrictTokenBalanceReader {
    /// Cache-only venue tick lookup. Missing metadata must not trigger HTTP.
    fn cached_market_tick(&self, _token_id: &str) -> Option<Decimal> {
        None
    }

    /// Advisory: load a cold token's tick, neg-risk, fee and version metadata
    /// with one read of the market the leader event names (PERF-13). Without
    /// it those lookups first resolve the market by token, a second serial
    /// round trip. Never reports failure: the strict lookups that follow
    /// fetch, and judge, whatever is still missing. Wrappers must forward it.
    async fn prime_market(&self, _token_id: &str, _condition_id: &str) {}

    /// Fetch venue tick metadata on a cold cache. The caller bounds latency.
    async fn fetch_market_tick(&self, _token_id: &str) -> Result<Decimal, String> {
        Err("market tick metadata unavailable".into())
    }

    /// Required for FAK BUY sizing. A missing metadata source is not fee-free.
    async fn taker_fees(&self, _token_id: &str) -> Result<crate::venue::fees::TakerFees, String> {
        Err("taker fee parameters unavailable".into())
    }

    /// EXEC-31 phase 3: `Some(cap)` when `token_id` is a V2 market and V2
    /// orders are enabled with this per-order USDC cap. `None` for V1
    /// markets, or while V2 orders are refused (signing refuses them anyway).
    /// An error means the market version is unknown; BUY sizing then rejects.
    /// Wrappers must forward this: a default `None` would drop the cap.
    async fn v2_buy_cap(&self, _token_id: &str) -> Result<Option<Decimal>, String> {
        Ok(None)
    }

    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError>;

    /// Conservative usable collateral allowance.  The venue returns one or
    /// more exchange allowances; the minimum reported value is used so an
    /// order is never sent on the assumption that a different exchange
    /// contract is approved.  Missing or malformed allowance data is a hard
    /// error, not an implicit unlimited allowance.
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError>;

    /// A fresh snapshot. Venue adapters can obtain both values in one request.
    async fn collateral_snapshot_strict(
        &self,
    ) -> Result<(Decimal, Decimal), StrictCollateralError> {
        Ok((
            self.collateral_balance_strict().await?,
            self.collateral_allowance_strict().await?,
        ))
    }
}

/// Strict authenticated account-trade history. A failure is never an empty
/// history and must be handled as an uncertain submission by the caller.
#[async_trait]
pub trait StrictTradeHistoryReader: Send + Sync {
    async fn trades_for_token_between(
        &self,
        token_id: &OutcomeTokenId,
        after: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError>;

    /// GTD maker fills may be reported under the complementary taker asset.
    /// A reader without proven unfiltered pagination must fail closed.
    async fn trades_between_unfiltered(
        &self,
        _token_id_for_error: &OutcomeTokenId,
        _after: DateTime<Utc>,
        _before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Err(StrictTradeHistoryError::InvalidWindow)
    }
}

/// Read-only adapter for an already authenticated official CLOB SDK client.
///
/// Authentication is intentionally performed outside this type. This avoids
/// accepting private keys, persisting credentials, or constructing any signed
/// order in the copy engine's Phase 0 surface.
#[derive(Clone, Debug)]
pub struct IntlClobReadAdapter {
    client: Client<Authenticated<Normal>>,
    /// Strict PositionManager reader for V2-market tokens (ADR 0006). `None`
    /// makes every V2 position read fail rather than fall back to the CLOB.
    v2_positions: Option<std::sync::Arc<V2PositionReader>>,
    /// Per-order USDC cap for V2-market BUYs; `Some` only while V2 orders are
    /// enabled (`POLYCOPY_V2_MARKETS=sign`).
    v2_order_cap: Option<Decimal>,
    /// In-flight market primes by condition, shared by every clone.
    primes: std::sync::Arc<std::sync::Mutex<MarketPrimes>>,
}

/// One entry per market being primed right now. Weak: the entry dies with its
/// last waiter, so nothing here is a cache and a failure is never remembered.
type MarketPrimes = std::collections::HashMap<String, std::sync::Weak<tokio::sync::OnceCell<()>>>;

/// Bound on the advisory market read before per-token lookups take over.
const PRIME_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

impl IntlClobReadAdapter {
    pub fn new(client: Client<Authenticated<Normal>>) -> Self {
        Self {
            client,
            v2_positions: None,
            v2_order_cap: None,
            primes: Default::default(),
        }
    }

    fn market_prime(&self, condition_id: &str) -> std::sync::Arc<tokio::sync::OnceCell<()>> {
        let mut primes = self
            .primes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(cell) = primes.get(condition_id).and_then(std::sync::Weak::upgrade) {
            return cell;
        }
        primes.retain(|_, cell| cell.strong_count() > 0);
        let cell = std::sync::Arc::new(tokio::sync::OnceCell::new());
        primes.insert(condition_id.to_owned(), std::sync::Arc::downgrade(&cell));
        cell
    }

    /// Enable the V2-market BUY cap (EXEC-31 phase 3).
    pub fn with_v2_order_cap(mut self, cap: Decimal) -> Self {
        self.v2_order_cap = Some(cap);
        self
    }

    /// Route V2-market position reads to the PositionManager (ADR 0006).
    pub fn with_v2_positions(mut self, reader: V2PositionReader) -> Self {
        self.v2_positions = Some(std::sync::Arc::new(reader));
        self
    }

    pub fn has_v2_positions(&self) -> bool {
        self.v2_positions.is_some()
    }

    /// Returns every authenticated-account trade for one token in the supplied
    /// server-side time window. This is a strict read: a request or pagination
    /// failure remains an error and must never be interpreted as no trade.
    ///
    /// The caller still has to prove that a returned trade belongs to one
    /// particular prepared envelope. The copy-execution layer does that with
    /// a fail-closed exact-order-ID rule; this adapter deliberately exposes
    /// raw, read-only venue observations rather than guessing.
    pub async fn trades_for_token_between(
        &self,
        token_id: &OutcomeTokenId,
        after: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        if after > before {
            return Err(StrictTradeHistoryError::InvalidWindow);
        }

        let request = TradesRequest::builder()
            .asset_id(token_id.as_sdk_token_id())
            .after(after.timestamp())
            .before(before.timestamp())
            .build();
        let trades: Vec<TradeResponse> = self
            .client
            .stream_data(|client, cursor| client.trades(&request, cursor))
            .try_collect()
            .await
            .map_err(|source| StrictTradeHistoryError::Query {
                token_id: token_id.clone(),
                source,
            })?;

        Ok(trades.into_iter().map(AccountTrade::from).collect())
    }

    /// Off-path settlement/recovery: the same authenticated paginated stream,
    /// without an asset filter. Do not interpret an empty result as no fill.
    pub async fn trades_between_unfiltered(
        &self,
        token_id_for_error: &OutcomeTokenId,
        after: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        if after > before {
            return Err(StrictTradeHistoryError::InvalidWindow);
        }
        let request = TradesRequest::builder()
            .after(after.timestamp())
            .before(before.timestamp())
            .build();
        let trades: Vec<TradeResponse> = self
            .client
            .stream_data(|client, cursor| client.trades(&request, cursor))
            .try_collect()
            .await
            .map_err(|source| StrictTradeHistoryError::Query {
                token_id: token_id_for_error.clone(),
                source,
            })?;
        Ok(trades.into_iter().map(AccountTrade::from).collect())
    }
}

#[async_trait]
impl StrictTradeHistoryReader for IntlClobReadAdapter {
    async fn trades_between_unfiltered(
        &self,
        token: &OutcomeTokenId,
        after: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Self::trades_between_unfiltered(self, token, after, before).await
    }

    async fn trades_for_token_between(
        &self,
        token_id: &OutcomeTokenId,
        after: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        Self::trades_for_token_between(self, token_id, after, before).await
    }
}

/// One authenticated-account trade returned by the CLOB trade-history
/// endpoint. It intentionally retains the venue's taker order ID: a filled
/// FAK is only recoverable when a later, read-only query can identify exactly
/// one such ID for the prepared envelope.
///
/// `maker_orders` is the trade's full per-maker fill breakdown, copied
/// unchanged from the venue response's `maker_orders` array. It is populated
/// regardless of this account's own `role` in the trade: when `role ==
/// Taker`, every entry belongs to a counterparty; when `role == Maker`, this
/// account's own resting order is *one* of the entries (a single trade can
/// sweep several resting maker orders at once, possibly belonging to other
/// accounts too), identified only by its own `order_id` -- never by
/// position or count. Callers matching a maker fill must filter this list by
/// the exact known `order_id`, the same fail-closed-by-exact-ID discipline
/// `taker_order_id` already gets for the taker side.
#[derive(Clone, Debug, PartialEq)]
pub struct AccountTrade {
    pub trade_id: String,
    pub taker_order_id: String,
    pub token_id: OutcomeTokenId,
    pub side: AccountTradeSide,
    pub price: Decimal,
    pub size: Decimal,
    pub match_time: DateTime<Utc>,
    pub role: AccountTradeRole,
    pub status: AccountTradeStatus,
    pub maker_orders: Vec<AccountTradeMakerFill>,
}

/// One maker order's fill within a trade's `maker_orders` breakdown. Carries
/// only the fields a strict recovery match needs: which order, how much of
/// it matched, at what price, and on which side -- never the trade's aggregate
/// `size`/`price` or taker-side `side`, which describe the taker's overall fill
/// across every maker order in `maker_orders`, not this one order's.
#[derive(Clone, Debug, PartialEq)]
pub struct AccountTradeMakerFill {
    pub order_id: String,
    pub asset_id: OutcomeTokenId,
    pub matched_amount: Decimal,
    pub price: Decimal,
    pub side: AccountTradeSide,
}

impl From<TradeResponse> for AccountTrade {
    fn from(trade: TradeResponse) -> Self {
        let side = match trade.side {
            SdkSide::Buy => AccountTradeSide::Buy,
            SdkSide::Sell => AccountTradeSide::Sell,
            SdkSide::Unknown | _ => AccountTradeSide::Unknown,
        };
        let role = match trade.trader_side {
            TraderSide::Taker => AccountTradeRole::Taker,
            TraderSide::Maker => AccountTradeRole::Maker,
            TraderSide::Unknown(_) | _ => AccountTradeRole::Unknown,
        };
        let status = match trade.status {
            TradeStatusType::Matched => AccountTradeStatus::Matched,
            TradeStatusType::Mined => AccountTradeStatus::Mined,
            TradeStatusType::Confirmed => AccountTradeStatus::Confirmed,
            TradeStatusType::Retrying => AccountTradeStatus::Retrying,
            TradeStatusType::Failed => AccountTradeStatus::Failed,
            TradeStatusType::Unknown(raw) => prefixed_trade_status(&raw),
            _ => AccountTradeStatus::Unknown,
        };
        let maker_orders = trade
            .maker_orders
            .into_iter()
            .map(|maker_order| AccountTradeMakerFill {
                order_id: maker_order.order_id,
                asset_id: OutcomeTokenId(maker_order.asset_id),
                matched_amount: maker_order.matched_amount,
                price: maker_order.price,
                side: match maker_order.side {
                    SdkSide::Buy => AccountTradeSide::Buy,
                    SdkSide::Sell => AccountTradeSide::Sell,
                    SdkSide::Unknown | _ => AccountTradeSide::Unknown,
                },
            })
            .collect();

        Self {
            trade_id: trade.id,
            taker_order_id: trade.taker_order_id,
            token_id: OutcomeTokenId(trade.asset_id),
            side,
            price: trade.price,
            size: trade.size,
            match_time: trade.match_time,
            role,
            status,
            maker_orders,
        }
    }
}

/// The trade-history reference lists statuses with a `TRADE_STATUS_` prefix
/// (`TRADE_STATUS_CONFIRMED`), while production currently returns the bare
/// names the SDK parses. Accept the prefixed form so a NEX-era change of
/// spelling is not read as an unknown status (EXEC-37). Anything else stays
/// unknown and is never evidence of a fill.
fn prefixed_trade_status(raw: &str) -> AccountTradeStatus {
    match raw.strip_prefix("TRADE_STATUS_") {
        Some("MATCHED") => AccountTradeStatus::Matched,
        Some("MINED") => AccountTradeStatus::Mined,
        Some("CONFIRMED") => AccountTradeStatus::Confirmed,
        Some("RETRYING") => AccountTradeStatus::Retrying,
        Some("FAILED") => AccountTradeStatus::Failed,
        _ => AccountTradeStatus::Unknown,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountTradeSide {
    Buy,
    Sell,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountTradeRole {
    Taker,
    Maker,
    Unknown,
}

/// Trade lifecycle state copied from the CLOB response. Unknown and failed
/// states cannot prove a fill and are excluded from automatic recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountTradeStatus {
    Matched,
    Mined,
    Confirmed,
    Retrying,
    Failed,
    Unknown,
}

/// A strict account-trade query failure. It is intentionally distinct from an
/// empty trade list, because a failed query cannot prove that no submitted
/// order exists.
#[derive(Debug)]
pub enum StrictTradeHistoryError {
    InvalidWindow,
    Query {
        token_id: OutcomeTokenId,
        source: SdkError,
    },
}

// Manual PartialEq: InvalidWindow is structurally equal; the Query
// variant compares only token_id (the SDK error type does not
// implement PartialEq, and the matcher tests that exercise this
// enum never compare the inner SDK error -- they compare against the
// canned enum form).
impl PartialEq for StrictTradeHistoryError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::InvalidWindow, Self::InvalidWindow) => true,
            (
                Self::Query {
                    token_id: lhs_token,
                    ..
                },
                Self::Query {
                    token_id: rhs_token,
                    ..
                },
            ) => lhs_token == rhs_token,
            _ => false,
        }
    }
}

impl fmt::Display for StrictTradeHistoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidWindow => write!(formatter, "trade-history window ends before it starts"),
            Self::Query { token_id, source } => write!(
                formatter,
                "strict authenticated trade-history query failed for {token_id}: {source}"
            ),
        }
    }
}

impl Error for StrictTradeHistoryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidWindow => None,
            Self::Query { source, .. } => Some(source),
        }
    }
}

#[async_trait]
impl StrictTokenBalanceReader for IntlClobReadAdapter {
    async fn position_for_token_strict(
        &self,
        token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        let token = token_id.as_sdk_token_id();
        // The CLOB balance endpoint returns zero for assets it does not track,
        // including PositionManager positions, so a V2-market token must never
        // reach it. Only V2-shaped IDs pay for the (cached) version lookup.
        if has_v2_position_shape(token) {
            let version = self.client.market_version(token).await.map_err(|source| {
                StrictPositionError::MarketVersion {
                    token_id: token_id.clone(),
                    source,
                }
            })?;
            match version.as_deref() {
                None => {}
                Some(v) if v.eq_ignore_ascii_case("v1") => {}
                Some(v) if v.eq_ignore_ascii_case("v2") => {
                    let reader = self.v2_positions.as_ref().ok_or_else(|| {
                        StrictPositionError::V2SourceUnavailable {
                            token_id: token_id.clone(),
                        }
                    })?;
                    return reader.balance(token).await.map_err(|reason| {
                        StrictPositionError::V2Query {
                            token_id: token_id.clone(),
                            reason,
                        }
                    });
                }
                Some(v) => {
                    return Err(StrictPositionError::UnsupportedMarketVersion {
                        token_id: token_id.clone(),
                        version: v.to_owned(),
                    })
                }
            }
        }
        let request = BalanceAllowanceRequest::builder()
            .asset_type(AssetType::Conditional)
            .token_id(token)
            .build();

        self.client
            .balance_allowance(request)
            .await
            .map(|response| from_clob_atomic_units(response.balance))
            .map_err(|source| StrictPositionError::Query {
                token_id: token_id.clone(),
                source,
            })
    }
}

#[async_trait]
impl StrictAccountBalanceReader for IntlClobReadAdapter {
    async fn prime_market(&self, token_id: &str, condition_id: &str) {
        let Ok(token) = token_id.parse::<U256>() else {
            return;
        };
        if condition_id.is_empty() || self.client.cached_tick_size(token).is_some() {
            return;
        }
        // Concurrent callers share one request. If the caller that issued it
        // is cancelled, another waiter issues it again.
        let cell = self.market_prime(condition_id);
        cell.get_or_init(|| async {
            let read = self.client.clob_market_info(condition_id);
            #[cfg(feature = "execute")]
            let read = crate::venue::telemetry::measure("metadata_market_info", read);
            let _ = tokio::time::timeout(PRIME_TIMEOUT, read).await;
        })
        .await;
    }

    fn cached_market_tick(&self, token_id: &str) -> Option<Decimal> {
        self.client
            .cached_tick_size(token_id.parse().ok()?)
            .map(Decimal::from)
    }

    async fn fetch_market_tick(&self, token_id: &str) -> Result<Decimal, String> {
        let token = token_id
            .parse()
            .map_err(|error| format!("invalid tick token: {error}"))?;
        self.client
            .tick_size(token)
            .await
            .map(|response| Decimal::from(response.minimum_tick_size))
            .map_err(|error| error.to_string())
    }

    async fn taker_fees(&self, token_id: &str) -> Result<crate::venue::fees::TakerFees, String> {
        let token = token_id
            .parse()
            .map_err(|error| format!("invalid fee token: {error}"))?;
        let fee = self
            .client
            .fee_info(token)
            .await
            .map_err(|error| error.to_string())?;
        Ok(crate::venue::fees::TakerFees {
            rate: fee.rate,
            exponent: fee.exponent,
        })
    }

    async fn v2_buy_cap(&self, token_id: &str) -> Result<Option<Decimal>, String> {
        let Some(cap) = self.v2_order_cap else {
            return Ok(None);
        };
        let token: U256 = token_id
            .parse()
            .map_err(|_| "invalid token for market version".to_owned())?;
        // Same routing as the strict position read: only V2-shaped IDs can
        // be V2 markets, and the (cached) venue version decides.
        if !has_v2_position_shape(token) {
            return Ok(None);
        }
        match self
            .client
            .market_version(token)
            .await
            .map_err(|error| error.to_string())?
            .as_deref()
        {
            None => Ok(None),
            Some(v) if v.eq_ignore_ascii_case("v1") => Ok(None),
            Some(v) if v.eq_ignore_ascii_case("v2") => Ok(Some(cap)),
            Some(v) => Err(format!("unsupported market version {v}")),
        }
    }

    async fn collateral_snapshot_strict(
        &self,
    ) -> Result<(Decimal, Decimal), StrictCollateralError> {
        let request = BalanceAllowanceRequest::builder()
            .asset_type(AssetType::Collateral)
            .build();
        let response = self
            .client
            .balance_allowance(request)
            .await
            .map_err(|source| StrictCollateralError::Query { source })?;
        let balance = from_clob_atomic_units(response.balance);
        Ok((balance, collateral_allowance_from_response(response)?))
    }

    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        let request = BalanceAllowanceRequest::builder()
            .asset_type(AssetType::Collateral)
            .build();

        self.client
            .balance_allowance(request)
            .await
            .map(|response| from_clob_atomic_units(response.balance))
            .map_err(|source| StrictCollateralError::Query { source })
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        let request = BalanceAllowanceRequest::builder()
            .asset_type(AssetType::Collateral)
            .build();

        let response = self
            .client
            .balance_allowance(request)
            .await
            .map_err(|source| StrictCollateralError::Query { source })?;

        collateral_allowance_from_response(response)
    }
}

fn collateral_allowance_from_response(
    response: polymarket_client_sdk_v2::clob::types::response::BalanceAllowanceResponse,
) -> Result<Decimal, StrictCollateralError> {
    response
        .allowances
        .into_values()
        .chain(response.allowance)
        .map(|raw| {
            if raw == UNLIMITED_ALLOWANCE_ATOMIC {
                return Ok(Decimal::MAX);
            }
            raw.parse::<Decimal>()
                .map(from_clob_atomic_units)
                .map_err(|_| StrictCollateralError::InvalidAllowance { raw })
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .min()
        .ok_or(StrictCollateralError::MissingAllowance)
}

#[derive(Debug)]
pub enum StrictPositionError {
    Query {
        token_id: OutcomeTokenId,
        source: SdkError,
    },
    /// The market version decides which contract holds the position.
    MarketVersion {
        token_id: OutcomeTokenId,
        source: SdkError,
    },
    UnsupportedMarketVersion {
        token_id: OutcomeTokenId,
        version: String,
    },
    /// A V2-market token with no PositionManager reader configured.
    V2SourceUnavailable { token_id: OutcomeTokenId },
    V2Query {
        token_id: OutcomeTokenId,
        reason: String,
    },
}

impl fmt::Display for StrictPositionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Query { token_id, source } => write!(
                formatter,
                "strict conditional-token balance query failed for {token_id}: {source}"
            ),
            Self::MarketVersion { token_id, source } => write!(
                formatter,
                "market version lookup for strict position failed for {token_id}: {source}"
            ),
            Self::UnsupportedMarketVersion { token_id, version } => write!(
                formatter,
                "no strict position source for market version {version} ({token_id})"
            ),
            Self::V2SourceUnavailable { token_id } => write!(
                formatter,
                "V2-market position source not configured for {token_id}"
            ),
            Self::V2Query { token_id, reason } => write!(
                formatter,
                "strict V2 position query failed for {token_id}: {reason}"
            ),
        }
    }
}

impl Error for StrictPositionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Query { source, .. } | Self::MarketVersion { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// A strict collateral query: any venue error remains an error, never zero.
#[derive(Debug)]
pub enum StrictCollateralError {
    Query { source: SdkError },
    MissingAllowance,
    InvalidAllowance { raw: String },
}

impl fmt::Display for StrictCollateralError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Query { source } => {
                write!(
                    formatter,
                    "strict collateral balance query failed: {source}"
                )
            }
            Self::MissingAllowance => write!(
                formatter,
                "strict collateral allowance query returned no exchange allowances"
            ),
            Self::InvalidAllowance { raw } => write!(
                formatter,
                "strict collateral allowance query returned an invalid allowance: {raw}"
            ),
        }
    }
}

impl Error for StrictCollateralError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Query { source } => Some(source),
            Self::MissingAllowance | Self::InvalidAllowance { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn prefixed_trade_statuses_map_and_others_stay_unknown() {
        for (raw, status) in [
            ("TRADE_STATUS_MATCHED", AccountTradeStatus::Matched),
            ("TRADE_STATUS_MINED", AccountTradeStatus::Mined),
            ("TRADE_STATUS_CONFIRMED", AccountTradeStatus::Confirmed),
            ("TRADE_STATUS_RETRYING", AccountTradeStatus::Retrying),
            ("TRADE_STATUS_FAILED", AccountTradeStatus::Failed),
            ("TRADE_STATUS_SETTLED", AccountTradeStatus::Unknown),
            ("SETTLED", AccountTradeStatus::Unknown),
        ] {
            assert_eq!(super::prefixed_trade_status(raw), status, "{raw}");
        }
    }

    use std::{
        io::{Read as _, Write as _},
        net::TcpListener,
        thread,
    };

    use chrono::TimeZone as _;
    use polymarket_client_sdk_v2::{
        auth::{Credentials, LocalSigner, Signer as _},
        clob::{types::SignatureType, Client, Config},
        POLYGON,
    };

    use super::*;

    #[test]
    fn a_scalar_collateral_allowance_is_accepted_when_the_map_is_absent() {
        let response = serde_json::from_str(r#"{"balance":"1000000","allowance":"2000000"}"#)
            .expect("the official scalar allowance shape must deserialize");

        assert_eq!(
            collateral_allowance_from_response(response).expect("scalar allowance must be usable"),
            Decimal::from(2)
        );
    }

    #[test]
    fn an_unlimited_erc20_allowance_is_capped_only_by_the_separate_balance_read() {
        let response = serde_json::from_str(&format!(
            r#"{{"balance":"1000000","allowance":"{UNLIMITED_ALLOWANCE_ATOMIC}"}}"#
        ))
        .expect("unlimited allowance shape must deserialize");

        assert_eq!(
            collateral_allowance_from_response(response).expect("unlimited approval is valid"),
            Decimal::MAX
        );
    }

    fn trade_history_server(
        responses: [(&'static str, &'static str); 3],
    ) -> (String, thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("test listener must bind");
        let host = format!(
            "http://{}",
            listener.local_addr().expect("listener address")
        );
        let worker = thread::spawn(move || {
            let mut requests = Vec::new();
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().expect("test client must connect");
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                loop {
                    let read = stream.read(&mut buffer).expect("request must be readable");
                    assert!(read > 0, "request must contain complete headers");
                    request.extend_from_slice(&buffer[..read]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                requests.push(String::from_utf8(request).expect("request must be UTF-8"));
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                )
                .expect("test response must be writable");
            }
            requests
        });
        (host, worker)
    }

    async fn authenticated_test_client(host: &str) -> Client<Authenticated<Normal>> {
        let signer = LocalSigner::from_str(
            "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8417e4edc86cb4f5d5",
        )
        .expect("test signing key must parse")
        .with_chain_id(Some(POLYGON));
        let client = Client::new(host, Config::default()).expect("test client must initialize");
        client
            .authentication_builder(&signer)
            .credentials(Credentials::new(
                "ffffffff-ffff-ffff-ffff-ffffffffffff"
                    .parse()
                    .expect("test API key must parse"),
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
            ))
            .signature_type(SignatureType::Eoa)
            .authenticate()
            .await
            .expect("test client must authenticate locally")
    }

    #[test]
    fn balance_allowance_atomic_units_are_normalized_before_entering_the_ledger() {
        assert_eq!(
            from_clob_atomic_units(Decimal::from(4_125_747_i64)),
            Decimal::new(4_125_747, 6)
        );
        assert_eq!(
            from_clob_atomic_units(Decimal::from(10_000_000_i64)),
            Decimal::from(10_i64)
        );
    }

    #[tokio::test]
    async fn delayed_trade_history_page_with_empty_fee_metadata_is_strictly_readable() {
        const NOT_FOUND: &str = r#"{"error":"order not found"}"#;
        const EMPTY_PAGE: &str = r#"{"data":[],"limit":100,"count":0,"next_cursor":"LTE="}"#;
        const MATCHED_PAGE: &str = r#"{"data":[{"id":"trade-a","taker_order_id":"order-a","market":"0x000000000000000000000000000000000000000000000000000000006d61726b","asset_id":"123456","side":"BUY","size":"5.288460","fee_rate_bps":"","price":"0.20","status":"MATCHED","match_time":"1788264001","last_update":"1788264002","outcome":"YES","bucket_index":0,"owner":"ffffffff-ffff-ffff-ffff-ffffffffffff","maker_address":"0x2222222222222222222222222222222222222222","maker_orders":[{"order_id":"maker-a","owner":"ffffffff-ffff-ffff-ffff-ffffffffffff","maker_address":"0x4444444444444444444444444444444444444444","matched_amount":"5.288460","price":"0.20","fee_rate_bps":"","asset_id":"123456","outcome":"YES","side":"SELL"}],"transaction_hash":"","trader_side":"TAKER"}],"limit":100,"count":1,"next_cursor":"LTE="}"#;

        let (host, server) = trade_history_server([
            ("404 Not Found", NOT_FOUND),
            ("200 OK", EMPTY_PAGE),
            ("200 OK", MATCHED_PAGE),
        ]);
        let client = authenticated_test_client(&host).await;
        assert!(
            client.order("order-a").await.is_err(),
            "an absent immediate by-ID record must remain a strict failure, not an empty receipt"
        );
        let reader = IntlClobReadAdapter::new(client);
        let token = OutcomeTokenId::from_str("123456").expect("valid fixture token");
        let after = Utc
            .with_ymd_and_hms(2026, 9, 1, 12, 0, 0)
            .single()
            .expect("valid start time");
        let before = Utc
            .with_ymd_and_hms(2026, 9, 1, 12, 1, 0)
            .single()
            .expect("valid end time");

        assert!(reader
            .trades_for_token_between(&token, after, before)
            .await
            .expect("initial delayed page must be a successful empty read")
            .is_empty());
        let recovered = reader
            .trades_for_token_between(&token, after, before)
            .await
            .expect("later matched page must deserialize despite empty fee metadata");
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].taker_order_id, "order-a");
        assert_eq!(recovered[0].size, Decimal::new(5_288_460, 6));
        assert_eq!(recovered[0].side, AccountTradeSide::Buy);
        assert_eq!(recovered[0].maker_orders[0].side, AccountTradeSide::Sell);

        let requests = server.join().expect("test server must complete");
        assert_eq!(requests.len(), 3);
        assert!(requests[0].starts_with("GET /data/order/order-a "));
        assert!(requests[1..]
            .iter()
            .all(|request| request.starts_with("GET /data/trades?")));
        assert!(requests[1..]
            .iter()
            .all(|request| request.contains("asset_id=123456")));
    }
}

/// Memoizes the two account-level collateral reads for the lifetime of one
/// runner tick, passing per-token queries straight through.
///
/// Sizing reads collateral balance and allowance for every intent, and each
/// is a venue round-trip of roughly half a second. That cost is per-intent
/// while the answer is per-account: within one tick every intent sees the
/// same collateral. Paying it repeatedly is what made a burst of signals
/// arrive at the executor a second apart, so a Leader firing eight trades in
/// five seconds had most of them cancelled on a three-second decision
/// deadline they never got the chance to miss on their merits.
///
/// Reusing a read taken moments earlier is sound because sizing does not
/// treat the venue figure as the final word: it subtracts this account's own
/// active reservations from it. A reservation is written before submission
/// and is not released at settlement, so a fill that has already reduced the
/// venue balance is still being subtracted here -- the stale-read error and
/// the reservation overlap, and they overlap in the safe direction, leaving
/// less collateral available rather than more.
///
/// Only successes are kept. An error is returned untouched and nothing is
/// stored, so one failed query fails its own intent and the next intent
/// retries rather than inheriting it. Per-token positions are never cached:
/// they differ by token and change as this account trades.
pub struct TickCollateralCache<'a, B> {
    inner: &'a B,
    snapshot: tokio::sync::Mutex<Option<(Decimal, Decimal)>>,
}

impl<'a, B> TickCollateralCache<'a, B> {
    /// Build one per tick. A longer-lived cache would keep serving a figure
    /// the account has since moved past.
    pub fn new(inner: &'a B) -> Self {
        Self {
            inner,
            snapshot: tokio::sync::Mutex::new(None),
        }
    }
}

#[async_trait]
impl<B: StrictTokenBalanceReader> StrictTokenBalanceReader for TickCollateralCache<'_, B> {
    async fn position_for_token_strict(
        &self,
        token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        self.inner.position_for_token_strict(token_id).await
    }
}

#[async_trait]
impl<B: StrictAccountBalanceReader> StrictAccountBalanceReader for TickCollateralCache<'_, B> {
    async fn prime_market(&self, token_id: &str, condition_id: &str) {
        self.inner.prime_market(token_id, condition_id).await
    }

    fn cached_market_tick(&self, token_id: &str) -> Option<Decimal> {
        self.inner.cached_market_tick(token_id)
    }

    async fn fetch_market_tick(&self, token_id: &str) -> Result<Decimal, String> {
        self.inner.fetch_market_tick(token_id).await
    }

    async fn taker_fees(&self, token_id: &str) -> Result<crate::venue::fees::TakerFees, String> {
        self.inner.taker_fees(token_id).await
    }

    async fn v2_buy_cap(&self, token_id: &str) -> Result<Option<Decimal>, String> {
        self.inner.v2_buy_cap(token_id).await
    }

    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.collateral_snapshot_strict()
            .await
            .map(|(balance, _)| balance)
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.collateral_snapshot_strict()
            .await
            .map(|(_, allowance)| allowance)
    }

    async fn collateral_snapshot_strict(
        &self,
    ) -> Result<(Decimal, Decimal), StrictCollateralError> {
        let mut slot = self.snapshot.lock().await;
        if let Some(cached) = *slot {
            return Ok(cached);
        }
        let snapshot = self.inner.collateral_snapshot_strict().await?;
        *slot = Some(snapshot);
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tick_collateral_cache_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingReader {
        balance_calls: AtomicUsize,
        allowance_calls: AtomicUsize,
        position_calls: AtomicUsize,
        fail_first_balance: bool,
    }

    impl CountingReader {
        fn new() -> Self {
            Self {
                balance_calls: AtomicUsize::new(0),
                allowance_calls: AtomicUsize::new(0),
                position_calls: AtomicUsize::new(0),
                fail_first_balance: false,
            }
        }
    }

    #[async_trait]
    impl StrictTokenBalanceReader for CountingReader {
        async fn position_for_token_strict(
            &self,
            _token_id: &OutcomeTokenId,
        ) -> Result<Decimal, StrictPositionError> {
            self.position_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Decimal::new(7, 0))
        }
    }

    #[async_trait]
    impl StrictAccountBalanceReader for CountingReader {
        async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            let seen = self.balance_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_first_balance && seen == 0 {
                return Err(StrictCollateralError::MissingAllowance);
            }
            Ok(Decimal::new(100, 0))
        }

        async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            self.allowance_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Decimal::new(50, 0))
        }
    }

    /// Readers without a combined endpoint retain compatibility through the
    /// default snapshot implementation; each field is read once per tick.
    #[tokio::test]
    async fn a_tick_pays_for_each_collateral_read_once_however_many_intents() {
        let reader = CountingReader::new();
        let cache = TickCollateralCache::new(&reader);

        for _ in 0..8 {
            assert_eq!(
                cache.collateral_balance_strict().await.expect("balance"),
                Decimal::new(100, 0)
            );
            assert_eq!(
                cache
                    .collateral_allowance_strict()
                    .await
                    .expect("allowance"),
                Decimal::new(50, 0)
            );
        }

        assert_eq!(reader.balance_calls.load(Ordering::SeqCst), 1);
        assert_eq!(reader.allowance_calls.load(Ordering::SeqCst), 1);
    }

    struct SnapshotReader {
        calls: AtomicUsize,
        fail_first: bool,
    }

    #[async_trait]
    impl StrictTokenBalanceReader for SnapshotReader {
        async fn position_for_token_strict(
            &self,
            _: &OutcomeTokenId,
        ) -> Result<Decimal, StrictPositionError> {
            panic!("collateral must not query token positions")
        }
    }

    #[async_trait]
    impl StrictAccountBalanceReader for SnapshotReader {
        async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            panic!("cache must use the combined endpoint")
        }

        async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            panic!("cache must use the combined endpoint")
        }

        async fn collateral_snapshot_strict(
            &self,
        ) -> Result<(Decimal, Decimal), StrictCollateralError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_first && call == 0 {
                return Err(StrictCollateralError::MissingAllowance);
            }
            Ok((Decimal::new(100, 0), Decimal::ZERO))
        }
    }

    #[tokio::test]
    async fn combined_snapshot_is_one_call_and_preserves_zero_allowance() {
        let reader = SnapshotReader {
            calls: AtomicUsize::new(0),
            fail_first: false,
        };
        for expected_calls in 1..=2 {
            let cache = TickCollateralCache::new(&reader);
            for _ in 0..3 {
                assert_eq!(
                    cache.collateral_balance_strict().await.unwrap(),
                    Decimal::new(100, 0)
                );
                assert_eq!(
                    cache.collateral_allowance_strict().await.unwrap(),
                    Decimal::ZERO
                );
            }
            assert_eq!(reader.calls.load(Ordering::SeqCst), expected_calls);
        }
    }

    #[tokio::test]
    async fn failed_combined_snapshot_never_populates_either_slot() {
        let reader = SnapshotReader {
            calls: AtomicUsize::new(0),
            fail_first: true,
        };
        let cache = TickCollateralCache::new(&reader);
        assert!(cache.collateral_balance_strict().await.is_err());
        assert_eq!(
            cache.collateral_allowance_strict().await.unwrap(),
            Decimal::ZERO
        );
        assert_eq!(
            cache.collateral_balance_strict().await.unwrap(),
            Decimal::new(100, 0)
        );
        assert_eq!(reader.calls.load(Ordering::SeqCst), 2);
    }

    /// Positions differ by token and move as this account trades, so they
    /// must reach the venue every time even while collateral is being reused.
    #[tokio::test]
    async fn per_token_positions_are_never_served_from_the_cache() {
        let reader = CountingReader::new();
        let cache = TickCollateralCache::new(&reader);
        let token = OutcomeTokenId::from_str("123456").expect("token");

        for _ in 0..3 {
            cache
                .position_for_token_strict(&token)
                .await
                .expect("position");
        }

        assert_eq!(reader.position_calls.load(Ordering::SeqCst), 3);
    }

    /// A failed read must fail its own intent and no other. Caching the
    /// error would turn one transient venue blip into a whole silent tick.
    #[tokio::test]
    async fn a_failed_read_is_not_remembered_and_the_next_intent_retries() {
        let mut reader = CountingReader::new();
        reader.fail_first_balance = true;
        let cache = TickCollateralCache::new(&reader);

        assert!(cache.collateral_balance_strict().await.is_err());
        assert_eq!(
            cache.collateral_balance_strict().await.expect("retry"),
            Decimal::new(100, 0),
            "the retry must reach the venue rather than inherit the failure"
        );
        assert_eq!(reader.balance_calls.load(Ordering::SeqCst), 2);
    }
}
