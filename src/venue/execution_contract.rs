//! The venue-side execution contract shared by `copytrading::reconcile`
//! (policy/recovery) and `venue::intl_clob_exec` (the live adapter).
//!
//! P0-1 architecture inversion (AGENTS.md: "venue 不向上依赖
//! copytrading"): the venue layer must never import from
//! `crate::copytrading::*`. Before this module existed,
//! `venue::intl_clob_exec` imported `OrderId`, `VenueOrderState`,
//! `SubmitError`, `PreparedOrderEnvelope`, the `CopyExecution` trait, and
//! the trade-history recovery helpers from
//! `copytrading::reconcile` — an upward dependency that made the venue
//! layer unable to compile or be tested without the entire copytrading
//! policy stack.
//!
//! Everything in this module is venue-neutral and compiles with **no**
//! features enabled: [`Side`] / [`SizedDecision`] (the order specification
//! a venue must be able to execute — `intent_id` is provenance metadata
//! only), [`PreparedOrderEnvelope`] (the persisted signed-order
//! representation, blueprint invariant #5), [`SubmitError`] (the
//! Local/Transport/Rejected classification the venue adapter *produces*
//! and the orchestrator *consumes*), and the [`CopyExecution`] trait (the
//! seam the venue adapter implements and the orchestrator consumes).
//!
//! The Intl-CLOB-specific trade-history recovery half of the original
//! module (matching a prepared envelope against `AccountTrade` streams)
//! depends on `venue::intl_clob` primitives and now lives in
//! [`crate::venue::trade_history_recovery`] behind the `intl_clob` gate —
//! NEW-1 (post-P0-1 review): an ungated module must not import a
//! feature-gated one.
//!
//! `copytrading::reconcile` and `copytrading::execute` re-export all of
//! these names, so existing call sites continue to compile unchanged.
//! The canonical definitions live here.

use std::fmt;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::venue::{
    types::{OrderId, VenueOrderState},
    OrderReceipt,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}

/// The request-side amount handed to the CLOB builder. This deliberately
/// models the venue contract rather than a policy decision: an ordinary
/// marketable BUY is maker-side USDC, while a fixed-share BUY pins the taker
/// outcome-share amount. SELLs are maker-side outcome-token shares.
/// Production construction must agree on this value before it signs an order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClobOrderAmount {
    BuyMakerUsdc(Decimal),
    BuyTakerShares(Decimal),
    SellMakerShares(Decimal),
}

#[cfg(feature = "execute")]
impl Side {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }

    pub(crate) fn from_str(raw: &str) -> Option<Self> {
        match raw {
            "BUY" => Some(Self::Buy),
            "SELL" => Some(Self::Sell),
            _ => None,
        }
    }
}

/// One already-sized, already-priced decision ready to submit. Everything
/// on this struct is already durably persisted on `copy_intents` by the
/// time a caller has one -- Phase 5's real submitter reads it back from
/// there, not from an in-memory value that a crash could lose.
#[derive(Debug, Clone)]
pub struct SizedDecision {
    pub intent_id: i64,
    pub token_id: String,
    pub side: Side,
    pub qty: Decimal,
    pub limit_price: Decimal,
    /// BUYs retain a USDC amount for reservation and audit. It is absent for
    /// SELLs, whose request unit remains outcome-token shares.
    pub buy_budget: Option<Decimal>,
    /// A configured fixed-share BUY must pin its signed taker amount to
    /// `qty`, rather than treating `buy_budget` as a spend-to amount whose
    /// share fill can grow when the venue improves the price.
    pub buy_shares_exact: bool,
    /// When true, orchestrate/mod.rs branches this decision onto the maker-only
    /// GTD path: `envelopes.prepare_post_only_gtd_buy` with a real-time
    /// best-ask price cap, instead of `envelopes.prepare` (FAK). Sourced
    /// from `leader_policy.maker_only` in execute.rs's size_and_reserve
    /// (the same PolicySnapshot load that already feeds `buy_shares_exact`)
    /// so the branch point in orchestrate is a single in-scope field read,
    /// not a second policy round-trip. See migrations/0019 + docs/leader2-strategy-redesign-handoff.md Part 3.
    pub maker_only: bool,
    /// The market tick `limit_price` was rounded to, as persisted on
    /// `copy_intents.tick_size` before signing. When present the preparer
    /// validates the price against it instead of the signing client's cached
    /// tick, which is filled once per token and can predate a venue tick
    /// change. `None` keeps the client's own tick.
    pub tick_size: Option<Decimal>,
}

/// The exact, plainly-serializable fields of one signed order attempt.
/// Persisted once per `(intent_id, attempt_number)` and never rebuilt
/// (blueprint invariant #5): a fresh salt would produce a different signed
/// order hash, defeating the entire point of "one immutable envelope per
/// attempt".
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PreparedOrderEnvelope {
    pub token_id: String,
    pub side: String,
    pub price: String,
    pub size: String,
    /// Exact BUY maker budget in USDC. Kept separately from `size`, which is
    /// the expected taker/share quantity in the signed order. `None` is
    /// retained only to deserialize historical share-denominated envelopes;
    /// new BUY envelopes must populate it.
    #[serde(default)]
    pub buy_budget_usdc: Option<String>,
    /// True only for newly prepared fixed-share BUYs. Historical envelopes
    /// deserialize as false and retain their original budget semantics.
    #[serde(default)]
    pub buy_shares_exact: bool,
    pub salt: u64,
    /// Venue time-in-force. Historical envelopes deserialize as FAK.
    #[serde(default = "default_fak_order_type")]
    pub order_type: String,
    /// GTD orders have a signed venue expiry. FAK envelopes have no expiry.
    #[serde(default)]
    pub expires_at: Option<String>,
    /// A resting copy order must never cross on submission.
    #[serde(default)]
    pub post_only: bool,
    /// The deterministic order identifier calculated from the exact signed
    /// wire envelope *before* it crosses the HTTP boundary. A response may be
    /// lost, but this value must not depend on that response. Phase 0.5 still
    /// has to prove that it equals the CLOB history endpoint's
    /// `taker_order_id` for the real FAK path.
    pub expected_taker_order_id: String,
    /// Exact serialized signed-order wire payload, retained only in the
    /// local order-attempt database for forensic replay/reconciliation. It
    /// contains all version-specific maker/signer/amount/expiry/signature
    /// fields and must never be committed or logged.
    pub signed_order_json: String,
}

#[cfg(feature = "execute")]
impl PreparedOrderEnvelope {
    /// Build a matched-amount receipt from shares and USDC principal.
    /// Its caller decides whether the evidence qualifies for settlement.
    pub(crate) fn matched_receipt(
        &self,
        shares: Decimal,
        principal: Decimal,
    ) -> Result<OrderReceipt, String> {
        let size = || {
            self.size
                .parse()
                .map_err(|_| format!("invalid envelope size: {}", self.size))
        };
        let receipt = match self.side.as_str() {
            "BUY" if self.buy_shares_exact => {
                let requested = size()?;
                OrderReceipt::from_fak_buy_shares(requested, requested, shares)
                    .and_then(|receipt| receipt.with_executed_principal(principal))
            }
            "BUY" => {
                // Historical budget-denominated BUYs stored their budget in size.
                let raw = self.buy_budget_usdc.as_deref().unwrap_or(&self.size);
                let budget = raw
                    .parse()
                    .map_err(|_| format!("invalid BUY budget: {raw}"))?;
                OrderReceipt::from_fak_buy_budget(budget, budget, shares)
                    .and_then(|receipt| receipt.with_executed_principal(principal))
            }
            "SELL" => {
                let requested = size()?;
                OrderReceipt::from_fak_sell_shares(requested, requested, shares)
            }
            other => return Err(format!("unsupported envelope side: {other}")),
        };
        receipt.map_err(|error| error.to_string())
    }
}

fn default_fak_order_type() -> String {
    "FAK".to_owned()
}

/// The venue's wording when a FAK found nothing to match: a definitive
/// zero-fill rejection. It is persisted as the attempt's `failure_detail`, so
/// SQL checks bind this same text.
pub const FAK_NO_MATCH: &str = "no orders found to match with FAK order";

/// Execution acknowledgement and settlement are separate facts. A matched
/// amount is provisional; only Settled may enter confirmed position accounting.
#[derive(Debug, Clone, PartialEq)]
pub enum SubmissionFeedback {
    Accepted,
    Matched(OrderReceipt),
    Settled(OrderReceipt),
}

/// Venue boundary for execution and recovery. Submission and authenticated
/// cancellation write to the venue; position, order and receipt queries read.
/// Cancellation defaults to unavailable for alternate adapters.
pub trait CopyExecution {
    /// Authenticated exact-order acknowledgement only. This is not evidence
    /// of final matched quantity; callers must subsequently query the order.
    fn cancel_order(
        &self,
        _order_id: &OrderId,
    ) -> impl std::future::Future<Output = Result<OrderId, String>> + Send {
        async { Err("authenticated cancellation unavailable".into()) }
    }

    fn position_for_token_strict(
        &self,
        token_id: &str,
    ) -> impl std::future::Future<Output = Result<Decimal, String>> + Send;

    fn order_for_receipt(
        &self,
        order_id: &OrderId,
    ) -> impl std::future::Future<Output = Result<VenueOrderState, String>> + Send;

    fn query_prepared_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send;

    /// Query an acknowledged delayed FAK. Only an exact terminal order with
    /// complete confirmed fills (or explicit zero-fill cancellation) may settle.
    fn query_delayed_fak(
        &self,
        _envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        async { Err("delayed FAK lookup unavailable".into()) }
    }

    /// Recover against the original durable submission window; never submit.
    /// `zero_from` is the earliest instant a history-only zero may settle,
    /// set by the caller from an authenticated CANCELLATION with no trade
    /// (EXEC-26); `None` keeps the 30-minute settlement point.
    fn recover_delayed_fak(
        &self,
        envelope: &PreparedOrderEnvelope,
        _submitted: chrono::DateTime<chrono::Utc>,
        _now: chrono::DateTime<chrono::Utc>,
        _zero_from: Option<chrono::DateTime<chrono::Utc>>,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        self.query_delayed_fak(envelope)
    }

    /// Compatibility for adapters whose receipt is already settlement evidence.
    /// Live adapters returning provisional matches must override this method.
    fn submit_feedback(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<SubmissionFeedback, SubmitError>> + Send {
        let submitted = self.submit_exact_envelope(envelope);
        async move { submitted.await.map(SubmissionFeedback::Settled) }
    }

    fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<OrderReceipt, SubmitError>> + Send;
}

/// Distinguishes a local failure (the request never left this process) from
/// a transport failure (the request may have crossed the venue boundary)
/// from a definitive venue rejection (no `order_id` was created).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitError {
    /// Reconstruction, validation, or other local work failed. The attempt
    /// must not be marked `uncertain` because nothing was submitted.
    Local(String),
    /// A network/timeout/5xx error after the request may have been sent.
    /// The attempt becomes `uncertain` and is never retried automatically.
    Transport(String),
    /// The venue acknowledged the exact FAK identity but matching is pending.
    Delayed(String),
    /// The venue processed the request and refused it before creating an
    /// order (HTTP 4xx, including the live `invalid. Duplicated.` case).
    Rejected(String),
}

impl fmt::Display for SubmitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(detail) => write!(formatter, "local submission error: {detail}"),
            Self::Delayed(detail) => write!(formatter, "delayed FAK acknowledgement: {detail}"),
            Self::Transport(detail) => write!(formatter, "transport submission error: {detail}"),
            Self::Rejected(detail) => write!(formatter, "venue rejected order: {detail}"),
        }
    }
}

impl std::error::Error for SubmitError {}
