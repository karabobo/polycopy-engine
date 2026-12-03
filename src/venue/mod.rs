//! Venue-neutral types and the gated Intl CLOB adapters.

pub mod fees;
mod receipt;

// P0-1: venue-neutral shared types (OrderId, VenueOrderState). Defined
// here — not in copytrading — so venue implementations never depend
// upward on the copytrading layer (AGENTS.md architecture boundary).
pub mod types;

// P0-1: the venue-side execution contract (Side, SizedDecision,
// PreparedOrderEnvelope, SubmitError, CopyExecution). Canonical home of the
// seam both copytrading (policy) and intl_clob_exec (live adapter) share;
// copytrading re-exports for backward compatibility. Ungated: these types
// are venue-neutral and import nothing feature-gated (NEW-1).
pub mod execution_contract;

// NEW-1: the Intl-CLOB-specific trade-history recovery half (matches a
// prepared envelope against AccountTrade streams). Gated: it depends on
// venue::intl_clob primitives, so declaring it ungated broke every
// feature combination without intl_clob.
#[cfg(feature = "intl_clob")]
pub mod trade_history_recovery;

#[cfg(feature = "execute")]
pub mod gtd_chain_evidence;

#[cfg(feature = "execute")]
pub mod funding_evidence;

#[cfg(feature = "execute")]
pub mod gtd_signed_identity;

#[cfg(feature = "intl_clob")]
pub mod intl_clob;

#[cfg(feature = "intl_clob")]
pub mod v2_position;

#[cfg(feature = "intl_clob")]
pub mod order_hash;

#[cfg(feature = "intl_clob")]
pub mod signed_order;

#[cfg(feature = "execute")]
pub mod intl_clob_exec;

#[cfg(feature = "execute")]
pub mod telemetry;

pub use receipt::{OrderReceipt, ReceiptError};

#[cfg(feature = "execute")]
pub mod signal_evidence;

#[cfg(feature = "execute")]
mod gtd_settlement;

#[cfg(feature = "execute")]
pub mod market_close;

#[cfg(feature = "execute")]
mod delayed_fak;

#[cfg(feature = "execute")]
pub mod user_stream;
