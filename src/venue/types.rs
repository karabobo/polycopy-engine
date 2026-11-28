//! Venue-facing types that must not live inside the copytrading layer.
//!
//! AGENTS.md architecture boundary: venue implementations must not depend
//! on `copytrading::*`. `OrderId` and `VenueOrderState` are the minimal
//! surface that both `reconcile` (the recovery matrix) and `orchestrate`
//! (the execution matrix) need to share. They are therefore defined in
//! the neutral `venue` module and re-exported by `reconcile` for
//! backward compatibility.

use rust_decimal::Decimal;

/// A venue order identifier. The concrete format is venue-specific
/// (e.g. a 0x-prefixed hex string on the Polymarket CLOB). Stored as a
/// `String` so the type remains serializable without forcing a particular
/// encoding at the type level.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct OrderId(pub String);

/// Settlement evidence for a GTD order's complete matched quantity.
/// Order status alone never establishes this evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GtdSettlement {
    Unverified,
    Pending,
    Failed,
    Confirmed,
    ConfirmedMembers(Vec<(String, Decimal)>),
}

impl GtdSettlement {
    pub fn is_confirmed(&self) -> bool {
        matches!(self, Self::Confirmed | Self::ConfirmedMembers(_))
    }
}

/// Order lifecycle and matched exposure; settlement is a separate fact.
#[derive(Clone, Debug)]
pub struct VenueOrderState {
    pub order_id: OrderId,
    pub status: String,
    pub size_matched: Decimal,
    pub gtd_settlement: GtdSettlement,
}
