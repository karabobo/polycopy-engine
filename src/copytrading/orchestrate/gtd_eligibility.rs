//! Cache-only advisory admission for the FAK-to-GTD path. Never sizes orders.
use rust_decimal::Decimal;

use super::EnvelopeFactory;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum GtdEligibility {
    Unknown,
    MeetsCachedMinimum,
    FakOnly {
        quantity_upper_bound: Decimal,
        minimum_order_size: Decimal,
    },
}

impl GtdEligibility {
    pub(super) fn reason(self) -> Option<String> {
        match self {
            Self::FakOnly { quantity_upper_bound, minimum_order_size } => Some(format!(
                "FAK-only: GTD size {} is below market minimum {} shares; original sizing is unchanged",
                quantity_upper_bound.normalize(), minimum_order_size.normalize(),
            )),
            _ => None,
        }
    }

    pub(super) fn log(self, intent_id: i64) {
        match self {
            Self::Unknown => eprintln!("intent {intent_id} gtd_eligibility: state=unknown source=cache_only"),
            Self::MeetsCachedMinimum => eprintln!("intent {intent_id} gtd_eligibility: state=meets_cached_minimum source=cache_only requires_gtd_revalidation=true"),
            Self::FakOnly { quantity_upper_bound, minimum_order_size } => eprintln!(
                "intent {intent_id} gtd_eligibility: state=FAK-only source=cache_only quantity_upper_bound={quantity_upper_bound} minimum_order_size={minimum_order_size}"
            ),
        }
    }
}

/// The original FAK quantity bounds every supported fallback policy:
/// fixed shares remain fixed; ratio sizing takes min(original, affordable);
/// fixed-USDC tiers truncate the original share estimate. A cheaper GTD price
/// never increases these quantities. Do not pass a mutable, repriced GTD size:
/// a later crossing retry can restore shares up to the original FAK quantity.
pub(super) fn cached_eligibility<F: EnvelopeFactory>(
    envelopes: &F,
    condition: &str,
    original_fak_qty: Option<Decimal>,
) -> GtdEligibility {
    let Some(qty) = original_fak_qty.filter(|qty| *qty > Decimal::ZERO) else {
        return GtdEligibility::Unknown;
    };
    let Some(minimum) = envelopes
        .cached_gtd_minimum_order_size(condition)
        .filter(|minimum| *minimum > Decimal::ZERO)
    else {
        return GtdEligibility::Unknown;
    };
    if qty < minimum {
        GtdEligibility::FakOnly {
            quantity_upper_bound: qty,
            minimum_order_size: minimum,
        }
    } else {
        GtdEligibility::MeetsCachedMinimum
    }
}
