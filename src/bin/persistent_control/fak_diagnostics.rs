use chrono::{DateTime, Utc};
use polycopy_engine::venue::types::VenueOrderState;

pub fn end_timestamp(settled: DateTime<Utc>) -> Result<u64, &'static str> {
    let seconds: u64 = settled
        .timestamp()
        .try_into()
        .map_err(|_| "invalid settlement time")?;
    seconds
        .checked_add(u64::from(settled.timestamp_subsec_nanos() != 0))
        .ok_or("settlement time overflow")
}

pub fn order_conflicts_with_absence(order: &VenueOrderState, expected: &str) -> bool {
    !order.order_id.0.eq_ignore_ascii_case(expected) || !order.size_matched.is_zero()
}

#[cfg(test)]
mod tests {
    use super::*;
    use polycopy_engine::venue::types::{GtdSettlement, OrderId};
    use rust_decimal::Decimal;

    #[test]
    fn scan_end_covers_fractional_seconds() {
        for (time, expected) in [
            ("2026-11-03T12:30:00Z", 1793709000),
            ("2026-11-03T12:30:00.900Z", 1793709001),
        ] {
            assert_eq!(end_timestamp(time.parse().unwrap()).unwrap(), expected);
        }
        assert!(end_timestamp("1969-12-31T23:59:59Z".parse().unwrap()).is_err());
    }

    #[test]
    fn order_exposure_or_identity_conflict_blocks_absence() {
        let mut order = VenueOrderState {
            order_id: OrderId("order-a".into()),
            status: "matched".into(),
            size_matched: Decimal::ONE,
            gtd_settlement: GtdSettlement::Unverified,
        };
        assert!(order_conflicts_with_absence(&order, "order-a"));
        order.size_matched = Decimal::ZERO;
        assert!(order_conflicts_with_absence(&order, "order-b"));
        assert!(!order_conflicts_with_absence(&order, "order-a"));
        order.size_matched = -Decimal::ONE;
        assert!(order_conflicts_with_absence(&order, "order-a"));
    }
}
