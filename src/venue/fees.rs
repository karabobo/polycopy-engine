//! Exact-decimal platform taker fees. Rates come from V2 market metadata,
//! never the legacy `/fee-rate` basis-point field.
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TakerFees {
    pub rate: Decimal,
    pub exponent: u32,
}

impl TakerFees {
    pub fn fee(self, shares: Decimal, price: Decimal) -> Result<Decimal, &'static str> {
        if self.rate < Decimal::ZERO
            || shares < Decimal::ZERO
            || price <= Decimal::ZERO
            || price >= Decimal::ONE
            || self.exponent > 16
        {
            return Err("invalid taker fee parameters or fill");
        }
        let base = price * (Decimal::ONE - price);
        let mut curve = Decimal::ONE;
        for _ in 0..self.exponent {
            curve = curve
                .checked_mul(base)
                .ok_or("taker fee arithmetic overflow")?;
        }
        shares
            .checked_mul(self.rate)
            .and_then(|value| value.checked_mul(curve))
            .ok_or("taker fee arithmetic overflow")
    }

    /// For exponent 0 or 1, fee per principal decreases with price.
    /// Higher exponents have an interior maximum; do not silently reserve
    /// the tick-price fee for a curve where that would under-reserve.
    pub fn maximum_for_budget(
        self,
        budget: Decimal,
        tick: Decimal,
    ) -> Result<Decimal, &'static str> {
        if budget < Decimal::ZERO || tick <= Decimal::ZERO || tick >= Decimal::ONE {
            return Err("invalid taker budget or tick");
        }
        let price = if self.exponent > 1 {
            let peak = Decimal::from(self.exponent - 1) / Decimal::from(2 * self.exponent - 1);
            peak.max(tick).min(Decimal::ONE - tick)
        } else {
            tick
        };
        self.fee(budget / price, price)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measured_taker_fees_and_penny_reservation_are_exact() {
        let fees = TakerFees {
            rate: Decimal::new(7, 2),
            exponent: 1,
        };
        for (shares, price, expected) in [
            ("600", "0.01", "0.4158"),
            ("27.5", "0.06", "0.10857"),
            ("72", "0.05", "0.2394"),
            ("300", "0.01", "0.2079"),
        ] {
            let fee = fees
                .fee(shares.parse().unwrap(), price.parse().unwrap())
                .unwrap();
            assert_eq!(fee, expected.parse::<Decimal>().unwrap());
        }
        assert_eq!(
            fees.maximum_for_budget(Decimal::new(3, 0), Decimal::new(1, 2))
                .unwrap(),
            Decimal::new(2079, 4)
        );
    }

    /// Measured 2026-12-04 on Exchange V3 (V2 markets) taker fills without a
    /// builder code: the venue charges this formula truncated to 5 decimals,
    /// exactly as on the V1-market exchanges. The engine keeps the untruncated
    /// value, so its estimate is never below the charged fee and exceeds it by
    /// less than 0.00001.
    #[test]
    fn v2_market_fees_are_the_formula_truncated_to_five_decimals() {
        let fees = TakerFees {
            rate: Decimal::new(5, 2),
            exponent: 1,
        };
        for (shares, price, charged) in [
            ("2.674419", "0.43", "0.03277"),
            ("5", "0.43", "0.06127"),
            ("8.333332", "0.6", "0.09999"),
            ("5.12", "0.55", "0.06336"),
            ("10", "0.97", "0.01455"),
        ] {
            let ours = fees
                .fee(shares.parse().unwrap(), price.parse().unwrap())
                .unwrap();
            let charged: Decimal = charged.parse().unwrap();
            assert_eq!(ours.trunc_with_scale(5), charged, "{shares} @ {price}");
            assert!(ours >= charged && ours - charged < Decimal::new(1, 5));
        }
    }
}
