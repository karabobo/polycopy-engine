//! Leader-event notional tiers. Decimal-only selection, captured in the intent snapshot.
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuyNotionalTier {
    pub min_leader_notional_usdc: String,
    pub sizing: TierSizing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum TierSizing {
    FixedUsdc { amount_usdc: String },
    Ratio { ratio: String },
    Skip,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedBuyTier {
    pub tier_index: Option<usize>,
    pub leader_notional_usdc: String,
    pub sizing: TierSizing,
}

impl SelectedBuyTier {
    pub fn fixed_usdc(&self) -> Option<&str> {
        match &self.sizing {
            TierSizing::FixedUsdc { amount_usdc } => Some(amount_usdc),
            _ => None,
        }
    }
}

/// Normalize once at configuration apply. Lower bounds must be strictly increasing.
pub fn normalize(
    tiers: &[BuyNotionalTier],
    cap: Decimal,
) -> Result<Vec<BuyNotionalTier>, &'static str> {
    if tiers.is_empty() {
        return Err("buy_notional_tiers: use null to disable, not an empty list");
    }
    let mut previous = None;
    let mut out = Vec::with_capacity(tiers.len());
    for tier in tiers {
        let min: Decimal = tier
            .min_leader_notional_usdc
            .parse()
            .map_err(|_| "buy_notional_tiers.min_leader_notional_usdc")?;
        if min < Decimal::ZERO || previous.is_some_and(|p| min <= p) {
            return Err(
                "buy_notional_tiers: lower bounds must be nonnegative and strictly increasing",
            );
        }
        previous = Some(min);
        let sizing = match &tier.sizing {
            TierSizing::Skip => TierSizing::Skip,
            TierSizing::Ratio { ratio } => {
                let value: Decimal = ratio.parse().map_err(|_| "buy_notional_tiers.ratio")?;
                if value <= Decimal::ZERO || value > Decimal::ONE {
                    return Err("buy_notional_tiers.ratio must be in (0,1]");
                }
                TierSizing::Ratio {
                    ratio: value.normalize().to_string(),
                }
            }
            TierSizing::FixedUsdc { amount_usdc } => {
                let value: Decimal = amount_usdc
                    .parse()
                    .map_err(|_| "buy_notional_tiers.amount_usdc")?;
                if value < Decimal::ONE || value > cap || value.round_dp(2) != value {
                    return Err("buy_notional_tiers.amount_usdc must be whole cents, at least 1 and within max_order_notional");
                }
                TierSizing::FixedUsdc {
                    amount_usdc: value.normalize().to_string(),
                }
            }
        };
        out.push(BuyNotionalTier {
            min_leader_notional_usdc: min.normalize().to_string(),
            sizing,
        });
    }
    Ok(out)
}

pub fn select(
    tiers: &[BuyNotionalTier],
    notional: Decimal,
) -> Result<SelectedBuyTier, &'static str> {
    let mut selected = SelectedBuyTier {
        tier_index: None,
        leader_notional_usdc: notional.normalize().to_string(),
        sizing: TierSizing::Skip,
    };
    for (index, tier) in tiers.iter().enumerate() {
        let min: Decimal = tier
            .min_leader_notional_usdc
            .parse()
            .map_err(|_| "buy_notional_tiers.min_leader_notional_usdc")?;
        if min > notional {
            break;
        }
        selected.tier_index = Some(index);
        selected.sizing = tier.sizing.clone();
    }
    Ok(selected)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn tiers() -> Vec<BuyNotionalTier> {
        serde_json::from_str(
            r#"[
          {"min_leader_notional_usdc":"10", "sizing":{"mode":"fixed_usdc","amount_usdc":"3.00"}},
          {"min_leader_notional_usdc":"100", "sizing":{"mode":"ratio","ratio":"0.10"}},
          {"min_leader_notional_usdc":"1000", "sizing":{"mode":"skip"}}
        ]"#,
        )
        .unwrap()
    }
    #[test]
    fn decimal_boundaries_select_exactly_one_mode() {
        let normalized = normalize(&tiers(), Decimal::from(100)).unwrap();
        for (amount, index) in [
            ("9.999", None),
            ("10", Some(0)),
            ("99.999", Some(0)),
            ("100", Some(1)),
            ("1000", Some(2)),
        ] {
            assert_eq!(
                select(&normalized, amount.parse().unwrap())
                    .unwrap()
                    .tier_index,
                index
            );
        }
        assert_eq!(
            select(&normalized, Decimal::from(100)).unwrap().sizing,
            TierSizing::Ratio {
                ratio: "0.1".into()
            }
        );
        assert_eq!(
            select(&normalized, Decimal::from(10)).unwrap().fixed_usdc(),
            Some("3")
        );
    }
    #[test]
    fn invalid_tiers_are_refused_without_silent_sorting_or_amount_rounding() {
        let cap = Decimal::from(100);
        assert!(normalize(&[], cap).is_err());
        let mut bad = tiers();
        bad.swap(0, 1);
        assert!(normalize(&bad, cap).is_err());
        bad = tiers();
        bad[1].min_leader_notional_usdc = "10.0".into();
        assert!(normalize(&bad, cap).is_err());
        for amount in ["0", "-1", "0.99", "1.001", "101", "NaN"] {
            bad = tiers();
            bad[0].sizing = TierSizing::FixedUsdc {
                amount_usdc: amount.into(),
            };
            assert!(normalize(&bad, cap).is_err());
        }
        for ratio in ["0", "-0.1", "1.01", "NaN"] {
            bad = tiers();
            bad[1].sizing = TierSizing::Ratio {
                ratio: ratio.into(),
            };
            assert!(normalize(&bad, cap).is_err());
        }
    }
    #[test]
    fn a_tier_cannot_mix_fixed_amount_and_ratio() {
        assert!(serde_json::from_str::<BuyNotionalTier>(r#"{"min_leader_notional_usdc":"10","sizing":{"mode":"fixed_usdc","amount_usdc":"3","ratio":"0.1"}}"#).is_err());
    }
}
