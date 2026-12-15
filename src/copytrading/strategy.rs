//! Versioned order policies; every supported strategy uses the venue cash
//! cache as its funding authority.
use crate::venue::execution_contract::Side;
use rust_decimal::Decimal;
use serde::Serialize;

/// The retired direct post-only strategy.
///
/// Its replacement loop and the shared-funding ledger that backed it were
/// removed. Configuration refuses the name, and an intent that already
/// carries it in its policy snapshot is rejected before submission instead of
/// running without an owner for cancel/replace.
pub const RETIRED_POST_ONLY_STRATEGY: &str = "post_only_gtd_v1";

/// Whether a stored strategy name is the retired direct post-only strategy.
pub fn is_retired_post_only(value: Option<&str>) -> bool {
    value == Some(RETIRED_POST_ONLY_STRATEGY)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ExecutionStrategy {
    #[serde(rename = "fak_first_v1")]
    FakFirstV1,
    /// A BUY is a single FAK: an explicit no-match rejects the intent instead
    /// of resting a post-only GTD. SELL keeps the `fak_first_v1` exit path.
    #[serde(rename = "fak_only_v1")]
    FakOnlyV1,
}

impl<'de> serde::Deserialize<'de> for ExecutionStrategy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = <String as serde::Deserialize>::deserialize(deserializer)?;
        Self::parse(&value).map_err(serde::de::Error::custom)
    }
}

impl ExecutionStrategy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FakFirstV1 => "fak_first_v1",
            Self::FakOnlyV1 => "fak_only_v1",
        }
    }
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "fak_first_v1" => Ok(Self::FakFirstV1),
            "fak_only_v1" => Ok(Self::FakOnlyV1),
            RETIRED_POST_ONLY_STRATEGY => Err(
                "execution strategy post_only_gtd_v1 is retired; use fak_first_v1 or fak_only_v1"
                    .into(),
            ),
            _ => Err("unknown execution strategy version".into()),
        }
    }
}
pub fn post_only(
    version: Option<&str>,
    legacy_maker_only: bool,
    side: Side,
) -> Result<bool, String> {
    match version {
        Some(value) => {
            ExecutionStrategy::parse(value)?;
            Ok(false)
        }
        None => Ok(legacy_maker_only && side == Side::Buy),
    }
}
pub struct MakerPrice {
    pub side: Side,
    pub limit: Decimal,
    pub opposite: Decimal,
    pub tick: Decimal,
    pub min: Decimal,
    pub max: Decimal,
}
impl MakerPrice {
    pub fn resolve(&self) -> Result<Decimal, String> {
        if self.tick <= Decimal::ZERO
            || self.tick >= Decimal::ONE
            || self.opposite <= Decimal::ZERO
            || self.opposite >= Decimal::ONE
        {
            return Err("invalid maker market tick/book".into());
        }
        let price = match self.side {
            Side::Buy => {
                (self.limit.min(self.opposite - self.tick) / self.tick).floor() * self.tick
            }
            Side::Sell => {
                (self.limit.max(self.opposite + self.tick) / self.tick).ceil() * self.tick
            }
        };
        if price <= Decimal::ZERO || price >= Decimal::ONE || price < self.min || price > self.max {
            return Err("no post-only price inside policy band".into());
        }
        Ok(price)
    }
}

/// Requested resting lifetime; CLOB expires GTD orders 60 seconds before the signed timestamp.
pub(crate) fn fixed_gtd_expiration(
    seconds: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<chrono::DateTime<chrono::Utc>, &'static str> {
    // Retain the existing 20-second send margin above the exchange's 180-second floor.
    if seconds < 140 {
        return Err("GTD duration must be at least 140 seconds");
    }
    let signed_seconds = seconds.checked_add(60).ok_or("GTD duration overflow")?;
    let duration = chrono::Duration::try_seconds(signed_seconds).ok_or("GTD duration overflow")?;
    now.checked_add_signed(duration)
        .ok_or("GTD expiration overflow")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn config_and_persisted_strategy_names_round_trip() {
        for (strategy, name) in [
            (ExecutionStrategy::FakFirstV1, "fak_first_v1"),
            (ExecutionStrategy::FakOnlyV1, "fak_only_v1"),
        ] {
            let wire = serde_json::json!(name);
            assert_eq!(serde_json::to_value(strategy).unwrap(), wire);
            assert_eq!(
                serde_json::from_value::<ExecutionStrategy>(wire).unwrap(),
                strategy
            );
            assert_eq!(strategy.as_str(), name);
            assert_eq!(ExecutionStrategy::parse(name), Ok(strategy));
        }
    }

    #[test]
    fn retired_post_only_strategy_is_refused() {
        let error = ExecutionStrategy::parse("post_only_gtd_v1").unwrap_err();
        assert!(error.contains("retired"), "{error}");
        assert!(
            serde_json::from_value::<ExecutionStrategy>(serde_json::json!("post_only_gtd_v1"))
                .is_err()
        );
        assert!(is_retired_post_only(Some("post_only_gtd_v1")));
        assert!(!is_retired_post_only(Some("fak_first_v1")));
        assert!(!is_retired_post_only(None));
    }

    #[test]
    fn explicit_versions_override_legacy_policy_for_both_sides() {
        for side in [Side::Buy, Side::Sell] {
            assert!(!post_only(Some("fak_first_v1"), true, side).unwrap());
            assert!(!post_only(Some("fak_only_v1"), true, side).unwrap());
            assert!(post_only(Some("post_only_gtd_v1"), false, side).is_err());
        }
        assert!(post_only(None, true, Side::Buy).unwrap());
        assert!(!post_only(None, true, Side::Sell).unwrap());
        assert!(post_only(Some("post_only_gtd_v2"), false, Side::Buy).is_err());
    }
    #[test]
    fn post_only_both_sides_respect_tick_and_policy_band() {
        let buy = MakerPrice {
            side: Side::Buy,
            limit: Decimal::new(50, 2),
            opposite: Decimal::new(49, 2),
            tick: Decimal::new(1, 2),
            min: Decimal::new(45, 2),
            max: Decimal::new(55, 2),
        };
        assert_eq!(buy.resolve().unwrap(), Decimal::new(48, 2));
        let sell = MakerPrice {
            side: Side::Sell,
            opposite: Decimal::new(52, 2),
            ..buy
        };
        assert_eq!(sell.resolve().unwrap(), Decimal::new(53, 2));
        assert!(MakerPrice {
            opposite: Decimal::new(55, 2),
            ..sell
        }
        .resolve()
        .is_err());
    }
}
