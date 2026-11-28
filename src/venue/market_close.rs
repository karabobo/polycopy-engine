//! Exact scheduled market end, distinct from the date-only CLOB field.
use chrono::{DateTime, Duration, Utc};

pub fn expiration(
    rows: &[serde_json::Value],
    condition: &str,
    slug: &str,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, String> {
    let matching: Vec<_> = rows
        .iter()
        .filter(|row| {
            row.get("conditionId")
                .and_then(|v| v.as_str())
                .is_some_and(|v| v.eq_ignore_ascii_case(condition))
                && row.get("slug").and_then(|v| v.as_str()) == Some(slug)
        })
        .collect();
    if matching.len() != 1 {
        return Err("market close lookup requires exactly one matching condition and slug".into());
    }
    let row = matching[0];
    if row.get("closed").and_then(|v| v.as_bool()) != Some(false)
        || row.get("acceptingOrders").and_then(|v| v.as_bool()) != Some(true)
    {
        return Err("market is not accepting orders".into());
    }
    let end = row
        .get("endDate")
        .and_then(|v| v.as_str())
        .ok_or("market close timestamp missing")?
        .parse::<DateTime<Utc>>()
        .map_err(|_| "invalid market close timestamp")?;
    // Recurring 5/15-minute markets expose the window start in their slug.
    // Cross-check Gamma's exact end rather than accepting a midnight placeholder.
    if let Some((prefix, raw_start)) = slug.rsplit_once('-') {
        let period = if prefix.ends_with("-updown-5m") {
            Some(300)
        } else if prefix.ends_with("-updown-15m") {
            Some(900)
        } else {
            None
        };
        if let Some(period) = period {
            let start = raw_start
                .parse::<i64>()
                .map_err(|_| "invalid recurring market window")?;
            if start.checked_add(period) != Some(end.timestamp()) {
                return Err("market close differs from recurring market window".into());
            }
        }
    }
    // Venue GTD expires 60s before the signed timestamp. Keep a 20s margin
    // above its 180s minimum; do not extend a market just to pass admission.
    let signed = end
        .checked_add_signed(Duration::seconds(60))
        .ok_or("market close overflow")?;
    if signed < now + Duration::seconds(200) {
        return Err("market closes too soon for a new GTD order".into());
    }
    Ok(signed)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row() -> serde_json::Value {
        serde_json::json!({"conditionId":"test-condition","slug":"btc-updown-5m-1800000000","closed":false,"acceptingOrders":true,"endDate":"2027-01-15T08:05:00Z"})
    }
    #[test]
    fn exact_close_compensates_venue_expiry_threshold() {
        let now = DateTime::from_timestamp(1800000000, 0).unwrap();
        let mut r = row();
        r["endDate"] = serde_json::json!((now + Duration::seconds(300)).to_rfc3339());
        assert_eq!(
            expiration(&[r], "test-condition", "btc-updown-5m-1800000000", now).unwrap(),
            now + Duration::seconds(360)
        );
    }
    #[test]
    fn close_requires_matching_identity_exact_window_and_enough_time() {
        let now = DateTime::from_timestamp(1800000000, 0).unwrap();
        let mut r = row();
        r["endDate"] = serde_json::json!((now + Duration::seconds(300)).to_rfc3339());
        assert!(expiration(&[r.clone()], "other", "btc-updown-5m-1800000000", now).is_err());
        assert!(expiration(
            &[r.clone(), r.clone()],
            "test-condition",
            "btc-updown-5m-1800000000",
            now
        )
        .is_err());
        assert!(expiration(
            &[r.clone()],
            "test-condition",
            "btc-updown-5m-1800000000",
            now + Duration::seconds(161)
        )
        .is_err());
        r["endDate"] = serde_json::json!(now.to_rfc3339());
        assert!(expiration(&[r], "test-condition", "btc-updown-5m-1800000000", now).is_err());
    }
}
