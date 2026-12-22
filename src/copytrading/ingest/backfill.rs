//! Phase 2 REST backfill: catches up on trades a watched leader made while
//! the activity WebSocket connection was down, or before it first
//! connected. Blueprint section 7: "Backfill uses a high-water mark
//! (occurred_at, activity_trade_id) plus a small overlap. Canonical event
//! uniqueness absorbs overlap." There is no `activity_trade_id` field on
//! this REST response either (see `normalize.rs`'s module doc for the same
//! gap on the WS side); this uses `occurred_at` alone as the cursor, with a
//! small time overlap, and relies on `apply_trade`'s canonical-event
//! uniqueness to absorb any duplicate re-fetched at the boundary.
//!
//! Uses `polymarket_client_sdk_v2::data::Client` (the public, unauthenticated
//! Data API at `data-api.polymarket.com`) rather than the activity
//! WebSocket's undocumented firehose -- this REST endpoint *is* officially
//! documented and typed by the SDK.

use std::{fmt, str::FromStr as _};

use chrono::{DateTime, SecondsFormat, Utc};
use polymarket_client_sdk_v2::{
    data::{
        types::{
            request::ActivityRequest, response::Activity, ActivitySortBy, ActivityType, Side,
            SortDirection,
        },
        Client,
    },
    types::Address,
};
use sqlx::SqlitePool;

use super::{
    address_resolver::AddressResolver,
    apply::{apply_observed_trade, ProcessOutcome, TradeObservation},
    normalize::{NormalizedTrade, TradeSide},
};

const PAGE_LIMIT: i32 = 500;
// Split broad/dense windows early to bound staging work per poll.
const SOFT_WINDOW_PAGES: i32 = 2;
const MAX_WINDOW_SECONDS: u64 = 60;
/// A small overlap before the high-water mark, so a trade landing right at
/// the boundary of the previous run is never missed by an exclusive cursor.
pub(super) const OVERLAP_SECONDS: i64 = 30;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BackfillSummary {
    pub fetched: usize,
    pub ingested: usize,
    pub skipped_not_watched: usize,
    pub skipped_before_activation: usize,
    pub rejected: usize,
    pub has_more: bool,
}

/// Fetches and applies every trade `leader_address` (the leader identified
/// by `leader_id`) since activation or its high-water mark, minus a small
/// overlap. Dense ranges are split into complete time windows with durable
/// continuation. First observations are staged before fetching another page;
/// only a complete window makes its rows executable. This preserves deadlines
/// and prevents pagination overflow from skipping a range or stalling forever.
pub async fn backfill_leader(
    pool: &SqlitePool,
    resolver: &AddressResolver,
    client: &Client,
    leader_id: i64,
    leader_address: &str,
) -> Result<BackfillSummary, BackfillError> {
    backfill_leader_with_hints(
        pool,
        resolver,
        client,
        leader_id,
        leader_address,
        None,
        None,
    )
    .await
}

pub(super) async fn backfill_leader_with_hints(
    pool: &SqlitePool,
    resolver: &AddressResolver,
    client: &Client,
    leader_id: i64,
    leader_address: &str,
    wakeup: Option<&tokio::sync::Notify>,
    prefetch: Option<&tokio::sync::mpsc::Sender<super::MarketHint>>,
) -> Result<BackfillSummary, BackfillError> {
    let activation_at: Option<String> =
        sqlx::query_scalar("SELECT activation_at FROM leader_config WHERE id = ?")
            .bind(leader_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| BackfillError::Database(error.to_string()))?
            .flatten();
    let activation_at = parse_cursor(
        &activation_at.ok_or(BackfillError::LeaderNotActivated(leader_id))?,
        BackfillError::InvalidActivationTimestamp,
    )?;
    let cursor: Option<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT complete_through, resume_from, pass_end FROM activity_rest_cursors WHERE leader_id=? AND address=?")
        .bind(leader_id).bind(leader_address.to_ascii_lowercase()).fetch_optional(pool).await
        .map_err(|error| BackfillError::Database(error.to_string()))?;
    let completed = match &cursor {
        Some((complete, _, _)) => complete.clone(),
        None => sqlx::query_scalar::<_, Option<String>>(
            "SELECT MAX(occurred_at) FROM leader_events WHERE leader_id=?",
        )
        .bind(leader_id)
        .fetch_one(pool)
        .await
        .map_err(|error| BackfillError::Database(error.to_string()))?
        .unwrap_or_else(|| activation_at.to_rfc3339_opts(SecondsFormat::Millis, true)),
    };
    let (start_unix, pass_end) = match &cursor {
        Some((_, Some(resume), Some(end))) => (
            parse_cursor(resume, BackfillError::InvalidWatermark)?
                .timestamp()
                .max(0) as u64,
            parse_cursor(end, BackfillError::InvalidWatermark)?
                .timestamp()
                .max(0) as u64,
        ),
        Some((_, None, Some(_))) | Some((_, Some(_), None)) => {
            return Err(BackfillError::InvalidWatermark(
                "incomplete REST pass state".into(),
            ))
        }
        _ => (
            backfill_start_unix(activation_at, Some(&completed))?,
            Utc::now().timestamp().max(0) as u64,
        ),
    };
    if start_unix > pass_end {
        return Err(BackfillError::InvalidWatermark(
            "REST cursor is in the future".into(),
        ));
    }
    let user = Address::from_str(leader_address)
        .map_err(|_| BackfillError::InvalidAddress(leader_address.to_owned()))?;
    // Pin both initial and subsequent idle passes before any request. The
    // conservative time bound covers even a received but not-yet-staged page
    // tail, so timeout/retry cannot create a new decision window for it.
    let pass_observed_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    sqlx::query("INSERT INTO activity_rest_cursors (leader_id,address,complete_through,resume_from,pass_end,pass_observed_at) VALUES (?,?,?,?,?,?) \
        ON CONFLICT(leader_id,address) DO UPDATE SET resume_from=excluded.resume_from,pass_end=excluded.pass_end,pass_observed_at=excluded.pass_observed_at \
        WHERE activity_rest_cursors.resume_from IS NULL AND activity_rest_cursors.pass_end IS NULL")
        .bind(leader_id).bind(leader_address.to_ascii_lowercase()).bind(&completed)
        .bind(cursor_time(start_unix)?).bind(cursor_time(pass_end)?).bind(pass_observed_at)
        .execute(pool).await.map_err(|error| BackfillError::Database(error.to_string()))?;
    let (completed,pinned_start,pinned_end,observed_at):(String,String,String,String)=sqlx::query_as(
        "SELECT complete_through,resume_from,pass_end,pass_observed_at FROM activity_rest_cursors WHERE leader_id=? AND address=?")
        .bind(leader_id).bind(leader_address.to_ascii_lowercase()).fetch_one(pool).await
        .map_err(|error|BackfillError::Database(error.to_string()))?;
    let start_unix = parse_cursor(&pinned_start, BackfillError::InvalidWatermark)?
        .timestamp()
        .max(0) as u64;
    let pass_end = parse_cursor(&pinned_end, BackfillError::InvalidWatermark)?
        .timestamp()
        .max(0) as u64;
    let mut end_unix = pass_end;
    let mut activities = loop {
        match fetch_window(
            pool,
            resolver,
            client,
            user,
            leader_address,
            RestWindow {
                start_unix,
                end_unix,
                observed_at: &observed_at,
            },
        )
        .await
        {
            Ok(rows) => break rows,
            Err(BackfillError::PaginationLimit { .. }) if end_unix > start_unix => {
                end_unix = start_unix + ((end_unix - start_unix) / 2).min(MAX_WINDOW_SECONDS);
            }
            Err(error) => return Err(error),
        }
    };
    activities.sort_by_key(|(activity, _)| activity.timestamp);
    let mut summary = BackfillSummary {
        fetched: activities.len(),
        has_more: end_unix < pass_end,
        ..BackfillSummary::default()
    };
    for (activity, received_at) in &activities {
        let outcome = apply_rest_activity(
            pool,
            resolver,
            activity,
            leader_address,
            &observed_at,
            received_at,
            true,
        )
        .await;
        match outcome {
            ProcessOutcome::Ingested { .. } => {
                summary.ingested += 1;
                if let Some(wakeup) = wakeup {
                    wakeup.notify_one();
                }
                if let (Some(prefetch), Some(asset), Some(condition)) =
                    (prefetch, activity.asset, activity.condition_id)
                {
                    let _ = prefetch.try_send(super::MarketHint {
                        token_id: asset.to_string(),
                        condition_id: condition.to_string(),
                    });
                }
            }
            ProcessOutcome::NotWatched => summary.skipped_not_watched += 1,
            ProcessOutcome::LeaderNotActivated | ProcessOutcome::BeforeActivation => {
                summary.skipped_before_activation += 1
            }
            ProcessOutcome::Rejected(_) | ProcessOutcome::Skip => summary.rejected += 1,
            ProcessOutcome::DatabaseError(error) => return Err(BackfillError::Database(error)),
        }
    }
    // Preserve multiplicity from this completed fetch only. Never concatenate
    // reconnect messages, overlapping polls or partially staged pages.
    let snapshot: Vec<_> = activities
        .iter()
        .filter_map(|(a, _)| {
            normalize_rest_activity(a)
                .filter(|t| t.trader_address.eq_ignore_ascii_case(leader_address))
                .map(|t| (t, a.usdc_size.to_string()))
        })
        .collect();
    super::groups::save_completed_snapshot(pool, leader_id, &snapshot)
        .await
        .map_err(BackfillError::Database)?;
    // A complete inclusive whole-second window owns every row at its end.
    // Resume at the next second within this fixed pass. Only a new pass adds
    // the overlap; interruption cannot keep resetting a dense overlap forever.
    let (complete, resume, end) = if summary.has_more {
        (
            completed,
            Some(cursor_time(end_unix + 1)?),
            Some(cursor_time(pass_end)?),
        )
    } else {
        (cursor_time(pass_end)?, None, None)
    };
    let remaining_bound = summary.has_more.then_some(observed_at.as_str());
    let changed=sqlx::query("UPDATE activity_rest_cursors SET complete_through=?,resume_from=?,pass_end=?,pass_observed_at=? \
        WHERE leader_id=? AND address=? AND resume_from=? AND pass_end=? AND pass_observed_at=?")
        .bind(complete).bind(resume).bind(end).bind(remaining_bound)
        .bind(leader_id).bind(leader_address.to_ascii_lowercase()).bind(pinned_start).bind(pinned_end).bind(&observed_at)
        .execute(pool).await.map_err(|error| BackfillError::Database(error.to_string()))?;
    if changed.rows_affected() != 1 {
        return Err(BackfillError::Database(
            "REST pass changed during checkpoint".into(),
        ));
    }
    Ok(summary)
}

fn cursor_time(unix: u64) -> Result<String, BackfillError> {
    DateTime::from_timestamp(unix as i64, 0)
        .map(|time| time.to_rfc3339_opts(SecondsFormat::Millis, true))
        .ok_or(BackfillError::InvalidWatermark(
            "REST timestamp outside range".into(),
        ))
}

struct RestWindow<'a> {
    start_unix: u64,
    end_unix: u64,
    observed_at: &'a str,
}

/// Persist first observations before asking for another page. Staged rows do
/// not enter execution until their entire bounded window has been fetched.
async fn fetch_window(
    pool: &SqlitePool,
    resolver: &AddressResolver,
    client: &Client,
    user: Address,
    address: &str,
    window: RestWindow<'_>,
) -> Result<Vec<(Activity, String)>, BackfillError> {
    let RestWindow {
        start_unix,
        end_unix,
        observed_at,
    } = window;
    let mut activities = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen_cursors = std::collections::HashSet::new();
    let mut pages = 0;
    loop {
        let request = ActivityRequest::builder()
            .user(user)
            .activity_types(vec![ActivityType::Trade])
            .start(start_unix)
            .end(end_unix)
            .sort_by(ActivitySortBy::Timestamp)
            .sort_direction(SortDirection::Asc)
            .limit(PAGE_LIMIT)
            .map_err(|_| BackfillError::InvalidLimit)?
            .build();
        let page = client
            .activity_page(&request, cursor.as_deref())
            .await
            .map_err(|e| BackfillError::Fetch(e.to_string()))?;
        let next_cursor = page.pagination.next_cursor;
        let page = page.data;
        let received_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        for activity in &page {
            if let ProcessOutcome::DatabaseError(error) = apply_rest_activity(
                pool,
                resolver,
                activity,
                address,
                observed_at,
                &received_at,
                false,
            )
            .await
            {
                return Err(BackfillError::Database(error));
            }
        }
        activities.extend(
            page.into_iter()
                .map(|activity| (activity, received_at.clone())),
        );
        pages += 1;
        if next_cursor.is_none() {
            break;
        }
        if start_unix < end_unix && pages >= SOFT_WINDOW_PAGES {
            return Err(BackfillError::PaginationLimit {
                start_unix,
                end_unix,
            });
        }
        let next = next_cursor.expect("continuation checked above");
        if !seen_cursors.insert(next.clone()) {
            return Err(BackfillError::Fetch("repeated activity cursor".into()));
        }
        cursor = Some(next);
    }
    Ok(activities)
}
async fn apply_rest_activity(
    pool: &SqlitePool,
    resolver: &AddressResolver,
    activity: &Activity,
    address: &str,
    observed_at: &str,
    received_at: &str,
    executable: bool,
) -> ProcessOutcome {
    let Some(trade) = normalize_rest_activity(activity) else {
        return ProcessOutcome::Rejected("invalid REST trade");
    };
    if !trade.trader_address.eq_ignore_ascii_case(address) {
        return ProcessOutcome::Rejected("REST response belongs to another alias");
    }
    let payload = format!("{activity:?}");
    apply_observed_trade(
        pool,
        resolver,
        &trade,
        TradeObservation {
            source: "activity_backfill",
            source_identifier: &trade.transaction_hash,
            raw_payload: &payload,
            observed_at,
            received_at,
            executable,
        },
    )
    .await
}

fn parse_cursor(
    raw: &str,
    error: impl FnOnce(String) -> BackfillError,
) -> Result<DateTime<Utc>, BackfillError> {
    DateTime::parse_from_rfc3339(raw)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|_| error(raw.to_owned()))
}

fn backfill_start_unix(
    activation_at: DateTime<Utc>,
    high_water_mark: Option<&str>,
) -> Result<u64, BackfillError> {
    let cursor = match high_water_mark {
        Some(watermark) => parse_cursor(watermark, BackfillError::InvalidWatermark)?,
        None => activation_at,
    };
    Ok((cursor - chrono::Duration::seconds(OVERLAP_SECONDS))
        .max(activation_at)
        .timestamp()
        .max(0) as u64)
}

/// Pure conversion from the Data API's strongly-typed `Activity` row into
/// this project's `NormalizedTrade`. Returns `None` for a row missing a
/// field required to act on it, mirroring `normalize::parse`'s `Rejected`
/// case for the WS payload -- most commonly a non-trade activity type that
/// slipped past the `activity_types` filter, or a row with no condition ID
/// (redemptions, conversions, and similar row shapes seen live on the WS
/// firehose omit it).
fn normalize_rest_activity(activity: &Activity) -> Option<NormalizedTrade> {
    if activity.activity_type != ActivityType::Trade {
        return None;
    }
    let condition_id = activity.condition_id?;
    let asset = activity.asset?;
    let side = match activity.side.clone()? {
        Side::Buy => TradeSide::Buy,
        Side::Sell => TradeSide::Sell,
        // Side is #[non_exhaustive]: an SDK-added variant we don't
        // recognize yet is a reason to reject, not to guess.
        _ => return None,
    };
    let outcome_index = i64::from(activity.outcome_index?);
    let price = activity.price?;
    // WS observes the same fill with millisecond precision (`from_timestamp_millis`).
    // REST exposes whole seconds; widen to milliseconds so the canonical key is
    // identical when both sources deliver the same trade.
    let occurred_at_utc = chrono::DateTime::from_timestamp_millis(activity.timestamp * 1000)?
        .to_rfc3339_opts(SecondsFormat::Millis, true);

    Some(NormalizedTrade {
        // Address's Display is EIP-55 checksummed (mixed case); normalized
        // to lowercase to match address_resolver's lookup key.
        trader_address: activity.proxy_wallet.to_string().to_ascii_lowercase(),
        token_id: asset.to_string(),
        condition_id: condition_id.to_string(),
        outcome_index,
        side,
        size: activity.size.to_string(),
        price: price.to_string(),
        occurred_at_utc,
        transaction_hash: activity.transaction_hash.to_string(),
    })
}

#[derive(Debug)]
pub enum BackfillError {
    Database(String),
    InvalidWatermark(String),
    InvalidActivationTimestamp(String),
    LeaderNotActivated(i64),
    InvalidAddress(String),
    InvalidLimit,
    InvalidOffset,
    PaginationLimit { start_unix: u64, end_unix: u64 },
    Fetch(String),
}

impl fmt::Display for BackfillError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "database error: {error}"),
            Self::InvalidWatermark(value) => {
                write!(
                    formatter,
                    "stored high-water mark is not valid RFC 3339: {value}"
                )
            }
            Self::InvalidActivationTimestamp(value) => {
                write!(
                    formatter,
                    "leader activation timestamp is not valid RFC 3339: {value}"
                )
            }
            Self::LeaderNotActivated(leader_id) => {
                write!(formatter, "leader {leader_id} has no activation timestamp")
            }
            Self::InvalidAddress(value) => write!(formatter, "invalid leader address: {value}"),
            Self::InvalidLimit => write!(formatter, "invalid page limit"),
            Self::InvalidOffset => write!(formatter, "invalid activity pagination offset"),
            Self::PaginationLimit {
                start_unix,
                end_unix,
            } => write!(
                formatter,
                "activity pagination exceeded the safe limit for {start_unix}..{end_unix}"
            ),
            Self::Fetch(error) => write!(formatter, "unable to fetch activity: {error}"),
        }
    }
}

impl std::error::Error for BackfillError {}

#[cfg(test)]
mod tests {
    use polymarket_client_sdk_v2::types::{Address, Decimal, B256, U256};

    use super::*;

    fn sample_activity() -> Activity {
        Activity::builder()
            .proxy_wallet(Address::from([0xaau8; 20]))
            .timestamp(1_735_689_600)
            .condition_id(B256::from([0x11u8; 32]))
            .activity_type(ActivityType::Trade)
            .size(Decimal::from_str("5").unwrap())
            .usdc_size(Decimal::from_str("2.5").unwrap())
            .transaction_hash(B256::from([0x22u8; 32]))
            .price(Decimal::from_str("0.5").unwrap())
            .asset(U256::from(123u64))
            .side(Side::Buy)
            .outcome_index(0)
            .build()
    }

    #[test]
    fn normalizes_a_well_formed_trade_activity_row() {
        let trade = normalize_rest_activity(&sample_activity()).expect("must normalize");
        assert_eq!(trade.side, TradeSide::Buy);
        assert_eq!(trade.outcome_index, 0);
        assert_eq!(trade.price, "0.5");
        assert_eq!(trade.size, "5");
        assert_eq!(
            trade.trader_address,
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
    }

    #[test]
    fn initial_backfill_starts_at_activation_not_the_beginning_of_history() {
        let activation = DateTime::parse_from_rfc3339("2026-09-03T07:12:30Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            backfill_start_unix(activation, None).unwrap(),
            1_788_419_550
        );
    }

    #[test]
    fn overlap_never_precedes_activation() {
        let activation = DateTime::parse_from_rfc3339("2026-09-03T07:12:30Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            backfill_start_unix(activation, Some("2026-09-03T07:12:45Z")).unwrap(),
            1_788_419_550
        );
    }

    #[test]
    fn rejects_a_row_missing_a_condition_id() {
        let mut activity = sample_activity();
        activity.condition_id = None;
        assert!(normalize_rest_activity(&activity).is_none());
    }

    #[test]
    fn rejects_a_row_missing_a_side() {
        let mut activity = sample_activity();
        activity.side = None;
        assert!(normalize_rest_activity(&activity).is_none());
    }

    #[test]
    fn rejects_a_row_missing_a_price() {
        let mut activity = sample_activity();
        activity.price = None;
        assert!(normalize_rest_activity(&activity).is_none());
    }
}
