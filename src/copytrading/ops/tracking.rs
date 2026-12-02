//! Read-only per-leader copy tracking for the web panel (OPS-11 W1):
//! leader roll-ups, the event → intent → attempt chain, rejection reasons,
//! positions and a single-intent trace.
//!
//! Every query names its columns explicitly. `order_attempts.envelope_json`
//! holds a replayable signed order and is never selected here; a test below
//! enforces that against this file's own source.
//!
//! Quantities, prices and amounts stay exactly as the ledger stores them
//! (text); only positions are parsed into `Decimal` to drop zero lots.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rust_decimal::Decimal;
use sqlx::{QueryBuilder, Sqlite, SqlitePool};

/// Intent statuses that still need work or recovery.
const OPEN_STATUSES: [&str; 3] = ["pending", "in_progress", "needs_reconcile"];
const FILLED_STATUSES: [&str; 2] = ["completed", "partially_filled"];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WindowCounts {
    /// Leader trades observed in the window.
    pub events: i64,
    pub intents: i64,
    pub filled: i64,
    pub rejected: i64,
    pub cancelled: i64,
    pub open: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderRow {
    pub id: i64,
    pub label: String,
    pub enabled: bool,
    pub activation_at: Option<String>,
    pub last_event_at: Option<String>,
    pub day: WindowCounts,
    pub week: WindowCounts,
    /// Tokens on which this leader's copied lots hold a non-zero quantity.
    pub open_tokens: usize,
}

fn cutoff(now: DateTime<Utc>, hours: i64) -> String {
    (now - Duration::hours(hours)).to_rfc3339_opts(SecondsFormat::Millis, true)
}

async fn window_counts(
    pool: &SqlitePool,
    since: &str,
) -> Result<BTreeMap<i64, WindowCounts>, sqlx::Error> {
    let rows: Vec<WindowRow> = sqlx::query_as(
        "SELECT e.leader_id, COUNT(DISTINCT e.id) AS events, COUNT(ci.id) AS intents, \
         COALESCE(SUM(ci.status IN ('completed', 'partially_filled')), 0) AS filled, \
         COALESCE(SUM(ci.status = 'rejected'), 0) AS rejected, \
         COALESCE(SUM(ci.status = 'cancelled'), 0) AS cancelled, \
         COALESCE(SUM(ci.status IN ('pending', 'in_progress', 'needs_reconcile')), 0) AS open \
         FROM leader_events e LEFT JOIN copy_intents ci ON ci.event_id = e.id \
         WHERE e.occurred_at >= ? GROUP BY e.leader_id",
    )
    .bind(since)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| {
            (
                r.leader_id,
                WindowCounts {
                    events: r.events,
                    intents: r.intents,
                    filled: r.filled,
                    rejected: r.rejected,
                    cancelled: r.cancelled,
                    open: r.open,
                },
            )
        })
        .collect())
}

#[derive(sqlx::FromRow)]
struct WindowRow {
    leader_id: i64,
    events: i64,
    intents: i64,
    filled: i64,
    rejected: i64,
    cancelled: i64,
    open: i64,
}

fn is_nonzero(qty: &str) -> bool {
    // An unparsable quantity is shown rather than hidden.
    qty.parse::<Decimal>().map_or(true, |q| !q.is_zero())
}

#[derive(sqlx::FromRow)]
struct LeaderBase {
    id: i64,
    label: String,
    enabled: bool,
    activation_at: Option<String>,
    last_event_at: Option<String>,
}

/// One row per configured leader, enabled or not, ordered by id.
pub async fn leader_rows(
    pool: &SqlitePool,
    now: DateTime<Utc>,
) -> Result<Vec<LeaderRow>, sqlx::Error> {
    let leaders: Vec<LeaderBase> = sqlx::query_as(
        "SELECT lc.id, lc.label, lc.enabled, lc.activation_at, \
         (SELECT MAX(e.occurred_at) FROM leader_events e WHERE e.leader_id = lc.id) AS last_event_at \
         FROM leader_config lc ORDER BY lc.id",
    )
    .fetch_all(pool)
    .await?;
    let mut day = window_counts(pool, &cutoff(now, 24)).await?;
    let mut week = window_counts(pool, &cutoff(now, 24 * 7)).await?;
    let lots: Vec<(i64, String)> = sqlx::query_as("SELECT leader_id, qty FROM position_lots")
        .fetch_all(pool)
        .await?;
    let mut open_tokens: BTreeMap<i64, usize> = BTreeMap::new();
    for (leader, qty) in lots {
        if is_nonzero(&qty) {
            *open_tokens.entry(leader).or_default() += 1;
        }
    }
    Ok(leaders
        .into_iter()
        .map(|l| LeaderRow {
            day: day.remove(&l.id).unwrap_or_default(),
            week: week.remove(&l.id).unwrap_or_default(),
            open_tokens: open_tokens.get(&l.id).copied().unwrap_or(0),
            id: l.id,
            label: l.label,
            enabled: l.enabled,
            activation_at: l.activation_at,
            last_event_at: l.last_event_at,
        })
        .collect())
}

/// Which events the chain shows, by the status of their intents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChainFilter {
    #[default]
    All,
    Filled,
    Rejected,
    Cancelled,
    Open,
}

impl ChainFilter {
    pub const ALL: [ChainFilter; 5] = [
        ChainFilter::All,
        ChainFilter::Filled,
        ChainFilter::Rejected,
        ChainFilter::Cancelled,
        ChainFilter::Open,
    ];

    pub fn key(self) -> &'static str {
        match self {
            ChainFilter::All => "all",
            ChainFilter::Filled => "filled",
            ChainFilter::Rejected => "rejected",
            ChainFilter::Cancelled => "cancelled",
            ChainFilter::Open => "open",
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|f| f.key() == key)
    }

    fn statuses(self) -> &'static [&'static str] {
        match self {
            ChainFilter::All => &[],
            ChainFilter::Filled => &FILLED_STATUSES,
            ChainFilter::Rejected => &["rejected"],
            ChainFilter::Cancelled => &["cancelled"],
            ChainFilter::Open => &OPEN_STATUSES,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct AttemptRow {
    pub id: i64,
    pub intent_id: i64,
    pub attempt_number: i64,
    pub status: String,
    pub venue_status: Option<String>,
    pub venue_order_id: Option<String>,
    pub requested_qty: String,
    pub filled_qty: Option<String>,
    pub accounted_filled_qty: String,
    pub failure_detail: Option<String>,
    pub submission_started_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct IntentRow {
    pub id: i64,
    pub event_id: i64,
    pub status: String,
    pub rejection_reason: Option<String>,
    pub planned_qty: Option<String>,
    pub planned_price: Option<String>,
    pub planned_notional_usdc: Option<String>,
    pub execution_tif: Option<String>,
    pub created_at: String,
    #[sqlx(skip)]
    pub attempts: Vec<AttemptRow>,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct EventRow {
    pub id: i64,
    pub leader_id: i64,
    pub side: String,
    pub token_id: String,
    pub condition_id: String,
    pub size: String,
    pub price: String,
    pub occurred_at: String,
    pub observed_at: String,
    /// `false`: first seen by REST backfill rather than the live feed.
    pub realtime_observed: bool,
    #[sqlx(skip)]
    pub intents: Vec<IntentRow>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ChainPage {
    pub events: Vec<EventRow>,
    /// Pass as `before` to load the next (older) page.
    pub next_before: Option<i64>,
}

const ATTEMPT_COLUMNS: &str = "id, intent_id, attempt_number, status, venue_status, \
     venue_order_id, requested_qty, filled_qty, accounted_filled_qty, failure_detail, \
     submission_started_at, created_at";
const INTENT_COLUMNS: &str = "id, event_id, status, rejection_reason, planned_qty, \
     planned_price, planned_notional_usdc, execution_tif, created_at";
const EVENT_COLUMNS: &str = "id, leader_id, side, token_id, condition_id, size, price, \
     occurred_at, observed_at, realtime_observed";

async fn attempts_for(
    pool: &SqlitePool,
    intent_ids: &[i64],
) -> Result<Vec<AttemptRow>, sqlx::Error> {
    if intent_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut query: QueryBuilder<Sqlite> = QueryBuilder::new(format!(
        "SELECT {ATTEMPT_COLUMNS} FROM order_attempts WHERE intent_id IN ("
    ));
    let mut ids = query.separated(", ");
    for id in intent_ids {
        ids.push_bind(*id);
    }
    query.push(") ORDER BY intent_id, attempt_number");
    query.build_query_as().fetch_all(pool).await
}

async fn attach_attempts(pool: &SqlitePool, intents: &mut [IntentRow]) -> Result<(), sqlx::Error> {
    let ids: Vec<i64> = intents.iter().map(|i| i.id).collect();
    for attempt in attempts_for(pool, &ids).await? {
        if let Some(intent) = intents.iter_mut().find(|i| i.id == attempt.intent_id) {
            intent.attempts.push(attempt);
        }
    }
    Ok(())
}

/// Newest-first page of this leader's events with their intents and
/// attempts. `before` is an exclusive event id upper bound.
pub async fn leader_chain(
    pool: &SqlitePool,
    leader_id: i64,
    filter: ChainFilter,
    before: Option<i64>,
    limit: u32,
) -> Result<ChainPage, sqlx::Error> {
    let limit = limit.clamp(1, 200);
    let mut query: QueryBuilder<Sqlite> = QueryBuilder::new(format!(
        "SELECT {EVENT_COLUMNS} FROM leader_events e WHERE e.leader_id = "
    ));
    query.push_bind(leader_id);
    if let Some(before) = before {
        query.push(" AND e.id < ").push_bind(before);
    }
    let statuses = filter.statuses();
    if !statuses.is_empty() {
        query.push(
            " AND EXISTS (SELECT 1 FROM copy_intents ci WHERE ci.event_id = e.id AND ci.status IN (",
        );
        let mut list = query.separated(", ");
        for status in statuses {
            list.push_bind(*status);
        }
        query.push("))");
    }
    query
        .push(" ORDER BY e.id DESC LIMIT ")
        .push_bind(i64::from(limit) + 1);
    let mut events: Vec<EventRow> = query.build_query_as().fetch_all(pool).await?;
    let next_before = if events.len() > limit as usize {
        events.truncate(limit as usize);
        events.last().map(|e| e.id)
    } else {
        None
    };
    if !events.is_empty() {
        let mut query: QueryBuilder<Sqlite> = QueryBuilder::new(format!(
            "SELECT {INTENT_COLUMNS} FROM copy_intents WHERE event_id IN ("
        ));
        let mut ids = query.separated(", ");
        for event in &events {
            ids.push_bind(event.id);
        }
        query.push(") ORDER BY id");
        let mut intents: Vec<IntentRow> = query.build_query_as().fetch_all(pool).await?;
        attach_attempts(pool, &mut intents).await?;
        for intent in intents {
            if let Some(event) = events.iter_mut().find(|e| e.id == intent.event_id) {
                event.intents.push(intent);
            }
        }
    }
    Ok(ChainPage {
        events,
        next_before,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReasonCount {
    pub status: String,
    /// The reason with numbers replaced by `#`, so the same rule with
    /// different prices/sizes groups together.
    pub reason: String,
    pub count: i64,
    /// One original reason text from the group.
    pub example: String,
}

/// Collapses digit runs (with any decimal point inside them) to `#`.
pub fn normalize_reason(reason: &str) -> String {
    let mut out = String::with_capacity(reason.len());
    let mut chars = reason.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_ascii_digit() {
            while matches!(chars.peek(), Some(n) if n.is_ascii_digit() || *n == '.') {
                chars.next();
            }
            out.push('#');
        } else {
            out.push(c);
        }
    }
    out
}

/// Why this leader's intents since `since` were rejected or cancelled,
/// most frequent first.
pub async fn rejection_breakdown(
    pool: &SqlitePool,
    leader_id: i64,
    since: DateTime<Utc>,
) -> Result<Vec<ReasonCount>, sqlx::Error> {
    let rows: Vec<(String, Option<String>, i64)> = sqlx::query_as(
        "SELECT status, rejection_reason, COUNT(*) FROM copy_intents \
         WHERE leader_id = ? AND created_at >= ? AND status IN ('rejected', 'cancelled') \
         GROUP BY status, rejection_reason",
    )
    .bind(leader_id)
    .bind(since.to_rfc3339_opts(SecondsFormat::Millis, true))
    .fetch_all(pool)
    .await?;
    let mut grouped: BTreeMap<(String, String), ReasonCount> = BTreeMap::new();
    for (status, reason, count) in rows {
        let original = reason.unwrap_or_else(|| "（无原因）".to_owned());
        let reason = normalize_reason(&original);
        grouped
            .entry((status.clone(), reason.clone()))
            .and_modify(|g| g.count += count)
            .or_insert(ReasonCount {
                status,
                reason,
                count,
                example: original,
            });
    }
    let mut out: Vec<ReasonCount> = grouped.into_values().collect();
    out.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.reason.cmp(&b.reason)));
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct PositionRow {
    pub leader_id: i64,
    pub token_id: String,
    pub qty: String,
    pub updated_at: String,
}

/// Non-zero copied lots, optionally for one leader.
pub async fn positions(
    pool: &SqlitePool,
    leader_id: Option<i64>,
) -> Result<Vec<PositionRow>, sqlx::Error> {
    let rows: Vec<PositionRow> = sqlx::query_as(
        "SELECT leader_id, token_id, qty, updated_at FROM position_lots \
         WHERE ?1 IS NULL OR leader_id = ?1 ORDER BY leader_id, updated_at DESC",
    )
    .bind(leader_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().filter(|r| is_nonzero(&r.qty)).collect())
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct CaseRow {
    pub id: i64,
    pub case_type: String,
    pub detail: Option<String>,
    pub opened_at: String,
    pub resolved_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntentTrace {
    pub event: EventRow,
    pub intent: IntentRow,
    pub token_id: String,
    pub side: String,
    pub config_snapshot_json: String,
    pub config_snapshot_hash: String,
    pub gtd_expires_at: Option<String>,
    pub cases: Vec<CaseRow>,
    /// This leader's lot on the intent's token now, if any.
    pub lot_qty: Option<String>,
}

#[derive(sqlx::FromRow)]
struct IntentMeta {
    token_id: String,
    side: String,
    leader_id: i64,
    account_id: i64,
    config_snapshot_json: String,
    config_snapshot_hash: String,
    gtd_expires_at: Option<String>,
}

/// One intent with its leader event, attempts, reconciliation cases and the
/// current lot. `None` when the intent does not exist.
pub async fn intent_trace(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Option<IntentTrace>, sqlx::Error> {
    let Some(mut intent) = sqlx::query_as::<_, IntentRow>(&format!(
        "SELECT {INTENT_COLUMNS} FROM copy_intents WHERE id = ?"
    ))
    .bind(intent_id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };
    let IntentMeta {
        token_id,
        side,
        leader_id,
        account_id,
        config_snapshot_json: snapshot,
        config_snapshot_hash: hash,
        gtd_expires_at,
    } = sqlx::query_as(
        "SELECT token_id, side, leader_id, account_id, config_snapshot_json, \
         config_snapshot_hash, gtd_expires_at FROM copy_intents WHERE id = ?",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await?;
    attach_attempts(pool, std::slice::from_mut(&mut intent)).await?;
    let event: EventRow = sqlx::query_as(&format!(
        "SELECT {EVENT_COLUMNS} FROM leader_events WHERE id = ?"
    ))
    .bind(intent.event_id)
    .fetch_one(pool)
    .await?;
    let cases: Vec<CaseRow> = sqlx::query_as(
        "SELECT id, case_type, detail, opened_at, resolved_at FROM reconciliation_cases \
         WHERE intent_id = ? ORDER BY id",
    )
    .bind(intent_id)
    .fetch_all(pool)
    .await?;
    let lot_qty: Option<String> = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = ? AND leader_id = ? AND token_id = ?",
    )
    .bind(account_id)
    .bind(leader_id)
    .bind(&token_id)
    .fetch_optional(pool)
    .await?;
    Ok(Some(IntentTrace {
        event,
        intent,
        token_id,
        side,
        config_snapshot_json: snapshot,
        config_snapshot_hash: hash,
        gtd_expires_at,
        cases,
        lot_qty,
    }))
}

/// The intent an attempt belongs to, for looking up by attempt id.
pub async fn intent_of_attempt(
    pool: &SqlitePool,
    attempt_id: i64,
) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar("SELECT intent_id FROM order_attempts WHERE id = ?")
        .bind(attempt_id)
        .fetch_optional(pool)
        .await
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::copytrading::ops::test_db::TestDb;

    pub(crate) const NOW: &str = "2026-12-01T12:00:00Z";

    pub(crate) fn now() -> DateTime<Utc> {
        NOW.parse().unwrap()
    }

    /// Synthetic ledger: leader 1 (enabled) with a filled BUY, a rejected
    /// BUY and an old event outside 24h; leader 2 (disabled) with nothing.
    pub(crate) async fn seed(pool: &SqlitePool) {
        for sql in [
            "INSERT INTO accounts (id, label, signing_address, signature_type) \
             VALUES (1, 'acct', '0x0000000000000000000000000000000000000001', 'eoa')",
            "INSERT INTO leader_config (id, label, enabled, activation_at) \
             VALUES (1, 'leader-a', 1, '2026-11-01T00:00:00Z')",
            "INSERT INTO leader_config (id, label, enabled) VALUES (2, 'leader-b', 0)",
            "INSERT INTO leader_events (id, canonical_event_key, leader_id, condition_id, token_id, \
             outcome_index, side, size, price, occurred_at, observed_at) VALUES \
             (10, 'activity:t10', 1, 'cond-1', 'tok-1', 0, 'BUY', '100', '0.40', \
              '2026-12-01T11:00:00.000Z', '2026-12-01T11:00:00.300Z'), \
             (11, 'activity:t11', 1, 'cond-2', 'tok-2', 0, 'BUY', '50', '0.70', \
              '2026-12-01T11:30:00.000Z', '2026-12-01T11:30:00.200Z'), \
             (12, 'activity:t12', 1, 'cond-3', 'tok-3', 1, 'SELL', '20', '0.55', \
              '2026-11-28T10:00:00.000Z', '2026-11-28T10:00:01.000Z')",
            "INSERT INTO copy_intents (id, event_id, account_id, leader_id, token_id, side, \
             config_snapshot_json, config_snapshot_hash, planned_qty, planned_price, \
             shard_scheme_version, lane_count, shard_id, status, rejection_reason, created_at) VALUES \
             (100, 10, 1, 1, 'tok-1', 'BUY', '{\"size_ratio\":\"0.1\"}', 'h1', '12.5', '0.41', \
              1, 1, 0, 'completed', NULL, '2026-12-01T11:00:00.400Z'), \
             (101, 11, 1, 1, 'tok-2', 'BUY', '{}', 'h2', NULL, NULL, \
              1, 1, 0, 'rejected', 'price 0.70 above max_price 0.65', '2026-12-01T11:30:00.300Z')",
            "INSERT INTO order_attempts (id, intent_id, attempt_number, envelope_json, status, \
             requested_qty, filled_qty, accounted_filled_qty) VALUES \
             (1000, 100, 1, '{\"signature\":\"0xSECRETSIG\"}', 'finalized', '12.5', '12.5', '12.5')",
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES \
             (1, 1, 'tok-1', '12.5'), (1, 1, 'tok-old', '0')",
        ] {
            sqlx::query(sql).execute(pool).await.unwrap();
        }
    }

    #[tokio::test]
    async fn leader_rows_count_windows_and_open_tokens() {
        let db = TestDb::new().await;
        seed(&db.pool).await;
        let rows = leader_rows(&db.pool, now()).await.unwrap();
        assert_eq!(rows.len(), 2);
        let a = &rows[0];
        assert_eq!(a.label, "leader-a");
        assert_eq!(
            a.day,
            WindowCounts {
                events: 2,
                intents: 2,
                filled: 1,
                rejected: 1,
                cancelled: 0,
                open: 0
            }
        );
        assert_eq!(a.week.events, 3);
        assert_eq!(a.open_tokens, 1, "zero lots are not open positions");
        assert_eq!(a.last_event_at.as_deref(), Some("2026-12-01T11:30:00.000Z"));
        assert!(!rows[1].enabled);
        assert_eq!(rows[1].day, WindowCounts::default());
    }

    #[tokio::test]
    async fn chain_pages_newest_first_with_nested_rows() {
        let db = TestDb::new().await;
        seed(&db.pool).await;
        let page = leader_chain(&db.pool, 1, ChainFilter::All, None, 2)
            .await
            .unwrap();
        let ids: Vec<i64> = page.events.iter().map(|e| e.id).collect();
        assert_eq!(ids, vec![12, 11]);
        assert_eq!(page.next_before, Some(11));
        let next = leader_chain(&db.pool, 1, ChainFilter::All, page.next_before, 2)
            .await
            .unwrap();
        assert_eq!(next.events.len(), 1);
        assert_eq!(next.next_before, None);
        let event = &next.events[0];
        assert_eq!(event.intents.len(), 1);
        assert_eq!(event.intents[0].attempts.len(), 1);
        assert_eq!(
            event.intents[0].attempts[0].filled_qty.as_deref(),
            Some("12.5")
        );
    }

    #[tokio::test]
    async fn chain_filter_selects_by_intent_status() {
        let db = TestDb::new().await;
        seed(&db.pool).await;
        let rejected = leader_chain(&db.pool, 1, ChainFilter::Rejected, None, 50)
            .await
            .unwrap();
        assert_eq!(
            rejected.events.iter().map(|e| e.id).collect::<Vec<_>>(),
            vec![11]
        );
        let open = leader_chain(&db.pool, 1, ChainFilter::Open, None, 50)
            .await
            .unwrap();
        assert!(open.events.is_empty());
        assert_eq!(ChainFilter::from_key("filled"), Some(ChainFilter::Filled));
        assert_eq!(ChainFilter::from_key("bogus"), None);
    }

    #[test]
    fn reasons_group_across_numbers() {
        assert_eq!(
            normalize_reason("price 0.70 above max_price 0.65"),
            "price # above max_price #"
        );
        assert_eq!(normalize_reason("no digits"), "no digits");
    }

    #[tokio::test]
    async fn breakdown_and_trace() {
        let db = TestDb::new().await;
        seed(&db.pool).await;
        let reasons = rejection_breakdown(&db.pool, 1, now() - Duration::days(1))
            .await
            .unwrap();
        assert_eq!(reasons.len(), 1);
        assert_eq!(reasons[0].reason, "price # above max_price #");
        assert_eq!(reasons[0].count, 1);

        let trace = intent_trace(&db.pool, 100).await.unwrap().unwrap();
        assert_eq!(trace.event.id, 10);
        assert_eq!(trace.intent.attempts.len(), 1);
        assert_eq!(trace.lot_qty.as_deref(), Some("12.5"));
        assert!(intent_trace(&db.pool, 999).await.unwrap().is_none());
        assert_eq!(intent_of_attempt(&db.pool, 1000).await.unwrap(), Some(100));

        let lots = positions(&db.pool, None).await.unwrap();
        assert_eq!(lots.len(), 1);
        assert_eq!(lots[0].token_id, "tok-1");
    }

    #[test]
    fn never_selects_the_signed_envelope() {
        let source = include_str!("tracking.rs");
        let code = source.split("#[cfg(test)]").next().unwrap();
        // Only the module doc may name the column.
        let mentions = code
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .filter(|l| l.contains("envelope_json"))
            .count();
        assert_eq!(mentions, 0, "tracking queries must not read envelope_json");
        assert!(!code.contains("SELECT *"), "queries must name columns");
    }
}
