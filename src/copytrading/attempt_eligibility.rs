//! Durable preconditions for reusing an intent's decision or replacing an attempt.
//! All checks read through the caller's connection, including under its write lock.
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

/// Without an explicit Leader duration a continuation GTD lives this long.
const DEFAULT_CONTINUATION_WINDOW_SECONDS: i64 = 200;

/// Only a proved zero-fill/rejection continues the original order after the
/// first-submit deadline. A prepared GTD still expires at its own deadline.
/// Before the GTD is prepared, the continuation may only start within the
/// Leader's GTD duration counted from the latest FAK submission: a zero fill
/// proved hours later (operator `resolve-isolated-fak`) is an expired signal,
/// not a fresh 140-second order.
pub(crate) async fn deadline_open(
    conn: &mut sqlx::SqliteConnection,
    intent: i64,
    now: DateTime<Utc>,
) -> Result<bool, String> {
    type Row = (
        Option<String>,
        Option<String>,
        bool,
        Option<String>,
        Option<i64>,
    );
    let (first, gtd, followup, fak_submitted, duration): Row = sqlx::query_as(
        "SELECT i.decision_deadline_at,i.gtd_expires_at, \
         EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.intent_id=i.id) OR \
         EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id=i.id AND a.status='rejected' \
         AND json_extract(a.envelope_json,'$.order_type')='FAK' AND a.submission_started_at IS NOT NULL \
         AND a.failure_detail LIKE '%no orders found to match with FAK order%'), \
         (SELECT a.submission_started_at FROM order_attempts a WHERE a.intent_id=i.id \
          AND json_extract(a.envelope_json,'$.order_type')='FAK' AND a.submission_started_at IS NOT NULL \
          ORDER BY a.attempt_number DESC LIMIT 1), \
         CAST(json_extract(i.config_snapshot_json,'$.gtd_duration_seconds') AS INTEGER) \
         FROM copy_intents i WHERE i.id=?")
        .bind(intent).fetch_one(conn).await.map_err(|e|e.to_string())?;
    let open_until = |raw: &str| DateTime::parse_from_rfc3339(raw).is_ok_and(|d| now <= d);
    if !followup {
        return Ok(first.as_deref().is_some_and(open_until));
    }
    if let Some(gtd) = gtd {
        return Ok(open_until(&gtd));
    }
    let Some(started) = fak_submitted
        .as_deref()
        .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
    else {
        return Ok(false);
    };
    let window = duration
        .filter(|seconds| *seconds > 0)
        .unwrap_or(DEFAULT_CONTINUATION_WINDOW_SECONDS);
    Ok(now <= started.with_timezone(&Utc) + chrono::Duration::seconds(window))
}

pub(crate) const CONTINUATION_CONFLICT: &str = "FAK continuation zero-fill evidence changed; reconcile required";

/// Revalidate while holding the writer lock, both before a new submission and
/// before releasing an expired decision. Unapplied WS inbox facts count too.
pub(crate) async fn zero_still_valid(
    conn: &mut sqlx::SqliteConnection,
    intent: i64,
) -> Result<bool, String> {
    let attempt: Option<i64> =
        sqlx::query_scalar("SELECT fak_attempt_id FROM fak_gtd_continuations WHERE intent_id=?")
            .bind(intent)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| e.to_string())?;
    let Some(attempt) = attempt else {
        return Ok(true);
    };
    let quantities:(Option<String>,String,Option<String>,String)=sqlx::query_as("SELECT a.filled_qty,a.accounted_filled_qty,s.matched_qty,s.confirmed_qty FROM order_attempts a JOIN order_execution_state s ON s.attempt_id=a.id WHERE a.id=?")
        .bind(attempt).fetch_one(&mut *conn).await.map_err(|e|e.to_string())?;
    let zero = |q: &str| q.parse::<Decimal>().is_ok_and(|v| v == Decimal::ZERO);
    if !quantities.0.as_deref().is_some_and(zero)
        || !zero(&quantities.1)
        || !quantities.2.as_deref().is_some_and(zero)
        || !zero(&quantities.3)
    {
        return Ok(false);
    }
    if !super::feedback::verify_settled_quantity(conn, attempt, Decimal::ZERO, true)
        .await?
    {
        return Ok(false);
    }
    let members: Vec<(String, bool, String, String)> = sqlx::query_as(
        "SELECT retained,dirty,observed_qty,observed_principal FROM funding_cash_members WHERE attempt_id=? OR owner_attempt_id=?",
    )
    .bind(attempt)
    .bind(attempt)
    .fetch_all(conn)
    .await
    .map_err(|e| e.to_string())?;
    Ok(members.iter().all(|(amount, dirty, qty, principal)| {
        !dirty && zero(amount) && zero(qty) && zero(principal)
    }))
}

pub(crate) const REPLACEMENT_CONFLICT: &str = "canceled GTD evidence changed before replacement";

/// Check every finalized maker attempt under the same write lock as the new
/// submission marker, including when recovering a prepared replacement.
pub(crate) async fn conflicting_canceled_attempt(
    conn: &mut sqlx::SqliteConnection,
    intent: i64,
) -> Result<Option<i64>, String> {
    // A new member can be disjoint from the REST receipt even when its
    // quantity is smaller than the quantity already accounted.
    sqlx::query_scalar(
        "SELECT h.attempt_id FROM order_attempts a JOIN post_only_cancel_holds h ON h.attempt_id=a.id \
         WHERE a.intent_id=? AND EXISTS(SELECT 1 FROM user_feedback_inbox u \
         WHERE u.attempt_id=h.attempt_id AND u.id>h.feedback_inbox_id) \
         ORDER BY h.attempt_id LIMIT 1",
    )
    .bind(intent)
    .fetch_optional(conn)
    .await
    .map_err(|e| e.to_string())
}
