//! A proved zero-fill can finish the FAK while retaining the intent's decision.
use super::*;

pub(super) async fn scheduled(pool: &SqlitePool, intent: i64) -> Result<bool, OrchestrateError> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM fak_gtd_continuations WHERE intent_id=?)")
        .bind(intent)
        .fetch_one(pool)
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()).into())
}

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

pub(super) async fn record_zero(
    pool: &SqlitePool,
    intent: i64,
    attempt: i64,
    receipt: &OrderReceipt,
    _now: DateTime<Utc>,
) -> Result<Option<OrchestrateOutcome>, ExecuteError> {
    if receipt.filled_qty() != Decimal::ZERO || receipt.remaining_qty() != Decimal::ZERO {
        return Ok(None);
    }
    if receipt
        .executed_principal()
        .is_some_and(|p| p != Decimal::ZERO)
    {
        return Err(ExecuteError::InvalidDecimal(
            "zero-fill FAK has nonzero principal",
        ));
    }
    let started = std::time::Instant::now();
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    let acquired = std::time::Instant::now();
    let eligible:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM copy_intents i JOIN order_attempts a ON a.intent_id=i.id WHERE i.id=? AND a.id=? AND i.status='in_progress' AND a.status='accepted' AND a.accounted_filled_qty='0' AND json_extract(a.envelope_json,'$.order_type')='FAK' AND NOT EXISTS(SELECT 1 FROM order_attempts later WHERE later.intent_id=i.id AND later.attempt_number>a.attempt_number))")
        .bind(intent).bind(attempt).fetch_one(&mut *tx).await.map_err(|e|ExecuteError::Database(e.to_string()))?;
    if !eligible {
        return Ok(None);
    }
    if !super::super::user_feedback::verify_settled_quantity(&mut tx, attempt, Decimal::ZERO, true)
        .await
        .map_err(ExecuteError::Database)?
    {
        return Err(ExecuteError::SettlementPending);
    }
    super::super::feedback::record_with_conn(
        &mut tx,
        intent,
        attempt,
        "zero_fak_continuation",
        super::super::feedback::Feedback {
            execution: super::super::feedback::ExecutionState::Closed,
            matched_qty: Some(Decimal::ZERO),
            confirmed_qty: Some(Decimal::ZERO),
            principal: Some(Decimal::ZERO),
        },
    )
    .await
    .map_err(ExecuteError::Database)?;
    let raw=serde_json::json!({"requested":receipt.requested_qty().to_string(),"accepted":receipt.accepted_qty().to_string(),"filled":"0","remaining":"0"}).to_string();
    sqlx::query("INSERT INTO fak_gtd_continuations(intent_id,fak_attempt_id) VALUES(?,?)")
        .bind(intent)
        .bind(attempt)
        .execute(&mut *tx)
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    sqlx::query("UPDATE order_attempts SET status='finalized',filled_qty='0',remaining_qty='0',receipt_json=?,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
        .bind(raw).bind(attempt).execute(&mut *tx).await.map_err(|e|ExecuteError::Database(e.to_string()))?;
    // This attempt spent zero. The intent's cash hold and share decision stay
    // in place; GTD preparation reprices that same hold, rather than adding one.
    sqlx::query("UPDATE persistent_budget_reservations SET amount_usdc='0' WHERE order_attempt_id=? AND state='reserved'")
        .bind(attempt).execute(&mut *tx).await.map_err(|e|ExecuteError::Database(e.to_string()))?;
    super::super::shared_funding::rejected_with_conn(&mut tx, intent, attempt)
        .await
        .map_err(ExecuteError::Database)?;
    let committing = std::time::Instant::now();
    tx.commit()
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    crate::venue::telemetry::record(
        "fak_gtd_continuation_commit",
        started.elapsed(),
        &[
            ("attempt_id", attempt as u128),
            ("db_wait_us", acquired.duration_since(started).as_micros()),
            (
                "db_apply_us",
                committing.duration_since(acquired).as_micros(),
            ),
            ("db_commit_us", committing.elapsed().as_micros()),
        ],
    );
    Ok(Some(OrchestrateOutcome::Resting))
}

pub(crate) const CONFLICT: &str = "FAK continuation zero-fill evidence changed; reconcile required";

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
    if !super::super::user_feedback::verify_settled_quantity(conn, attempt, Decimal::ZERO, true)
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
