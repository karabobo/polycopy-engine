//! Poll accepted FAKs; proved zero-fill records a durable GTD continuation.
use super::*;

const SETTLEMENT_WAIT: chrono::Duration = chrono::Duration::minutes(45);

pub(crate) enum AcceptedFetch {
    Fak(FakFetch),
    Gtd(GtdStatusFetch),
}

pub(crate) struct FakFetch {
    pub intent_id: i64,
    pub attempt_id: i64,
    pub observation: Result<Option<OrderReceipt>, String>,
}

pub(crate) async fn fetch_any<E: CopyExecution>(
    pool: &SqlitePool,
    execution: &E,
    intent_id: i64,
) -> Result<Option<AcceptedFetch>, OrchestrateError> {
    if let Some(fetched) = fetch(pool, execution, intent_id).await? {
        return Ok(Some(AcceptedFetch::Fak(fetched)));
    }
    Ok(fetch_accepted_gtd_status(pool, execution, intent_id)
        .await?
        .map(AcceptedFetch::Gtd))
}

pub(super) fn poll_is_due(submitted: Option<&str>, last: Option<&str>, now: DateTime<Utc>) -> bool {
    let submitted = submitted.and_then(|s| DateTime::parse_from_rfc3339(s).ok());
    let last = last.and_then(|s| DateTime::parse_from_rfc3339(s).ok());
    !submitted.is_some_and(|s| now.signed_duration_since(s) >= chrono::Duration::minutes(30))
        || !last.is_some_and(|s| {
            now >= s && now.signed_duration_since(s) < chrono::Duration::seconds(60)
        })
}

pub(crate) async fn fetch<E: CopyExecution>(
    pool: &SqlitePool,
    execution: &E,
    intent_id: i64,
) -> Result<Option<FakFetch>, OrchestrateError> {
    let Some(attempt) = load_latest_attempt(pool, intent_id).await? else {
        return Ok(None);
    };
    if attempt.status != "accepted" || attempt.envelope.order_type != "FAK" {
        return Ok(None);
    }
    let (submitted, last): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT submission_started_at,last_polled_at FROM order_attempts WHERE id=?",
    )
    .bind(attempt.id)
    .fetch_one(pool)
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    let now = Utc::now();
    if !poll_is_due(submitted.as_deref(), last.as_deref(), now) {
        return Ok(None);
    }
    let submitted = submitted
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|s| s.with_timezone(&Utc));
    // Authenticated user-channel terminal first: it needs no venue request.
    if let Some(receipt) = super::super::user_feedback::fak_ws_terminal(pool, attempt.id)
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?
    {
        return Ok(Some(FakFetch {
            intent_id,
            attempt_id: attempt.id,
            observation: Ok(Some(receipt)),
        }));
    }
    let mature =
        submitted.is_some_and(|s| now.signed_duration_since(s) >= chrono::Duration::minutes(30));
    let observation = match submitted {
        Some(started) if started <= now => tokio::time::timeout(
            std::time::Duration::from_secs(if mature { 120 } else { 5 }),
            execution.recover_delayed_fak(&attempt.envelope, started, now),
        )
        .await
        .unwrap_or_else(|_| Err("delayed FAK query timed out".into())),
        _ => Err("invalid delayed FAK submission time".into()),
    };
    Ok(Some(FakFetch {
        intent_id,
        attempt_id: attempt.id,
        observation,
    }))
}

pub(crate) async fn apply(
    pool: &SqlitePool,
    fetched: FakFetch,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    // Another intent's open case isolates this token. This read-only poll
    // waits; it neither applies evidence nor latches the account fuse.
    if token_has_open_reconciliation_lock(pool, fetched.intent_id).await? {
        return Ok(OrchestrateOutcome::Resting);
    }
    let Some(attempt) = load_latest_attempt(pool, fetched.intent_id).await? else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };
    if attempt.id != fetched.attempt_id
        || attempt.status != "accepted"
        || attempt.envelope.order_type != "FAK"
    {
        return Ok(OrchestrateOutcome::NotClaimed);
    }
    let (status, submitted): (String, Option<String>) = sqlx::query_as(
        "SELECT ci.status, oa.submission_started_at FROM copy_intents ci JOIN order_attempts oa ON oa.intent_id=ci.id WHERE oa.id=?")
        .bind(attempt.id).fetch_one(pool).await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    if status != "in_progress" {
        return Ok(OrchestrateOutcome::NotClaimed);
    }
    sqlx::query("UPDATE order_attempts SET last_polled_at=? WHERE id=?")
        .bind(now.to_rfc3339())
        .bind(attempt.id)
        .execute(pool)
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    if let Ok(Some(receipt)) = fetched.observation {
        match continuation::record_zero(pool, fetched.intent_id, attempt.id, &receipt, now).await {
            Ok(Some(outcome)) => {
                resolve_isolation(pool, attempt.id).await?;
                return Ok(outcome);
            }
            Err(ExecuteError::SettlementPending) => {
                return settlement_wait(
                    pool,
                    fetched.intent_id,
                    attempt.id,
                    submitted.as_deref(),
                    now,
                )
                .await
            }
            Ok(None) => {}
            Err(error) => return Err(error.into()),
        }
        match finalize_receipt(pool, fetched.intent_id, attempt.id, &receipt).await {
            Err(ExecuteError::SettlementPending) => {
                return settlement_wait(
                    pool,
                    fetched.intent_id,
                    attempt.id,
                    submitted.as_deref(),
                    now,
                )
                .await
            }
            result => result?,
        }
        resolve_isolation(pool, attempt.id).await?;
        return Ok(OrchestrateOutcome::Filled {
            filled_qty: receipt.filled_qty(),
        });
    }
    settlement_wait(
        pool,
        fetched.intent_id,
        attempt.id,
        submitted.as_deref(),
        now,
    )
    .await
}

async fn settlement_wait(
    pool: &SqlitePool,
    intent: i64,
    attempt: i64,
    submitted: Option<&str>,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let within_wait = submitted
        .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
        .is_some_and(|started| {
            now >= started && now.signed_duration_since(started) < SETTLEMENT_WAIT
        });
    if within_wait {
        return Ok(OrchestrateOutcome::Resting);
    }
    // No venue terminal yet. Isolate only this account/token: the open case
    // blocks new work on the token and stays visible, while this intent keeps
    // its reservation, confirmed accounting and its own polling. The account
    // keeps trading other markets; the case resolves itself when terminal
    // venue evidence arrives. Never infer zero fill from 404 or a timer.
    crate::copytrading::reconcile::open_superseded_attempt_case(
        pool,
        intent,
        attempt,
        ISOLATION_CASE,
        ISOLATION_DETAIL,
    )
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    Ok(OrchestrateOutcome::Resting)
}

pub(crate) const ISOLATION_CASE: &str = "unknown_submission";
pub(crate) const ISOLATION_DETAIL: &str =
    "accepted FAK has no venue terminal evidence after settlement wait; token isolated";

async fn resolve_isolation(pool: &SqlitePool, attempt: i64) -> Result<(), OrchestrateError> {
    sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at=strftime('%Y-%m-%dT%H:%M:%fZ','now'), \
         resolution='venue terminal evidence applied' \
         WHERE order_attempt_id=? AND case_type=? AND detail=? AND resolved_at IS NULL",
    )
    .bind(attempt)
    .bind(ISOLATION_CASE)
    .bind(ISOLATION_DETAIL)
    .execute(pool)
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    Ok(())
}
