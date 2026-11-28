//! A proved zero-fill can finish the FAK while retaining the intent's decision.
use super::*;

pub(super) async fn scheduled(pool: &SqlitePool, intent: i64) -> Result<bool, OrchestrateError> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM fak_gtd_continuations WHERE intent_id=?)")
        .bind(intent)
        .fetch_one(pool)
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()).into())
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
    if !super::super::feedback::verify_settled_quantity(&mut tx, attempt, Decimal::ZERO, true)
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
