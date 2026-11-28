use super::*;
use crate::copytrading::attempt_eligibility;

pub async fn open_reconciliation_case(
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
    reason: &'static str,
) -> Result<(), ExecuteError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    sqlx::query(
        "UPDATE copy_intents SET status = 'needs_reconcile', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
    )
    .bind(claimed.intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    sqlx::query(
        "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, case_type, detail) \
         VALUES (?, ?, ?, 'balance_drift', ?)",
    )
    .bind(claimed.account_id)
    .bind(&claimed.token_id)
    .bind(claimed.intent_id)
    .bind(reason)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))
}

pub(crate) async fn cancel_expired_intent_with_conn(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
) -> Result<(), ExecuteError> {
    // A prepared attempt without the durable submit marker has not crossed
    // the order-submission boundary, so expiry may close it safely. Attempts
    // marked submitting or later remain for reconciliation.
    sqlx::query(
        "UPDATE order_attempts SET status = 'rejected', \
         failure_detail = 'decision deadline expired before submission', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE intent_id = ? AND status = 'prepared' AND submission_started_at IS NULL",
    )
    .bind(intent_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    sqlx::query(
        "UPDATE copy_intents SET status = 'cancelled', rejection_reason = 'decision deadline expired', \
         reserved_qty = '0', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND status IN ('pending', 'in_progress')",
    )
    .bind(intent_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    // Only prepared-and-never-submitted attempts were rejected above. The
    // funding helper retains any responsibility that could have crossed the
    // boundary. Release and cancellation must roll back together.
    crate::copytrading::shared_funding::release_unsent_with_conn(conn, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    crate::copytrading::market_slots::release_if_unused(conn, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    Ok(())
}

pub async fn cancel_expired_intent(pool: &SqlitePool, intent_id: i64) -> Result<(), ExecuteError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    cancel_expired_intent_with_conn(&mut tx, intent_id).await?;
    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))
}

pub async fn reject_pre_submit_intent(
    pool: &SqlitePool,
    intent_id: i64,
    reason: &str,
) -> Result<(), ExecuteError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    sqlx::query(
        "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, reserved_qty = '0', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND status = 'in_progress'",
    )
    .bind(reason)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    crate::copytrading::shared_funding::release_unsent_with_conn(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    crate::copytrading::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;

    tx.commit()
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))
}

/// Closes one already-overdue intent only when the database proves that no
/// order crossed the submission boundary. This is an operator recovery for a
/// process that stopped after sizing but before it could observe its own FAK
/// deadline; it performs no venue I/O.
pub async fn cancel_overdue_pre_submit_intent(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<(), ExecuteError> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT status, decision_deadline_at FROM copy_intents WHERE id = ? AND account_id = ?",
    )
    .bind(intent_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let Some((status, deadline)) = row else {
        return Err(ExecuteError::Database(
            "intent does not belong to this account".to_owned(),
        ));
    };
    if status != "in_progress" {
        return Err(ExecuteError::Database(
            "intent is not an in-progress pre-submit intent".to_owned(),
        ));
    }
    let overdue = deadline
        .as_deref()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .is_some_and(|value| chrono::Utc::now() > value);
    if !overdue {
        return Err(ExecuteError::Database(
            "intent deadline is absent, malformed, or not yet expired".to_owned(),
        ));
    }
    let unsafe_attempt: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM order_attempts WHERE intent_id = ? \
         AND (status <> 'prepared' OR submission_started_at IS NOT NULL))",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if unsafe_attempt != 0 {
        return Err(ExecuteError::Database(
            "intent has an attempt that may have crossed the submission boundary".to_owned(),
        ));
    }
    cancel_expired_intent(pool, intent_id).await
}

/// Cancels one intent whose decision deadline expired while no attempt could
/// have crossed the submission boundary, atomically rejecting its never-
/// submitted prepared attempts and releasing the shared-funding hold. Returns
/// false when the intent is not eligible (terminal, still fresh, or any
/// attempt may have been submitted).
pub async fn cancel_expired_never_submitted_intent(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<bool, ExecuteError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    // The eligibility recheck is part of the write transaction: an attempt
    // that started submitting after the candidate list was read must never be
    // cancelled out from under its durable responsibility.
    let eligible: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM copy_intents i WHERE i.id = ? AND i.status = 'in_progress' \
         AND i.decision_deadline_at IS NOT NULL AND i.decision_deadline_at <= ? \
         AND NOT EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id = i.id \
            AND NOT (a.status='finalized' AND a.filled_qty='0' AND a.accounted_filled_qty='0' AND EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.fak_attempt_id=a.id)) \
            AND (a.status IN ('submitting', 'uncertain', 'accepted', 'finalized') \
                 OR a.submission_started_at IS NOT NULL)))",
    )
    .bind(intent_id)
    .bind(&now)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if eligible == 0
        || attempt_eligibility::deadline_open(&mut tx, intent_id, chrono::Utc::now())
            .await
            .map_err(ExecuteError::Database)?
        || !attempt_eligibility::zero_still_valid(&mut tx, intent_id)
            .await
            .map_err(ExecuteError::Database)?
    {
        tx.rollback()
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
        return Ok(false);
    }
    sqlx::query(
        "UPDATE order_attempts SET status = 'rejected', \
         failure_detail = 'decision deadline expired before submission', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE intent_id = ? AND status = 'prepared' AND submission_started_at IS NULL",
    )
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    sqlx::query(
        "UPDATE copy_intents SET status = 'cancelled', rejection_reason = 'decision deadline expired', \
         reserved_qty = '0', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
    )
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    crate::copytrading::shared_funding::release_unsent_with_conn(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    crate::copytrading::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;

    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    Ok(true)
}

/// Sweeps every intent of `account_id` whose decision deadline expired while no
/// attempt could have crossed the submission boundary. This is what lets a
/// closed admission gate become quiescent again: the recovery scheduler skips
/// rejected attempts and planning while closed, so without a sweep an
/// in_progress row keeps reconciliation -- and therefore the rebase that
/// reopens the gate -- permanently blocked.
pub async fn sweep_expired_never_submitted_intents(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<usize, ExecuteError> {
    sweep_expired_never_submitted_unowned(pool, account_id, None).await
}

/// Runner form of the sweep. An intent claimed by a lane or poll is that
/// owner's to expire: its own sizing and submit transactions recheck the
/// deadline. Cancelling it underneath the owner turned an ordinary expiry into
/// "intent state changed during sizing" and latched the fuse (2026-11-16 intent
/// 166). Each swept intent is claimed for the duration of its cancellation.
pub async fn sweep_expired_never_submitted_unowned(
    pool: &SqlitePool,
    account_id: i64,
    registry: Option<&std::sync::Arc<crate::copytrading::registry::ExecutionRegistry>>,
) -> Result<usize, ExecuteError> {
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let candidates: Vec<i64> = sqlx::query_scalar(
        "SELECT i.id FROM copy_intents i WHERE i.account_id = ? AND i.status = 'in_progress' \
         AND i.decision_deadline_at IS NOT NULL AND i.decision_deadline_at <= ? \
         AND NOT EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id = i.id \
            AND NOT (a.status='finalized' AND a.filled_qty='0' AND a.accounted_filled_qty='0' AND EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.fak_attempt_id=a.id)) \
            AND (a.status IN ('submitting', 'uncertain', 'accepted', 'finalized') \
                 OR a.submission_started_at IS NOT NULL))",
    )
    .bind(account_id)
    .bind(&now)
    .fetch_all(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let mut cancelled = 0usize;
    for intent_id in candidates {
        let _owner = match registry {
            Some(registry) => match registry.try_claim_intent(intent_id) {
                Some(owner) => Some(owner),
                None => continue,
            },
            None => None,
        };
        if cancel_expired_never_submitted_intent(pool, intent_id).await? {
            cancelled += 1;
        }
    }
    cancelled += sweep_expired_unsent_maker_replacements(pool, account_id, registry).await?;
    Ok(cancelled)
}

/// A replacement can be unsent even though a prior, confirmed-cancelled order
/// crossed the boundary. Close only that unsent tail; retain all old cash.
pub(super) async fn sweep_expired_unsent_maker_replacements(
    pool: &SqlitePool,
    account_id: i64,
    registry: Option<&std::sync::Arc<crate::copytrading::registry::ExecutionRegistry>>,
) -> Result<usize, ExecuteError> {
    let err = |e: sqlx::Error| ExecuteError::Database(e.to_string());
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(err)?;
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT i.id FROM copy_intents i JOIN post_only_repricing p ON p.intent_id=i.id
         WHERE i.account_id=? AND i.status='in_progress' AND i.decision_deadline_at<=?
         AND p.replacements>0 AND p.phase IN ('ready','resting')
         AND NOT EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id=i.id
           AND (a.status IN ('accepted','submitting','uncertain')
             OR (a.status='prepared' AND a.submission_started_at IS NOT NULL)
             OR (a.status='finalized' AND NOT EXISTS(SELECT 1 FROM post_only_cancel_holds h WHERE h.attempt_id=a.id))))
         AND NOT EXISTS(SELECT 1 FROM reconciliation_cases c WHERE c.account_id=i.account_id AND c.token_id=i.token_id AND c.resolved_at IS NULL)")
        .bind(account_id).bind(&now).fetch_all(&mut *tx).await.map_err(err)?;
    // Same ownership rule as the plain sweep: an owned replacement expires in
    // its owner's transaction. Owners are held until this commit.
    let mut owners = Vec::new();
    let ids: Vec<i64> = match registry {
        None => ids,
        Some(registry) => ids
            .into_iter()
            .filter(|id| match registry.try_claim_intent(*id) {
                Some(owner) => {
                    owners.push(owner);
                    true
                }
                None => false,
            })
            .collect(),
    };
    for id in &ids {
        sqlx::query("UPDATE order_attempts SET status='rejected',failure_detail='replacement expired before submission' WHERE intent_id=? AND status='prepared' AND submission_started_at IS NULL")
            .bind(id).execute(&mut *tx).await.map_err(err)?;
        let quantities: Vec<String> =
            sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE intent_id=?")
                .bind(id)
                .fetch_all(&mut *tx)
                .await
                .map_err(err)?;
        let mut filled = Decimal::ZERO;
        for qty in quantities {
            filled += qty
                .parse::<Decimal>()
                .map_err(|_| ExecuteError::InvalidDecimal("accounted maker fills"))?;
        }
        let target: String =
            sqlx::query_scalar("SELECT original_qty FROM post_only_repricing WHERE intent_id=?")
                .bind(id)
                .fetch_one(&mut *tx)
                .await
                .map_err(err)?;
        let target = target
            .parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("original maker target"))?;
        let status = if filled == target {
            "completed"
        } else if filled > Decimal::ZERO {
            "partially_filled"
        } else {
            "cancelled"
        };
        sqlx::query("UPDATE copy_intents SET status=?,reserved_qty='0',rejection_reason=CASE WHEN ?='completed' THEN NULL ELSE 'replacement expired before submission' END WHERE id=?")
            .bind(status).bind(status).bind(id).execute(&mut *tx).await.map_err(err)?;
        sqlx::query("UPDATE post_only_repricing SET phase='stopped' WHERE intent_id=?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        sqlx::query("UPDATE shared_funding_holds SET amount='0',phase='released' WHERE intent_id=? AND phase='reserved'")
            .bind(id).execute(&mut *tx).await.map_err(err)?;
        crate::copytrading::market_slots::release_if_unused(&mut tx, *id)
            .await
            .map_err(ExecuteError::Database)?;
    }
    if !ids.is_empty() {
        sqlx::query("UPDATE shared_funding_accounts SET revision=revision+1 WHERE account_id=?")
            .bind(account_id)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
    }
    tx.commit().await.map_err(err)?;
    Ok(ids.len())
}

pub async fn next_attempt_number(pool: &SqlitePool, intent_id: i64) -> Result<i64, ExecuteError> {
    let max: Option<i64> =
        sqlx::query_scalar("SELECT MAX(attempt_number) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(pool)
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
    Ok(max.unwrap_or(0) + 1)
}
