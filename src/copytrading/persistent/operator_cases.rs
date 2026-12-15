use super::*;

/// Close only the original strict lookup failure linked to this exact attempt.
/// Call inside the same IMMEDIATE transaction that finalizes its operator
/// resolution; an inspection alone must never make the account resumable.
pub(super) async fn resolve_linked_strict_query_failure(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    account_id: i64,
    intent_id: i64,
    attempt_id: i64,
    now: &str,
    resolution: &str,
) -> Result<(), PersistentError> {
    let cases: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
         AND order_attempt_id = ? AND case_type = 'strict_query_failure' \
         AND resolved_at IS NULL ORDER BY id",
    )
    .bind(account_id)
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(db_err)?;
    if cases.len() > 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    if let Some(case_id) = cases.first() {
        let updated = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND account_id = ? AND intent_id = ? AND order_attempt_id = ? \
             AND case_type = 'strict_query_failure' AND resolved_at IS NULL",
        )
        .bind(now)
        .bind(resolution)
        .bind(case_id)
        .bind(account_id)
        .bind(intent_id)
        .bind(attempt_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;
        if updated.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
    }
    Ok(())
}

/// Finalize an independently proven GTD zero-fill in the same atomic ledger
/// transition used for operator no-fill. Evidence is checked again against the
/// persisted attempt inside the IMMEDIATE transaction; no caller can pass an
/// arbitrary hash, intent or evidence timestamp to close another attempt.
pub async fn resolve_chain_proven_gtd_no_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    expected_submission: &str,
    expected_expiry: &str,
    evidence: &crate::venue::gtd_chain_evidence::ZeroProof,
) -> Result<i64, PersistentError> {
    let evidence_detail = non_empty(evidence.detail(), "chain_evidence")?;
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;

    type GtdNoFillRow = (i64, String, String, String, String, String, String, String);
    let row: Option<GtdNoFillRow> = sqlx::query_as(
        "SELECT ci.id, ci.status, oa.status, oa.envelope_json, oa.venue_order_id, \
         oa.submission_started_at, ci.token_id, a.funder_address \
         FROM order_attempts oa JOIN copy_intents ci ON ci.id = oa.intent_id \
         JOIN accounts a ON a.id = ci.account_id WHERE oa.id = ? AND ci.account_id = ?",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db_err)?;
    let (intent_id, intent_status, attempt_status, envelope_json, hash, submission, token, funder) =
        row.ok_or(PersistentError::UnresolvedRecovery)?;
    let envelope: crate::copytrading::PreparedOrderEnvelope =
        serde_json::from_str(&envelope_json).map_err(|_| PersistentError::UnresolvedRecovery)?;
    if intent_status != "needs_reconcile"
        || attempt_status != "uncertain"
        || envelope.order_type != "GTD"
        || envelope.token_id != token
        || hash != evidence.order_hash()
        || !funder.eq_ignore_ascii_case(evidence.maker())
        || token != evidence.token()
        || envelope.expected_taker_order_id != hash
        || submission != expected_submission
        || envelope.expires_at.as_deref() != Some(expected_expiry)
    {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let cases: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
         AND order_attempt_id = ? AND case_type = 'unknown_submission' AND resolved_at IS NULL ORDER BY id")
        .bind(account_id).bind(intent_id).bind(attempt_id)
        .fetch_all(&mut *tx).await.map_err(db_err)?;
    let [case_id] = cases.as_slice() else {
        return Err(PersistentError::Config(
            "GTD 链上关单需要恰好一个未关闭的 unknown_submission case；若仅有 strict_query_failure，请先运行 reconcile-uncertain <attempt-id> 创建该 case，然后重新执行链上证据命令".to_owned(),
        ));
    };
    let resolution = format!(
        "chain-proven GTD no fill; authenticated CLOB exact hash absent; {evidence_detail}"
    );
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let attempt = sqlx::query(
        "UPDATE order_attempts SET status='rejected', failure_detail=?, updated_at=? \
        WHERE id=? AND status='uncertain' AND accounted_filled_qty='0'",
    )
    .bind(&resolution)
    .bind(&now)
    .bind(attempt_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    let intent = sqlx::query("UPDATE copy_intents SET status='rejected', rejection_reason=?, reserved_qty='0', updated_at=? \
        WHERE id=? AND status='needs_reconcile'")
        .bind(&resolution).bind(&now).bind(intent_id).execute(&mut *tx).await.map_err(db_err)?;
    let reservation = sqlx::query("UPDATE persistent_budget_reservations SET state='released_operator_no_fill', \
        release_reason=?, released_at=? WHERE account_id=? AND order_attempt_id=? AND state='reserved'")
        .bind(&resolution).bind(&now).bind(account_id).bind(attempt_id)
        .execute(&mut *tx).await.map_err(db_err)?;
    let case = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at=?, resolution=? \
        WHERE id=? AND account_id=? AND intent_id=? AND order_attempt_id=? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind(&resolution)
    .bind(case_id)
    .bind(account_id)
    .bind(intent_id)
    .bind(attempt_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if [
        attempt.rows_affected(),
        intent.rows_affected(),
        reservation.rows_affected(),
        case.rows_affected(),
    ] != [1, 1, 1, 1]
    {
        return Err(PersistentError::UnresolvedRecovery);
    }
    resolve_linked_strict_query_failure(
        &mut tx,
        account_id,
        intent_id,
        attempt_id,
        &now,
        &resolution,
    )
    .await?;
    crate::copytrading::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(PersistentError::Database)?;
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

pub async fn resolve_operator_confirmed_no_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    operator_reason: &str,
) -> Result<i64, PersistentError> {
    let operator_reason = non_empty(operator_reason, "operator_reason")?;
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;

    let row: Option<(i64, String, String, String)> = sqlx::query_as(
        "SELECT ci.id, ci.status, oa.status, json_extract(oa.envelope_json, '$.order_type') FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ?",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db_err)?;
    let Some((intent_id, intent_status, attempt_status, order_type)) = row else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    // Token-filtered CLOB history has missed real maker fills. Until an
    // independent exact-order-hash proof exists, no GTD no-fill decision
    // can release its reservation or erase the chance of a confirmed lot.
    if order_type == "GTD" {
        return Err(PersistentError::UnresolvedRecovery);
    }
    if intent_status != "needs_reconcile" || attempt_status != "uncertain" {
        return Err(PersistentError::UnresolvedRecovery);
    }

    let cases: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
         AND order_attempt_id = ? AND case_type = 'unknown_submission' \
         AND resolved_at IS NULL ORDER BY id",
    )
    .bind(account_id)
    .bind(intent_id)
    .bind(attempt_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [case_id] = cases.as_slice() else {
        eprintln!("recovered-fill recovery failed: expected exactly one unresolved linked case");
        return Err(PersistentError::UnresolvedRecovery);
    };

    let resolution = format!(
        "operator confirmed no fill after fresh authenticated exact-envelope trade-history lookup: {operator_reason}"
    );
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let attempt = sqlx::query(
        "UPDATE order_attempts SET status = 'rejected', failure_detail = ?, \
         updated_at = ? WHERE id = ? AND status = 'uncertain'",
    )
    .bind(&resolution)
    .bind(&now)
    .bind(attempt_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if attempt.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let intent = sqlx::query(
        "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, reserved_qty = '0', \
         updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(&resolution)
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if intent.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let reservation = sqlx::query(
        "UPDATE persistent_budget_reservations SET state = 'released_operator_no_fill', \
         release_reason = ?, released_at = ? \
         WHERE order_attempt_id = ? AND account_id = ? AND state = 'reserved'",
    )
    .bind(&resolution)
    .bind(&now)
    .bind(attempt_id)
    .bind(account_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if reservation.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let case = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
         WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind(&resolution)
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if case.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    resolve_linked_strict_query_failure(
        &mut tx,
        account_id,
        intent_id,
        attempt_id,
        &now,
        &resolution,
    )
    .await?;
    crate::copytrading::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(PersistentError::Database)?;
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}
