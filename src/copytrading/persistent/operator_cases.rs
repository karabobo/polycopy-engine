use super::*;

/// Closes the legacy recovery state produced when an intent exhausted its
/// retry budget solely through explicit zero-fill FAK rejections. This is
/// deliberately an operator action: it never constructs, submits, or retries
/// an order, and it refuses every case containing an uncertain/non-rejected
/// attempt or a still-reserved budget row.
pub async fn resolve_exhausted_fak_no_match(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<i64, PersistentError> = async {
        let rows: Vec<i64> = sqlx::query_scalar(
            "SELECT rc.id FROM reconciliation_cases rc \
             JOIN copy_intents ci ON ci.id = rc.intent_id \
             WHERE rc.account_id = ? AND rc.intent_id = ? \
               AND ci.status = 'needs_reconcile' AND rc.resolved_at IS NULL \
               AND rc.case_type = 'blocked_recovery' \
               AND rc.detail = 'retry budget exhausted'",
        )
        .bind(account_id)
        .bind(intent_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let [case_id] = rows.as_slice() else {
            return Err(PersistentError::UnresolvedRecovery);
        };

        let (total, verified): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), \
                    SUM(CASE WHEN status = 'rejected' \
                              AND submission_started_at IS NOT NULL \
                              AND failure_detail LIKE '%no orders found to match with FAK order%' \
                             THEN 1 ELSE 0 END) \
             FROM order_attempts WHERE intent_id = ?",
        )
        .bind(intent_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if total < crate::copytrading::reconcile::MAX_ATTEMPTS_PER_WINDOW || total != verified {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let reserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM persistent_budget_reservations p \
             JOIN order_attempts oa ON oa.id = p.order_attempt_id \
             WHERE oa.intent_id = ? AND p.account_id = ? AND p.state = 'reserved'",
        )
        .bind(intent_id)
        .bind(account_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if reserved != 0 {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let reason = "all retry-budget attempts received explicit FAK no-match rejections; signal will not be replayed";
        let intent = sqlx::query(
            "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, reserved_qty = '0', \
             updated_at = ? WHERE id = ? AND account_id = ? AND status = 'needs_reconcile'",
        )
        .bind(reason)
        .bind(&now)
        .bind(intent_id)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if intent.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let case = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND resolved_at IS NULL",
        )
        .bind(&now)
        .bind(reason)
        .bind(case_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if case.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        crate::copytrading::market_slots::release_if_unused(&mut conn, intent_id)
            .await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }
    .await;

    match result {
        Ok(case_id) => {
            sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;
            Ok(case_id)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(error)
        }
    }
}

/// Atomically closes one persistent `uncertain` submission after the caller
/// has just completed a strict authenticated history lookup which found no
/// exact prepared envelope and obtained an explicit operator no-fill reason.
///
/// This is intentionally narrower than `release_definitive_rejection`: a
/// request may have crossed the venue boundary, so it requires the linked
/// `unknown_submission` case and records a distinct reservation state.  The
/// caller is responsible for the venue query; keeping this module
/// database-only makes it impossible for this function to submit an order.
/// Closes the recovery state produced when an intent exhausted its retry budget
/// solely through explicit post-only crossing rejections from the venue. This is
/// the maker-only analogue of `resolve_exhausted_fak_no_match`; the WHERE clause
/// checks for `order crosses book` instead of `FAK no-match`. The invariant is
/// identical: every attempt must be a confirmed crossing rejection -- an
/// uncertain/non-rejected row or a still-reserved budget slot means the intent
/// cannot be safely resolved without replaying the order.
pub async fn resolve_exhausted_maker_only_crossing(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<i64, PersistentError> = async {
        let rows: Vec<i64> = sqlx::query_scalar(
            "SELECT rc.id FROM reconciliation_cases rc \
             JOIN copy_intents ci ON ci.id = rc.intent_id \
             WHERE rc.account_id = ? AND rc.intent_id = ? \
               AND ci.status = 'needs_reconcile' AND rc.resolved_at IS NULL \
               AND rc.case_type = 'blocked_recovery' \
               AND rc.detail = 'retry budget exhausted'",
        )
        .bind(account_id)
        .bind(intent_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let [case_id] = rows.as_slice() else {
            return Err(PersistentError::UnresolvedRecovery);
        };

        let (total, verified): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), \
                    SUM(CASE WHEN status = 'rejected' \
                              AND submission_started_at IS NOT NULL \
                              AND failure_detail LIKE '%order crosses book%' \
                             THEN 1 ELSE 0 END) \
             FROM order_attempts WHERE intent_id = ?",
        )
        .bind(intent_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if total < crate::copytrading::reconcile::MAX_ATTEMPTS_PER_WINDOW || total != verified {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let reserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM persistent_budget_reservations p \
             JOIN order_attempts oa ON oa.id = p.order_attempt_id \
             WHERE oa.intent_id = ? AND p.account_id = ? AND p.state = 'reserved'",
        )
        .bind(intent_id)
        .bind(account_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if reserved != 0 {
            return Err(PersistentError::UnresolvedRecovery);
        }

        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let reason = "all retry-budget attempts received explicit post-only crossing rejections; signal will not be replayed";
        let intent = sqlx::query(
            "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, reserved_qty = '0', \
             updated_at = ? WHERE id = ? AND account_id = ? AND status = 'needs_reconcile'",
        )
        .bind(reason)
        .bind(&now)
        .bind(intent_id)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if intent.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let case = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND resolved_at IS NULL",
        )
        .bind(&now)
        .bind(reason)
        .bind(case_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if case.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        crate::copytrading::market_slots::release_if_unused(&mut conn, intent_id)
            .await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }
    .await;

    match result {
        Ok(case_id) => {
            sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;
            Ok(case_id)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(error)
        }
    }
}

/// Close only the original strict lookup failure linked to this exact attempt.
/// Call inside the same IMMEDIATE transaction that finalizes its operator
/// resolution; an inspection alone must never make the account resumable.
pub(super) async fn resolve_linked_strict_query_failure(
    conn: &mut sqlx::pool::PoolConnection<sqlx::Sqlite>,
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
    .fetch_all(&mut **conn)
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
        .execute(&mut **conn)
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
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.map_err(db_err)?;
    let result: Result<i64, PersistentError> = async {
        type GtdNoFillRow = (i64,String,String,String,String,String,String,String);
        let row: Option<GtdNoFillRow> = sqlx::query_as(
            "SELECT ci.id, ci.status, oa.status, oa.envelope_json, oa.venue_order_id, \
             oa.submission_started_at, ci.token_id, a.funder_address \
             FROM order_attempts oa JOIN copy_intents ci ON ci.id = oa.intent_id \
             JOIN accounts a ON a.id = ci.account_id WHERE oa.id = ? AND ci.account_id = ?")
            .bind(attempt_id).bind(account_id).fetch_optional(&mut *conn).await.map_err(db_err)?;
        let (intent_id,intent_status,attempt_status,envelope_json,hash,submission,token,funder) =
            row.ok_or(PersistentError::UnresolvedRecovery)?;
        let envelope: crate::copytrading::PreparedOrderEnvelope = serde_json::from_str(&envelope_json)
            .map_err(|_|PersistentError::UnresolvedRecovery)?;
        if intent_status != "needs_reconcile" || attempt_status != "uncertain"
            || envelope.order_type != "GTD" || envelope.token_id != token
            || hash != evidence.order_hash() || !funder.eq_ignore_ascii_case(evidence.maker())
            || token != evidence.token() || envelope.expected_taker_order_id != hash
            || submission != expected_submission || envelope.expires_at.as_deref() != Some(expected_expiry) {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let cases: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
             AND order_attempt_id = ? AND case_type = 'unknown_submission' AND resolved_at IS NULL ORDER BY id")
            .bind(account_id).bind(intent_id).bind(attempt_id)
            .fetch_all(&mut *conn).await.map_err(db_err)?;
        let [case_id] = cases.as_slice() else {
            return Err(PersistentError::Config(
                "GTD 链上关单需要恰好一个未关闭的 unknown_submission case；若仅有 strict_query_failure，请先运行 reconcile-uncertain <attempt-id> 创建该 case，然后重新执行链上证据命令".to_owned(),
            ));
        };
        let resolution = format!("chain-proven GTD no fill; authenticated CLOB exact hash absent; {evidence_detail}");
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis,true);
        let attempt = sqlx::query("UPDATE order_attempts SET status='rejected', failure_detail=?, updated_at=? \
            WHERE id=? AND status='uncertain' AND accounted_filled_qty='0'")
            .bind(&resolution).bind(&now).bind(attempt_id).execute(&mut *conn).await.map_err(db_err)?;
        let intent = sqlx::query("UPDATE copy_intents SET status='rejected', rejection_reason=?, reserved_qty='0', updated_at=? \
            WHERE id=? AND status='needs_reconcile'")
            .bind(&resolution).bind(&now).bind(intent_id).execute(&mut *conn).await.map_err(db_err)?;
        let reservation = sqlx::query("UPDATE persistent_budget_reservations SET state='released_operator_no_fill', \
            release_reason=?, released_at=? WHERE account_id=? AND order_attempt_id=? AND state='reserved'")
            .bind(&resolution).bind(&now).bind(account_id).bind(attempt_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        let case = sqlx::query("UPDATE reconciliation_cases SET resolved_at=?, resolution=? \
            WHERE id=? AND account_id=? AND intent_id=? AND order_attempt_id=? AND resolved_at IS NULL")
            .bind(&now).bind(&resolution).bind(case_id).bind(account_id).bind(intent_id).bind(attempt_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        if [attempt.rows_affected(),intent.rows_affected(),reservation.rows_affected(),case.rows_affected()] != [1,1,1,1] {
            return Err(PersistentError::UnresolvedRecovery);
        }
        resolve_linked_strict_query_failure(&mut conn,account_id,intent_id,attempt_id,&now,&resolution).await?;
        crate::copytrading::market_slots::release_if_unused(&mut conn,intent_id).await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }.await;
    match result {
        Ok(case_id) => {sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;Ok(case_id)}
        Err(error) => {let _=sqlx::query("ROLLBACK").execute(&mut *conn).await;Err(error)}
    }
}

/// Repairs one attempt that an operator closed as a no-fill while the chain
/// proves it actually filled. This is the inverse of
/// `resolve_chain_proven_gtd_no_fill` and mirrors its shape.
///
/// It writes only values the existing CHECK constraints already permit, so no
/// migration is needed, and it deliberately never touches `position_lots`: the
/// market has settled and redeemed, so a present-day lot would mislead later
/// SELL copies against the leader. The retracted no-fill stays on the record --
/// the original cases are left exactly as they are, and the new case keeps the
/// original text -- so the mistake and its correction are readable together.
pub async fn resolve_chain_proven_gtd_historical_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    operator_reason: &str,
    expected_submission: &str,
    expected_expiry: &str,
    evidence: &crate::venue::gtd_chain_evidence::FillProof,
) -> Result<i64, PersistentError> {
    let operator_reason = non_empty(operator_reason, "reason")?;
    let evidence_detail = non_empty(evidence.detail(), "chain_evidence")?;
    let filled_shares = evidence.shares();
    let spent_usdc = evidence.usdc();
    if filled_shares <= Decimal::ZERO || spent_usdc <= Decimal::ZERO {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.map_err(db_err)?;
    let result: Result<i64, PersistentError> = async {
        type HistoricalFillRow = (
            i64,String,String,String,String,Option<String>,String,String,String,String,Option<String>,
        );
        let row: Option<HistoricalFillRow> = sqlx::query_as(
            "SELECT ci.id, ci.status, oa.status, oa.envelope_json, oa.venue_order_id, \
                    oa.submission_started_at, ci.token_id, a.funder_address, \
                    oa.accounted_filled_qty, ci.side, oa.failure_detail \
             FROM order_attempts oa JOIN copy_intents ci ON ci.id = oa.intent_id \
             JOIN accounts a ON a.id = ci.account_id WHERE oa.id = ? AND ci.account_id = ?")
            .bind(attempt_id).bind(account_id).fetch_optional(&mut *conn).await.map_err(db_err)?;
        let (intent_id,intent_status,attempt_status,envelope_json,hash,submission,token,funder,
             accounted,side,failure_detail) = row.ok_or(PersistentError::UnresolvedRecovery)?;
        let envelope: crate::copytrading::PreparedOrderEnvelope = serde_json::from_str(&envelope_json)
            .map_err(|_|PersistentError::UnresolvedRecovery)?;
        let no_fill_text = failure_detail.unwrap_or_default();
        if intent_status != "rejected" || attempt_status != "rejected" || side != "BUY"
            || envelope.order_type != "GTD" || !envelope.post_only
            || envelope.token_id != token || envelope.expected_taker_order_id != hash
            || hash != evidence.order_hash() || !funder.eq_ignore_ascii_case(evidence.maker())
            || token != evidence.token() || submission.as_deref() != Some(expected_submission)
            || envelope.expires_at.as_deref() != Some(expected_expiry)
            || accounted.parse::<Decimal>().ok() != Some(Decimal::ZERO)
            || !no_fill_text.starts_with("operator confirmed no fill") {
            return Err(PersistentError::UnresolvedRecovery);
        }
        // Only the latest attempt may be corrected: an earlier attempt's
        // outcome is not what the intent's terminal state was decided from.
        let latest: i64 = sqlx::query_scalar(
            "SELECT MAX(attempt_number) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id).fetch_one(&mut *conn).await.map_err(db_err)?;
        let this_attempt: i64 = sqlx::query_scalar(
            "SELECT attempt_number FROM order_attempts WHERE id = ?")
            .bind(attempt_id).fetch_one(&mut *conn).await.map_err(db_err)?;
        if latest != this_attempt {
            return Err(PersistentError::UnresolvedRecovery);
        }
        // A GTD can still fill until its signed expiry; the same rule the
        // recovered-fill path enforces.
        require_gtd_expiry_settled(
            envelope.expires_at.as_deref(),
            submission.as_deref().ok_or(PersistentError::UnresolvedRecovery)?,
            Utc::now(),
        )?;
        let reservation_id: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM persistent_budget_reservations WHERE order_attempt_id = ? \
             AND account_id = ? AND state = 'released_operator_no_fill' ORDER BY id")
            .bind(attempt_id).bind(account_id).fetch_optional(&mut *conn).await.map_err(db_err)?;
        let Some(reservation_id) = reservation_id else {
            return Err(PersistentError::UnresolvedRecovery);
        };
        let requested: Decimal = envelope.size.parse()
            .map_err(|_|PersistentError::UnresolvedRecovery)?;
        if filled_shares > requested {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let receipt = crate::venue::OrderReceipt::from_expired_gtd_shares(requested, filled_shares)
            .map_err(|_|PersistentError::UnresolvedRecovery)?;
        if receipt.filled_qty() != filled_shares {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis,true);
        let tx_hashes = evidence.tx_hashes().join(",");
        let correction = format!(
            "historical correction: chain-proven exact-hash maker fills of {filled_shares} shares for {spent_usdc} USDC; transactions={tx_hashes}; prior operator no-fill retracted; operator reason: {operator_reason}; {evidence_detail}");
        let receipt_json = format!(
            "{{\"requested\":\"{}\",\"accepted\":\"{}\",\"filled\":\"{}\",\"remaining\":\"{}\",\"historical_correction\":true}}",
            receipt.requested_qty(), receipt.accepted_qty(), receipt.filled_qty(), receipt.remaining_qty());
        // Attempt: terminal and fully accounted, inside the existing CHECK.
        // No lot is written, so only the recorded history moves.
        let attempt = sqlx::query(
            "UPDATE order_attempts SET status = 'finalized', filled_qty = ?, accepted_qty = ?, \
             remaining_qty = ?, accounted_filled_qty = ?, receipt_json = ?, failure_detail = ?, \
             updated_at = ? WHERE id = ? AND status = 'rejected' AND accounted_filled_qty = '0'")
            .bind(receipt.filled_qty().to_string())
            .bind(receipt.accepted_qty().to_string())
            .bind(receipt.remaining_qty().to_string())
            .bind(receipt.filled_qty().to_string())
            .bind(&receipt_json).bind(&correction).bind(&now).bind(attempt_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        // Intent: the same terminal state normal finalization would write.
        let intent_terminal = if receipt.remaining_qty() > Decimal::ZERO
            { "partially_filled" } else { "completed" };
        let intent = sqlx::query(
            "UPDATE copy_intents SET status = ?, rejection_reason = ?, reserved_qty = '0', \
             updated_at = ? WHERE id = ? AND status = 'rejected'")
            .bind(intent_terminal).bind(&correction).bind(&now).bind(intent_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        // Reservation: the real spend returns to the counted state, so a
        // reader that sums `reserved` sees the money that actually left. Its
        // reserved_at is historical, so it sits outside every rolling window.
        let reservation = sqlx::query(
            "UPDATE persistent_budget_reservations SET amount_usdc = ?, state = 'reserved', \
             release_reason = ?, released_at = NULL WHERE id = ? AND order_attempt_id = ? \
             AND account_id = ? AND state = 'released_operator_no_fill'")
            .bind(spent_usdc.to_string()).bind(&correction)
            .bind(reservation_id).bind(attempt_id).bind(account_id)
            .execute(&mut *conn).await.map_err(db_err)?;
        if [attempt.rows_affected(),intent.rows_affected(),reservation.rows_affected()] != [1,1,1] {
            return Err(PersistentError::UnresolvedRecovery);
        }
        // One new, already-resolved case carries the evidence summary. The
        // original cases are untouched, so the wrong no-fill and the proof
        // that retracts it are both on the record.
        let case_id: i64 = sqlx::query_scalar(
            "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, order_attempt_id, \
             case_type, detail, opened_at, resolved_at, resolution) \
             VALUES (?, ?, ?, ?, 'unknown_submission', ?, ?, ?, ?) RETURNING id")
            .bind(account_id).bind(&token).bind(intent_id).bind(attempt_id)
            .bind(format!("original operator no-fill: {no_fill_text}"))
            .bind(&now).bind(&now).bind(&correction)
            .fetch_one(&mut *conn).await.map_err(db_err)?;
        Ok(case_id)
    }.await;
    match result {
        Ok(case_id) => {sqlx::query("COMMIT").execute(&mut *conn).await.map_err(db_err)?;Ok(case_id)}
        Err(error) => {let _=sqlx::query("ROLLBACK").execute(&mut *conn).await;Err(error)}
    }
}

pub async fn resolve_operator_confirmed_no_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    operator_reason: &str,
) -> Result<i64, PersistentError> {
    let operator_reason = non_empty(operator_reason, "operator_reason")?;
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<i64, PersistentError> = async {
        let row: Option<(i64, String, String, String)> = sqlx::query_as(
            "SELECT ci.id, ci.status, oa.status, json_extract(oa.envelope_json, '$.order_type') FROM order_attempts oa \
             JOIN copy_intents ci ON ci.id = oa.intent_id \
             WHERE oa.id = ? AND ci.account_id = ?",
        )
        .bind(attempt_id)
        .bind(account_id)
        .fetch_optional(&mut *conn)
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
        .fetch_all(&mut *conn)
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
        .execute(&mut *conn)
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
        .execute(&mut *conn)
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
        .execute(&mut *conn)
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
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if case.rows_affected() != 1 {
            return Err(PersistentError::UnresolvedRecovery);
        }
        resolve_linked_strict_query_failure(
            &mut conn, account_id, intent_id, attempt_id, &now, &resolution,
        )
        .await?;
        crate::copytrading::market_slots::release_if_unused(&mut conn,intent_id).await.map_err(PersistentError::Database)?;
        Ok(*case_id)
    }
    .await;

    match &result {
        Ok(_) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        Err(_) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        }
    }
    result
}
