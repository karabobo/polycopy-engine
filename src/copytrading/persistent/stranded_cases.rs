use super::*;

/// An intent stranded by a late contradiction on a superseded FAK attempt
/// before `open_superseded_attempt_case` existed: the intent was moved to
/// `needs_reconcile` while its newer GTD attempt stayed `accepted`, so the
/// GTD dropped out of polling and user-feedback repair, and no operator
/// command accepted it (they require an `uncertain` attempt).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrandedGtdIntent {
    pub intent_id: i64,
    pub gtd_attempt_id: i64,
    pub superseded_attempt_ids: Vec<i64>,
    pub case_ids: Vec<i64>,
}

/// Lists every intent of the account that has exactly the stranded shape.
/// Read-only.
pub async fn find_stranded_gtd_intents(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<Vec<StrandedGtdIntent>, PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM copy_intents WHERE account_id = ? AND status = 'needs_reconcile' ORDER BY id",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    let mut found = Vec::new();
    for intent_id in ids {
        if let Some(stranded) = stranded_gtd_shape(&mut conn, account_id, intent_id).await? {
            found.push(stranded);
        }
    }
    Ok(found)
}

/// The full safety predicate, evaluated on one connection. Every condition
/// must hold; anything else is not this failure mode and is left alone:
///
/// * the intent belongs to the account and is `needs_reconcile`;
/// * its latest attempt is a GTD that is still `accepted`;
/// * it has at least one open reconciliation case, and every open case is
///   tied to an earlier, terminal (`finalized`/`rejected`/`error`) FAK
///   attempt of the same intent -- no case on the GTD itself and no
///   attempt-less case;
/// * no attempt of the intent is `submitting` or `uncertain`.
pub(super) async fn stranded_gtd_shape(
    conn: &mut sqlx::SqliteConnection,
    account_id: i64,
    intent_id: i64,
) -> Result<Option<StrandedGtdIntent>, PersistentError> {
    let status: Option<String> =
        sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ? AND account_id = ?")
            .bind(intent_id)
            .bind(account_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    if status.as_deref() != Some("needs_reconcile") {
        return Ok(None);
    }
    let latest: Option<(i64, String, Option<String>)> = sqlx::query_as(
        "SELECT id, status, json_extract(envelope_json, '$.order_type') FROM order_attempts \
         WHERE intent_id = ? ORDER BY attempt_number DESC LIMIT 1",
    )
    .bind(intent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some((gtd_attempt_id, gtd_status, gtd_type)) = latest else {
        return Ok(None);
    };
    if gtd_status != "accepted" || gtd_type.as_deref() != Some("GTD") {
        return Ok(None);
    }
    let unsettled: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM order_attempts WHERE intent_id = ? AND status IN ('submitting','uncertain')",
    )
    .bind(intent_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if unsettled != 0 {
        return Ok(None);
    }
    type CaseRow = (i64, Option<i64>, Option<String>, Option<String>);
    let cases: Vec<CaseRow> = sqlx::query_as(
        "SELECT rc.id, rc.order_attempt_id, oa.status, json_extract(oa.envelope_json, '$.order_type') \
         FROM reconciliation_cases rc \
         LEFT JOIN order_attempts oa ON oa.id = rc.order_attempt_id AND oa.intent_id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.intent_id = ? AND rc.resolved_at IS NULL ORDER BY rc.id",
    )
    .bind(account_id)
    .bind(intent_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    if cases.is_empty() {
        return Ok(None);
    }
    let mut case_ids = Vec::new();
    let mut superseded = Vec::new();
    for (case_id, attempt_id, attempt_status, order_type) in cases {
        let Some(attempt_id) = attempt_id else {
            return Ok(None);
        };
        let terminal = matches!(
            attempt_status.as_deref(),
            Some("finalized" | "rejected" | "error")
        );
        if attempt_id == gtd_attempt_id || !terminal || order_type.as_deref() != Some("FAK") {
            return Ok(None);
        }
        case_ids.push(case_id);
        if !superseded.contains(&attempt_id) {
            superseded.push(attempt_id);
        }
    }
    Ok(Some(StrandedGtdIntent {
        intent_id,
        gtd_attempt_id,
        superseded_attempt_ids: superseded,
        case_ids,
    }))
}

/// Puts one stranded intent back where the fixed code would have left it:
/// intent `in_progress`, GTD still `accepted`, and the superseded FAK
/// case(s) still open. The open case keeps blocking new work on the token
/// and stays visible; only the GTD's own polling and repair resume.
///
/// The predicate is re-checked under `BEGIN IMMEDIATE`. No order is signed,
/// submitted or cancelled, and no reservation, lot, receipt, attempt status
/// or fuse is changed. The reason is appended to each open case's detail.
pub async fn restore_stranded_gtd_intent(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
    reason: &str,
) -> Result<StrandedGtdIntent, PersistentError> {
    if reason.trim().is_empty() {
        return Err(PersistentError::Config(
            "a non-empty reason is required".into(),
        ));
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;

    let stranded = stranded_gtd_shape(&mut tx, account_id, intent_id)
        .await?
        .ok_or(PersistentError::UnresolvedRecovery)?;
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let updated = sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', updated_at = ? \
         WHERE id = ? AND account_id = ? AND status = 'needs_reconcile'",
    )
    .bind(&now)
    .bind(intent_id)
    .bind(account_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if updated.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let note = format!(
        " | {now} operator restored GTD attempt {} polling; case left open: {}",
        stranded.gtd_attempt_id,
        reason.trim()
    );
    for case_id in &stranded.case_ids {
        sqlx::query(
            "UPDATE reconciliation_cases SET detail = COALESCE(detail, '') || ? \
             WHERE id = ? AND resolved_at IS NULL",
        )
        .bind(&note)
        .bind(case_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
    }
    tx.commit().await.map_err(db_err)?;
    Ok(stranded)
}

/// Resolves a pre-submit SELL case only when the durable virtual ledger proves
/// that this leader has no lot for the token. This is the safe recovery for an
/// older runner that misclassified an ordinary leader exit as balance drift.
pub async fn resolve_no_virtual_lot_sell_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    resolve_zero_sell_case(
        pool,
        account_id,
        intent_id,
        |lot, _| lot <= Decimal::ZERO,
        "no tracked virtual lot for leader sell; signal is not replayed",
        "verified no virtual lot for leader/token; no order attempt existed",
    )
    .await
}

/// Resolves the same pre-submit SELL case when the durable virtual lot is a
/// positive dust remainder below `MIN_ORDER_QTY`: it rounds to an empty order
/// and can never be sold, so the case was not balance drift. The lot itself
/// is left unchanged; later sells on it are rejected by sizing.
pub async fn resolve_dust_lot_sell_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    resolve_zero_sell_case(
        pool,
        account_id,
        intent_id,
        |lot, _| lot > Decimal::ZERO && lot < crate::copytrading::execute::MIN_ORDER_QTY,
        "tracked lot is below the minimum order quantity; signal is not replayed",
        "verified dust virtual lot below the minimum order quantity; no order attempt existed",
    )
    .await
}

/// Reject a never-submitted repeat SELL whose rounded leader lot is already
/// reserved by an older submitted SELL. The earlier order and lot stay intact.
pub async fn resolve_reserved_sell_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    resolve_zero_sell_case(pool,account_id,intent_id,
        |lot,reserved| lot >= crate::copytrading::execute::MIN_ORDER_QTY && reserved > Decimal::ZERO
            && reserved >= crate::copytrading::execute::round_order_qty_down(lot),
        "sell position is already reserved by an earlier order; signal is not replayed",
        "verified earlier submitted SELL reserves the rounded leader lot; later signal had no order attempt",
    ).await
}

/// Closes the case left by the pre-fix deadline-sweep race (2026-11-16 intent
/// 166): the sweep cancelled an owned, already-expired intent during sizing,
/// sizing reported "intent state changed during sizing" as balance drift and
/// latched the fuse. Proven only when the intent never created any order
/// attempt and its decision deadline has passed; the intent is then the
/// expiry it would have been, and nothing is replayed, signed or submitted.
pub async fn resolve_expired_sizing_race_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<i64, PersistentError> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let rows: Vec<(i64, Option<String>)> = sqlx::query_as(
        "SELECT rc.id, ci.decision_deadline_at FROM reconciliation_cases rc \
         JOIN copy_intents ci ON ci.id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.intent_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'balance_drift' \
           AND rc.detail = 'intent state changed during sizing' \
           AND ci.status = 'needs_reconcile'",
    )
    .bind(account_id)
    .bind(intent_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, deadline)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let expired = deadline
        .as_deref()
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .is_some_and(|value| Utc::now() > value);
    if !expired {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    let other_cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL AND id <> ?",
    )
    .bind(intent_id)
    .bind(case_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(db_err)?;
    if attempts != 0 || other_cases != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let intent_update = sqlx::query(
        "UPDATE copy_intents SET status = 'cancelled', rejection_reason = 'decision deadline expired', \
         reserved_qty = '0', updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if intent_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    crate::copytrading::shared_funding::release_unsent_with_conn(&mut tx, intent_id)
        .await
        .map_err(PersistentError::Database)?;
    crate::copytrading::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(PersistentError::Database)?;
    let case_update = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
         WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind("expired during the deadline-sweep sizing race; no order attempt existed")
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if case_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

/// Returns a GTD that the pre-EVIDENCE-02 poll escalated as
/// `strict_query_failure` (order lookup 404 after expiry) to the normal
/// terminal path, only when the authenticated user channel already holds the
/// exact order's terminal (CANCELLATION whose size_matched equals the
/// confirmed members). The next poll then finalizes from that evidence in the
/// usual transaction; nothing is signed, submitted, replayed or released here.
pub async fn requeue_gtd_ws_terminal(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
) -> Result<i64, PersistentError> {
    if crate::copytrading::feedback::confirmed_members::gtd_ws_terminal(
        pool,
        attempt_id,
        &["uncertain"],
    )
    .await
    .map_err(PersistentError::Database)?
    .is_none()
    {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT rc.id, ci.id FROM reconciliation_cases rc \
         JOIN order_attempts a ON a.id = rc.order_attempt_id \
         JOIN copy_intents ci ON ci.id = a.intent_id \
         WHERE rc.account_id = ? AND rc.order_attempt_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'strict_query_failure' \
           AND rc.detail LIKE 'GTD live-order lookup failed after expiry margin%' \
           AND a.status = 'uncertain' AND json_extract(a.envelope_json,'$.order_type') = 'GTD' \
           AND a.failure_detail LIKE 'GTD live-order lookup failed after expiry margin%' \
           AND ci.status = 'needs_reconcile' \
           AND NOT EXISTS(SELECT 1 FROM order_attempts later WHERE later.intent_id = ci.id \
               AND later.attempt_number > a.attempt_number)",
    )
    .bind(account_id)
    .bind(attempt_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, intent_id)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let other_cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL AND id <> ?",
    )
    .bind(intent_id)
    .bind(case_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(db_err)?;
    if other_cases != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let attempt = sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', failure_detail = NULL, updated_at = ? \
         WHERE id = ? AND status = 'uncertain'",
    )
    .bind(&now)
    .bind(attempt_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    let intent = sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', updated_at = ? \
         WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    let case = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind("authenticated user-channel terminal present; returned to the normal GTD terminal path")
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if attempt.rows_affected() != 1 || intent.rows_affected() != 1 || case.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

pub(super) async fn resolve_zero_sell_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
    lot_qualifies: impl Fn(Decimal, Decimal) -> bool,
    rejection_reason: &str,
    resolution: &str,
) -> Result<i64, PersistentError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    let rows: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT rc.id, ci.leader_id, ci.token_id FROM reconciliation_cases rc \
         JOIN copy_intents ci ON ci.id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.intent_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'balance_drift' \
           AND rc.detail = 'computed sell quantity is not positive' \
           AND ci.status = 'needs_reconcile' AND ci.side = 'SELL'",
    )
    .bind(account_id)
    .bind(intent_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, leader_id, token_id)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    if attempts != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let lot: Option<String> = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = ? AND leader_id = ? AND token_id = ?",
    )
    .bind(account_id)
    .bind(leader_id)
    .bind(token_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db_err)?;
    let lot = match lot {
        None => Decimal::ZERO,
        Some(value) => value
            .parse::<Decimal>()
            .map_err(|_| PersistentError::MalformedBudgetState)?,
    };
    let prior:Vec<String>=sqlx::query_scalar("SELECT i.reserved_qty FROM copy_intents i WHERE i.account_id=? AND i.leader_id=? AND i.token_id=? AND i.id<? AND i.side='SELL' AND i.status='in_progress' AND EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id=i.id AND a.status IN ('submitting','accepted','uncertain') AND a.submission_started_at IS NOT NULL)")
        .bind(account_id).bind(leader_id).bind(token_id).bind(intent_id).fetch_all(&mut *tx).await.map_err(db_err)?;
    let mut reserved = Decimal::ZERO;
    for raw in prior {
        let qty: Decimal = raw
            .parse()
            .map_err(|_| PersistentError::MalformedBudgetState)?;
        if qty < Decimal::ZERO {
            return Err(PersistentError::MalformedBudgetState);
        }
        reserved = reserved
            .checked_add(qty)
            .ok_or(PersistentError::MalformedBudgetState)?;
    }
    if !lot_qualifies(lot, reserved) {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let intent_update = sqlx::query(
        "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, \
         reserved_qty = '0', updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(rejection_reason)
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if intent_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let case_update = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
         WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind(resolution)
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if case_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

/// Tracked lots on one token whose tokens left the account outside the
/// engine, as the operator proves them: a strict venue position read of zero
/// or of unsellable dust, made by the caller just before this runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalExitLots {
    /// `(leader_id, qty)` of every lot that was cleared, as it stood.
    pub cleared: Vec<(i64, Decimal)>,
    /// What the lot now holds: zero, or the unsellable dust remainder.
    pub kept: Decimal,
    /// The case this closed, when the call resolved one.
    pub case_id: Option<i64>,
}

const EXTERNAL_EXIT_TERMINAL: &str =
    "('completed','partially_filled','rejected','cancelled','dead_letter')";

/// Zero every tracked lot of `(account_id, token_id)` when its tokens were
/// sold or moved outside this engine (for example by hand on the website).
///
/// The virtual lot is otherwise permanent: the next leader SELL on the token
/// reads a strict zero, opens `balance_drift` / `computed sell quantity is
/// not positive`, and the fuse stops every leader. Nothing here touches the
/// venue; `strict_venue_balance` must be a successful strict position read
/// taken just before. Zero clears every lot; a remainder below the minimum
/// order quantity is kept on the one lot that held it; anything else is
/// refused, as is
/// any non-terminal intent or live attempt on the token except `case_intent`.
async fn clear_external_exit_lots(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    account_id: i64,
    token_id: &str,
    strict_venue_balance: Decimal,
    case_intent: Option<i64>,
    now: &str,
) -> Result<Vec<(i64, Decimal)>, PersistentError> {
    // A positive read below the minimum order quantity is the remainder a
    // hand sale leaves (101.85 sold of 101.851852): it can never be sold, so
    // the lot keeps exactly that dust and sizing rejects later sells on it
    // without opening a case. Anything sellable is genuine drift.
    if strict_venue_balance < Decimal::ZERO
        || strict_venue_balance >= crate::copytrading::execute::MIN_ORDER_QTY
    {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let busy: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM copy_intents WHERE account_id = ? AND token_id = ? \
         AND status NOT IN {EXTERNAL_EXIT_TERMINAL} AND id IS NOT ?"
    ))
    .bind(account_id)
    .bind(token_id)
    .bind(case_intent)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_err)?;
    let live: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM order_attempts a JOIN copy_intents i ON i.id = a.intent_id \
         WHERE i.account_id = ? AND i.token_id = ? \
           AND a.status IN ('prepared','submitting','accepted','uncertain')",
    )
    .bind(account_id)
    .bind(token_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_err)?;
    if busy != 0 || live != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT leader_id, qty FROM position_lots WHERE account_id = ? AND token_id = ? ORDER BY leader_id",
    )
    .bind(account_id)
    .bind(token_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(db_err)?;
    let mut cleared = Vec::new();
    for (leader_id, raw) in rows {
        let qty: Decimal = raw
            .parse()
            .map_err(|_| PersistentError::MalformedBudgetState)?;
        if qty < Decimal::ZERO {
            return Err(PersistentError::MalformedBudgetState);
        }
        if qty > Decimal::ZERO {
            cleared.push((leader_id, qty));
        }
    }
    if cleared.is_empty() {
        return Err(PersistentError::UnresolvedRecovery);
    }
    // A dust remainder belongs to one lot; with several leaders holding the
    // token there is no proof of whose it is, so that stays for a human.
    let kept = strict_venue_balance;
    if kept > Decimal::ZERO && (cleared.len() != 1 || cleared[0].1 <= kept) {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let kept_text = if kept > Decimal::ZERO {
        kept.normalize().to_string()
    } else {
        "0".to_owned()
    };
    let update = sqlx::query(
        "UPDATE position_lots SET qty = ?, updated_at = ? \
         WHERE account_id = ? AND token_id = ? AND CAST(qty AS NUMERIC) > 0",
    )
    .bind(kept_text)
    .bind(now)
    .bind(account_id)
    .bind(token_id)
    .execute(&mut **tx)
    .await
    .map_err(db_err)?;
    if update.rows_affected() != cleared.len() as u64 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    Ok(cleared)
}

fn describe_cleared(cleared: &[(i64, Decimal)]) -> String {
    cleared
        .iter()
        .map(|(leader, qty)| format!("leader {leader}: {qty}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Closes `balance_drift` / `computed sell quantity is not positive` when the
/// lot's tokens left the account outside the engine: the strict venue
/// position is zero or an unsellable dust remainder. The SELL intent is
/// rejected (never replayed) and the tracked lots are corrected in the same
/// transaction.
pub async fn resolve_external_exit_sell_case(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
    strict_venue_balance: Decimal,
) -> Result<ExternalExitLots, PersistentError> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT rc.id, ci.token_id FROM reconciliation_cases rc \
         JOIN copy_intents ci ON ci.id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.intent_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'balance_drift' \
           AND rc.detail = 'computed sell quantity is not positive' \
           AND ci.status = 'needs_reconcile' AND ci.side = 'SELL'",
    )
    .bind(account_id)
    .bind(intent_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, token_id)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    if attempts != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let cleared = clear_external_exit_lots(
        &mut tx,
        account_id,
        token_id,
        strict_venue_balance,
        Some(intent_id),
        &now,
    )
    .await?;
    let intent_update = sqlx::query(
        "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, \
         reserved_qty = '0', updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind("tracked lot left the account outside the engine; signal is not replayed")
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if intent_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let resolution = format!(
        "strict venue position {strict_venue_balance}; lots exited outside the engine ({}), kept {strict_venue_balance}; no order attempt existed",
        describe_cleared(&cleared)
    );
    let case_update = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
         WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind(resolution)
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if case_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(ExternalExitLots {
        cleared,
        kept: strict_venue_balance,
        case_id: Some(*case_id),
    })
}

/// The same correction before any SELL arrives: zero the tracked lots of a
/// token whose tokens are already gone, so a later leader exit is the
/// ordinary "no tracked virtual lot" rejection instead of tripping the fuse.
pub async fn clear_external_exit_lot(
    pool: &SqlitePool,
    account_id: i64,
    token_id: &str,
    strict_venue_balance: Decimal,
) -> Result<ExternalExitLots, PersistentError> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let cleared = clear_external_exit_lots(
        &mut tx,
        account_id,
        token_id,
        strict_venue_balance,
        None,
        &now,
    )
    .await?;
    tx.commit().await.map_err(db_err)?;
    Ok(ExternalExitLots {
        cleared,
        kept: strict_venue_balance,
        case_id: None,
    })
}
