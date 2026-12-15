//! Operator recovery for lots whose tokens left the account outside the
//! engine (EXEC-34).

use super::*;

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
