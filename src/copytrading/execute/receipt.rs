use super::*;

pub(super) async fn record_attempt(
    pool: &SqlitePool,
    decision: &SizedDecision,
    attempt_number: i64,
    receipt: &OrderReceipt,
) -> Result<i64, ExecuteError> {
    let envelope_json = format!(
        "{{\"token_id\":\"{}\",\"side\":\"{}\",\"qty\":\"{}\",\"limit_price\":\"{}\"}}",
        decision.token_id,
        decision.side.as_str(),
        decision.qty,
        decision.limit_price
    );
    sqlx::query_scalar(
        "INSERT INTO order_attempts \
         (intent_id, attempt_number, envelope_json, status, requested_qty, accepted_qty, \
          filled_qty, remaining_qty) \
         VALUES (?, ?, ?, 'finalized', ?, ?, ?, ?) RETURNING id",
    )
    .bind(decision.intent_id)
    .bind(attempt_number)
    .bind(envelope_json)
    .bind(receipt.requested_qty().to_string())
    .bind(receipt.accepted_qty().to_string())
    .bind(receipt.filled_qty().to_string())
    .bind(receipt.remaining_qty().to_string())
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))
}

/// Applies only the *newly confirmed* fill delta to `position_lots`,
/// updates `accounted_filled_qty`, releases the reservation, and finalizes
/// the intent and attempt in one short transaction. Idempotent: replaying the same
/// receipt (including after a crash between the external response and this
/// commit) leaves the lot unchanged on the second pass, because the delta
/// is computed against the already-accounted amount, not applied blindly.
pub async fn finalize_receipt(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
) -> Result<(), ExecuteError> {
    finalize_receipt_transaction(pool, intent_id, attempt_id, receipt, None, false).await
}

pub(crate) async fn finalize_gtd_receipt(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
    settlement: &crate::venue::types::GtdSettlement,
) -> Result<(), ExecuteError> {
    finalize_receipt_transaction(
        pool,
        intent_id,
        attempt_id,
        receipt,
        Some(settlement),
        false,
    )
    .await
}

pub(super) async fn finalize_receipt_transaction(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
    gtd_settlement: Option<&crate::venue::types::GtdSettlement>,
    fail_before_commit: bool,
) -> Result<(), ExecuteError> {
    let started = std::time::Instant::now();
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;

    let acquired = std::time::Instant::now();
    if let Some(settlement) = gtd_settlement {
        finalize_gtd_receipt_with_conn(&mut tx, intent_id, attempt_id, receipt, settlement).await?;
    } else {
        finalize_receipt_with_conn(&mut tx, intent_id, attempt_id, receipt).await?;
    }

    let updated = sqlx::query(
        "UPDATE order_attempts SET status = 'finalized', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND intent_id = ? AND status IN ('accepted', 'finalized', 'submitting', 'uncertain')",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if updated.rows_affected() != 1 {
        return Err(ExecuteError::Database(
            "attempt cannot be finalized from its current state".to_owned(),
        ));
    }
    crate::copytrading::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    if fail_before_commit {
        return Err(ExecuteError::Database(
            "injected pre-commit failure".to_owned(),
        ));
    }

    let committing = std::time::Instant::now();
    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    crate::venue::telemetry::record(
        "settlement_commit",
        started.elapsed(),
        &[
            ("attempt_id", attempt_id as u128),
            ("db_wait_us", acquired.duration_since(started).as_micros()),
            (
                "db_apply_us",
                committing.duration_since(acquired).as_micros(),
            ),
            ("db_commit_us", committing.elapsed().as_micros()),
        ],
    );
    Ok(())
}

/// Transaction-aware variant used by operator recovery so restoring a budget
/// reservation, applying the confirmed lot delta, finalizing the attempt, and
/// closing its case can commit together.
/// Pool-scoped finalization used by operator recovery and by the idempotent
/// replay path: one receipt may be applied any number of times, and only the
/// first application has an effect.
pub async fn finalize_receipt_replay(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
) -> Result<(), ExecuteError> {
    finalize_receipt_transaction(pool, intent_id, attempt_id, receipt, None, false).await
}

pub(crate) async fn finalize_receipt_with_conn(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
) -> Result<(), ExecuteError> {
    if !crate::copytrading::feedback::verify_settled_quantity(
        conn,
        attempt_id,
        receipt.filled_qty(),
        receipt.remaining_qty() == Decimal::ZERO,
    )
    .await
    .map_err(ExecuteError::Database)?
    {
        return Err(ExecuteError::SettlementPending);
    }
    record_confirmed_receipt(conn, intent_id, attempt_id, receipt, true).await
}

pub(crate) async fn finalize_gtd_receipt_with_conn(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
    settlement: &crate::venue::types::GtdSettlement,
) -> Result<(), ExecuteError> {
    if !crate::copytrading::feedback::verify_gtd_members(
        conn,
        attempt_id,
        receipt.filled_qty(),
        settlement,
    )
    .await
    .map_err(ExecuteError::Database)?
    {
        return Err(ExecuteError::SettlementPending);
    }
    record_confirmed_receipt(conn, intent_id, attempt_id, receipt, true).await
}

pub(crate) async fn record_confirmed_receipt(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
    terminal: bool,
) -> Result<(), ExecuteError> {
    crate::copytrading::feedback::record_with_conn(
        conn,
        intent_id,
        attempt_id,
        if terminal {
            "settlement"
        } else {
            "user_ws_confirmed"
        },
        crate::copytrading::feedback::Feedback {
            execution: if !terminal || receipt.remaining_qty() > Decimal::ZERO {
                crate::copytrading::feedback::ExecutionState::Matched
            } else {
                crate::copytrading::feedback::ExecutionState::Closed
            },
            matched_qty: Some(receipt.filled_qty()),
            confirmed_qty: Some(receipt.filled_qty()),
            principal: receipt.executed_principal(),
        },
    )
    .await
    .map_err(ExecuteError::Database)?;

    let row: (i64, i64, String, String, String) = sqlx::query_as(
        "SELECT ci.account_id, ci.leader_id, ci.token_id, ci.side, oa.accounted_filled_qty FROM copy_intents ci JOIN order_attempts oa ON oa.id = ? AND oa.intent_id=ci.id WHERE ci.id = ?",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let (account_id, leader_id, token_id, side, accounted_so_far) = row;
    crate::copytrading::shared_funding::apply_receipt_with_conn(
        conn, intent_id, attempt_id, receipt,
    )
    .await
    .map_err(ExecuteError::Database)?;
    let side = Side::from_str(&side).ok_or(ExecuteError::InvalidSide)?;
    let accounted_so_far: Decimal = accounted_so_far
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("order_attempts.accounted_filled_qty"))?;

    let delta = (receipt.filled_qty() - accounted_so_far).max(Decimal::ZERO);
    let new_accounted = accounted_so_far + delta;

    // FUND-10: the durable pending spend of this receipt is written in the
    // very same transaction as the receipt accounting and the reservation
    // transition. A repeated receipt adds nothing, so it creates no second
    // debit, and the amount stays held until an authenticated exact-trade
    // confirmation and a later venue snapshot retire it.
    crate::copytrading::venue_cash_cache::record_receipt_spend_with_conn(
        conn,
        intent_id,
        attempt_id,
        receipt,
        accounted_so_far,
    )
    .await
    .map_err(ExecuteError::Database)?;

    if delta > Decimal::ZERO {
        let lot_delta = match side {
            Side::Buy => delta,
            Side::Sell => -delta,
        };
        // SQLite has no native decimal arithmetic, so the += happens in
        // Rust: read the current lot (if any) within this same short
        // transaction, then write the exact computed sum back.
        let current_qty: Option<String> = sqlx::query_scalar(
            "SELECT qty FROM position_lots WHERE account_id = ? AND leader_id = ? AND token_id = ?",
        )
        .bind(account_id)
        .bind(leader_id)
        .bind(&token_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
        let current_qty: Decimal = match current_qty {
            Some(qty) => qty
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("position_lots.qty"))?,
            None => Decimal::ZERO,
        };
        let new_qty = current_qty + lot_delta;

        sqlx::query(
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) \
             VALUES (?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) \
             ON CONFLICT(account_id, leader_id, token_id) DO UPDATE SET \
             qty = excluded.qty, updated_at = excluded.updated_at",
        )
        .bind(account_id)
        .bind(leader_id)
        .bind(&token_id)
        .bind(new_qty.to_string())
        .execute(&mut *conn)
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    }

    sqlx::query(
        "UPDATE order_attempts SET accounted_filled_qty = ?, receipt_json = ? WHERE id = ?",
    )
    .bind(new_accounted.to_string())
    .bind(format!(
        "{{\"requested\":\"{}\",\"accepted\":\"{}\",\"filled\":\"{}\",\"remaining\":\"{}\"}}",
        receipt.requested_qty(),
        receipt.accepted_qty(),
        receipt.filled_qty(),
        receipt.remaining_qty()
    ))
    .bind(attempt_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    // A confirmed member is accountable even while the rest of its order is
    // unknown. Keep the original intent/budget reservation until terminal proof.
    if !terminal {
        sqlx::query(
            "UPDATE order_attempts SET updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?",
        )
        .bind(attempt_id)
        .execute(&mut *conn)
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
        return Ok(());
    }

    // Preserve actual principal plus taker fees in the rolling budget.
    type ReceiptFeePolicyRow = (Option<String>, Option<i64>, String);
    let fee_policy: ReceiptFeePolicyRow = sqlx::query_as(
        "SELECT i.taker_fee_rate, i.taker_fee_exponent, COALESCE(json_extract(a.envelope_json, '$.order_type'), '') \
         FROM copy_intents i JOIN order_attempts a ON a.intent_id = i.id WHERE i.id = ? AND a.id = ?"
    ).bind(intent_id).bind(attempt_id).fetch_one(&mut *conn).await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if let (Some(rate), Some(exponent), "FAK") = (fee_policy.0, fee_policy.1, fee_policy.2.as_str())
    {
        let principal = receipt
            .executed_principal()
            .ok_or(ExecuteError::InvalidDecimal(
                "FAK receipt actual principal unavailable",
            ))?;
        let fees = crate::venue::fees::TakerFees {
            rate: rate
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("taker_fee_rate"))?,
            exponent: exponent
                .try_into()
                .map_err(|_| ExecuteError::InvalidDecimal("taker_fee_exponent"))?,
        };
        let fee = if receipt.filled_qty() == Decimal::ZERO {
            Decimal::ZERO
        } else {
            fees.fee(receipt.filled_qty(), principal / receipt.filled_qty())
                .map_err(ExecuteError::InvalidDecimal)?
        };
        sqlx::query("UPDATE persistent_budget_reservations SET amount_usdc = ? WHERE order_attempt_id = ? AND state = 'reserved'")
            .bind((principal + fee).normalize().to_string()).bind(attempt_id).execute(&mut *conn).await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
    }
    let intent_status = if receipt.remaining_qty() > Decimal::ZERO && delta > Decimal::ZERO {
        "partially_filled"
    } else {
        "completed"
    };
    sqlx::query(
        "UPDATE copy_intents SET status = ?, reserved_qty = '0', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ? AND NOT EXISTS (SELECT 1 FROM order_attempts newer WHERE newer.intent_id=copy_intents.id AND newer.id>?) AND NOT EXISTS (SELECT 1 FROM post_only_repricing p WHERE p.intent_id=copy_intents.id AND p.phase='ready' AND p.cancel_attempt_id=?) AND NOT EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.intent_id=copy_intents.id AND c.fak_attempt_id=?)",
    )
    .bind(intent_status)
    .bind(intent_id)
    .bind(attempt_id)
    .bind(attempt_id)
    .bind(attempt_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    Ok(())
}
