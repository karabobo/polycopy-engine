use super::*;

/// The settlement margin a GTD must clear before any recovery path may treat
/// its history as final.
pub const GTD_SETTLEMENT_MARGIN_MINUTES: i64 = 30;

pub(super) fn parse_gtd_time(raw: &str) -> Result<DateTime<Utc>, PersistentError> {
    DateTime::parse_from_rfc3339(raw)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|_| PersistentError::Config("missing or invalid persisted GTD time".to_owned()))
}

/// The one expiry rule for a settled GTD order.
///
/// The recovered-fill path and the chain no-fill command both call this so the
/// two rules cannot drift apart. A GTD can still fill until its signed expiry,
/// so before the settlement margin a fill discovered now cannot be the last
/// one: shares that arrive afterwards would never be accounted and the
/// reservation would understate the spend. Refusing here is what keeps that
/// error class out of the ledger.
pub fn require_gtd_expiry_settled(
    envelope_expires_at: Option<&str>,
    submission_started_at: &str,
    now: DateTime<Utc>,
) -> Result<(DateTime<Utc>, DateTime<Utc>), PersistentError> {
    let expires = parse_gtd_time(
        envelope_expires_at
            .ok_or_else(|| PersistentError::Config("GTD has no signed expiry".to_owned()))?,
    )?;
    let submitted = parse_gtd_time(submission_started_at)?;
    let settled = expires
        .checked_add_signed(chrono::Duration::minutes(GTD_SETTLEMENT_MARGIN_MINUTES))
        .ok_or_else(|| PersistentError::Config("invalid expiry margin".to_owned()))?;
    if submitted > expires || now < settled {
        return Err(PersistentError::Config(
            "GTD expiry plus settlement margin has not elapsed".to_owned(),
        ));
    }
    Ok((submitted, expires))
}

/// Read-only application of the same rule `recovered-fill` enforces inside its
/// transaction, so the command can refuse with a clear message before it
/// performs any authenticated history lookup. A non-GTD envelope is unaffected.
pub async fn require_recovered_fill_expiry_settled(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
) -> Result<(), PersistentError> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT oa.envelope_json, oa.submission_started_at FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ?",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;
    let Some((envelope_json, submission_started_at)) = row else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    let envelope: crate::copytrading::reconcile::PreparedOrderEnvelope =
        serde_json::from_str(&envelope_json).map_err(|_| PersistentError::UnresolvedRecovery)?;
    if envelope.order_type != "GTD" {
        return Ok(());
    }
    let submitted = submission_started_at.as_deref().ok_or_else(|| {
        PersistentError::Config("GTD attempt has no recorded submission time".to_owned())
    })?;
    require_gtd_expiry_settled(envelope.expires_at.as_deref(), submitted, Utc::now()).map(|_| ())
}

/// Accounts a venue fill that was misclassified as a local pre-boundary
/// failure. The caller must have just completed a strict authenticated
/// trade-history lookup that recovered this attempt's exact envelope and
/// filled quantity. This never submits an order.
pub async fn restore_reservation_and_finalize_recovered_fill(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    filled_qty: Decimal,
    maker_notional_usdc: Decimal,
) -> Result<i64, PersistentError> {
    restore_reservation_and_finalize_recovered_fill_with_members(
        pool,
        account_id,
        attempt_id,
        filled_qty,
        maker_notional_usdc,
        None,
    )
    .await
}

/// [`restore_reservation_and_finalize_recovered_fill`] with the exact REST
/// trade members `(trade_id, shares)` behind `filled_qty`.
///
/// Inside the same transaction that accounts the fill, the durable WS
/// feedback for the attempt is checked with the automated path's rules:
/// with members (GTD), every WS trade member must appear in REST with the
/// same identity and quantity (`verify_gtd_members`); without members, the
/// WS quantity floor and failure/conflict identity checks still apply
/// (`verify_settled_quantity`). Equal share totals with different trade IDs
/// therefore refuse rather than close the case.
pub async fn restore_reservation_and_finalize_recovered_fill_with_members(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    filled_qty: Decimal,
    maker_notional_usdc: Decimal,
    rest_members: Option<&[(String, Decimal)]>,
) -> Result<i64, PersistentError> {
    if filled_qty <= Decimal::ZERO || maker_notional_usdc <= Decimal::ZERO {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<i64, PersistentError> = async {
        let row: Option<(i64, String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT ci.id, ci.status, oa.status, oa.envelope_json, oa.submission_started_at \
             FROM order_attempts oa \
             JOIN copy_intents ci ON ci.id = oa.intent_id \
             WHERE oa.id = ? AND ci.account_id = ?",
        )
        .bind(attempt_id)
        .bind(account_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some((intent_id, intent_status, attempt_status, envelope_json, submission_started_at)) =
            row
        else {
            eprintln!("recovered-fill recovery failed: attempt/account row was not found");
            return Err(PersistentError::UnresolvedRecovery);
        };
        if intent_status != "needs_reconcile" || attempt_status != "uncertain" {
            eprintln!("recovered-fill recovery failed: intent or attempt is no longer recoverable");
            return Err(PersistentError::UnresolvedRecovery);
        }
        let envelope: crate::copytrading::reconcile::PreparedOrderEnvelope =
            serde_json::from_str(&envelope_json).map_err(|error| {
                eprintln!("recovered-fill recovery failed: persisted envelope is invalid: {error}");
                PersistentError::UnresolvedRecovery
            })?;
        // This function owns the transaction, so the expiry rule is enforced
        // here rather than only at the command's edge: a future caller cannot
        // finalize a GTD from history while it can still fill.
        if envelope.order_type == "GTD" {
            let submitted = submission_started_at.as_deref().ok_or_else(|| {
                eprintln!(
                    "recovered-fill recovery failed: GTD attempt has no recorded submission time"
                );
                PersistentError::UnresolvedRecovery
            })?;
            require_gtd_expiry_settled(envelope.expires_at.as_deref(), submitted, Utc::now())
                .map_err(|error| {
                    eprintln!("recovered-fill recovery failed: {error}");
                    PersistentError::UnresolvedRecovery
                })?;
        }
        let receipt = if envelope.order_type == "GTD" {
            let requested = envelope.size.parse().map_err(|_| PersistentError::UnresolvedRecovery)?;
            crate::venue::OrderReceipt::from_expired_gtd_shares(requested, filled_qty)
                .map_err(|_| PersistentError::UnresolvedRecovery)?
        } else {
            crate::venue::intl_clob_exec::receipt_from_submitted_envelope(
                &envelope,
                if envelope.side == "BUY" { maker_notional_usdc } else { filled_qty },
                filled_qty,
            ).map_err(|error| {
                eprintln!("recovered-fill recovery failed: recovered receipt is invalid: {error}");
                PersistentError::UnresolvedRecovery
            })?
        };
        if receipt.filled_qty() != filled_qty {
            eprintln!("recovered-fill recovery failed: recovered receipt fill disagrees with strict history");
            return Err(PersistentError::UnresolvedRecovery);
        }
        if let Some(members) = rest_members {
            let total = members
                .iter()
                .try_fold(Decimal::ZERO, |sum, (_, qty)| sum.checked_add(*qty))
                .ok_or(PersistentError::UnresolvedRecovery)?;
            if total != filled_qty || members.iter().any(|(id, qty)| id.is_empty() || *qty <= Decimal::ZERO) {
                eprintln!("recovered-fill recovery failed: REST trade members do not add up to the recovered fill");
                return Err(PersistentError::UnresolvedRecovery);
            }
        }
        let feedback = match rest_members {
            Some(members) => {
                crate::copytrading::user_feedback::verify_gtd_members(
                    &mut conn,
                    attempt_id,
                    filled_qty,
                    &crate::venue::types::GtdSettlement::ConfirmedMembers(members.to_vec()),
                )
                .await
            }
            None => {
                crate::copytrading::user_feedback::verify_settled_quantity(&mut conn, attempt_id, filled_qty, true)
                    .await
            }
        };
        match feedback {
            Ok(true) => {}
            Ok(false) => {
                eprintln!("recovered-fill recovery failed: durable WS trade feedback conflicts with the REST trade members (trade identity, quantity or failure); case left open");
                return Err(PersistentError::UnresolvedRecovery);
            }
            Err(error) => {
                eprintln!("recovered-fill recovery failed: could not verify durable WS trade feedback: {error}");
                return Err(PersistentError::UnresolvedRecovery);
            }
        }

        let cases: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, case_type FROM reconciliation_cases WHERE account_id = ? AND intent_id = ? \
             AND order_attempt_id = ? AND resolved_at IS NULL \
             AND case_type IN ('local_submission_failure', 'unknown_submission', 'strict_query_failure') \
             ORDER BY id",
        )
        .bind(account_id)
        .bind(intent_id)
        .bind(attempt_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let primary: Vec<i64> = cases.iter().filter(|(_, kind)| kind != "strict_query_failure")
            .map(|(id, _)| *id).collect();
        let strict: Vec<i64> = cases.iter().filter(|(_, kind)| kind == "strict_query_failure")
            .map(|(id, _)| *id).collect();
        if primary.len() > 1 || strict.len() > 1 || (primary.is_empty() && strict.is_empty()) {
            return Err(PersistentError::UnresolvedRecovery);
        }
        let case_id = primary.first().or_else(|| strict.first()).expect("checked nonempty");

        let restored = sqlx::query(
            "UPDATE persistent_budget_reservations \
             SET amount_usdc = ?, state = 'reserved', release_reason = NULL, released_at = NULL \
             WHERE order_attempt_id = ? AND account_id = ? \
               AND state IN ('released_pre_boundary', 'reserved')",
        )
        .bind(maker_notional_usdc.to_string())
        .bind(attempt_id)
        .bind(account_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if restored.rows_affected() != 1 {
            eprintln!("recovered-fill recovery failed: reservation was not restorable");
            return Err(PersistentError::UnresolvedRecovery);
        }
        // Keep lot accounting, the attempt terminal record, and case closure
        // inside this same IMMEDIATE transaction. A crash can therefore leave
        // either the original uncertain state or the complete recovered state,
        // never a restored budget without its matching virtual lot.
        if let Err(error) = finalize_receipt_with_conn(&mut conn, intent_id, attempt_id, &receipt).await {
            eprintln!("recovered-fill recovery failed while applying receipt: {error}");
            return Err(PersistentError::Database(error.to_string()));
        }
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let attempt = sqlx::query(
            "UPDATE order_attempts SET status = 'finalized', filled_qty = ?, \
             accepted_qty = ?, remaining_qty = ?, failure_detail = NULL, \
             updated_at = ? WHERE id = ? AND status = 'uncertain'",
        )
        .bind(receipt.filled_qty().to_string())
        .bind(receipt.accepted_qty().to_string())
        .bind(receipt.remaining_qty().to_string())
        .bind(&now)
        .bind(attempt_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if attempt.rows_affected() != 1 {
            eprintln!("recovered-fill recovery failed: uncertain attempt did not finalize");
            return Err(PersistentError::UnresolvedRecovery);
        }
        let resolution = format!(
            "operator accounted recovered venue fill: {} shares; maker USDC principal {}; exact-envelope trade-history lookup",
            receipt.filled_qty(), maker_notional_usdc
        );
        let case = sqlx::query(
            "UPDATE reconciliation_cases SET resolved_at = ?, resolution = ? \
             WHERE id = ? AND resolved_at IS NULL",
        )
        .bind(&now)
        .bind(&resolution)
        .bind(*case_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if case.rows_affected() != 1 {
            eprintln!("recovered-fill recovery failed: reconciliation case did not close");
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

    match result {
        Ok(case_id) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
            Ok(case_id)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(error)
        }
    }
}
