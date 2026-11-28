use super::*;
use crate::venue::funding_evidence::{Anchor, CashObligation};
use std::{collections::BTreeMap, str::FromStr};

pub async fn enroll(
    pool: &SqlitePool,
    account_id: i64,
    binding: &FundingBinding,
) -> Result<(), String> {
    if binding.chain_id != 137 || binding.history_start_block == 0 {
        return Err("invalid funding chain/history boundary".into());
    }
    for address in [&binding.signer, &binding.holder, &binding.collateral] {
        alloy::primitives::Address::from_str(address).map_err(|_| "invalid funding address")?;
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    verify_binding(&mut tx, account_id, binding).await?;
    let raw = serde_json::to_string(binding).map_err(|_| "cannot encode funding binding")?;
    let old: Option<String> =
        sqlx::query_scalar("SELECT binding_json FROM shared_funding_accounts WHERE account_id=?")
            .bind(account_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;
    if let Some(old) = old {
        if old != raw {
            return Err("funding identity cannot change while an account ledger exists".into());
        }
    } else {
        sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json) VALUES(?,'maintenance','initial evidence audit required',?)")
            .bind(account_id).bind(raw).execute(&mut *tx).await.map_err(db)?;
    }
    tx.commit().await.map_err(db)
}

async fn verify_binding(
    conn: &mut SqliteConnection,
    account_id: i64,
    binding: &FundingBinding,
) -> Result<(), String> {
    let (signer, funder, kind): (String, Option<String>, String) = sqlx::query_as(
        "SELECT signing_address,funder_address,signature_type FROM accounts WHERE id=?",
    )
    .bind(account_id)
    .fetch_one(conn)
    .await
    .map_err(db)?;
    if !signer.eq_ignore_ascii_case(&binding.signer)
        || !funder
            .as_deref()
            .unwrap_or(&signer)
            .eq_ignore_ascii_case(&binding.holder)
        || kind != binding.signature_type
    {
        return Err("funding binding differs from ledger account".into());
    }
    Ok(())
}

pub async fn capture_reconciliation(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<ReconciliationRequest, String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let request = capture(&mut tx, account_id).await?;
    tx.commit().await.map_err(db)?;
    Ok(request)
}

/// Read-only form of [`capture_reconciliation`] for the operator's dry run.
/// No write transaction is taken, so this works on an `open_read_only`
/// connection and cannot migrate or mutate the database.
pub async fn capture_reconciliation_read_only(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<ReconciliationRequest, String> {
    let mut tx = pool.begin().await.map_err(db)?;
    let request = capture(&mut tx, account_id).await?;
    tx.commit().await.map_err(db)?;
    Ok(request)
}

pub async fn capture_cash_cutover(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<ReconciliationRequest, String> {
    let mut tx = pool.begin().await.map_err(db)?;
    let request = capture_mode(&mut tx, account_id, true).await?;
    tx.commit().await.map_err(db)?;
    Ok(request)
}
pub(crate) async fn capture(
    conn: &mut SqliteConnection,
    account_id: i64,
) -> Result<ReconciliationRequest, String> {
    capture_mode(conn, account_id, false).await
}
async fn capture_mode(
    conn: &mut SqliteConnection,
    account_id: i64,
    requested_cutover: bool,
) -> Result<ReconciliationRequest, String> {
    let row = sqlx::query("SELECT * FROM shared_funding_accounts WHERE account_id=?")
        .bind(account_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db)?;
    if row.get::<String, _>("gate") == "ready" {
        return Err("request funding maintenance before reconciliation".into());
    }
    let cash_cutover = requested_cutover || row.get::<i64, _>("cash_cutover") != 0;
    let binding: FundingBinding = serde_json::from_str(&row.get::<String, _>("binding_json"))
        .map_err(|_| "invalid persisted funding binding")?;
    verify_binding(conn, account_id, &binding).await?;
    let unsafe_work:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM copy_intents WHERE account_id=? AND status IN ('in_progress','needs_reconcile'))
        OR EXISTS(SELECT 1 FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE i.account_id=? AND a.status NOT IN ('rejected','finalized'))
        OR EXISTS(SELECT 1 FROM reconciliation_cases WHERE account_id=? AND resolved_at IS NULL)
        OR EXISTS(SELECT 1 FROM persistent_execution_fuse WHERE account_id=?)")
        .bind(account_id).bind(account_id).bind(account_id).bind(account_id).fetch_one(&mut *conn).await.map_err(db)?;
    if unsafe_work {
        return Err("funding account is not quiescent or has independent safety gates".into());
    }
    let rejected: Vec<String> = sqlx::query_scalar("SELECT a.accounted_filled_qty FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE i.account_id=? AND a.status='rejected'")
        .bind(account_id).fetch_all(&mut *conn).await.map_err(db)?;
    for qty in rejected {
        if decimal(&qty)? != Decimal::ZERO {
            return Err(
                "rejected historical attempt has accounted shares; reconciliation required".into(),
            );
        }
    }
    let epoch: i64 = row.get("epoch");
    let late:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shared_funding_receipts WHERE account_id=? AND retired=0 AND epoch<?)")
        .bind(account_id).bind(epoch).fetch_one(&mut *conn).await.map_err(db)?;
    let previous_anchor = if epoch == 0 || (late && !cash_cutover) {
        None
    } else {
        let raw: String = sqlx::query_scalar(
            "SELECT proof_json FROM shared_funding_epochs WHERE account_id=? AND epoch=?",
        )
        .bind(account_id)
        .bind(epoch)
        .fetch_one(&mut *conn)
        .await
        .map_err(db)?;
        let proof: serde_json::Value =
            serde_json::from_str(&raw).map_err(|_| "invalid previous funding proof")?;
        Some(
            serde_json::from_value::<Anchor>(proof["anchor"].clone())
                .map_err(|_| "missing previous funding anchor")?,
        )
    };
    let rows = sqlx::query(
        "SELECT a.id,a.intent_id,a.envelope_json,a.accounted_filled_qty,a.submission_started_at,
        COALESCE(r.debit,'0') AS debit FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id
        LEFT JOIN shared_funding_receipts r ON r.attempt_id=a.id
        WHERE i.account_id=? AND a.status='finalized' AND (COALESCE(r.retired,0)=0 OR EXISTS(SELECT 1 FROM funding_cash_members m WHERE m.attempt_id=a.id AND (m.included=0 OR m.dirty=1))) ORDER BY a.id",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db)?;
    let mut obligations = Vec::new();
    for row in rows {
        let envelope: crate::venue::execution_contract::PreparedOrderEnvelope =
            serde_json::from_str(&row.get::<String, _>("envelope_json"))
                .map_err(|_| "invalid persisted funding envelope")?;
        let submitted = row
            .get::<Option<String>, _>("submission_started_at")
            .ok_or("finalized funding attempt lacks submission time")?;
        let submitted_ms = chrono::DateTime::parse_from_rfc3339(&submitted)
            .map_err(|_| "invalid funding submission time")?
            .timestamp_millis();
        let mature_after_ms = if envelope.order_type == "GTD" {
            chrono::DateTime::parse_from_rfc3339(
                envelope
                    .expires_at
                    .as_deref()
                    .ok_or("missing signed GTD expiry")?,
            )
            .map_err(|_| "invalid signed expiry")?
            .timestamp_millis()
            .checked_add(crate::copytrading::persistent::GTD_SETTLEMENT_MARGIN_MINUTES * 60_000)
            .ok_or("expiry overflow")?
        } else if envelope.order_type == "FAK" {
            if decimal(&row.get::<String, _>("accounted_filled_qty"))? == Decimal::ZERO {
                // A zero receipt is not chain absence at submission time.
                // Cover asynchronous settlement with the existing recovery
                // margin before choosing the independently finalized endpoint.
                submitted_ms
                    .checked_add(
                        crate::copytrading::persistent::GTD_SETTLEMENT_MARGIN_MINUTES * 60_000,
                    )
                    .ok_or("FAK settlement boundary overflow")?
            } else {
                submitted_ms
            }
        } else {
            return Err("unsupported funding TIF".into());
        };
        obligations.push(CashObligation {
            attempt_id: row.get("id"),
            intent_id: row.get("intent_id"),
            envelope,
            filled_qty: row.get("accounted_filled_qty"),
            debit: row.get("debit"),
            submitted_ms,
            mature_after_ms,
        });
    }
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT token_id,qty FROM position_lots WHERE account_id=? ORDER BY token_id,leader_id",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db)?;
    let mut totals: BTreeMap<String, Decimal> = BTreeMap::new();
    for (token, qty) in rows {
        let total = totals.entry(token).or_default();
        *total = total
            .checked_add(decimal(&qty)?)
            .ok_or("position sum overflow")?;
    }
    let mut cutover_fees = BTreeMap::new();
    if cash_cutover {
        totals.clear();
        type FeeSnapshot = (i64, Option<String>, Option<i64>, Option<String>);
        let fees: Vec<FeeSnapshot> = sqlx::query_as(
            "SELECT a.id,i.taker_fee_rate,i.taker_fee_exponent,i.tick_size FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE i.account_id=?")
            .bind(account_id).fetch_all(&mut *conn).await.map_err(db)?;
        for (id, rate, exponent, tick) in fees {
            if let (Some(rate), Some(exponent), Some(tick)) = (rate, exponent, tick) {
                cutover_fees.insert(
                    id,
                    (
                        rate,
                        u32::try_from(exponent).map_err(|_| "invalid fee exponent")?,
                        tick,
                    ),
                );
            }
        }
    }
    Ok(ReconciliationRequest {
        cash_cutover,
        cutover_fees,
        account_id,
        epoch,
        revision: row.get("revision"),
        binding,
        previous_anchor,
        obligations,
        inventory_digest: inventory_digest(conn, account_id).await?,
        tracked_positions: totals
            .into_iter()
            .map(|(k, v)| (k, v.to_string()))
            .collect(),
    })
}

// Progress and final adoption bind all persisted responsibilities, including
// records without shared-funding receipts. Revision alone is not the inventory.
async fn inventory_digest(conn: &mut SqliteConnection, account: i64) -> Result<String, String> {
    let queries = [
        "SELECT json_object('id',intent_id,'epoch',epoch,'amount',amount,'phase',phase) FROM shared_funding_holds WHERE account_id=? ORDER BY intent_id",
        "SELECT json_object('id',attempt_id,'intent',intent_id,'amount',amount,'retired',retired) FROM post_only_cancel_holds WHERE account_id=? ORDER BY attempt_id",
        "SELECT json_object('id',attempt_id,'intent',intent_id,'epoch',epoch,'qty',filled_qty,'debit',debit,'credit',pending_credit,'retired',retired) FROM shared_funding_receipts WHERE account_id=? ORDER BY attempt_id",
        "SELECT json_object('id',a.id,'intent',a.intent_id,'status',a.status,'envelope',a.envelope_json,'qty',a.accounted_filled_qty,'submitted',a.submission_started_at,'intent_status',i.status,'rate',i.taker_fee_rate,'exponent',i.taker_fee_exponent,'tick',i.tick_size) FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE i.account_id=? ORDER BY a.id",
        "SELECT json_object('token',token_id,'leader',leader_id,'qty',qty) FROM position_lots WHERE account_id=? ORDER BY token_id,leader_id",
        "SELECT json_object('baseline',baseline,'gate',gate,'maintenance',operator_maintenance,'cash_cutover',cash_cutover) FROM shared_funding_accounts WHERE account_id=?",
    ];
    let members: Vec<String> = sqlx::query_scalar("SELECT json_object('attempt',attempt_id,'owner',owner_attempt_id,'epoch',epoch,'included',included,'retained',retained,'qty',covered_qty,'principal',covered_principal,'observed_qty',observed_qty,'observed_principal',observed_principal,'dirty',dirty) FROM funding_cash_members WHERE account_id=? ORDER BY attempt_id")
        .bind(account).fetch_all(&mut *conn).await.map_err(db)?;
    let mut inventory: Vec<Vec<String>> = Vec::new();
    for query in queries {
        inventory.push(
            sqlx::query_scalar(query)
                .bind(account)
                .fetch_all(&mut *conn)
                .await
                .map_err(db)?,
        );
    }
    inventory.push(members);
    let raw = serde_json::to_vec(&inventory).map_err(|_| "cannot encode funding inventory")?;
    Ok(format!("{:x}", alloy::primitives::keccak256(raw)))
}

pub async fn apply_reconciliation_evidence(
    pool: &SqlitePool,
    proof: &VerifiedReconciliation,
) -> Result<(), String> {
    apply_transaction(pool, proof, false).await
}

pub(super) async fn apply_transaction(
    pool: &SqlitePool,
    proof: &VerifiedReconciliation,
    fail_before_commit: bool,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp_millis();
    if !(0..=10_000).contains(&(now - proof.verified_at_ms())) {
        return Err("funding evidence is stale".into());
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    require_fresh_proof(proof)?;
    let fresh = capture_mode(
        &mut tx,
        proof.request().account_id,
        proof.request().cash_cutover,
    )
    .await?;
    if &fresh != proof.request() {
        return Err("funding epoch/revision/obligations changed during audit".into());
    }
    let baseline = proof.balance()?;
    let epoch = fresh.epoch.checked_add(1).ok_or("funding epoch overflow")?;
    if fresh
        .previous_anchor
        .as_ref()
        .is_some_and(|old| proof.anchor().number < old.number)
    {
        return Err("funding anchor regressed".into());
    }
    if fresh.cash_cutover {
        super::cash_cutover::install(&mut tx, proof, epoch).await?;
        if fail_before_commit {
            return Err("injected funding cutover commit failure".into());
        }
        require_fresh_proof(proof)?;
        return tx.commit().await.map_err(db);
    }
    for settlement in proof.settlements() {
        let encoded =
            serde_json::to_string(settlement).map_err(|_| "cannot encode settlement proof")?;
        let old:Option<(i64,String)>=sqlx::query_as("SELECT attempt_id,proof_json FROM shared_funding_settlements WHERE chain_id=? AND transaction_hash=? AND log_index=?")
            .bind(fresh.binding.chain_id as i64).bind(&settlement.transaction_hash).bind(settlement.log_index as i64).fetch_optional(&mut *tx).await.map_err(db)?;
        if let Some((attempt, raw)) = old {
            if attempt != settlement.attempt_id || raw != encoded {
                return Err("global settlement identity changed".into());
            }
        } else {
            sqlx::query("INSERT INTO shared_funding_settlements(chain_id,transaction_hash,log_index,account_id,attempt_id,proof_json) VALUES(?,?,?,?,?,?)")
                .bind(fresh.binding.chain_id as i64).bind(&settlement.transaction_hash).bind(settlement.log_index as i64)
                .bind(fresh.account_id).bind(settlement.attempt_id).bind(encoded).execute(&mut *tx).await.map_err(db)?;
        }
    }
    for obligation in &fresh.obligations {
        let mut shares = Decimal::ZERO;
        let mut principal = Decimal::ZERO;
        for settlement in proof
            .settlements()
            .iter()
            .filter(|s| s.attempt_id == obligation.attempt_id)
        {
            shares = shares
                .checked_add(decimal(&settlement.shares)?)
                .ok_or("settlement sum overflow")?;
            principal = principal
                .checked_add(decimal(&settlement.principal)?)
                .ok_or("settlement sum overflow")?;
        }
        if shares != decimal(&obligation.filled_qty)?
            || (shares == Decimal::ZERO && !proof.proves_zero(obligation.attempt_id))
            || (decimal(&obligation.debit)? != Decimal::ZERO
                && decimal(&obligation.debit)? != principal)
        {
            return Err("funding proof does not exactly cover each accounted obligation".into());
        }
        sqlx::query("INSERT INTO shared_funding_receipts(attempt_id,intent_id,account_id,epoch,filled_qty,debit,pending_credit,retired) VALUES(?,?,?,?,?,?,?,1)
            ON CONFLICT(attempt_id) DO UPDATE SET filled_qty=excluded.filled_qty,
                debit=excluded.debit,pending_credit=excluded.pending_credit,retired=1")
            .bind(obligation.attempt_id).bind(obligation.intent_id).bind(fresh.account_id).bind(fresh.epoch).bind(&obligation.filled_qty)
            .bind(if obligation.envelope.side=="BUY" {principal.to_string()} else {"0".into()})
            .bind(if obligation.envelope.side=="SELL" {principal.to_string()} else {"0".into()}).execute(&mut *tx).await.map_err(db)?;
    }
    // Rejected attempts can only contain zero accounting. Never hide a
    // contradictory receipt just because the order was later called rejected.
    let leftovers:Vec<(String,String,String)>=sqlx::query_as("SELECT filled_qty,debit,pending_credit FROM shared_funding_receipts WHERE account_id=? AND retired=0")
        .bind(fresh.account_id).fetch_all(&mut *tx).await.map_err(db)?;
    for (qty, debit, credit) in leftovers {
        if decimal(&qty)? != Decimal::ZERO
            || decimal(&debit)? != Decimal::ZERO
            || decimal(&credit)? != Decimal::ZERO
        {
            return Err("uncovered funding receipt remains".into());
        }
    }
    sqlx::query("UPDATE shared_funding_receipts SET retired=1 WHERE account_id=?")
        .bind(fresh.account_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    sqlx::query("UPDATE shared_funding_holds SET amount='0',phase='retired' WHERE account_id=?")
        .bind(fresh.account_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    sqlx::query("UPDATE post_only_cancel_holds SET amount='0',retired=1 WHERE account_id=?")
        .bind(fresh.account_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    sqlx::query("INSERT INTO shared_funding_epochs(account_id,epoch,block_number,block_hash,baseline,proof_json) VALUES(?,?,?,?,?,?)")
        .bind(fresh.account_id).bind(epoch).bind(proof.anchor().number as i64).bind(&proof.anchor().hash).bind(baseline.to_string())
        .bind(serde_json::to_string(proof).map_err(|_|"cannot encode funding proof")?).execute(&mut *tx).await.map_err(db)?;
    sqlx::query("UPDATE shared_funding_accounts SET epoch=?,revision=revision+1,gate='ready',operator_maintenance=0,reason='verified quiescent rebase',baseline=?,health_until_ms=?,process_session=? WHERE account_id=?")
        .bind(epoch).bind(baseline.to_string()).bind(proof.verified_at_ms()+30_000).bind(process_session()).bind(fresh.account_id).execute(&mut *tx).await.map_err(db)?;
    if fail_before_commit {
        return Err("injected funding rebase commit failure".into());
    }
    require_fresh_proof(proof)?;
    tx.commit().await.map_err(db)
}

fn require_fresh_proof(proof: &VerifiedReconciliation) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp_millis();
    if !(0..=10_000).contains(&(now - proof.verified_at_ms()))
        || !(0..=120_000).contains(&(now - proof.anchor().timestamp_ms))
    {
        return Err("funding evidence is stale after waiting for the writer".into());
    }
    Ok(())
}
