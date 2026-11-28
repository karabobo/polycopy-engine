//! Account-wide funding authority, shared by execution strategies and lanes.
//! All `_with_conn` operations belong to their caller's write transaction.

use crate::copytrading::attempt_eligibility;
use crate::venue::funding_evidence::{
    FundingBinding, ReconciliationRequest, VerifiedReconciliation,
};
use crate::venue::OrderReceipt;
use rust_decimal::Decimal;
use sqlx::{Row, SqliteConnection, SqlitePool};

fn db(error: sqlx::Error) -> String {
    format!("shared funding database: {error}")
}
fn decimal(value: &str) -> Result<Decimal, String> {
    let value: Decimal = value.parse().map_err(|_| "invalid funding decimal")?;
    if value < Decimal::ZERO {
        return Err("negative funding amount".into());
    }
    Ok(value)
}
/// The current process's funding session identity.
///
/// The ledger records it, so a restart or a second engine cannot keep using
/// another process's health lease. It is synthetic (pid plus a start
/// timestamp), never a credential.
pub fn process_session() -> &'static str {
    static SESSION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    SESSION.get_or_init(|| {
        format!(
            "{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        )
    })
}
pub const ADMISSION_CLOSED: &str =
    "shared funding admission closed: maintenance, reconciliation or stale health";
/// True when the account has opted into the shared-funding ledger. An absent
/// row keeps the venue-authoritative admission path unchanged.
pub async fn is_enrolled(pool: &SqlitePool, account_id: i64) -> Result<bool, String> {
    let enrolled: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM shared_funding_accounts WHERE account_id=?)",
    )
    .bind(account_id)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    Ok(enrolled != 0)
}

pub async fn admission_open(pool: &SqlitePool, account_id: i64) -> Result<bool, String> {
    let row:Option<(String,i64,String)>=sqlx::query_as("SELECT gate,health_until_ms,process_session FROM shared_funding_accounts WHERE account_id=?")
        .bind(account_id).fetch_optional(pool).await.map_err(db)?;
    Ok(row.is_none_or(|(gate, until, session)| {
        gate == "ready"
            && until > chrono::Utc::now().timestamp_millis()
            && session == process_session()
    }))
}
async fn revise(conn: &mut SqliteConnection, account_id: i64) -> Result<(), String> {
    sqlx::query("UPDATE shared_funding_accounts SET revision=revision+1 WHERE account_id=?")
        .bind(account_id)
        .execute(conn)
        .await
        .map_err(db)?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub struct Availability {
    pub epoch: i64,
    pub revision: i64,
    pub baseline: Decimal,
    pub debit: Decimal,
    pub held: Decimal,
    pub available: Decimal,
}

#[path = "shared_funding_cutover.rs"]
mod cash_cutover;
/// Enroll only while the engine lock is held. Enrollment closes admission;
/// it cannot establish a spendable baseline.
#[path = "shared_funding_reconcile.rs"]
mod reconciliation;
pub(crate) use reconciliation::capture as capture_reconciliation_with_conn;
pub use reconciliation::{
    apply_reconciliation_evidence, capture_cash_cutover, capture_reconciliation,
    capture_reconciliation_read_only, enroll,
};
pub async fn capture_health(
    pool: &SqlitePool,
    account: i64,
) -> Result<Option<crate::venue::funding_evidence::HealthRequest>, String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let result = health_request(&mut tx, account, HealthAccess::Trading).await?;
    tx.commit().await.map_err(db)?;
    Ok(result)
}

/// Read-only form of [`capture_health`] for the operator's dry run. It takes
/// a consistent read transaction and performs no mutation. Unlike trading
/// renewal, diagnostics may inspect another process's ledger or an expired
/// lease; this never transfers session ownership or authorizes renewal.
pub async fn capture_health_read_only(
    pool: &SqlitePool,
    account: i64,
) -> Result<Option<crate::venue::funding_evidence::HealthRequest>, String> {
    let mut tx = pool.begin().await.map_err(db)?;
    let request = health_request(&mut tx, account, HealthAccess::Diagnostic).await?;
    tx.commit().await.map_err(db)?;
    Ok(request)
}

enum HealthAccess {
    Trading,
    Diagnostic,
}

async fn health_request(
    conn: &mut SqliteConnection,
    account: i64,
    access: HealthAccess,
) -> Result<Option<crate::venue::funding_evidence::HealthRequest>, String> {
    let row = sqlx::query("SELECT * FROM shared_funding_accounts WHERE account_id=?")
        .bind(account)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.get::<String, _>("gate") != "ready" {
        return Ok(None);
    }
    let view = match access {
        HealthAccess::Trading => {
            available_with_conn(conn, account, None, chrono::Utc::now().timestamp_millis())
                .await?
                .ok_or("missing funding account")?
        }
        HealthAccess::Diagnostic => availability_snapshot(conn, account, None, &row).await?,
    };
    let binding = serde_json::from_str(&row.get::<String, _>("binding_json"))
        .map_err(|_| "invalid health binding")?;
    let raw: String = sqlx::query_scalar(
        "SELECT proof_json FROM shared_funding_epochs WHERE account_id=? AND epoch=?",
    )
    .bind(account)
    .bind(view.epoch)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    let proof: serde_json::Value =
        serde_json::from_str(&raw).map_err(|_| "invalid health anchor")?;
    let anchor =
        serde_json::from_value(proof["anchor"].clone()).map_err(|_| "missing health anchor")?;
    Ok(Some(crate::venue::funding_evidence::HealthRequest {
        account_id: account,
        epoch: view.epoch,
        revision: view.revision,
        binding,
        anchor,
        minimum_balance: if row.get::<i64, _>("cash_cutover") != 0 {
            (view.baseline - view.debit).max(Decimal::ZERO).to_string()
        } else {
            view.available.to_string()
        },
        required_allowance: view.baseline.to_string(),
    }))
}
pub async fn apply_health(
    pool: &SqlitePool,
    proof: &crate::venue::funding_evidence::VerifiedHealth,
) -> Result<bool, String> {
    if !(0..=10_000).contains(&(chrono::Utc::now().timestamp_millis() - proof.verified_at_ms())) {
        return Ok(false);
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let Some(fresh) =
        health_request(&mut tx, proof.request().account_id, HealthAccess::Trading).await?
    else {
        return Ok(false);
    };
    let observed = proof.request();
    // Reservations and receipts may advance revision during RPC reads. A
    // verified higher cash floor still covers a lower current requirement.
    if fresh.epoch != observed.epoch
        || fresh.binding != observed.binding
        || fresh.anchor != observed.anchor
        || decimal(&fresh.minimum_balance)? > decimal(&observed.minimum_balance)?
        || decimal(&fresh.required_allowance)? > decimal(&observed.required_allowance)?
    {
        return Ok(false);
    }
    sqlx::query("UPDATE shared_funding_accounts SET health_until_ms=?,revision=revision+1 WHERE account_id=?")
        .bind(proof.verified_at_ms()+30_000).bind(proof.request().account_id).execute(&mut *tx).await.map_err(db)?;
    tx.commit().await.map_err(db)?;
    Ok(true)
}

pub async fn available_with_conn(
    conn: &mut SqliteConnection,
    account_id: i64,
    exclude_intent: Option<i64>,
    now_ms: i64,
) -> Result<Option<Availability>, String> {
    let Some(row) = sqlx::query("SELECT * FROM shared_funding_accounts WHERE account_id=?")
        .bind(account_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?
    else {
        return Ok(None);
    };
    if row.get::<String, _>("gate") != "ready"
        || row.get::<i64, _>("health_until_ms") <= now_ms
        || row.get::<String, _>("process_session") != process_session()
    {
        return Err(ADMISSION_CLOSED.into());
    }
    Ok(Some(
        availability_snapshot(conn, account_id, exclude_intent, &row).await?,
    ))
}

// Ledger arithmetic only. Callers granting authority must separately enforce
// the trading process, gate and health lease; diagnostics do not grant it.
async fn availability_snapshot(
    conn: &mut SqliteConnection,
    account_id: i64,
    exclude_intent: Option<i64>,
    row: &sqlx::sqlite::SqliteRow,
) -> Result<Availability, String> {
    let baseline = decimal(&row.get::<String, _>("baseline"))?;
    let epoch = row.get("epoch");
    let mut debit = Decimal::ZERO;
    let mut held = Decimal::ZERO;
    let debits: Vec<String> = sqlx::query_scalar(
        "SELECT debit FROM shared_funding_receipts WHERE account_id=? AND retired=0",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db)?;
    for value in debits {
        debit = debit
            .checked_add(decimal(&value)?)
            .ok_or("funding debit overflow")?;
    }
    let holds: Vec<String> = sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE account_id=? AND phase NOT IN ('released','retired') AND intent_id IS NOT ?")
        .bind(account_id).bind(exclude_intent).fetch_all(&mut *conn).await.map_err(db)?;
    for value in holds {
        held = held
            .checked_add(decimal(&value)?)
            .ok_or("funding hold overflow")?;
    }
    let cancelled: Vec<String> = sqlx::query_scalar(
        "SELECT amount FROM post_only_cancel_holds WHERE account_id=? AND retired=0",
    )
    .bind(account_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db)?;
    for amount in cancelled {
        held = held
            .checked_add(decimal(&amount)?)
            .ok_or("cancel hold overflow")?;
    }
    let retained: Vec<String> = sqlx::query_scalar("SELECT retained FROM funding_cash_members WHERE account_id=? AND attempt_id=owner_attempt_id")
        .bind(account_id).fetch_all(&mut *conn).await.map_err(db)?;
    for amount in retained {
        held = held
            .checked_add(decimal(&amount)?)
            .ok_or("cutover hold overflow")?;
    }
    Ok(Availability {
        epoch,
        revision: row.get("revision"),
        baseline,
        debit,
        held,
        available: (baseline - debit - held).max(Decimal::ZERO),
    })
}

pub async fn reserve_decision_with_conn(
    conn: &mut SqliteConnection,
    intent_id: i64,
    amount: Decimal,
    now_ms: i64,
) -> Result<(), String> {
    let row = sqlx::query(
        "SELECT account_id,side,status,decision_deadline_at FROM copy_intents WHERE id=?",
    )
    .bind(intent_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    let account_id = row.get("account_id");
    let Some(view) = available_with_conn(conn, account_id, Some(intent_id), now_ms).await? else {
        return Ok(());
    };
    if amount < Decimal::ZERO
        || amount.normalize().scale() > 6
        || amount > Decimal::from(1_000_000_000_000u64)
    {
        return Err("invalid funding reservation amount".into());
    }
    let now = chrono::DateTime::from_timestamp_millis(now_ms).ok_or("invalid funding time")?;
    if row.get::<String, _>("status") != "in_progress"
        || !attempt_eligibility::deadline_open(conn, intent_id, now).await?
    {
        return Err("funding decision is not active or has expired".into());
    }
    if row.get::<String, _>("side") == "SELL" && amount != Decimal::ZERO {
        return Err("SELL cannot reserve collateral principal".into());
    }
    let old: Option<(String, i64)> =
        sqlx::query_as("SELECT phase,epoch FROM shared_funding_holds WHERE intent_id=?")
            .bind(intent_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db)?;
    if old.is_some_and(|(phase, epoch)| phase != "reserved" || epoch != view.epoch) {
        return Err("cannot resize a submitted or old-epoch obligation".into());
    }
    if amount > view.available {
        return Err("shared funding insufficient available collateral".into());
    }
    sqlx::query("INSERT INTO shared_funding_holds(intent_id,account_id,epoch,amount,phase) VALUES(?,?,?,?,'reserved')
        ON CONFLICT(intent_id) DO UPDATE SET amount=excluded.amount")
        .bind(intent_id).bind(account_id).bind(view.epoch).bind(amount.to_string()).execute(&mut *conn).await.map_err(db)?;
    revise(conn, account_id).await
}

/// Known design limit (P2, documented rather than fixed): the predecessor
/// checks below (`waiting_at_submit`, the post-only cancel watermark and the
/// continuation guard) run inside the submission-marker transaction, but the
/// venue POST happens after that transaction commits. A same-token
/// predecessor FAILED / conflict report that is durably enqueued in that gap
/// is not seen by this check and the successor is still sent. No check made
/// before an HTTP call can close this window -- a report landing 1 ms after
/// the POST has the same effect -- so the guarantee that matters is the
/// after-the-fact one: predecessor failure evidence is reconciled on the
/// predecessor's own attempt and blocks further same-token work through
/// `execution_dependencies`. The window can be narrowed (re-run
/// `waiting_at_submit` read-only immediately before the POST), but must not
/// be relied on as an exclusion.
pub async fn mark_submitting_with_conn(
    conn: &mut SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    now_ms: i64,
) -> Result<(), String> {
    if super::execution_dependencies::waiting_at_submit(conn, intent_id).await? {
        return Err(super::execution_dependencies::WAIT.into());
    }
    if attempt_eligibility::conflicting_canceled_attempt(conn, intent_id)
        .await?
        .is_some()
    {
        return Err(attempt_eligibility::REPLACEMENT_CONFLICT.into());
    }
    if !attempt_eligibility::zero_still_valid(conn, intent_id).await? {
        return Err(attempt_eligibility::CONTINUATION_CONFLICT.into());
    }
    let account_id: i64 = sqlx::query_scalar("SELECT account_id FROM copy_intents WHERE id=?")
        .bind(intent_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db)?;
    let Some(view) = available_with_conn(conn, account_id, None, now_ms).await? else {
        return Ok(());
    };
    let attempt: (i64, String) =
        sqlx::query_as("SELECT intent_id,status FROM order_attempts WHERE id=?")
            .bind(attempt_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db)?;
    if attempt.0 != intent_id {
        return Err("funding attempt/intent mismatch".into());
    }
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM shared_funding_receipts WHERE attempt_id=?)",
    )
    .bind(attempt_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    // Replaying the marker never creates a second cash obligation. It is
    // not permission to resubmit: the order-attempt state machine owns that.
    if exists {
        return Ok(());
    }
    let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shared_funding_holds h JOIN copy_intents i ON i.id=h.intent_id
        WHERE h.intent_id=? AND h.account_id=? AND h.epoch=? AND h.phase='reserved' AND i.status='in_progress')")
        .bind(intent_id).bind(account_id).bind(view.epoch).fetch_one(&mut *conn).await.map_err(db)?;
    if !valid || attempt.1 != "prepared" {
        return Err("funding submit requires the reserved decision and prepared attempt".into());
    }
    sqlx::query("UPDATE shared_funding_holds SET phase='submitting' WHERE intent_id=?")
        .bind(intent_id)
        .execute(&mut *conn)
        .await
        .map_err(db)?;
    sqlx::query("INSERT INTO shared_funding_receipts(attempt_id,intent_id,account_id,epoch,filled_qty,debit,pending_credit)
        VALUES(?,?,?,?,'0','0','0')")
        .bind(attempt_id).bind(intent_id).bind(account_id).bind(view.epoch).execute(&mut *conn).await.map_err(db)?;
    revise(conn, account_id).await
}

pub async fn apply_receipt_with_conn(
    conn: &mut SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
) -> Result<(), String> {
    let identity: (i64,String) = sqlx::query_as("SELECT i.account_id,i.side FROM copy_intents i JOIN order_attempts a ON a.intent_id=i.id WHERE i.id=? AND a.id=?")
        .bind(intent_id).bind(attempt_id).fetch_one(&mut *conn).await.map_err(db)?;
    let account_id = identity.0;
    let enabled: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM shared_funding_accounts WHERE account_id=?)",
    )
    .bind(account_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    if !enabled {
        return Ok(());
    }
    if cash_cutover::observe_receipt(conn, account_id, attempt_id, receipt).await? {
        return Ok(());
    }
    let row =
        sqlx::query("SELECT * FROM shared_funding_receipts WHERE attempt_id=? AND intent_id=?")
            .bind(attempt_id)
            .bind(intent_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db)?;
    let Some(row) = row else {
        // Historical receipts may arrive after enrollment. Preserve the lot
        // accounting while latching admission; never silently ignore them.
        return invalidate_with_conn(conn, account_id, "receipt without funding obligation").await;
    };
    let old_qty = decimal(&row.get::<String, _>("filled_qty"))?;
    let old_debit = decimal(&row.get::<String, _>("debit"))?;
    let old_credit = decimal(&row.get::<String, _>("pending_credit"))?;
    let incoming = receipt.executed_principal().unwrap_or(Decimal::ZERO);
    if receipt.filled_qty() < old_qty {
        return Ok(());
    }
    let debit = if identity.1 == "BUY" {
        old_debit.max(incoming)
    } else {
        old_debit
    };
    let credit = if identity.1 == "SELL" {
        old_credit.max(incoming)
    } else {
        old_credit
    };
    if receipt.filled_qty() == old_qty && debit == old_debit && credit == old_credit {
        return Ok(());
    }
    if row.get::<i64, _>("retired") != 0 {
        invalidate_with_conn(conn, account_id, "new receipt fact after epoch retirement").await?;
        // Keep the evidence globally associated with its original attempt;
        // the next reconciliation must account for this newly uncovered sum.
    }
    let cancelled: Option<String> =
        sqlx::query_scalar("SELECT amount FROM post_only_cancel_holds WHERE attempt_id=?")
            .bind(attempt_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db)?;
    if cancelled.is_some() {
        invalidate_with_conn(
            conn,
            account_id,
            "new receipt fact after cancellation confirmation",
        )
        .await?;
    }
    let held: String = if let Some(amount) = &cancelled {
        amount.clone()
    } else {
        sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?")
            .bind(intent_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db)?
    };
    let held = decimal(&held)?;
    let delta = debit - old_debit;
    if delta > held {
        invalidate_with_conn(conn, account_id, "receipt exceeds funding ceiling").await?;
    }
    sqlx::query("UPDATE shared_funding_receipts SET filled_qty=?,debit=?,pending_credit=?,retired=0 WHERE attempt_id=?")
        .bind(receipt.filled_qty().to_string()).bind(debit.to_string()).bind(credit.to_string()).bind(attempt_id)
        .execute(&mut *conn).await.map_err(db)?;
    if cancelled.is_some() {
        sqlx::query("UPDATE post_only_cancel_holds SET amount=?,retired=0 WHERE attempt_id=?")
            .bind((held - delta).max(Decimal::ZERO).to_string())
            .bind(attempt_id)
            .execute(&mut *conn)
            .await
            .map_err(db)?;
    } else {
        sqlx::query("UPDATE shared_funding_holds SET amount=?,phase=CASE WHEN phase='retired' THEN phase ELSE 'settled' END WHERE intent_id=?")
        .bind((held-delta).max(Decimal::ZERO).to_string()).bind(intent_id).execute(&mut *conn).await.map_err(db)?;
    }
    revise(conn, account_id).await
}

pub async fn begin_maintenance(pool: &SqlitePool, account_id: i64) -> Result<(), String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
    let changed = sqlx::query(
        "UPDATE shared_funding_accounts SET operator_maintenance=1,
        gate=CASE WHEN gate='reconcile' THEN gate ELSE 'maintenance' END,
        revision=revision+1,health_until_ms=0,reason='maintenance requested' WHERE account_id=?",
    )
    .bind(account_id)
    .execute(&mut *tx)
    .await
    .map_err(db)?;
    if changed.rows_affected() != 1 {
        return Err(
            "account is not enrolled in shared funding; use the existing account fuse".into(),
        );
    }
    tx.commit().await.map_err(db)
}

pub async fn recover_after_restart(pool: &SqlitePool) -> Result<(), String> {
    sqlx::query(
        "UPDATE shared_funding_accounts SET gate=CASE WHEN gate='maintenance' THEN gate ELSE 'reconcile' END,revision=revision+1,
        health_until_ms=0,process_session='',reason=CASE WHEN gate='ready' THEN 'restart requires reconciliation' ELSE reason END",
    )
    .execute(pool)
    .await
    .map_err(db)?;
    Ok(())
}

pub async fn invalidate_with_conn(
    conn: &mut SqliteConnection,
    account_id: i64,
    reason: &str,
) -> Result<(), String> {
    sqlx::query("UPDATE shared_funding_accounts SET gate='reconcile',revision=revision+1,health_until_ms=0,reason=? WHERE account_id=?")
        .bind(reason).bind(account_id).execute(conn).await.map_err(db)?;
    Ok(())
}

/// A definitive rejection or proved zero-fill continuation returns the same
/// hold to decision preparation.
/// Unknown submissions never enter this transition, and no cash is minted.
pub async fn rejected_with_conn(
    conn: &mut SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
) -> Result<(), String> {
    let row: Option<(i64,String,String)> = sqlx::query_as("SELECT r.account_id,r.filled_qty,r.debit FROM shared_funding_receipts r
        JOIN order_attempts a ON a.id=r.attempt_id WHERE r.attempt_id=? AND r.intent_id=? AND (a.status='rejected' OR (a.status='finalized' AND EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.fak_attempt_id=a.id)))")
        .bind(attempt_id).bind(intent_id).fetch_optional(&mut *conn).await.map_err(db)?;
    if let Some((account, qty, debit)) = row {
        if decimal(&qty)? != Decimal::ZERO || decimal(&debit)? != Decimal::ZERO {
            return invalidate_with_conn(conn, account, "rejection conflicts with filled receipt")
                .await;
        }
        sqlx::query("UPDATE shared_funding_holds SET phase='reserved' WHERE intent_id=? AND phase='submitting'")
            .bind(intent_id).execute(&mut *conn).await.map_err(db)?;
        revise(conn, account).await?;
    }
    Ok(())
}

/// Only local, never-submitted decisions with no remaining signed attempt
/// are disposable without settlement evidence. Other holds survive for audit.
pub async fn release_unsent_with_conn(
    conn: &mut SqliteConnection,
    intent_id: i64,
) -> Result<(), String> {
    if !attempt_eligibility::zero_still_valid(conn, intent_id).await? {
        return Err(attempt_eligibility::CONTINUATION_CONFLICT.into());
    }
    let account: Option<i64> = sqlx::query_scalar(
        "SELECT account_id FROM shared_funding_holds WHERE intent_id=? AND phase='reserved'
        AND NOT EXISTS(SELECT 1 FROM order_attempts WHERE intent_id=? AND status!='rejected' AND NOT (status='finalized' AND filled_qty='0' AND accounted_filled_qty='0' AND EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.fak_attempt_id=order_attempts.id)))",
    )
    .bind(intent_id)
    .bind(intent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    if let Some(account) = account {
        sqlx::query(
            "UPDATE shared_funding_holds SET phase='released',amount='0' WHERE intent_id=?",
        )
        .bind(intent_id)
        .execute(&mut *conn)
        .await
        .map_err(db)?;
        revise(conn, account).await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "shared_funding_tests.rs"]
mod tests;
