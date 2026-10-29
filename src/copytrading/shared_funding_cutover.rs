//! Installation and replay of an evidence-bound cash generation. No position writes.
use super::*;
use std::collections::BTreeSet;

pub(super) async fn install(
    conn: &mut SqliteConnection,
    proof: &VerifiedReconciliation,
    epoch: i64,
) -> Result<(), String> {
    let request = proof.request();
    let members = proof
        .cash_members()
        .ok_or("cash cutover lacks verified classifications")?;
    let ids: BTreeSet<_> = request.obligations.iter().map(|o| o.attempt_id).collect();
    if members.len() != ids.len()
        || members
            .iter()
            .map(|m| m.attempt_id)
            .collect::<BTreeSet<_>>()
            != ids
    {
        return Err("cash cutover does not cover the captured inventory".into());
    }
    // Keep exact settlement identities across all epochs, including fee evidence.
    for settlement in proof.settlements() {
        if !ids.contains(&settlement.attempt_id) {
            return Err("foreign cash settlement".into());
        }
        let raw = serde_json::to_string(settlement).map_err(|e| e.to_string())?;
        let old:Option<(i64,String)>=sqlx::query_as("SELECT attempt_id,proof_json FROM shared_funding_settlements WHERE chain_id=? AND transaction_hash=? AND log_index=?")
            .bind(request.binding.chain_id as i64).bind(&settlement.transaction_hash).bind(settlement.log_index as i64).fetch_optional(&mut *conn).await.map_err(db)?;
        if let Some((id, prior)) = old {
            if id != settlement.attempt_id || prior != raw {
                return Err("global cash settlement changed".into());
            }
        } else {
            sqlx::query("INSERT INTO shared_funding_settlements VALUES(?,?,?,?,?,?)")
                .bind(request.binding.chain_id as i64)
                .bind(&settlement.transaction_hash)
                .bind(settlement.log_index as i64)
                .bind(request.account_id)
                .bind(settlement.attempt_id)
                .bind(raw)
                .execute(&mut *conn)
                .await
                .map_err(db)?;
        }
    }
    for member in members {
        let obligation = request
            .obligations
            .iter()
            .find(|o| o.attempt_id == member.attempt_id)
            .ok_or("missing cutover obligation")?;
        let retained = decimal(&member.retained)?;
        decimal(&member.covered_qty)?;
        decimal(&member.covered_principal)?;
        let prior: Option<(String, String)> = sqlx::query_as(
            "SELECT observed_qty,observed_principal FROM funding_cash_members WHERE attempt_id=?",
        )
        .bind(member.attempt_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
        if member.included
            && prior.as_ref().is_some_and(|(qty, principal)| {
                decimal(qty).map_or(true, |n| {
                    n > decimal(&member.covered_qty).unwrap_or_default()
                }) || decimal(principal).map_or(true, |n| {
                    n > decimal(&member.covered_principal).unwrap_or_default()
                })
            })
        {
            return Err("cash coverage does not include the late receipt observation".into());
        }
        let observed_qty = prior
            .as_ref()
            .map(|p| decimal(&p.0))
            .transpose()?
            .unwrap_or_default()
            .max(decimal(&member.covered_qty)?);
        let observed_principal = prior
            .as_ref()
            .map(|p| decimal(&p.1))
            .transpose()?
            .unwrap_or_default()
            .max(decimal(&member.covered_principal)?);
        let owner = members
            .iter()
            .find(|m| m.attempt_id == member.owner_attempt_id)
            .ok_or("missing cutover owner")?;
        if !member.included
            && obligation.envelope.side == "BUY"
            && decimal(&owner.retained)? < observed_principal
        {
            return Err("retained cash is below the observed responsibility".into());
        }
        if owner.owner_attempt_id != owner.attempt_id
            || (member.included && retained != Decimal::ZERO)
            || (member.attempt_id != member.owner_attempt_id && retained != Decimal::ZERO)
        {
            return Err("invalid cutover cash owner".into());
        }
        sqlx::query("INSERT INTO funding_cash_members(attempt_id,owner_attempt_id,account_id,epoch,included,retained,covered_qty,covered_principal,observed_qty,observed_principal) VALUES(?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(attempt_id) DO UPDATE SET owner_attempt_id=excluded.owner_attempt_id,epoch=excluded.epoch,included=excluded.included,retained=excluded.retained,covered_qty=excluded.covered_qty,covered_principal=excluded.covered_principal,observed_qty=excluded.observed_qty,observed_principal=excluded.observed_principal,dirty=0")
            .bind(member.attempt_id).bind(member.owner_attempt_id).bind(request.account_id).bind(epoch).bind(i64::from(member.included)).bind(&member.retained)
            .bind(&member.covered_qty).bind(&member.covered_principal).bind(observed_qty.to_string()).bind(observed_principal.to_string()).execute(&mut *conn).await.map_err(db)?;
        // Replaced by this attempt's covered watermark or retained cash member,
        // never by a blanket historical retirement or an age cutoff.
        sqlx::query("INSERT INTO shared_funding_receipts(attempt_id,intent_id,account_id,epoch,filled_qty,debit,pending_credit,retired) VALUES(?,?,?,?,?,'0','0',1)
            ON CONFLICT(attempt_id) DO UPDATE SET retired=1")
            .bind(member.attempt_id).bind(obligation.intent_id).bind(request.account_id).bind(epoch).bind(&member.covered_qty).execute(&mut *conn).await.map_err(db)?;
        sqlx::query("UPDATE post_only_cancel_holds SET amount='0',retired=1 WHERE account_id=? AND attempt_id=?")
            .bind(request.account_id).bind(member.attempt_id).execute(&mut *conn).await.map_err(db)?;
    }
    let intents: BTreeSet<_> = request.obligations.iter().map(|o| o.intent_id).collect();
    for intent in intents {
        let uncovered:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM order_attempts a LEFT JOIN shared_funding_receipts r ON r.attempt_id=a.id WHERE a.intent_id=? AND a.status!='rejected' AND COALESCE(r.retired,0)=0)")
            .bind(intent).fetch_one(&mut *conn).await.map_err(db)?;
        if uncovered {
            return Err("intent contains an uncovered funding attempt".into());
        }
        sqlx::query("UPDATE shared_funding_holds SET amount='0',phase='retired' WHERE account_id=? AND intent_id=?")
            .bind(request.account_id).bind(intent).execute(&mut *conn).await.map_err(db)?;
    }
    // Any unrelated hold remains in the availability calculation.
    let baseline = proof.balance()?;
    sqlx::query("INSERT INTO shared_funding_epochs(account_id,epoch,block_number,block_hash,baseline,proof_json) VALUES(?,?,?,?,?,?)")
        .bind(request.account_id).bind(epoch).bind(proof.anchor().number as i64).bind(&proof.anchor().hash).bind(baseline.to_string())
        .bind(serde_json::to_string(proof).map_err(|e|e.to_string())?).execute(&mut *conn).await.map_err(db)?;
    sqlx::query("UPDATE shared_funding_accounts SET cash_cutover=1,epoch=?,revision=revision+1,gate='ready',operator_maintenance=0,reason='verified cash cutover',baseline=?,health_until_ms=?,process_session=? WHERE account_id=?")
        .bind(epoch).bind(baseline.to_string()).bind(proof.verified_at_ms()+30_000).bind(process_session()).bind(request.account_id).execute(conn).await.map_err(db)?;
    Ok(())
}

pub(super) async fn observe_receipt(
    conn: &mut SqliteConnection,
    account: i64,
    attempt: i64,
    receipt: &OrderReceipt,
) -> Result<bool, String> {
    let row = sqlx::query("SELECT * FROM funding_cash_members WHERE attempt_id=? AND account_id=?")
        .bind(attempt)
        .bind(account)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
    let Some(row) = row else {
        return Ok(false);
    };
    let qty = receipt.filled_qty();
    let principal = receipt.executed_principal().unwrap_or(Decimal::ZERO);
    let old_qty = decimal(&row.get::<String, _>("observed_qty"))?;
    let old_principal = decimal(&row.get::<String, _>("observed_principal"))?;
    if qty <= old_qty && principal <= old_principal {
        return Ok(true);
    }
    // Preserve the new observation for refresh. Never charge the whole old
    // cumulative receipt again or release a retained obligation on a callback.
    sqlx::query("UPDATE funding_cash_members SET observed_qty=?,observed_principal=?,dirty=1 WHERE attempt_id=?")
        .bind(qty.max(old_qty).to_string()).bind(principal.max(old_principal).to_string()).bind(attempt).execute(&mut *conn).await.map_err(db)?;
    invalidate_with_conn(
        conn,
        account,
        "new receipt fact across cash cutover; refresh required",
    )
    .await?;
    Ok(true)
}
