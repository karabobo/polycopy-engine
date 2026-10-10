//! One locked, evidence-backed operator action that proves a fill and repairs a
//! historical wrong no-fill. It mirrors `reconcile-gtd-chain-no-fill` in
//! reverse: that command proves absence, this one proves presence. Neither
//! signs, submits or cancels an order, and neither touches `position_lots`.
use std::str::FromStr;
use chrono::{Utc, Duration};
use polycopy_engine::{
    copytrading::{PersistentError, PreparedOrderEnvelope, require_gtd_expiry_settled,
        resolve_chain_proven_gtd_historical_fill, GTD_SETTLEMENT_MARGIN_MINUTES},
    venue::{gtd_chain_evidence::{FillScanRequest, Rpc}, gtd_signed_identity::verify_v2_identity,
        intl_clob_exec::IntlClobCopyAdapter},
};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

fn refuse(message: impl Into<String>) -> PersistentError { PersistentError::Config(message.into()) }
fn atomic(value: u128) -> Decimal {
    Decimal::from(value) / Decimal::from(1_000_000u64)
}

pub async fn run(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
    reason: &str,
    apply: bool,
) -> Result<(), PersistentError> {
    if reason.trim().is_empty() {
        return Err(refuse("--reason must not be empty"));
    }
    type AttemptIdentity = (String,String,String,String,String,String,Option<String>,String,String,Option<String>);
    let row: Option<AttemptIdentity> = sqlx::query_as(
        "SELECT ci.status, oa.status, ci.token_id, a.funder_address, oa.envelope_json, \
         oa.venue_order_id, oa.submission_started_at, oa.accounted_filled_qty, ci.side, oa.failure_detail \
         FROM order_attempts oa JOIN copy_intents ci ON ci.id=oa.intent_id \
         JOIN accounts a ON a.id=ci.account_id WHERE oa.id=? AND ci.account_id=?")
        .bind(attempt_id).bind(account_id).fetch_optional(pool).await
        .map_err(|e|PersistentError::Database(e.to_string()))?;
    let (intent_status,attempt_status,token,funder,raw,order_id,submitted_raw,accounted,side,failure_detail)=
        row.ok_or_else(||refuse(format!(
            "attempt {attempt_id} does not exist for this account")))?;
    let envelope: PreparedOrderEnvelope=serde_json::from_str(&raw)
        .map_err(|_|PersistentError::UnresolvedRecovery)?;
    if intent_status!="rejected" || attempt_status!="rejected" || side!="BUY"
        || envelope.token_id!=token || envelope.order_type!="GTD" || !envelope.post_only
        || envelope.expected_taker_order_id!=order_id
        || accounted.parse::<Decimal>().ok()!=Some(Decimal::ZERO)
        || !failure_detail.unwrap_or_default().starts_with("operator confirmed no fill") {
        return Err(refuse(
            "attempt is not a rejected GTD BUY that an operator closed as a no-fill"));
    }
    let submitted_raw=submitted_raw.ok_or_else(||refuse("attempt has no recorded submission time"))?;
    let expires_raw=envelope.expires_at.clone().ok_or_else(||refuse("GTD has no signed expiry"))?;
    // The same shared rule the recovered-fill transaction enforces.
    let (submitted,expires)=require_gtd_expiry_settled(
        envelope.expires_at.as_deref(),&submitted_raw,Utc::now())
        .map_err(|error|refuse(error.to_string()))?;
    let settled=expires.checked_add_signed(Duration::minutes(GTD_SETTLEMENT_MARGIN_MINUTES))
        .ok_or_else(||refuse("invalid expiry margin"))?;
    let limit_price=Decimal::from_str(&envelope.price)
        .map_err(|_|refuse("envelope price is not a decimal"))?;
    let adapter=IntlClobCopyAdapter::from_env().await
        .map_err(|_|refuse("authenticated CLOB setup failed"))?;
    adapter.verify_account_identity(pool, account_id).await?;
    let neg_risk=adapter.client().neg_risk(polymarket_client_sdk_v2::types::U256::from_str(&token)
        .map_err(|_|refuse("invalid token for neg-risk query"))?).await
        .map_err(|_|refuse("neg-risk lookup failed"))?.neg_risk;
    // The signed exchange must be one of the contracts the scan covers; verify
    // this BEFORE treating the collected logs as this order's fills.
    let signed_exchange=verify_v2_identity(&envelope,&funder,neg_risk).map_err(refuse)?;
    let endpoints=std::env::var("POLYCOPY_GTD_CHAIN_RPCS")
        .map_err(|_|refuse("set POLYCOPY_GTD_CHAIN_RPCS to two independent HTTPS endpoints"))?
        .split(',').map(str::trim).map(str::to_owned).collect();
    let rpc=Rpc::new(endpoints).map_err(refuse)?;
    let start_time=submitted.checked_sub_signed(Duration::seconds(1))
        .ok_or_else(||refuse("invalid submission window"))?;
    if start_time.timestamp()<0 {return Err(refuse("submission window precedes chain genesis"));}
    let first=rpc.first_block_at(start_time.timestamp() as u64).await.map_err(refuse)?;
    let end=rpc.first_block_at(settled.timestamp() as u64).await.map_err(refuse)?;
    let proof=rpc.prove_fills(FillScanRequest {
        order_hash:&order_id, maker:&funder, token:&token, start:first, end,
        submitted, settled, limit_price,
    }).await.map_err(refuse)?;

    // Always show what would change, before anything changes.
    println!("DRY RUN — nothing has been written yet.");
    println!("  account_id={account_id} attempt_id={attempt_id} signed_exchange={signed_exchange}");
    println!("  order_hash={order_id} token={token} limit_price={limit_price}");
    for fill in proof.fills() {
        println!("  fill tx={} log_index={} shares={} usdc={}",
            fill.tx_hash, fill.log_index, atomic(fill.shares_atomic), atomic(fill.usdc_atomic));
    }
    println!("  total shares={} usdc={} logs={}", proof.shares(), proof.usdc(), proof.fills().len());
    println!("  evidence: {}", proof.detail());
    println!("  would set: attempt status=finalized; intent status={}; reservation state=reserved amount_usdc={}; position_lots untouched",
        if proof.shares() >= Decimal::from_str(&envelope.size).unwrap_or_default()
            { "completed" } else { "partially_filled" }, proof.usdc());
    if !apply {
        println!("Re-run with --apply to record this correction. No row was changed.");
        return Ok(());
    }
    let case_id=resolve_chain_proven_gtd_historical_fill(
        pool,account_id,attempt_id,reason,&submitted_raw,&expires_raw,&proof).await?;
    println!("historical wrong no-fill corrected: account_id={account_id} attempt_id={attempt_id} case_id={case_id} shares={} usdc={}; position_lots untouched; original cases untouched; fuse NOT cleared",
        proof.shares(), proof.usdc());
    Ok(())
}
