//! One locked, evidence-backed operator action. Never accepts a caller-supplied zero verdict.
use super::gtd_chain_scan::ChainScan;
use chrono::{Duration, Utc};
use polycopy_engine::{
    copytrading::{
        require_gtd_expiry_settled, resolve_chain_proven_gtd_no_fill, PersistentError,
        PreparedOrderEnvelope, GTD_SETTLEMENT_MARGIN_MINUTES,
    },
    venue::{
        gtd_chain_evidence::ScanRequest, intl_clob::OutcomeTokenId,
        intl_clob_exec::IntlClobCopyAdapter, trade_history_recovery::TradeHistoryWindow,
    },
};
use sqlx::SqlitePool;
use std::str::FromStr;

fn refuse(message: impl Into<String>) -> PersistentError {
    PersistentError::Config(message.into())
}

pub async fn run(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
) -> Result<(), PersistentError> {
    type AttemptIdentity = (
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
    );
    let row: Option<AttemptIdentity> = sqlx::query_as(
        "SELECT ci.status, oa.status, ci.token_id, a.funder_address, oa.envelope_json, \
         oa.venue_order_id, oa.submission_started_at, oa.accounted_filled_qty, ci.side \
         FROM order_attempts oa JOIN copy_intents ci ON ci.id=oa.intent_id \
         JOIN accounts a ON a.id=ci.account_id WHERE oa.id=? AND ci.account_id=?",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| PersistentError::Database(e.to_string()))?;
    let (
        intent_status,
        attempt_status,
        token,
        funder,
        raw,
        order_id,
        submitted_raw,
        accounted,
        side,
    ) = row.ok_or(PersistentError::UnresolvedRecovery)?;
    let envelope: PreparedOrderEnvelope =
        serde_json::from_str(&raw).map_err(|_| PersistentError::UnresolvedRecovery)?;
    if intent_status != "needs_reconcile"
        || attempt_status != "uncertain"
        || side != "BUY"
        || envelope.token_id != token
        || envelope.order_type != "GTD"
        || !envelope.post_only
        || envelope.expected_taker_order_id != order_id
        || accounted.parse::<rust_decimal::Decimal>().ok() != Some(rust_decimal::Decimal::ZERO)
    {
        return Err(PersistentError::UnresolvedRecovery);
    }
    // One shared rule, also enforced inside the recovered-fill transaction.
    let expires_raw = envelope
        .expires_at
        .clone()
        .ok_or_else(|| refuse("GTD has no signed expiry"))?;
    let (submitted, expires) =
        require_gtd_expiry_settled(envelope.expires_at.as_deref(), &submitted_raw, Utc::now())
            .map_err(|error| refuse(error.to_string()))?;
    let settled = expires
        .checked_add_signed(Duration::minutes(GTD_SETTLEMENT_MARGIN_MINUTES))
        .ok_or_else(|| refuse("invalid expiry margin"))?;
    let adapter = IntlClobCopyAdapter::from_env()
        .await
        .map_err(|_| refuse("authenticated CLOB setup failed"))?;
    adapter.verify_account_identity(pool, account_id).await?;
    let token_id =
        OutcomeTokenId::from_str(&token).map_err(|_| refuse("invalid persisted token"))?;
    let scan = ChainScan::prepare(&adapter, &envelope, &funder, submitted, settled).await?;
    let signed_exchange = &scan.signed_exchange;
    let proof = scan
        .rpc
        .prove_zero(ScanRequest {
            order_hash: &order_id,
            maker: &funder,
            token: &token,
            start: scan.first,
            end: scan.end,
            submitted,
            settled,
        })
        .await
        .map_err(refuse)?;
    let window = TradeHistoryWindow::new(scan.start_time, settled + Duration::seconds(1))
        .map_err(|_| refuse("invalid authenticated CLOB window"))?;
    // Do not use a matcher that skips unknown roles/statuses or incompatible
    // prices to establish absence. Any exact hash in the complete unfiltered
    // authenticated stream conflicts with a no-fill decision.
    let trades = adapter
        .read_adapter()
        .trades_between_unfiltered(&token_id, window.after(), window.before())
        .await
        .map_err(|_| refuse("authenticated CLOB history unavailable or incomplete"))?;
    if trades.iter().any(|trade| {
        trade.taker_order_id.eq_ignore_ascii_case(&order_id)
            || trade
                .maker_orders
                .iter()
                .any(|fill| fill.order_id.eq_ignore_ascii_case(&order_id))
    }) {
        return Err(refuse(
            "authenticated CLOB contains exact order hash; no-fill forbidden",
        ));
    }
    // The proof is private to the RPC module; only its completed scan can
    // construct one. Recheck persisted identity and status under BEGIN IMMEDIATE.
    let case_id = resolve_chain_proven_gtd_no_fill(
        pool,
        account_id,
        attempt_id,
        &submitted_raw,
        &expires_raw,
        &proof,
    )
    .await?;
    println!("GTD chain-proven no-fill: account_id={account_id} attempt_id={attempt_id} case_id={case_id} signed_exchange={signed_exchange}; reservation and linked cases closed atomically; fuse NOT cleared");
    Ok(())
}
