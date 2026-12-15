//! `resolve-external-exit-sell <intent-id> [--apply]` and
//! `clear-external-exit-lot <token-id> [--apply]`: a tracked lot whose tokens
//! were sold or moved outside this engine. Both read the strict venue
//! position first (the same V2-aware read SELL sizing uses) and write only
//! when it is zero or an unsellable dust remainder; neither signs, submits or replays anything.
use polycopy_engine::copytrading::persistent::{
    clear_external_exit_lot, resolve_external_exit_sell_case, ExternalExitLots,
};
use polycopy_engine::copytrading::PersistentError;
use polycopy_engine::venue::intl_clob::{OutcomeTokenId, StrictTokenBalanceReader};
use polycopy_engine::venue::intl_clob_exec::IntlClobCopyAdapter;
use rust_decimal::Decimal;
use sqlx::SqlitePool;
use std::str::FromStr;

const USAGE: &str = "usage: persistent_control resolve-external-exit-sell <intent-id> [--apply] | clear-external-exit-lot <token-id> [--apply]";

fn parse_args() -> Result<(String, bool), PersistentError> {
    let args = std::env::args().skip(2).collect::<Vec<_>>();
    match args.as_slice() {
        [target] => Ok((target.clone(), false)),
        [target, flag] if flag == "--apply" => Ok((target.clone(), true)),
        _ => Err(PersistentError::Config(USAGE.to_owned())),
    }
}

async fn strict_position(
    pool: &SqlitePool,
    account_id: i64,
    token_id: &str,
) -> Result<Decimal, PersistentError> {
    let token = OutcomeTokenId::from_str(token_id)
        .map_err(|_| PersistentError::Config(format!("invalid token id: {token_id}")))?;
    let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
        PersistentError::Config(format!(
            "strict position read could not authenticate: {error}"
        ))
    })?;
    adapter.verify_account_identity(pool, account_id).await?;
    adapter
        .read_adapter()
        .position_for_token_strict(&token)
        .await
        .map_err(|error| {
            PersistentError::Config(format!(
                "strict position read failed; nothing changed: {error}"
            ))
        })
}

async fn tracked_lots(
    pool: &SqlitePool,
    account_id: i64,
    token_id: &str,
) -> Result<Vec<(i64, String)>, PersistentError> {
    sqlx::query_as(
        "SELECT leader_id, qty FROM position_lots WHERE account_id = ? AND token_id = ? ORDER BY leader_id",
    )
    .bind(account_id)
    .bind(token_id)
    .fetch_all(pool)
    .await
    .map_err(|error| PersistentError::Database(error.to_string()))
}

fn report(result: &ExternalExitLots) -> String {
    result
        .cleared
        .iter()
        .map(|(leader, qty)| format!("leader {leader}: {qty} -> {}", result.kept))
        .collect::<Vec<_>>()
        .join(", ")
}

pub async fn resolve_sell(pool: &SqlitePool, account_id: i64) -> Result<(), PersistentError> {
    let (raw, apply) = parse_args()?;
    let intent_id: i64 = raw
        .parse()
        .map_err(|_| PersistentError::Config("invalid intent id".to_owned()))?;
    let token_id: String =
        sqlx::query_scalar("SELECT token_id FROM copy_intents WHERE id = ? AND account_id = ?")
            .bind(intent_id)
            .bind(account_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| PersistentError::Database(error.to_string()))?
            .ok_or_else(|| {
                PersistentError::Config("intent not found for this account".to_owned())
            })?;
    let balance = strict_position(pool, account_id, &token_id).await?;
    let lots = tracked_lots(pool, account_id, &token_id).await?;
    if !apply {
        println!(
            "dry run: intent_id={intent_id} token_id={token_id} strict_venue_position={balance} tracked_lots={lots:?}; only a position of 0, or below the 0.01 minimum order quantity with one tracked lot, can close. Re-run with --apply to write."
        );
        return Ok(());
    }
    let result = resolve_external_exit_sell_case(pool, account_id, intent_id, balance).await?;
    println!(
        "external exit resolved: intent_id={intent_id} case_id={:?} token_id={token_id} strict_venue_position={balance} {}; the intent is rejected and nothing was submitted or replayed. Review status and use persistent_control resume <reason> separately.",
        result.case_id,
        report(&result)
    );
    Ok(())
}

pub async fn clear_lot(pool: &SqlitePool, account_id: i64) -> Result<(), PersistentError> {
    let (token_id, apply) = parse_args()?;
    if token_id.is_empty() || !token_id.bytes().all(|b| b.is_ascii_digit()) {
        return Err(PersistentError::Config(format!(
            "invalid token id: {token_id}"
        )));
    }
    let balance = strict_position(pool, account_id, &token_id).await?;
    let lots = tracked_lots(pool, account_id, &token_id).await?;
    if !apply {
        println!(
            "dry run: token_id={token_id} strict_venue_position={balance} tracked_lots={lots:?}; only a position of 0, or below the 0.01 minimum order quantity with one tracked lot, can clear. Re-run with --apply to write."
        );
        return Ok(());
    }
    let result = clear_external_exit_lot(pool, account_id, &token_id, balance).await?;
    println!(
        "external exit lot cleared: token_id={token_id} strict_venue_position={balance} {}; nothing was submitted.",
        report(&result)
    );
    Ok(())
}
