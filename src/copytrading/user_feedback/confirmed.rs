//! Confirmed stream members use the existing cumulative receipt transaction.
//! No venue reads; whole-order completion remains a separate operation.
use super::*;
use crate::copytrading::feedback::confirmed_members::{
    bounded_buy_principal, decimal, fak_ws_terminal,
};
use rust_decimal::RoundingStrategy;

pub(crate) async fn apply_confirmed(
    pool: &SqlitePool,
    account: i64,
    registry: &Arc<ExecutionRegistry>,
) -> Result<u64, String> {
    let intents: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT i.id FROM copy_intents i JOIN order_attempts a ON a.intent_id=i.id \
         WHERE i.account_id=? AND a.status='accepted' AND ( \
         EXISTS(SELECT 1 FROM user_trade_members m WHERE m.attempt_id=a.id AND m.confirmed=1) OR \
         (json_extract(a.envelope_json,'$.order_type')='FAK' AND EXISTS(SELECT 1 FROM user_feedback_inbox u WHERE u.attempt_id=a.id \
         AND json_extract(u.payload_json,'$.event.state') IN ('cancellation','canceled','cancelled')))) ORDER BY i.id",
    )
    .bind(account)
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let mut applied = 0;
    let mut first_error = None;
    for intent in intents {
        let Some(mut owner) = registry.try_claim_intent(intent) else {
            continue;
        };
        // One intent's contradictory member must not stall the others: keep
        // going and report the first failure after the whole pass.
        let result = async {
            // The worker never waits for a guard: a token or market busy
            // with a submit is skipped and booked on a later pass (<=250 ms),
            // so one busy token cannot stall every other token's feedback.
            let booked =
                account_confirmed_owned_with(pool, intent, registry, GuardWait::Skip).await?;
            let closed =
                account_fak_terminal_owned_with(pool, intent, registry, GuardWait::Skip).await?;
            Ok::<bool, String>(booked || closed)
        }
        .await;
        match result {
            Ok(true) => {
                owner.committed();
                applied += 1;
            }
            Ok(false) => {}
            Err(error) => {
                first_error.get_or_insert(format!("intent {intent}: {error}"));
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(applied),
    }
}

/// Reuse the venue terminal classifier and the normal receipt/continuation
/// transaction. Caller owns the intent; this path uses no HTTP query permit.
/// Whether a feedback writer waits for the token/market guards or skips.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GuardWait {
    Block,
    Skip,
}

/// Takes the token guard, then a shared same-market hold (feedback accounting
/// writes only this token's lots). `None` only for `GuardWait::Skip`.
async fn take_guards(
    registry: &ExecutionRegistry,
    account: i64,
    leader: i64,
    token: &str,
    market: &str,
    wait: GuardWait,
) -> Option<(
    tokio::sync::OwnedMutexGuard<()>,
    crate::copytrading::registry::MarketHold,
)> {
    let token_guard = registry.token_guard(account, token);
    match wait {
        GuardWait::Block => {
            let token = token_guard.lock_owned().await;
            let market = registry.lock_market(account, leader, market, false).await;
            Some((token, market))
        }
        GuardWait::Skip => {
            let token = token_guard.try_lock_owned().ok()?;
            let market = registry.try_lock_market(account, leader, market, false)?;
            Some((token, market))
        }
    }
}

pub(crate) async fn account_fak_terminal_owned_with(
    pool: &SqlitePool,
    intent: i64,
    registry: &Arc<ExecutionRegistry>,
    wait: GuardWait,
) -> Result<bool, String> {
    let row:Option<(i64,i64,i64,String,String)>=sqlx::query_as("SELECT a.id,i.account_id,i.leader_id,i.token_id,e.condition_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id JOIN leader_events e ON e.id=i.event_id WHERE i.id=? AND i.status='in_progress' AND a.status='accepted' AND json_extract(a.envelope_json,'$.order_type')='FAK' AND NOT EXISTS(SELECT 1 FROM order_attempts later WHERE later.intent_id=i.id AND later.attempt_number>a.attempt_number)")
        .bind(intent).fetch_optional(pool).await.map_err(db_err)?;
    let Some((attempt, account, leader, token, market)) = row else {
        return Ok(false);
    };
    let Some(receipt) = fak_ws_terminal(pool, attempt).await? else {
        return Ok(false);
    };
    let Some(_guards) = take_guards(registry, account, leader, &token, &market, wait).await else {
        return Ok(false);
    };
    super::super::orchestrate::delayed_fak::apply(
        pool,
        super::super::orchestrate::delayed_fak::FakFetch {
            intent_id: intent,
            attempt_id: attempt,
            observation: Ok(Some(receipt)),
        },
        chrono::Utc::now(),
    )
    .await
    .map_err(|e| e.to_string())?;
    let closed =
        sqlx::query_scalar::<_, bool>("SELECT status='finalized' FROM order_attempts WHERE id=?")
            .bind(attempt)
            .fetch_one(pool)
            .await
            .map_err(db_err)?;
    if closed {
        registry.notify_committed();
    }
    Ok(closed)
}

/// Read-only precheck: true when an accepted attempt of `intent` has confirmed
/// stream quantity beyond what it has accounted. Lets the 250 ms worker pass
/// and each poll skip the token/market guards and the write transaction for
/// attempts with nothing new. Unparseable members return true so the full
/// path, not this filter, reports them.
async fn has_unaccounted_confirmed(pool: &SqlitePool, intent: i64) -> Result<bool, String> {
    let attempts: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id,accounted_filled_qty FROM order_attempts WHERE intent_id=? AND status='accepted'",
    )
    .bind(intent)
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    for (attempt, accounted) in attempts {
        let members: Vec<(String, bool, bool, bool)> = sqlx::query_as(
            "SELECT identity_json,confirmed,failed,conflict FROM user_trade_members WHERE attempt_id=?",
        )
        .bind(attempt)
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        // CONFIRMED is final on NEX even if FAILED was also seen (EXEC-37);
        // only a changed identity is contradictory.
        if members.iter().any(|(_, _, _, conflict)| *conflict) {
            continue;
        }
        let Ok(accounted) = decimal(&accounted) else {
            return Ok(true);
        };
        let mut quantity = Decimal::ZERO;
        for (raw, confirmed, _, _) in members {
            if !confirmed {
                continue;
            }
            let Ok((_, _, _, _, _, size)) =
                serde_json::from_str::<(String, String, String, String, Decimal, Decimal)>(&raw)
            else {
                return Ok(true);
            };
            let Some(total) = quantity.checked_add(size) else {
                return Ok(true);
            };
            quantity = total;
        }
        if quantity > accounted {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Caller holds intent ownership. Take the normal token/market guards before
/// opening the transaction, just as the runner's REST apply does.
pub(crate) async fn account_confirmed_owned(
    pool: &SqlitePool,
    intent: i64,
    registry: &Arc<ExecutionRegistry>,
) -> Result<bool, String> {
    account_confirmed_owned_with(pool, intent, registry, GuardWait::Block).await
}

pub(crate) async fn account_confirmed_owned_with(
    pool: &SqlitePool,
    intent: i64,
    registry: &Arc<ExecutionRegistry>,
    wait: GuardWait,
) -> Result<bool, String> {
    if !has_unaccounted_confirmed(pool, intent).await? {
        return Ok(false);
    }
    let identity: (i64, i64, String, String) = sqlx::query_as(
        "SELECT i.account_id,i.leader_id,i.token_id,e.condition_id FROM copy_intents i \
         JOIN leader_events e ON e.id=i.event_id WHERE i.id=?",
    )
    .bind(intent)
    .fetch_one(pool)
    .await
    .map_err(db_err)?;
    let (account, leader, token, market) = identity;
    let Some(_guards) = take_guards(registry, account, leader, &token, &market, wait).await else {
        return Ok(false);
    };
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
    let attempts: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT id,envelope_json,accounted_filled_qty FROM order_attempts \
         WHERE intent_id=? AND status='accepted'",
    )
    .bind(intent)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let mut changed = false;
    for (attempt, raw, accounted) in attempts {
        let envelope: PreparedOrderEnvelope =
            serde_json::from_str(&raw).map_err(|_| "invalid confirmed-member envelope")?;
        let members: Vec<(String, bool, bool, bool)> = sqlx::query_as(
            "SELECT identity_json,confirmed,failed,conflict FROM user_trade_members WHERE attempt_id=?",
        ).bind(attempt).fetch_all(&mut *tx).await.map_err(db_err)?;
        // A contradictory identity requires the existing repair. CONFIRMED and
        // FAILED on the same member is not contradictory on NEX: FAILED is
        // not final and CONFIRMED is (EXEC-37).
        if members.iter().any(|(_, _, _, conflict)| *conflict) {
            continue;
        }
        let limit = decimal(&envelope.price)?;
        let mut quantity = Decimal::ZERO;
        let mut principal = Decimal::ZERO;
        let mut confirmed_members: usize = 0;
        for (raw, confirmed, _, _) in members {
            if !confirmed {
                continue;
            }
            confirmed_members += 1;
            let (order, condition, asset, side, price, size): (
                String,
                String,
                String,
                String,
                Decimal,
                Decimal,
            ) = serde_json::from_str(&raw).map_err(|_| "invalid confirmed trade identity")?;
            if order != envelope.expected_taker_order_id
                || !condition.eq_ignore_ascii_case(&market)
                || asset != token
                || side != envelope.side
                || size <= Decimal::ZERO
                || price <= Decimal::ZERO
                || price >= Decimal::ONE
                || (side == "BUY" && price > limit)
                || (side == "SELL" && price < limit)
            {
                return Err("confirmed trade conflicts with persisted order".into());
            }
            quantity = quantity
                .checked_add(size)
                .ok_or("confirmed quantity overflow")?;
            let amount = price
                .checked_mul(size)
                .ok_or("confirmed principal overflow")?
                .round_dp_with_strategy(6, RoundingStrategy::MidpointAwayFromZero);
            principal = principal
                .checked_add(amount)
                .ok_or("confirmed principal overflow")?;
        }
        if quantity <= decimal(&accounted)? {
            continue;
        }
        if !super::verify_settled_quantity(&mut tx, attempt, quantity, false).await? {
            continue;
        }
        let size = decimal(&envelope.size)?;
        if size <= Decimal::ZERO
            || !matches!(envelope.side.as_str(), "BUY" | "SELL")
            || !matches!(envelope.order_type.as_str(), "FAK" | "GTD")
        {
            return Err("invalid confirmed order size/type".into());
        }
        if (envelope.side == "SELL" || envelope.order_type == "GTD") && quantity > size {
            return Err("confirmed quantity exceeds signed order".into());
        }
        let principal = bounded_buy_principal(&envelope, principal, quantity, confirmed_members)?;
        // Remaining quantity is not inferred from a FAK member. The explicit
        // nonterminal accounting mode retains all unproven order obligations.
        let receipt = if envelope.order_type == "FAK" {
            envelope.matched_receipt(quantity, principal)?
        } else {
            crate::venue::OrderReceipt::new(size, size, quantity, size - quantity)
                .map_err(|e| e.to_string())?
        }
        .with_executed_principal(principal)
        .map_err(|e| e.to_string())?;
        super::super::execute::record_confirmed_receipt(&mut tx, intent, attempt, &receipt, false)
            .await
            .map_err(|e| e.to_string())?;
        changed = true;
    }
    tx.commit().await.map_err(db_err)?;
    if changed {
        crate::copytrading::venue_cash_cache::request_refresh(account);
        registry.notify_committed();
    }
    Ok(changed)
}
