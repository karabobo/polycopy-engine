//! Confirmed stream members use the existing cumulative receipt transaction.
//! No venue reads; whole-order completion remains a separate operation.
use super::*;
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
            let booked = account_confirmed_owned(pool, intent, registry).await?;
            let closed = account_fak_terminal_owned(pool, intent, registry).await?;
            Ok::<bool,String>(booked || closed)
        }.await;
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
pub(crate) async fn account_fak_terminal_owned(
    pool:&SqlitePool,intent:i64,registry:&Arc<ExecutionRegistry>,
)->Result<bool,String> {
    let row:Option<(i64,i64,i64,String,String)>=sqlx::query_as("SELECT a.id,i.account_id,i.leader_id,i.token_id,e.condition_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id JOIN leader_events e ON e.id=i.event_id WHERE i.id=? AND i.status='in_progress' AND a.status='accepted' AND json_extract(a.envelope_json,'$.order_type')='FAK' AND NOT EXISTS(SELECT 1 FROM order_attempts later WHERE later.intent_id=i.id AND later.attempt_number>a.attempt_number)")
        .bind(intent).fetch_optional(pool).await.map_err(db_err)?;
    let Some((attempt,account,leader,token,market))=row else{return Ok(false);};
    let Some(receipt)=fak_ws_terminal(pool,attempt).await? else{return Ok(false);};
    let token_guard=registry.token_guard(account,&token);
    let _token=token_guard.lock().await;
    let market_guard=registry.market_guard(account,leader,&market);
    let _market=market_guard.lock().await;
    super::super::orchestrate::delayed_fak::apply(pool,super::super::orchestrate::delayed_fak::FakFetch {
        intent_id:intent,attempt_id:attempt,observation:Ok(Some(receipt)),
    },chrono::Utc::now()).await.map_err(|e|e.to_string())?;
    let closed=sqlx::query_scalar::<_,bool>("SELECT status='finalized' FROM order_attempts WHERE id=?")
        .bind(attempt).fetch_one(pool).await.map_err(db_err)?;
    if closed {registry.notify_committed();}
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
        if members
            .iter()
            .any(|(_, confirmed, failed, conflict)| *conflict || (*confirmed && *failed))
        {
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
    let token_guard = registry.token_guard(account, &token);
    let _token = token_guard.lock().await;
    let market_guard = registry.market_guard(account, leader, &market);
    let _market = market_guard.lock().await;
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
        // Contradictory lifecycle/identity facts require the existing repair.
        if members
            .iter()
            .any(|(_, confirmed, failed, conflict)| *conflict || (*confirmed && *failed))
        {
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
            let (maker, taker) = if envelope.side == "BUY" {
                (principal, quantity)
            } else {
                (quantity, principal)
            };
            crate::venue::intl_clob_exec::receipt_from_submitted_envelope(&envelope, maker, taker)?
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
        registry.notify_committed();
    }
    Ok(changed)
}

/// Half of the cent to which the venue rounds a reported taker trade price.
const TAKER_PRICE_HALF_CENT: Decimal = Decimal::from_parts(5, 0, 0, false, 3);

fn decimal(raw: &str) -> Result<Decimal, String> {
    raw.parse::<Decimal>()
        .map_err(|_| "invalid confirmed-member decimal".into())
}

/// BUY principal rebuilt from confirmed members, bounded by the signed budget.
/// The venue never debits more than the signed maker amount, but the members
/// it reports do not carry the exact spend:
///
/// - each member's amount is rounded to one USDC micro-unit (EXEC-19);
/// - a taker trade's `price` is its effective price rounded to the cent. A
///   5.25 USDC FAK that filled 13.846154 shares at an effective 0.3791666625
///   was reported at 0.38, rebuilding 5.261538 (EXEC-29).
///
/// Price x size may therefore exceed the budget by at most half a cent per
/// confirmed share plus one micro-USDC per member; within that band the spend
/// is booked as the budget. Anything larger cannot be explained by rounding
/// and stays a conflict. Every receipt rebuilt from members (direct confirmed
/// accounting and the WS and operator-history FAK terminals) uses this one
/// rule (EXEC-20).
fn bounded_buy_principal(
    envelope: &PreparedOrderEnvelope,
    principal: Decimal,
    quantity: Decimal,
    members: usize,
) -> Result<Decimal, String> {
    if envelope.side != "BUY" {
        return Ok(principal);
    }
    let size = decimal(&envelope.size)?;
    let budget = match &envelope.buy_budget_usdc {
        Some(raw) => decimal(raw)?,
        None if envelope.order_type == "FAK" && !envelope.buy_shares_exact => size,
        None => size
            .checked_mul(decimal(&envelope.price)?)
            .ok_or("signed budget overflow")?,
    };
    if principal <= budget {
        return Ok(principal);
    }
    let member_residue = Decimal::new(
        i64::try_from(members).map_err(|_| "member count overflow")?,
        6,
    );
    let price_rounding = quantity
        .checked_mul(TAKER_PRICE_HALF_CENT)
        .ok_or("signed budget overflow")?;
    let residue = member_residue
        .checked_add(price_rounding)
        .ok_or("signed budget overflow")?;
    if principal - budget > residue {
        return Err("confirmed principal exceeds signed budget".into());
    }
    Ok(budget)
}

/// Exact-order terminal evidence from the authenticated user channel alone
/// (ADR 0003, 2026-11-16): a CANCELLATION closes the order and its
/// `size_matched` must equal the confirmed member total. Any unconfirmed,
/// failed or conflicting member, or a total that does not match, is not
/// terminal: callers keep waiting and keep every obligation. No order lookup,
/// history query or chain read is made.
pub(crate) struct WsTerminal {
    pub envelope: PreparedOrderEnvelope,
    pub matched: Decimal,
    /// (trade_id, price, size) of every member; all confirmed.
    pub members: Vec<(String, Decimal, Decimal)>,
}

pub(crate) async fn ws_terminal(
    pool: &SqlitePool,
    attempt: i64,
    order_type: &str,
    statuses: &[&str],
) -> Result<Option<WsTerminal>, String> {
    terminal_from(pool, attempt, order_type, statuses, None).await
}

/// `history` = `None`: the exact-order WS CANCELLATION closes the order.
/// `Some(rows)`: an operator supplies the authenticated REST trades for this
/// exact order hash (all confirmed); they replace the CANCELLATION only if
/// they equal the durable confirmed WS members trade by trade.
async fn terminal_from(
    pool: &SqlitePool,
    attempt: i64,
    order_type: &str,
    statuses: &[&str],
    history: Option<&[(String, Decimal, Decimal)]>,
) -> Result<Option<WsTerminal>, String> {
    let row: Option<(String, String, String, String)> = sqlx::query_as(
        "SELECT a.envelope_json, a.status, i.token_id, e.condition_id FROM order_attempts a \
         JOIN copy_intents i ON i.id=a.intent_id JOIN leader_events e ON e.id=i.event_id \
         WHERE a.id=?",
    )
    .bind(attempt)
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;
    let Some((raw, status, token, market)) = row else {
        return Ok(None);
    };
    let envelope: PreparedOrderEnvelope =
        serde_json::from_str(&raw).map_err(|_| "invalid terminal envelope")?;
    if !statuses.contains(&status.as_str()) || envelope.order_type != order_type {
        return Ok(None);
    }
    let payloads: Vec<String> = sqlx::query_scalar(
        "SELECT payload_json FROM user_feedback_inbox WHERE attempt_id=? ORDER BY id",
    )
    .bind(attempt)
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let mut cancelled = false;
    let mut order_matched = Decimal::ZERO;
    for payload in payloads {
        let event: UserEvent =
            serde_json::from_str(&payload).map_err(|_| "invalid durable user feedback")?;
        if matches!(&event.event, EventKind::Trade {state:TradeState::Failed,..}) {return Ok(None);}
        if let EventKind::Order { state, matched, .. } = event.event {
            if matched.is_some_and(|m| m < Decimal::ZERO) {
                return Ok(None);
            }
            order_matched = order_matched.max(matched.unwrap_or(Decimal::ZERO));
            cancelled |= matched.is_some() && matches!(
                state.to_ascii_lowercase().as_str(),
                "cancellation" | "canceled" | "cancelled"
            );
        }
    }
    if history.is_none() && !cancelled {
        return Ok(None);
    }
    let rows: Vec<(String, String, bool, bool, bool)> = sqlx::query_as(
        "SELECT trade_id,identity_json,confirmed,failed,conflict FROM user_trade_members WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let limit = decimal(&envelope.price)?;
    let mut quantity = Decimal::ZERO;
    let mut members = Vec::with_capacity(rows.len());
    for (trade_id, identity, confirmed, failed, conflict) in rows {
        if (history.is_none() && !confirmed) || failed || conflict {
            return Ok(None);
        }
        let (order, condition, asset, side, price, size): (
            String,
            String,
            String,
            String,
            Decimal,
            Decimal,
        ) = serde_json::from_str(&identity).map_err(|_| "invalid confirmed trade identity")?;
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
            return Ok(None);
        }
        quantity = quantity
            .checked_add(size)
            .ok_or("terminal quantity overflow")?;
        members.push((trade_id, price, size));
    }
    match history {
        None if quantity != order_matched => return Ok(None),
        None => {}
        Some(rows) => {
            // Any order event that reported a match must agree with the total.
            if order_matched != Decimal::ZERO && order_matched != quantity {
                return Ok(None);
            }
            let mut local = members.clone();
            let mut remote = rows.to_vec();
            local.sort_by(|a, b| a.0.cmp(&b.0));
            remote.sort_by(|a, b| a.0.cmp(&b.0));
            if local != remote {
                return Ok(None);
            }
        }
    }
    let bounded = envelope.side == "SELL" || envelope.order_type == "GTD";
    if bounded && quantity > decimal(&envelope.size)? {
        return Ok(None);
    }
    Ok(Some(WsTerminal {
        envelope,
        matched: quantity,
        members,
    }))
}

/// FAK terminal receipt from [`ws_terminal`]. `size_matched = 0` with no
/// member is the venue zero-fill terminal for the zero continuation.
pub(crate) async fn fak_ws_terminal(
    pool: &SqlitePool,
    attempt: i64,
) -> Result<Option<crate::venue::OrderReceipt>, String> {
    let Some(terminal) = ws_terminal(pool, attempt, "FAK", &["accepted"]).await? else {
        return Ok(None);
    };
    fak_receipt(terminal).map(Some)
}

/// Grace after an authenticated FAK CANCELLATION before its trade absence
/// counts (EXEC-26). 9807 production: trades for DELAYED FAKs arrived
/// 1.26–7.1 s after submit and cancellations 1.24–2.5 s, never both on one
/// order; the owner set 5 s on 2026-11-25.
pub(crate) const FAK_CANCELLATION_GRACE: chrono::Duration = chrono::Duration::seconds(5);

/// Earliest instant a DELAYED FAK may be closed from an empty complete
/// authenticated history: its first user-channel CANCELLATION plus
/// [`FAK_CANCELLATION_GRACE`]. `None` unless the attempt is an accepted FAK
/// with such a cancellation, none of its cancellations reports a positive
/// cumulative quantity, and no user-channel trade, member or conflict exists
/// for it. The venue history check and the copy-layer member veto still
/// apply afterwards; this only moves when they may run.
pub(crate) async fn fak_cancellation_zero_from(
    pool: &SqlitePool,
    attempt: i64,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, String> {
    let first: Option<String> = sqlx::query_scalar(
        "SELECT MIN(u.received_at) FROM user_feedback_inbox u JOIN order_attempts a ON a.id=u.attempt_id \
         WHERE u.attempt_id=? AND a.status='accepted' AND json_extract(a.envelope_json,'$.order_type')='FAK' \
         AND json_extract(u.payload_json,'$.event.kind')='order' \
         AND json_extract(u.payload_json,'$.event.state') IN ('cancellation','canceled','cancelled') \
         AND NOT EXISTS(SELECT 1 FROM user_feedback_inbox x WHERE x.attempt_id=u.attempt_id AND (x.conflict<>0 \
             OR json_extract(x.payload_json,'$.event.kind')<>'order' \
             OR (json_extract(x.payload_json,'$.event.matched') IS NOT NULL \
                 AND CAST(json_extract(x.payload_json,'$.event.matched') AS NUMERIC)<>0))) \
         AND NOT EXISTS(SELECT 1 FROM user_trade_members m WHERE m.attempt_id=u.attempt_id)",
    )
    .bind(attempt)
    .fetch_one(pool)
    .await
    .map_err(|e| e.to_string())?;
    let Some(first) = first else {
        return Ok(None);
    };
    let received = chrono::DateTime::parse_from_rfc3339(&first)
        .map_err(|_| "invalid cancellation receipt time".to_string())?
        .with_timezone(&chrono::Utc);
    Ok(Some(received + FAK_CANCELLATION_GRACE))
}

/// Operator FAK terminal: authenticated REST trades for the exact order hash
/// (read after the settlement wait) that equal the durable WS members. A FAK
/// cannot rest, so a complete, matching history closes it; an empty history
/// with no WS member is its zero fill.
pub(crate) async fn fak_history_terminal(
    pool: &SqlitePool,
    attempt: i64,
    history: &[(String, Decimal, Decimal)],
) -> Result<Option<crate::venue::OrderReceipt>, String> {
    let Some(terminal) = terminal_from(pool, attempt, "FAK", &["accepted"], Some(history)).await?
    else {
        return Ok(None);
    };
    fak_receipt(terminal).map(Some)
}

fn fak_receipt(terminal: WsTerminal) -> Result<crate::venue::OrderReceipt, String> {
    let mut principal = Decimal::ZERO;
    for (_, price, size) in &terminal.members {
        principal = principal
            .checked_add(
                price
                    .checked_mul(*size)
                    .ok_or("terminal principal overflow")?
                    .round_dp_with_strategy(6, RoundingStrategy::MidpointAwayFromZero),
            )
            .ok_or("terminal principal overflow")?;
    }
    let member_quantity = terminal
        .members
        .iter()
        .try_fold(Decimal::ZERO, |total, (_, _, size)| total.checked_add(*size))
        .ok_or("terminal quantity overflow")?;
    let principal = bounded_buy_principal(
        &terminal.envelope,
        principal,
        member_quantity,
        terminal.members.len(),
    )?;
    let quantity = terminal.matched;
    let (maker, taker) = if terminal.envelope.side == "BUY" {
        (principal, quantity)
    } else {
        (quantity, principal)
    };
    let receipt = crate::venue::intl_clob_exec::receipt_from_submitted_envelope(
        &terminal.envelope,
        maker,
        taker,
    )?;
    if quantity == Decimal::ZERO {
        return Ok(receipt);
    }
    receipt
        .with_executed_principal(principal)
        .map_err(|e| e.to_string())
}

/// GTD terminal state from [`ws_terminal`], in the order-query shape the
/// resting-GTD poll already finalizes (including its member verification).
pub(crate) async fn gtd_ws_terminal(
    pool: &SqlitePool,
    attempt: i64,
    statuses: &[&str],
) -> Result<Option<crate::venue::types::VenueOrderState>, String> {
    use crate::venue::types::{GtdSettlement, OrderId, VenueOrderState};
    let Some(terminal) = ws_terminal(pool, attempt, "GTD", statuses).await? else {
        return Ok(None);
    };
    let gtd_settlement = if terminal.members.is_empty() {
        GtdSettlement::Confirmed
    } else {
        GtdSettlement::ConfirmedMembers(
            terminal
                .members
                .iter()
                .map(|(id, _, size)| (id.clone(), *size))
                .collect(),
        )
    };
    Ok(Some(VenueOrderState {
        order_id: OrderId(terminal.envelope.expected_taker_order_id.clone()),
        status: "cancelled".into(),
        size_matched: terminal.matched,
        gtd_settlement,
    }))
}
