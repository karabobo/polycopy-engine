//! Read confirmed-member totals and terminal evidence without driving a worker or applying a fill.
use crate::venue::{
    execution_contract::PreparedOrderEnvelope,
    user_stream::{EventKind, TradeState, UserEvent},
};
use rust_decimal::{Decimal, RoundingStrategy};
use sqlx::SqlitePool;

/// Half of the cent to which the venue rounds a reported taker trade price.
const TAKER_PRICE_HALF_CENT: Decimal = Decimal::from_parts(5, 0, 0, false, 3);

pub(crate) fn decimal(raw: &str) -> Result<Decimal, String> {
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
pub(crate) fn bounded_buy_principal(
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
struct WsTerminal {
    pub envelope: PreparedOrderEnvelope,
    pub matched: Decimal,
    /// (trade_id, price, size) of every member; all confirmed.
    pub members: Vec<(String, Decimal, Decimal)>,
}

async fn ws_terminal(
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
    .map_err(|error| error.to_string())?;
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
    .map_err(|error| error.to_string())?;
    let mut cancelled = false;
    let mut order_matched = Decimal::ZERO;
    for payload in payloads {
        let event: UserEvent =
            serde_json::from_str(&payload).map_err(|_| "invalid durable user feedback")?;
        if matches!(
            &event.event,
            EventKind::Trade {
                state: TradeState::Failed,
                ..
            }
        ) {
            return Ok(None);
        }
        if let EventKind::Order { state, matched, .. } = event.event {
            if matched.is_some_and(|m| m < Decimal::ZERO) {
                return Ok(None);
            }
            order_matched = order_matched.max(matched.unwrap_or(Decimal::ZERO));
            cancelled |= matched.is_some()
                && matches!(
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
    .map_err(|error| error.to_string())?;
    let limit = decimal(&envelope.price)?;
    let mut quantity = Decimal::ZERO;
    let mut members = Vec::with_capacity(rows.len());
    for (trade_id, identity, confirmed, failed, conflict) in rows {
        // CONFIRMED is final on NEX even if FAILED was also seen (EXEC-37);
        // a member seen only as FAILED cannot be booked.
        if (history.is_none() && !confirmed) || (failed && !confirmed) || conflict {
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
const FAK_CANCELLATION_GRACE: chrono::Duration = chrono::Duration::seconds(5);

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
        .try_fold(Decimal::ZERO, |total, (_, _, size)| {
            total.checked_add(*size)
        })
        .ok_or("terminal quantity overflow")?;
    let principal = bounded_buy_principal(
        &terminal.envelope,
        principal,
        member_quantity,
        terminal.members.len(),
    )?;
    let quantity = terminal.matched;
    let receipt = terminal.envelope.matched_receipt(quantity, principal)?;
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
