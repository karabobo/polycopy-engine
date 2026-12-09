//! Transaction-scoped reads of persisted HTTP and authenticated user-stream evidence.
use crate::venue::user_stream::{EventKind, TradeState, UserEvent};
use rust_decimal::Decimal;
use sqlx::SqliteConnection;

/// A rejection may not discard a durably observed match.
pub(crate) async fn has_execution_evidence(
    conn: &mut SqliteConnection,
    attempt: i64,
) -> Result<bool, String> {
    let snapshot: Option<(Option<String>, String, String)> = sqlx::query_as(
        "SELECT matched_qty,confirmed_qty,execution_state FROM order_execution_state WHERE attempt_id=?",
    )
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|error| error.to_string())?;
    if let Some((matched, confirmed, state)) = snapshot {
        if state == "matched" {
            return Ok(true);
        }
        for quantity in matched.iter().chain(std::iter::once(&confirmed)) {
            if quantity
                .parse::<Decimal>()
                .map_err(|_| "invalid execution quantity")?
                > Decimal::ZERO
            {
                return Ok(true);
            }
        }
    }
    let payloads: Vec<String> =
        sqlx::query_scalar("SELECT payload_json FROM user_feedback_inbox WHERE attempt_id=?")
            .bind(attempt)
            .fetch_all(conn)
            .await
            .map_err(|error| error.to_string())?;
    for payload in payloads {
        let event: UserEvent =
            serde_json::from_str(&payload).map_err(|_| "invalid durable user feedback")?;
        if match event.event {
            EventKind::Order { matched, .. } => matched.is_some_and(|q| q > Decimal::ZERO),
            EventKind::Trade { .. } => true,
        } {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Check all committed inbox facts and the HTTP quantity floor in the
/// accounting transaction, including evidence that has yet to be projected.
pub(crate) async fn verify_settled_quantity(
    conn: &mut SqliteConnection,
    attempt: i64,
    filled: Decimal,
    terminal: bool,
) -> Result<bool, String> {
    verify_settlement(conn, attempt, filled, terminal, None).await
}

/// A terminal GTD receipt must cover all known WS trade members.
pub(crate) async fn verify_gtd_members(
    conn: &mut SqliteConnection,
    attempt: i64,
    filled: Decimal,
    settlement: &crate::venue::types::GtdSettlement,
) -> Result<bool, String> {
    use crate::venue::types::GtdSettlement;
    let members: &[_] = match settlement {
        GtdSettlement::Confirmed => &[],
        GtdSettlement::ConfirmedMembers(members) => members,
        _ => return Ok(false),
    };
    verify_settlement(conn, attempt, filled, true, Some(members)).await
}

async fn verify_settlement(
    conn: &mut SqliteConnection,
    attempt: i64,
    filled: Decimal,
    terminal: bool,
    confirmed_members: Option<&[(String, Decimal)]>,
) -> Result<bool, String> {
    use std::collections::BTreeMap;
    type SettlementRow = (Option<String>, bool, Option<String>, Option<String>);
    let rows: Vec<SettlementRow> = sqlx::query_as(
        "SELECT u.payload_json, COALESCE(json_extract(a.envelope_json,'$.order_type')='GTD',0), \
         x.matched_qty, x.confirmed_qty FROM order_attempts a \
         LEFT JOIN user_feedback_inbox u ON a.id=u.attempt_id \
         LEFT JOIN order_execution_state x ON x.attempt_id=a.id WHERE a.id=? ORDER BY u.id",
    )
    .bind(attempt)
    .fetch_all(&mut *conn)
    .await
    .map_err(|error| error.to_string())?;
    if let Some((_, _, matched, confirmed)) = rows.first() {
        for raw in confirmed.iter().chain(matched.iter().filter(|_| terminal)) {
            if raw
                .parse::<Decimal>()
                .map_err(|_| "invalid execution quantity")?
                > filled
            {
                return Ok(false);
            }
        }
    }
    let mut members: BTreeMap<String, (String, Decimal, bool, bool)> = BTreeMap::new();
    let mut order_matched = Decimal::ZERO;
    for (payload, _gtd, _, _) in rows {
        let Some(payload) = payload else {
            continue;
        };
        let event: UserEvent =
            serde_json::from_str(&payload).map_err(|_| "invalid durable user feedback")?;
        if let EventKind::Order {
            matched: Some(quantity),
            ..
        } = &event.event
        {
            order_matched = order_matched.max(*quantity);
        }
        if let EventKind::Trade {
            trade_id,
            state,
            quantity,
        } = event.event
        {
            if confirmed_members.is_some_and(|members| {
                !members
                    .iter()
                    .any(|(id, qty)| *id == trade_id && *qty == quantity)
            }) {
                return Ok(false);
            }
            let identity = serde_json::to_string(&(
                event.order_id,
                event.market,
                event.token,
                event.side,
                event.price.normalize(),
                quantity.normalize(),
            ))
            .map_err(|_| "trade identity encoding failed")?;
            let entry =
                members
                    .entry(trade_id)
                    .or_insert((identity.clone(), quantity, false, false));
            // A FAILED member is not final on NEX: it may still confirm, and
            // CONFIRMED wins over FAILED whatever the arrival order (EXEC-37).
            if entry.0 != identity {
                return Ok(false);
            }
            entry.2 |= state == TradeState::Confirmed;
            entry.3 |= state == TradeState::Failed;
        }
    }
    let mut required = Decimal::ZERO;
    for (_, quantity, confirmed, failed) in members.values() {
        if *confirmed || (terminal && !failed) {
            required = required
                .checked_add(*quantity)
                .ok_or("user fill total overflow")?;
        }
    }
    if terminal {
        required = required.max(order_matched);
    }
    Ok(filled >= required)
}
