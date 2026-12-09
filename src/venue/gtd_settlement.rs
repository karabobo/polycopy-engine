//! Validates complete, authenticated maker settlement separately from order status.
use crate::venue::{intl_clob::AccountTrade, types::GtdSettlement};
use polymarket_client_sdk_v2::clob::types::response::OpenOrderResponse;

const HISTORY_LEAD_SECONDS: i64 = 60;

/// Lower bound for an exact order's authenticated trade-history window.
///
/// The venue's `after` filter is strict (only `match_time > after`, both whole
/// seconds) and an order's `created_at` can be stamped after the second its
/// first fill matched (SETTLE-01: an order filled on arrival dropped every
/// member trade from a `created_at - 1s` window). Exact-order-ID matching
/// makes a wider window harmless, so lead by a generous margin.
pub(super) fn history_after(
    created_at: chrono::DateTime<chrono::Utc>,
) -> Option<chrono::DateTime<chrono::Utc>> {
    created_at.checked_sub_signed(chrono::Duration::seconds(HISTORY_LEAD_SECONDS))
}

pub(super) fn verify_order_trades(
    order: &OpenOrderResponse,
    trades: &[AccountTrade],
) -> GtdSettlement {
    use crate::venue::intl_clob::{AccountTradeRole, AccountTradeSide, AccountTradeStatus};
    use polymarket_client_sdk_v2::clob::types::Side;
    use rust_decimal::Decimal;
    use std::collections::{HashMap, HashSet};
    let side = match order.side {
        Side::Buy => AccountTradeSide::Buy,
        Side::Sell => AccountTradeSide::Sell,
        _ => return GtdSettlement::Unverified,
    };
    if order.id.is_empty()
        || order.size_matched < Decimal::ZERO
        || order.size_matched > order.original_size
    {
        return GtdSettlement::Unverified;
    }
    // `associate_trades` is deprecated and may be absent or empty even when
    // the order filled (NEX, EXEC-37). Members are found by this order's ID in
    // `maker_orders`, and their total must equal the venue's `size_matched`.
    // A non-empty association is still cross-checked: every listed trade
    // must be found among the members.
    let expected: HashSet<&str> = order.associate_trades.iter().map(String::as_str).collect();
    if expected.len() != order.associate_trades.len() || expected.contains("") {
        return GtdSettlement::Unverified;
    }
    let mut seen: HashMap<&str, &AccountTrade> = HashMap::new();
    let mut members = HashMap::new();
    let mut total = Decimal::ZERO;
    let mut pending = false;
    for trade in trades {
        let fills: Vec<_> = trade
            .maker_orders
            .iter()
            .filter(|fill| fill.order_id == order.id)
            .collect();
        if fills.is_empty() && !expected.contains(trade.trade_id.as_str()) {
            continue;
        }
        if let Some(previous) = seen.insert(trade.trade_id.as_str(), trade) {
            if previous != trade {
                return GtdSettlement::Unverified;
            }
            continue;
        }
        if trade.role != AccountTradeRole::Maker || fills.len() != 1 {
            return GtdSettlement::Unverified;
        }
        let fill = fills[0];
        if fill.asset_id.to_string() != order.asset_id.to_string()
            || fill.side != side
            || fill.matched_amount <= Decimal::ZERO
        {
            return GtdSettlement::Unverified;
        }
        members.insert(trade.trade_id.as_str(), fill.matched_amount);
        total += fill.matched_amount;
        match trade.status {
            AccountTradeStatus::Confirmed => {}
            // On NEX only CONFIRMED is final: a FAILED trade can still be
            // followed by CONFIRMED (EXEC-37). It is neither a fill nor a
            // failure yet; the order's settlement stays pending.
            AccountTradeStatus::Matched
            | AccountTradeStatus::Mined
            | AccountTradeStatus::Retrying
            | AccountTradeStatus::Failed => pending = true,
            AccountTradeStatus::Unknown => return GtdSettlement::Unverified,
        }
    }
    if !expected.iter().all(|id| members.contains_key(id)) || total != order.size_matched {
        return GtdSettlement::Unverified;
    }
    if pending {
        GtdSettlement::Pending
    } else if members.is_empty() {
        GtdSettlement::Confirmed
    } else {
        let mut members: Vec<_> = members
            .into_iter()
            .map(|(id, qty)| (id.to_owned(), qty))
            .collect();
        members.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        GtdSettlement::ConfirmedMembers(members)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::intl_clob::{
        AccountTradeMakerFill, AccountTradeRole, AccountTradeSide, AccountTradeStatus,
        OutcomeTokenId,
    };
    use rust_decimal::Decimal;
    use std::str::FromStr;

    fn order() -> OpenOrderResponse {
        serde_json::from_value(serde_json::json!({
            "id":"maker-a", "status":"MATCHED", "owner":"00000000-0000-0000-0000-000000000001",
            "maker_address":"0x1111111111111111111111111111111111111111",
            "market":format!("0x{}", "00".repeat(32)), "asset_id":"123456", "side":"BUY",
            "original_size":"10", "size_matched":"5", "price":"0.50", "associate_trades":["a","b"],
            "outcome":"YES", "created_at":1700000000, "expiration":"1700000300", "order_type":"GTD"
        }))
        .unwrap()
    }
    fn trade(id: &str, qty: i64, status: AccountTradeStatus) -> AccountTrade {
        AccountTrade {
            trade_id: id.into(),
            taker_order_id: "other".into(),
            token_id: OutcomeTokenId::from_str("654321").unwrap(),
            side: AccountTradeSide::Buy,
            price: Decimal::new(5, 1),
            size: Decimal::from(100),
            match_time: chrono::DateTime::from_timestamp(1700000001, 0).unwrap(),
            role: AccountTradeRole::Maker,
            status,
            maker_orders: vec![AccountTradeMakerFill {
                order_id: "maker-a".into(),
                asset_id: OutcomeTokenId::from_str("123456").unwrap(),
                matched_amount: Decimal::from(qty),
                price: Decimal::new(5, 1),
                side: AccountTradeSide::Buy,
            }],
        }
    }
    #[test]
    fn confirmed_cross_asset_members_are_deduplicated_and_reconcile_to_order_total() {
        let a = trade("a", 3, AccountTradeStatus::Confirmed);
        let b = trade("b", 2, AccountTradeStatus::Confirmed);
        assert_eq!(
            verify_order_trades(&order(), &[a.clone(), b, a]),
            GtdSettlement::ConfirmedMembers(vec![("a".into(), 3.into()), ("b".into(), 2.into())])
        );
    }
    #[test]
    fn matched_mined_retrying_and_failed_are_pending_not_confirmed() {
        // A FAILED member is not final on NEX and never a smaller receipt.
        for status in [
            AccountTradeStatus::Matched,
            AccountTradeStatus::Mined,
            AccountTradeStatus::Retrying,
            AccountTradeStatus::Failed,
        ] {
            assert_eq!(
                verify_order_trades(
                    &order(),
                    &[
                        trade("a", 3, AccountTradeStatus::Confirmed),
                        trade("b", 2, status)
                    ]
                ),
                GtdSettlement::Pending
            );
        }
    }
    #[test]
    fn incomplete_conflicting_wrong_leg_or_wrong_total_evidence_fails_closed() {
        let a = trade("a", 3, AccountTradeStatus::Confirmed);
        let b = trade("b", 2, AccountTradeStatus::Confirmed);
        let mut wrong = b.clone();
        wrong.maker_orders[0].asset_id = OutcomeTokenId::from_str("999").unwrap();
        let mut wrong_side = b.clone();
        wrong_side.maker_orders[0].side = AccountTradeSide::Sell;
        let mut duplicate_leg = b.clone();
        duplicate_leg
            .maker_orders
            .push(duplicate_leg.maker_orders[0].clone());
        for trades in [
            vec![],
            vec![a.clone()],
            vec![a.clone(), wrong],
            vec![a.clone(), wrong_side],
            vec![a.clone(), duplicate_leg],
            vec![
                a.clone(),
                b.clone(),
                trade("a", 4, AccountTradeStatus::Confirmed),
            ],
            vec![a.clone(), trade("b", 1, AccountTradeStatus::Confirmed)],
            vec![a.clone(), trade("b", 2, AccountTradeStatus::Unknown)],
        ] {
            assert_eq!(
                verify_order_trades(&order(), &trades),
                GtdSettlement::Unverified
            );
        }
        // A listed association that is not among the members fails closed.
        let mut extra_association = order();
        extra_association.associate_trades.push("c".into());
        assert_eq!(
            verify_order_trades(&extra_association, &[a, b]),
            GtdSettlement::Unverified
        );
    }

    /// EXEC-37: NEX may omit `associate_trades`. Members found by order ID
    /// that add up to `size_matched` confirm the fill; a missing member still
    /// fails closed on the total.
    #[test]
    fn empty_association_confirms_by_order_id_and_size_matched() {
        let mut order = order();
        order.associate_trades.clear();
        let a = trade("a", 3, AccountTradeStatus::Confirmed);
        let b = trade("b", 2, AccountTradeStatus::Confirmed);
        assert_eq!(
            verify_order_trades(&order, &[a.clone(), b.clone()]),
            GtdSettlement::ConfirmedMembers(vec![("a".into(), 3.into()), ("b".into(), 2.into())])
        );
        assert_eq!(
            verify_order_trades(&order, std::slice::from_ref(&a)),
            GtdSettlement::Unverified
        );
        assert_eq!(
            verify_order_trades(&order, &[a, trade("b", 2, AccountTradeStatus::Failed)]),
            GtdSettlement::Pending
        );
        let mut unfilled = order.clone();
        unfilled.size_matched = Decimal::ZERO;
        assert_eq!(
            verify_order_trades(&unfilled, &[]),
            GtdSettlement::Confirmed
        );
    }

    #[test]
    fn history_window_keeps_a_fill_matched_before_the_order_creation_second() {
        use chrono::TimeZone;
        // The venue returns only trades with match_time > after (whole seconds).
        let matched = chrono::Utc.timestamp_opt(1_794_013_047, 0).unwrap();
        for lag in [0, 1, 2, 30] {
            let created = matched + chrono::Duration::seconds(lag);
            let after = history_after(created).unwrap();
            assert!(
                matched.timestamp() > after.timestamp(),
                "lag {lag}s excluded the fill"
            );
        }
    }
}
