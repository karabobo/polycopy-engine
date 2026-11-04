//! Validates complete, authenticated maker settlement separately from order status.
use crate::venue::{intl_clob::AccountTrade, types::GtdSettlement};
use polymarket_client_sdk_v2::clob::types::response::OpenOrderResponse;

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
    let expected: HashSet<&str> = order.associate_trades.iter().map(String::as_str).collect();
    if expected.len() != order.associate_trades.len() || expected.contains("") {
        return GtdSettlement::Unverified;
    }
    let mut seen: HashMap<&str, &AccountTrade> = HashMap::new();
    let mut members = HashMap::new();
    let mut total = Decimal::ZERO;
    let mut pending = false;
    let mut failed = false;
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
            AccountTradeStatus::Matched
            | AccountTradeStatus::Mined
            | AccountTradeStatus::Retrying => pending = true,
            AccountTradeStatus::Failed => failed = true,
            AccountTradeStatus::Unknown => return GtdSettlement::Unverified,
        }
    }
    // A failed exact-order member is evidence of a discrepancy even if the
    // venue has already removed it from the order's association/quantity.
    if failed {
        return GtdSettlement::Failed;
    }
    if expected.len() != members.len()
        || !expected.iter().all(|id| members.contains_key(id))
        || total != order.size_matched
    {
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
    fn failed_member_is_not_a_smaller_final_receipt() {
        assert_eq!(
            verify_order_trades(
                &order(),
                &[
                    trade("a", 3, AccountTradeStatus::Confirmed),
                    trade("b", 2, AccountTradeStatus::Failed)
                ]
            ),
            GtdSettlement::Failed
        );
    }
    #[test]
    fn matched_mined_and_retrying_are_pending_not_confirmed() {
        for status in [
            AccountTradeStatus::Matched,
            AccountTradeStatus::Mined,
            AccountTradeStatus::Retrying,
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
        let mut missing_association = order();
        missing_association.associate_trades.clear();
        assert_eq!(
            verify_order_trades(&missing_association, &[a, b]),
            GtdSettlement::Unverified
        );
    }
}
