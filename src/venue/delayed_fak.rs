//! Exact-order terminal evidence for asynchronously matched FAK orders.
use super::{
    execution_contract::PreparedOrderEnvelope,
    intl_clob::{AccountTrade, AccountTradeRole, AccountTradeSide, AccountTradeStatus},
    intl_clob_exec::receipt_from_submitted_envelope,
    OrderReceipt,
};
use polymarket_client_sdk_v2::clob::types::{response::OpenOrderResponse, OrderType};
use rust_decimal::Decimal;
use std::{collections::HashMap, collections::HashSet, str::FromStr};

pub(super) fn settled_receipt(
    envelope: &PreparedOrderEnvelope,
    order: &OpenOrderResponse,
    trades: &[AccountTrade],
) -> Result<Option<OrderReceipt>, String> {
    if envelope.order_type != "FAK"
        || order.order_type != OrderType::FAK
        || order.id != envelope.expected_taker_order_id
        || order.asset_id.to_string() != envelope.token_id
        || order.side.to_string() != envelope.side
        || order.size_matched < Decimal::ZERO
    {
        return Err("delayed FAK identity or matched quantity conflict".into());
    }
    let status = order.status.to_string().to_ascii_lowercase();
    if !matches!(status.as_str(), "matched" | "canceled" | "cancelled") {
        return Ok(None);
    }
    let expected: HashSet<_> = order.associate_trades.iter().map(String::as_str).collect();
    if expected.len() != order.associate_trades.len() || expected.contains("") {
        return Err("invalid delayed FAK trade associations".into());
    }
    if order.original_size < Decimal::ZERO || order.size_matched > order.original_size {
        return Err("invalid delayed FAK order quantities".into());
    }
    if order.size_matched == Decimal::ZERO {
        if !matches!(status.as_str(), "canceled" | "cancelled")
            || !expected.is_empty()
            || trades.iter().any(|t| t.taker_order_id == order.id)
        {
            return Ok(None);
        }
        return receipt_from_submitted_envelope(envelope, Decimal::ZERO, Decimal::ZERO).map(Some);
    }
    if expected.is_empty() {
        return Ok(None);
    }
    let limit = Decimal::from_str(&envelope.price).map_err(|_| "invalid delayed FAK limit")?;
    let side = match envelope.side.as_str() {
        "BUY" => AccountTradeSide::Buy,
        "SELL" => AccountTradeSide::Sell,
        _ => return Err("invalid delayed FAK side".into()),
    };
    let mut seen = HashMap::new();
    let mut qty = Decimal::ZERO;
    let mut principal = Decimal::ZERO;
    for trade in trades {
        if trade.taker_order_id != order.id && !expected.contains(trade.trade_id.as_str()) {
            continue;
        }
        if let Some(previous) = seen.insert(trade.trade_id.as_str(), trade) {
            if previous != trade {
                return Err("conflicting delayed FAK trade".into());
            }
            continue;
        }
        if trade.taker_order_id != order.id
            || trade.token_id.to_string() != envelope.token_id
            || trade.side != side
            || trade.role != AccountTradeRole::Taker
            || trade.size <= Decimal::ZERO
            || trade.price <= Decimal::ZERO
            || trade.price >= Decimal::ONE
            || (side == AccountTradeSide::Buy && trade.price > limit)
            || (side == AccountTradeSide::Sell && trade.price < limit)
        {
            return Err("delayed FAK trade identity/amount conflict".into());
        }
        if trade.status != AccountTradeStatus::Confirmed {
            return Ok(None);
        }
        qty += trade.size;
        principal += trade.size * trade.price;
    }
    if seen.keys().copied().collect::<HashSet<_>>() != expected || qty != order.size_matched {
        return Ok(None);
    }
    let (maker, taker) = if envelope.side == "BUY" {
        (principal, qty)
    } else {
        (qty, principal)
    };
    receipt_from_submitted_envelope(envelope, maker, taker).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (PreparedOrderEnvelope, OpenOrderResponse, Vec<AccountTrade>) {
        let e = PreparedOrderEnvelope {
            token_id: "123456".into(),
            side: "BUY".into(),
            price: "0.55".into(),
            size: "5".into(),
            buy_budget_usdc: Some("2.75".into()),
            buy_shares_exact: true,
            salt: 1,
            order_type: "FAK".into(),
            expires_at: None,
            post_only: false,
            expected_taker_order_id: "order-a".into(),
            signed_order_json: "{}".into(),
        };
        let order = serde_json::from_value(serde_json::json!({
            "id":"order-a", "status":"MATCHED", "owner":"00000000-0000-0000-0000-000000000001",
            "maker_address":"0x1111111111111111111111111111111111111111",
            "market":format!("0x{}", "00".repeat(32)), "asset_id":"123456", "side":"BUY",
            "original_size":"5", "size_matched":"2", "price":"0.55", "associate_trades":["a","b"],
            "outcome":"YES", "created_at":1700000000, "expiration":"0", "order_type":"FAK"
        }))
        .unwrap();
        let trades = ["a", "b"]
            .into_iter()
            .map(|id| AccountTrade {
                trade_id: id.into(),
                taker_order_id: "order-a".into(),
                token_id: "123456".parse().unwrap(),
                side: AccountTradeSide::Buy,
                price: Decimal::new(5, 1),
                size: Decimal::ONE,
                match_time: chrono::DateTime::from_timestamp(1700000001, 0).unwrap(),
                role: AccountTradeRole::Taker,
                status: AccountTradeStatus::Confirmed,
                maker_orders: vec![],
            })
            .collect();
        (e, order, trades)
    }
    #[test]
    fn delayed_fak_requires_complete_confirmed_terminal_evidence() {
        let (e, mut o, mut t) = fixture();
        let receipt = settled_receipt(&e, &o, &t).unwrap().unwrap();
        assert_eq!(receipt.filled_qty(), Decimal::from(2));
        assert!(settled_receipt(&e, &o, &t[..1]).unwrap().is_none());
        for status in [
            AccountTradeStatus::Matched,
            AccountTradeStatus::Mined,
            AccountTradeStatus::Retrying,
            AccountTradeStatus::Failed,
            AccountTradeStatus::Unknown,
        ] {
            t[0].status = status;
            assert!(settled_receipt(&e, &o, &t).unwrap().is_none());
        }
        t[0].status = AccountTradeStatus::Confirmed;
        o.status = polymarket_client_sdk_v2::clob::types::OrderStatusType::Live;
        assert!(settled_receipt(&e, &o, &t).unwrap().is_none());
    }
    #[test]
    fn delayed_fak_rejects_identity_price_and_duplicate_conflicts() {
        let (e, o, t) = fixture();
        let mut wrong = o.clone();
        wrong.id = "different".into();
        assert!(settled_receipt(&e, &wrong, &t).is_err());
        let mut wrong = t.clone();
        wrong[0].price = Decimal::new(6, 1);
        assert!(settled_receipt(&e, &o, &wrong).is_err());
        let mut repeated = t.clone();
        repeated.push(t[0].clone());
        assert!(settled_receipt(&e, &o, &repeated).unwrap().is_some());
        repeated.last_mut().unwrap().size = Decimal::from(2);
        assert!(settled_receipt(&e, &o, &repeated).is_err());
        let mut wrong = o.clone();
        wrong.associate_trades.push("a".into());
        assert!(settled_receipt(&e, &wrong, &t).is_err());
    }
    #[test]
    fn delayed_fak_zero_requires_cancellation_and_no_trade_evidence() {
        let (e, mut o, t) = fixture();
        o.size_matched = Decimal::ZERO;
        o.associate_trades.clear();
        assert!(settled_receipt(&e, &o, &[]).unwrap().is_none());
        o.status = polymarket_client_sdk_v2::clob::types::OrderStatusType::Canceled;
        assert_eq!(
            settled_receipt(&e, &o, &[]).unwrap().unwrap().filled_qty(),
            Decimal::ZERO
        );
        assert!(settled_receipt(&e, &o, &t).unwrap().is_none());
    }
    #[test]
    fn delayed_fak_sell_partial_fill_and_limit_are_checked() {
        let (mut e, mut o, mut t) = fixture();
        e.side = "SELL".into();
        e.price = "0.45".into();
        e.buy_budget_usdc = None;
        e.buy_shares_exact = false;
        o.side = polymarket_client_sdk_v2::clob::types::Side::Sell;
        for trade in &mut t {
            trade.side = AccountTradeSide::Sell;
        }
        assert_eq!(
            settled_receipt(&e, &o, &t).unwrap().unwrap().filled_qty(),
            Decimal::from(2)
        );
        t[0].price = Decimal::new(4, 1);
        assert!(settled_receipt(&e, &o, &t).is_err());
    }

    #[test]
    fn delayed_fak_budget_buy_and_inconsistent_trade_sets() {
        let (mut e, o, mut t) = fixture();
        e.buy_shares_exact = false;
        assert_eq!(
            settled_receipt(&e, &o, &t).unwrap().unwrap().filled_qty(),
            Decimal::from(2)
        );
        t[0].size = Decimal::from(2);
        assert!(settled_receipt(&e, &o, &t).unwrap().is_none());
        t[0].size = Decimal::ONE;
        let mut extra = t[0].clone();
        extra.trade_id = "unexpected".into();
        t.push(extra);
        assert!(settled_receipt(&e, &o, &t).unwrap().is_none());
    }
}
