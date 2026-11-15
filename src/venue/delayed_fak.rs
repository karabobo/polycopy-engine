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
    // BUY FAK original_size is rounded by the venue and is not a cap on
    // received shares. Use the exact confirmed trade total below, as the BUY
    // receipt contract does; SELL quantities remain bounded by requested shares.
    if order.original_size < Decimal::ZERO
        || (envelope.side == "SELL" && order.size_matched > order.original_size)
    {
        return Err("invalid delayed FAK order quantities".into());
    }
    if order.size_matched == Decimal::ZERO {
        // Zero-fill is proven only when no trade carries this order hash in
        // either role. A FAK cannot rest, so a maker-side appearance is
        // contradictory venue evidence (as in `confirmed_history`), never
        // proof of zero fill that could release a GTD continuation.
        if !matches!(status.as_str(), "canceled" | "cancelled")
            || !expected.is_empty()
            || trades.iter().any(|t| {
                t.taker_order_id == order.id || t.maker_orders.iter().any(|m| m.order_id == order.id)
            })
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
        // Venue trade prices can be derived from six-decimal transfers. Restore
        // each transfer's collateral precision before comparing or booking it.
        principal += (trade.size * trade.price)
            .round_dp_with_strategy(6, rust_decimal::RoundingStrategy::MidpointAwayFromZero);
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

/// Complete authenticated history is necessary but insufficient without a terminal order.
/// The caller must corroborate these totals against the mature independent chain window.
pub(super) fn confirmed_history(
    envelope: &PreparedOrderEnvelope,
    trades: &[AccountTrade],
) -> Result<Option<(Decimal, Decimal)>, String> {
    if envelope.order_type != "FAK" {
        return Err("recovery requires FAK".into());
    }
    let limit = Decimal::from_str(&envelope.price).map_err(|_| "invalid signed limit")?;
    let side = match envelope.side.as_str() {
        "BUY" => AccountTradeSide::Buy,
        "SELL" => AccountTradeSide::Sell,
        _ => return Err("invalid side".into()),
    };
    let mut seen = HashMap::new();
    let mut qty = Decimal::ZERO;
    let mut principal = Decimal::ZERO;
    for t in trades {
        let maker_match = t
            .maker_orders
            .iter()
            .any(|m| m.order_id == envelope.expected_taker_order_id);
        if t.taker_order_id != envelope.expected_taker_order_id && !maker_match {
            continue;
        }
        if maker_match
            || t.role != AccountTradeRole::Taker
            || t.token_id.to_string() != envelope.token_id
            || t.side != side
            || t.status != AccountTradeStatus::Confirmed
            || t.trade_id.is_empty()
            || t.size <= Decimal::ZERO
            || t.price <= Decimal::ZERO
            || t.price >= Decimal::ONE
            || (side == AccountTradeSide::Buy && t.price > limit)
            || (side == AccountTradeSide::Sell && t.price < limit)
        {
            return Err("delayed FAK history is pending or conflicting".into());
        }
        if let Some(old) = seen.insert(t.trade_id.as_str(), t) {
            if old != t {
                return Err("conflicting history duplicates".into());
            }
            continue;
        }
        qty = qty.checked_add(t.size).ok_or("fill quantity overflow")?;
        principal = principal
            .checked_add(
                t.size
                    .checked_mul(t.price)
                    .ok_or("fill principal overflow")?
                    .round_dp_with_strategy(6, rust_decimal::RoundingStrategy::MidpointAwayFromZero),
            )
            .ok_or("fill principal overflow")?;
    }
    Ok((!seen.is_empty()).then_some((qty, principal)))
}

pub(super) fn corroborated_receipt(
    envelope: &PreparedOrderEnvelope,
    qty: Decimal,
    principal: Decimal,
    chain_qty: Decimal,
    chain_principal: Decimal,
) -> Result<OrderReceipt, String> {
    if envelope.side != "BUY"
        || qty <= Decimal::ZERO
        || principal <= Decimal::ZERO
        || qty != chain_qty
        || principal != chain_principal
    {
        return Err("authenticated and chain fill totals disagree".into());
    }
    receipt_from_submitted_envelope(envelope, principal, qty)
}

/// Query failures do not suppress the independent complete-history read.
pub(super) async fn recover<O, H, P, F>(
    envelope: &PreparedOrderEnvelope,
    submitted: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
    order: O,
    history: H,
    prove: P,
) -> Result<Option<OrderReceipt>, String>
where
    O: std::future::Future<Output = Result<OpenOrderResponse, String>>,
    H: std::future::Future<Output = Result<Vec<AccountTrade>, String>>,
    P: FnOnce(Option<(Decimal, Decimal)>, chrono::DateTime<chrono::Utc>) -> F,
    F: std::future::Future<Output = Result<OrderReceipt, String>>,
{
    if envelope.order_type != "FAK" || submitted > now {
        return Err("invalid delayed FAK recovery input".into());
    }
    let (order, trades) = tokio::join!(
        tokio::time::timeout(std::time::Duration::from_secs(2), order),
        history
    );
    let trades = trades?;
    if let Ok(Ok(order)) = order {
        // Live or conflicting venue evidence cannot be overridden by chain absence.
        return settled_receipt(envelope, &order, &trades);
    }
    let settled = submitted
        .checked_add_signed(chrono::Duration::minutes(30))
        .ok_or("invalid settlement time")?;
    if now < settled {
        return Ok(None);
    }
    prove(confirmed_history(envelope, &trades)?, settled)
        .await
        .map(Some)
}

pub(super) async fn recover_chain(
    envelope: &PreparedOrderEnvelope,
    submitted: chrono::DateTime<chrono::Utc>,
    settled: chrono::DateTime<chrono::Utc>,
    history: Option<(Decimal, Decimal)>,
    rpc: &super::gtd_chain_evidence::Rpc,
    maker: &str,
) -> Result<OrderReceipt, String> {
    use super::gtd_chain_evidence::{FillScanRequest, ScanRequest};
    let after = submitted
        .checked_sub_signed(chrono::Duration::seconds(1))
        .ok_or("invalid submission time")?;
    let first = rpc
        .first_block_at(
            after
                .timestamp()
                .try_into()
                .map_err(|_| "invalid submission timestamp")?,
        )
        .await?;
    let end = u64::try_from(settled.timestamp())
        .map_err(|_| "invalid settlement timestamp")?
        .checked_add(u64::from(settled.timestamp_subsec_nanos() != 0))
        .ok_or("settlement timestamp overflow")?;
    let last = rpc.first_block_at(end).await?;
    let receipt = match history {
        Some((qty, principal)) => {
            if envelope.side != "BUY" {
                return Err("delayed SELL requires terminal venue evidence".into());
            }
            let proof = rpc
                .prove_fills(FillScanRequest {
                    order_hash: &envelope.expected_taker_order_id,
                    maker,
                    token: &envelope.token_id,
                    start: first,
                    end: last,
                    submitted,
                    settled,
                    limit_price: Decimal::from_str(&envelope.price)
                        .map_err(|_| "invalid signed limit")?,
                })
                .await?;
            corroborated_receipt(envelope, qty, principal, proof.shares(), proof.usdc())?
        }
        None => {
            rpc.prove_zero(ScanRequest {
                order_hash: &envelope.expected_taker_order_id,
                maker,
                token: &envelope.token_id,
                start: first,
                end: last,
                submitted,
                settled,
            })
            .await?;
            receipt_from_submitted_envelope(envelope, Decimal::ZERO, Decimal::ZERO)?
        }
    };
    // A mature absence window is not a maximum venue settlement time. Any
    // later (including unfinalized) fill vetoes release until histories agree.
    rpc.require_no_later_fills(&envelope.expected_taker_order_id, last)
        .await?;
    Ok(receipt)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn delayed_recovery_reads_history_after_lookup_failure_and_gates_chain_proofs() {
        for mode in [
            "404",
            "timeout",
            "confirmed",
            "history-error",
            "pending",
            "live",
            "immature",
            "wrong-order",
            "proof-error",
        ] {
            let (e, mut order, mut trades) = fixture();
            let submitted = chrono::DateTime::from_timestamp(1700000000, 0).unwrap();
            let now =
                submitted + chrono::Duration::minutes(if mode == "immature" { 29 } else { 35 });
            let read_history = std::cell::Cell::new(false);
            let read_chain = std::cell::Cell::new(false);
            if mode == "pending" {
                trades[0].status = AccountTradeStatus::Mined;
            }
            if mode == "live" {
                order.status = polymarket_client_sdk_v2::clob::types::OrderStatusType::Live;
            }
            if mode == "wrong-order" {
                order.id = "wrong-order".into();
            }
            let result = recover(
                &e,
                submitted,
                now,
                async {
                    if mode == "timeout" {
                        return std::future::pending().await;
                    }
                    if matches!(mode, "live" | "wrong-order") {
                        Ok(order)
                    } else {
                        Err("lookup failed".into())
                    }
                },
                async {
                    read_history.set(true);
                    match mode {
                        "history-error" => Err("pagination failed".into()),
                        "confirmed" | "pending" => Ok(trades),
                        _ => Ok(vec![]),
                    }
                },
                |totals, end| {
                    read_chain.set(true);
                    assert_eq!(end, submitted + chrono::Duration::minutes(30));
                    let receipt = if mode == "proof-error" {
                        Err("RPC evidence unavailable".into())
                    } else if let Some((q, p)) = totals {
                        corroborated_receipt(&e, q, p, q, p)
                    } else {
                        receipt_from_submitted_envelope(&e, Decimal::ZERO, Decimal::ZERO)
                    };
                    std::future::ready(receipt)
                },
            )
            .await;
            assert!(read_history.get(), "{mode}");
            assert_eq!(
                read_chain.get(),
                matches!(mode, "404" | "timeout" | "confirmed" | "proof-error"),
                "{mode}"
            );
            match mode {
                "404" | "timeout" => {
                    assert_eq!(result.unwrap().unwrap().filled_qty(), Decimal::ZERO)
                }
                "confirmed" => assert_eq!(result.unwrap().unwrap().filled_qty(), Decimal::from(2)),
                "live" | "immature" => assert!(result.unwrap().is_none()),
                _ => assert!(result.is_err(), "{mode}"),
            }
        }
    }

    struct RecoveryRpc {
        mode: &'static str,
    }
    #[async_trait::async_trait]
    impl super::super::gtd_chain_evidence::RpcTransport for RecoveryRpc {
        async fn call(
            &self,
            url: &str,
            method: &str,
            params: serde_json::Value,
        ) -> Result<serde_json::Value, String> {
            use super::super::gtd_chain_evidence::TOPIC;
            use serde_json::json;
            let value = match method {
                "eth_blockNumber" => json!(if self.mode == "immature" {
                    "0x12c"
                } else {
                    "0x1f4"
                }),
                "eth_getBlockByNumber" => {
                    let n = u64::from_str_radix(
                        params[0].as_str().unwrap().trim_start_matches("0x"),
                        16,
                    )
                    .unwrap();
                    json!({"number":format!("0x{n:x}"),"timestamp":format!("0x{:x}",n*10),"hash":format!("0x{}","a".repeat(64))})
                }
                "eth_getLogs" => {
                    if self.mode == "rpc-error" && url == "https://rpc-b" {
                        return Err("read failed".into());
                    }
                    if self.mode == "timeout" {
                        return std::future::pending().await;
                    }
                    let from = u64::from_str_radix(
                        params[0]["fromBlock"]
                            .as_str()
                            .unwrap()
                            .trim_start_matches("0x"),
                        16,
                    )
                    .unwrap();
                    let to = u64::from_str_radix(
                        params[0]["toBlock"]
                            .as_str()
                            .unwrap()
                            .trim_start_matches("0x"),
                        16,
                    )
                    .unwrap();
                    let control = params[0]["topics"].as_array().unwrap().len() == 1;
                    let block = if self.mode == "late-finalized" {
                        200
                    } else {
                        450
                    };
                    let late = matches!(self.mode, "late-finalized" | "late-unfinalized")
                        && from <= block
                        && block <= to;
                    if control || late {
                        json!([{"removed":false,"address":params[0]["address"],"blockNumber":format!("0x{:x}",if late{block}else{from}),
                        "blockHash":format!("0x{}","a".repeat(64)),"transactionHash":format!("0x{}","b".repeat(64)),"logIndex":"0x0",
                        "topics":[TOPIC,format!("0x{}",if late {"c"} else {"d"}.repeat(64))],"data":"0x"}])
                    } else {
                        json!([])
                    }
                }
                _ => panic!("unexpected method"),
            };
            Ok(json!({"jsonrpc":"2.0","id":1,"result":value}))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_fak_production_chain_path_requires_maturity_complete_rpc_and_empty_later_tail()
    {
        for mode in [
            "zero",
            "immature",
            "rpc-error",
            "late-finalized",
            "late-unfinalized",
            "timeout",
        ] {
            let (mut e, _, _) = fixture();
            e.expected_taker_order_id = format!("0x{}", "c".repeat(64));
            let rpc = super::super::gtd_chain_evidence::Rpc {
                transport: std::sync::Arc::new(RecoveryRpc { mode }),
                endpoints: vec!["https://rpc-a".into(), "https://rpc-b".into()],
            };
            let submitted = chrono::DateTime::from_timestamp(100, 0).unwrap();
            let settled = submitted + chrono::Duration::minutes(30);
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(120),
                recover(
                    &e,
                    submitted,
                    settled + chrono::Duration::minutes(5),
                    std::future::ready(Err("404".into())),
                    std::future::ready(Ok(vec![])),
                    |history, end| {
                        recover_chain(
                            &e,
                            submitted,
                            end,
                            history,
                            &rpc,
                            "0x1111111111111111111111111111111111111111",
                        )
                    },
                ),
            )
            .await;
            if mode == "zero" {
                assert_eq!(
                    result.unwrap().unwrap().unwrap().filled_qty(),
                    Decimal::ZERO
                );
            } else if mode == "timeout" {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err(), "{mode}");
            }
        }
    }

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
    fn delayed_fak_buy_settles_confirmed_shares_above_rounded_original_size() {
        for (original, matched, limit, price) in [
            ("6.9444", "6.944442", "0.724", "0.72"),
            ("10.204", "10.204082", "0.494", "0.49"),
        ] {
            for exact_shares in [false, true] {
                let (mut envelope, mut order, mut trades) = fixture();
                envelope.price = limit.into();
                envelope.size = original.into();
                envelope.buy_budget_usdc = Some("5".into());
                envelope.buy_shares_exact = exact_shares;
                order.original_size = original.parse().unwrap();
                order.size_matched = matched.parse().unwrap();
                order.price = price.parse().unwrap();
                order.associate_trades = vec!["a".into()];
                trades.truncate(1);
                trades[0].size = matched.parse().unwrap();
                trades[0].price = price.parse().unwrap();
                let receipt = settled_receipt(&envelope, &order, &trades)
                    .expect("confirmed BUY fills must not be capped by rounded original_size")
                    .expect("complete confirmed trade must settle");
                assert_eq!(receipt.filled_qty(), order.size_matched);
                let principal = (trades[0].size * trades[0].price)
                    .round_dp_with_strategy(6, rust_decimal::RoundingStrategy::MidpointAwayFromZero);
                assert_eq!(receipt.executed_principal(), Some(principal));
                let recovered = confirmed_history(&envelope, &trades).unwrap().unwrap();
                assert_eq!(recovered, (order.size_matched, principal));
                assert!(corroborated_receipt(
                    &envelope, recovered.0, recovered.1, order.size_matched, principal
                ).is_ok());
                assert_eq!(receipt.remaining_qty(), Decimal::ZERO);
                // The relaxed BUY bound must not accept an incomplete trade total.
                trades[0].size -= Decimal::new(1, 6);
                assert!(settled_receipt(&envelope, &order, &trades).unwrap().is_none());
            }
        }
    }

    #[test]
    fn delayed_fak_sell_rejects_shares_above_original_size() {
        let (mut envelope, mut order, mut trades) = fixture();
        envelope.side = "SELL".into();
        envelope.buy_budget_usdc = None;
        envelope.buy_shares_exact = false;
        order.side = polymarket_client_sdk_v2::clob::types::Side::Sell;
        order.original_size = Decimal::new(19999, 4);
        for trade in &mut trades {
            trade.side = AccountTradeSide::Sell;
        }
        assert!(settled_receipt(&envelope, &order, &trades).is_err());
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
    /// Regression: a cancelled zero-match FAK whose hash appears as a maker
    /// member of a confirmed trade is contradictory evidence, not zero fill.
    #[test]
    fn delayed_fak_zero_is_not_proven_when_order_appears_as_maker() {
        use crate::venue::intl_clob::AccountTradeMakerFill;
        let (e, mut o, t) = fixture();
        o.size_matched = Decimal::ZERO;
        o.associate_trades.clear();
        o.status = polymarket_client_sdk_v2::clob::types::OrderStatusType::Canceled;
        let mut maker_hit = t[0].clone();
        maker_hit.taker_order_id = "someone-else".into();
        maker_hit.role = AccountTradeRole::Maker;
        maker_hit.maker_orders = vec![AccountTradeMakerFill {
            order_id: "order-a".into(),
            asset_id: "123456".parse().unwrap(),
            side: AccountTradeSide::Buy,
            price: Decimal::new(5, 1),
            matched_amount: Decimal::ONE,
        }];
        assert!(
            settled_receipt(&e, &o, std::slice::from_ref(&maker_hit))
                .unwrap()
                .is_none(),
            "a maker-side appearance must block the zero-fill receipt"
        );
        // An unrelated maker member does not block a proven zero fill.
        maker_hit.maker_orders[0].order_id = "unrelated".into();
        assert_eq!(
            settled_receipt(&e, &o, &[maker_hit]).unwrap().unwrap().filled_qty(),
            Decimal::ZERO
        );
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
    #[test]
    fn missing_order_recovery_requires_confirmed_history_and_equal_chain_totals() {
        let (e, _, mut trades) = fixture();
        let (q, p) = confirmed_history(&e, &trades).unwrap().unwrap();
        assert_eq!(
            corroborated_receipt(&e, q, p, q, p).unwrap().filled_qty(),
            q
        );
        assert!(corroborated_receipt(&e, q, p, q + Decimal::ONE, p).is_err());
        assert!(corroborated_receipt(&e, q, p, q, p + Decimal::ONE).is_err());
        assert!(confirmed_history(&e, &[]).unwrap().is_none());
        for state in [
            AccountTradeStatus::Matched,
            AccountTradeStatus::Mined,
            AccountTradeStatus::Failed,
            AccountTradeStatus::Unknown,
        ] {
            trades[0].status = state;
            assert!(confirmed_history(&e, &trades).is_err());
        }
    }
}
