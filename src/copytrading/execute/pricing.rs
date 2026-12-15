use super::*;

/// How far this order may move from the leader's own fill price to cross the
/// spread. The result is a ceiling, not a target: an FAK order pays the
/// resting ask, so a wider tolerance buys reach, not a worse price.
///
/// Two tolerances, and the wider one wins. A basis-point tolerance scales
/// with the price, which is the wrong shape for a book quoted in fixed ticks
/// -- on a 0.01 tick, 200 bps is 0.006 at a price of 0.29 and cannot move the
/// limit by even one tick, while the same 200 bps is 0.013 at 0.66. An
/// operator who configures both means both, so taking the smaller would be
/// silently ignoring one of them.
pub(super) fn apply_tolerance(
    event_price: Decimal,
    tolerance_bps: i64,
    tolerance_abs: Decimal,
    side: Side,
) -> Decimal {
    let proportional = event_price * Decimal::new(tolerance_bps, 4); // bps / 10_000
    let tolerance = proportional.max(tolerance_abs);
    // Keep BUY ceilings below 1.00 before alignment to the price step.
    const BUY_CEILING: Decimal = Decimal::from_parts(999999, 0, 0, false, 6); // 0.999999
    match side {
        // Willing to pay slightly more than the leader did, to raise the
        // odds an FAK buy actually crosses the spread.
        Side::Buy => (event_price + tolerance).min(BUY_CEILING),
        // Willing to accept slightly less than the leader did.
        Side::Sell => (event_price - tolerance).max(Decimal::ZERO),
    }
}

/// CLOB orders accept at most two decimal places of outcome-token shares.
/// Always truncate a positive candidate instead of rounding it up: a SELL
/// must never exceed its confirmed available position. Shares-pinned GTD
/// BUYs reserve the cent ceiling of their cost separately.
/// Smallest share quantity an order can carry: `round_order_qty_down` keeps
/// two decimal places, so any lot below this rounds to an empty order.
pub(crate) const MIN_ORDER_QTY: Decimal = Decimal::from_parts(1, 0, 0, false, 2);

pub(crate) fn round_order_qty_down(qty: Decimal) -> Decimal {
    qty.round_dp_with_strategy(2, RoundingStrategy::ToZero)
}

/// The venue accepts at most cents on a market BUY's maker (USDC) side.
/// Rounding toward zero protects budget-driven market BUYs. Shares-pinned
/// GTD BUYs instead reserve the cent ceiling of their exact share cost.
pub(super) fn round_usdc_down(amount: Decimal) -> Decimal {
    amount.round_dp_with_strategy(2, RoundingStrategy::ToZero)
}

pub(super) fn ratio_buy_budget(qty: Decimal, price: Decimal, maker_only: bool) -> Decimal {
    let exact_cost = qty * price;
    if maker_only {
        (exact_cost * Decimal::new(100, 0)).ceil() / Decimal::new(100, 0)
    } else {
        round_usdc_down(exact_cost)
    }
}

/// Returns the greatest two-decimal share quantity whose persisted cost does
/// not exceed the Leader's per-order ceiling. Maker-only orders reserve the
/// cent ceiling of exact cost; marketable orders reserve the cent floor.
pub(super) fn max_ratio_qty_for_notional(
    max_notional: Decimal,
    price: Decimal,
    maker_only: bool,
) -> Decimal {
    if max_notional <= Decimal::ZERO || price <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let cent = Decimal::new(1, 2);
    let candidate_cost = if maker_only {
        max_notional
    } else {
        max_notional + cent
    };
    let mut qty = round_order_qty_down(candidate_cost / price);
    while qty > Decimal::ZERO && ratio_buy_budget(qty, price, maker_only) > max_notional {
        qty -= cent;
    }
    while ratio_buy_budget(qty + cent, price, maker_only) <= max_notional {
        qty += cent;
    }
    qty
}

/// Derives the expected market-BUY taker shares from its already-cent-rounded
/// maker budget. The CLOB permits `tick decimal places + 2` here (four places
/// for a 0.01 tick, five for 0.001); this value is informational/persisted
/// sizing, while the signed maker budget remains authoritative for spend.
pub(super) fn market_buy_shares_for_budget(
    budget: Decimal,
    price: Decimal,
    tick_size: Decimal,
) -> Decimal {
    if budget <= Decimal::ZERO || price <= Decimal::ZERO || tick_size <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    (budget / price).round_dp_with_strategy(tick_size.scale() + 2, RoundingStrategy::ToZero)
}

pub(super) fn round_price(price: Decimal, tick_size: Decimal, side: Side) -> Decimal {
    if tick_size <= Decimal::ZERO {
        return price;
    }
    let ticks = price / tick_size;
    let rounded_ticks = match side {
        // Round toward a price this side is still willing to accept: up
        // for a BUY's ceiling, down for a SELL's floor.
        Side::Buy => ticks.ceil(),
        Side::Sell => ticks.floor(),
    };
    // The Polymarket CLOB accepts only prices strictly below 1.00. A
    // ceil-rounded BUY can otherwise land at exactly 1.00 when the input
    // sits between `1 - tick` and 1.00 (e.g. 0.999 with tick 0.01).
    // Never emit a tick-aligned price at or above 1.00: step one tick
    // down, which still respects the BUY's "willing to pay up to" ceiling
    // by rounding to the highest tick strictly below 1.
    if side == Side::Buy && rounded_ticks * tick_size >= Decimal::ONE {
        return Decimal::ONE - tick_size;
    }
    rounded_ticks * tick_size
}

/// P2-5: enforce the policy absolute price band `[min_price, max_price]`
/// on the post-`round_price` limit price. The relative tolerance around
/// the leader's event price (`apply_tolerance`) is not enough: a stale,
/// manipulated, or near-zero/one event price would otherwise let a BUY
/// request `>= 1.00` (no real fill exists there) or a SELL request `<= 0.00`
/// (same on the other end). The band is the only absolute guard and the
/// single price rail before a decision is persisted and signed.
///
/// Returns `Ok(clamped_price)` when the band is a strict subset of the open
/// interval `(0, 1)`: the clamp then yields `min_price <= price <= max_price`,
/// so the result is guaranteed to be in `(0, 1)` as well. Returns `Err` when
/// the policy band itself is unsafe; the caller must reject rather than submit
/// a phantom-orderable price.
pub(super) fn clamp_to_policy_band(
    price: Decimal,
    min_price: Decimal,
    max_price: Decimal,
) -> Result<Decimal, &'static str> {
    if min_price <= Decimal::ZERO || max_price <= min_price || max_price >= Decimal::ONE {
        return Err("policy price band is not a strict subset of the open interval (0, 1)");
    }
    Ok(price.max(min_price).min(max_price))
}
