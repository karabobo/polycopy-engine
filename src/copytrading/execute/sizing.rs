use super::*;
use crate::copytrading::attempt_eligibility;

/// One sizing phase's result: the value sizing continues with, or the
/// outcome sizing stops at. A database fault stays the outer error.
type Step<T> = Result<Result<T, SizingOutcome>, ExecuteError>;

/// Unwraps a phase's value, or returns its stopping outcome from the
/// enclosing `size_and_reserve`-style function.
macro_rules! step {
    ($phase:expr) => {
        match $phase {
            Ok(value) => value,
            Err(outcome) => return Ok(outcome),
        }
    };
}

/// Inside a phase helper: unwraps a sub-phase's value, or passes its
/// stopping outcome up unchanged.
macro_rules! propagate {
    ($phase:expr) => {
        match $phase {
            Ok(value) => value,
            Err(outcome) => return Ok(Err(outcome)),
        }
    };
}

/// The absolute price limits a policy snapshot persists, parsed once.
struct PriceBounds {
    tolerance_abs: Decimal,
    min: Decimal,
    max: Decimal,
}

/// The side-specific sizing result, plus what admission must re-verify.
struct SideSizing {
    qty: Decimal,
    limit_price: Decimal,
    buy_budget: Option<Decimal>,
    available_for_fees: Decimal,
    /// The fresh venue figures this sizing was built from, re-applied at the
    /// admission transaction so the decision is written against the same
    /// observation that justified it rather than a re-read that happened later.
    collateral_read: Option<(Decimal, Decimal, i64)>,
    /// Which sizing branch produced this decision, and the strict sellable
    /// read it used. Both are re-checked at admission against the state a
    /// concurrent lane could have changed.
    balancing_applied: bool,
    sellable_basis: Option<Decimal>,
}

/// Sizes (or reuses an already-persisted decision for) one claimed intent.
/// Strict venue data is read before any write transaction begins (the
/// executor must not hold an SQLite write transaction across network I/O);
/// the reservation itself is one short transaction.
pub async fn size_and_reserve<B: StrictAccountBalanceReader>(
    pool: &SqlitePool,
    balance_reader: &B,
    claimed: &ClaimedIntent,
) -> Result<SizingOutcome, ExecuteError> {
    // A persisted decision is immutable, but it is not exempt from the FAK
    // deadline. A restart must never turn an expired decision into a late
    // submission. P2-2: previously this branch silently skipped the
    // check on either a missing deadline (None) or a malformed rfc3339
    // value (Err from parse_from_rfc3339). Both of those are now treated
    // as expired so an intent that the executor cannot prove is fresh
    // is never submitted. AGENTS.md: "An order submission that may have
    // crossed the network boundary is uncertain, not failed. Query it
    // first; without proven lookup and idempotency behavior, move the
    // account/token to `needs_reconcile` rather than retrying."
    // For a malformed deadline the safest analogue is "cannot prove
    // freshness" -> reject, not "submit anyway".
    if !decision_deadline_open(claimed) {
        return Ok(SizingOutcome::Expired);
    }

    let policy = load_policy_snapshot(pool, claimed.intent_id).await?;
    if claimed.side == Side::Buy
        && policy.selected_buy_tier.as_ref().is_some_and(|tier| {
            matches!(
                tier.sizing,
                crate::copytrading::notional_tiers::TierSizing::Skip
            )
        })
    {
        return Ok(SizingOutcome::Rejected("leader notional tier skips BUY"));
    }

    if let Some((qty, price, notional)) = claimed.existing_decision {
        return Ok(SizingOutcome::Decision(sized_decision(
            claimed,
            &policy,
            qty,
            price,
            (claimed.side == Side::Buy).then_some(notional),
        )?));
    }

    let ratio_fak_buy =
        claimed.side == Side::Buy && policy.size_ratio.is_some() && !policy.maker_only;
    let tick_size: Decimal = if ratio_fak_buy {
        match market_tick(balance_reader, &claimed.token_id).await {
            Some(tick) => tick,
            None => {
                return Ok(SizingOutcome::Rejected(
                    "size_ratio FAK market tick metadata unavailable",
                ))
            }
        }
    } else {
        policy
            .tick_size
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.tick_size"))?
    };
    let bounds = price_bounds(&policy)?;

    // Taken before the venue read is issued, not after it returns, so the
    // order of observations is the order they were taken.
    let collateral_read_sequence = crate::copytrading::funds::next_read_sequence(pool).await;
    let sizing = match claimed.side {
        Side::Sell => step!(size_sell(pool, balance_reader, claimed, &policy, &bounds).await?),
        Side::Buy => step!(
            size_buy(
                pool,
                balance_reader,
                claimed,
                &policy,
                &bounds,
                tick_size,
                ratio_fak_buy,
                collateral_read_sequence,
            )
            .await?
        ),
    };
    let SideSizing {
        qty,
        limit_price,
        buy_budget,
        ..
    } = sizing;

    let qty = if policy.uses_direct_post_only() {
        round_order_qty_down(qty)
    } else {
        qty
    };
    if qty <= Decimal::ZERO {
        return Ok(SizingOutcome::Rejected(
            "post-only quantity is below the share increment",
        ));
    }
    let planned_notional = buy_budget.unwrap_or(qty * limit_price);
    let fees = if claimed.side == Side::Buy && !policy.maker_only {
        match balance_reader.taker_fees(&claimed.token_id).await {
            Ok(fees) => Some(fees),
            Err(detail) => {
                return Ok(SizingOutcome::RejectedDetail(format!(
                    "taker fee parameters unavailable: {detail}"
                )))
            }
        }
    } else {
        None
    };
    let planned_fee = match fees {
        Some(fees) => match fees.maximum_for_budget(planned_notional, tick_size) {
            // Collateral has six decimals. Persist the same conservative amount
            // used by both admission checks and the durable funding hold.
            Ok(fee) => fee.round_dp_with_strategy(6, RoundingStrategy::ToPositiveInfinity),
            Err(reason) => return Ok(SizingOutcome::Rejected(reason)),
        },
        None => Decimal::ZERO,
    };
    if fees.is_some() && planned_notional + planned_fee > sizing.available_for_fees {
        if policy
            .selected_buy_tier
            .as_ref()
            .and_then(|tier| tier.fixed_usdc())
            .is_some()
        {
            return Ok(SizingOutcome::Rejected(
                "fixed tier buy principal plus fee exceeds available collateral",
            ));
        }
        return Ok(SizingOutcome::Rejected(
            "size_ratio buy budget exceeds available collateral",
        ));
    }
    // The CLOB refuses a marketable BUY below one USDC. This check is against
    // the exact cent-denominated maker budget that will be signed, never an
    // independently rounded shares-times-price estimate.
    if claimed.side == Side::Buy && planned_notional < Decimal::ONE {
        return Ok(SizingOutcome::Rejected(
            "computed buy notional is below the CLOB minimum of 1 USDC",
        ));
    }

    step!(
        persist_decision(
            pool,
            claimed,
            &policy,
            &SideSizing { qty, ..sizing },
            planned_notional,
            fees,
            planned_fee,
        )
        .await?
    );

    Ok(SizingOutcome::Decision(sized_decision(
        claimed,
        &policy,
        qty,
        limit_price,
        buy_budget,
    )?))
}

/// False when the decision deadline is missing, unparseable or past: an
/// intent the executor cannot prove fresh is never submitted.
fn decision_deadline_open(claimed: &ClaimedIntent) -> bool {
    match &claimed.decision_deadline_at {
        None => false,
        Some(deadline) => match chrono::DateTime::parse_from_rfc3339(deadline) {
            Ok(parsed) => chrono::Utc::now() <= parsed,
            Err(_) => false, // unparseable: fail closed
        },
    }
}

fn sized_decision(
    claimed: &ClaimedIntent,
    policy: &crate::copytrading::plan::PolicySnapshot,
    qty: Decimal,
    limit_price: Decimal,
    buy_budget: Option<Decimal>,
) -> Result<SizedDecision, ExecuteError> {
    Ok(SizedDecision {
        intent_id: claimed.intent_id,
        token_id: claimed.token_id.clone(),
        side: claimed.side,
        qty,
        limit_price,
        buy_budget,
        buy_shares_exact: claimed.side == Side::Buy
            && (policy.uses_direct_post_only()
                || ((policy.max_order_shares.is_some()
                    || policy.size_ratio.is_some()
                    || (policy.maker_only
                        && policy
                            .selected_buy_tier
                            .as_ref()
                            .and_then(|tier| tier.fixed_usdc())
                            .is_some()))
                    && (policy.maker_only || policy.size_ratio.is_none()))),
        maker_only: crate::copytrading::strategy::post_only(
            policy.execution_strategy.as_deref(),
            policy.maker_only,
            claimed.side,
        )
        .map_err(ExecuteError::Database)?,
        tick_size: None,
    })
}

/// The token's market tick, from the warm cache or one bounded cold fetch.
/// `None` means no usable tick: a cached value outside (0, 1) is never
/// refetched, and a cold fetch that fails, times out or returns a value
/// outside (0, 1) is unavailable.
async fn market_tick<B: StrictAccountBalanceReader>(
    balance_reader: &B,
    token_id: &str,
) -> Option<Decimal> {
    match balance_reader.cached_market_tick(token_id) {
        Some(tick) if tick > Decimal::ZERO && tick < Decimal::ONE => Some(tick),
        Some(_) => None,
        None => match tokio::time::timeout(std::time::Duration::from_millis(500), async {
            let _span =
                crate::copytrading::timing::span(crate::copytrading::timing::Stage::ColdTick);
            balance_reader.fetch_market_tick(token_id).await
        })
        .await
        {
            Ok(Ok(tick)) if tick > Decimal::ZERO && tick < Decimal::ONE => Some(tick),
            _ => None,
        },
    }
}

fn price_bounds(
    policy: &crate::copytrading::plan::PolicySnapshot,
) -> Result<PriceBounds, ExecuteError> {
    // Absent in a snapshot written before the field existed, and zero in a
    // config that sets only bps. Both mean "no flat tolerance", which leaves
    // the proportional one governing exactly as it did before.
    let tolerance_abs: Decimal = match policy.price_tolerance_abs.as_deref() {
        None => Decimal::ZERO,
        Some(raw) => raw
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.price_tolerance_abs"))?,
    };
    // P2-5: parse the absolute price band so clamp_to_policy_band can run
    // on the post-round_price limit. Without this parse the policy band
    // is silently ignored, which is the audit-flagged behaviour.
    let min: Decimal = policy
        .min_price
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.min_price"))?;
    let max: Decimal = policy
        .max_price
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_price"))?;
    Ok(PriceBounds {
        tolerance_abs,
        min,
        max,
    })
}

async fn size_sell<B: StrictAccountBalanceReader>(
    pool: &SqlitePool,
    balance_reader: &B,
    claimed: &ClaimedIntent,
    policy: &crate::copytrading::plan::PolicySnapshot,
    bounds: &PriceBounds,
) -> Step<SideSizing> {
    let lot = load_position_lot(
        pool,
        claimed.account_id,
        claimed.leader_id,
        &claimed.token_id,
    )
    .await?;
    let leader_lot = lot.qty;
    // A leader can sell a token that this follower never mirrored.
    // That is an expected no-op, not evidence that a strict venue
    // balance read returned a false zero. Do not issue a balance read
    // or open a reconciliation case when no virtual lot exists.
    if leader_lot <= Decimal::ZERO {
        return Ok(Err(SizingOutcome::Rejected(
            "no tracked virtual lot for leader sell",
        )));
    }
    // A dust remainder (a 50-share exit that filled 49.995295) can
    // never be sold: it rounds to an empty order. That is not
    // balance drift, so it rejects this one signal and opens no case.
    if leader_lot < MIN_ORDER_QTY {
        return Ok(Err(SizingOutcome::Rejected(
            "tracked lot is below the minimum order quantity",
        )));
    }
    let token =
        OutcomeTokenId::from_str(&claimed.token_id).map_err(|_| ExecuteError::InvalidTokenId)?;
    let strict_available = match balance_reader.position_for_token_strict(&token).await {
        Ok(balance) => balance,
        Err(_) => {
            return Ok(Err(SizingOutcome::NeedsReconcile(
                "strict token balance query failed",
            )))
        }
    };
    let other_reservations = sum_other_active_reservations(
        pool,
        claimed.account_id,
        &claimed.token_id,
        claimed.intent_id,
    )
    .await?;
    let account_sellable = (strict_available - other_reservations).max(Decimal::ZERO);
    // Apply the same persisted copy ratio to each BUY and SELL event.
    // Legacy fixed-share/notional policies retain full-lot exits.
    let target_sell = match policy.size_ratio.as_deref() {
        Some(raw_ratio) => {
            let ratio: Decimal = raw_ratio
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.size_ratio"))?;
            if ratio <= Decimal::ZERO || ratio > Decimal::ONE {
                return Ok(Err(SizingOutcome::Rejected(
                    "SELL size_ratio must be in (0, 1]",
                )));
            }
            let target =
                round_order_qty_down(load_event_size(pool, claimed.intent_id).await? * ratio);
            if target <= Decimal::ZERO {
                return Ok(Err(SizingOutcome::Rejected(
                    "size_ratio produced a non-positive sell target",
                )));
            }
            target
        }
        None => leader_lot,
    };
    let sell_qty = round_order_qty_down(
        target_sell
            .min(leader_lot)
            .min(account_sellable)
            .max(Decimal::ZERO),
    );
    if sell_qty <= Decimal::ZERO {
        if other_reservations > Decimal::ZERO {
            return Ok(Err(SizingOutcome::Rejected(
                "sell position is already reserved by an earlier order",
            )));
        }
        // A lot this account filled moments ago is not drift: the
        // venue's balance view simply trails its own matching engine.
        // Measured on the live ledger, a mirrored exit read the new
        // balance successfully 2.7s after the buy filled and read
        // zero at 1.25s -- the two outcomes differ by 1.5 seconds.
        // Before this branch existed, that race opened a
        // balance_drift case, and because an open case fails the
        // startup check, one leader re-entering and exiting inside
        // two seconds stopped copying for every leader.
        //
        // The grace window is deliberately far wider than any
        // propagation delay observed, because it is not trading off
        // against much: genuine drift does not heal on its own, so a
        // lot still missing from the venue a minute after this
        // account filled it will be caught by the next sell on that
        // token or by reconcile-preflight.
        if lot
            .age_seconds
            .is_some_and(|age| age < LOT_VISIBILITY_GRACE_SECONDS)
        {
            return Ok(Err(SizingOutcome::Rejected(
                "leader sell arrived before this account's own fill was visible on the venue",
            )));
        }
        // A nonzero tracked lot but no strict sellable balance is a
        // genuine discrepancy. Unlike a missing virtual lot above,
        // it must remain blocked for reconciliation.
        return Ok(Err(SizingOutcome::NeedsReconcile(
            "computed sell quantity is not positive",
        )));
    }
    let event_price = load_event_price(pool, claimed.intent_id).await?;
    // SELL rejects the cold-cache path only after the strict balance read,
    // so a token query error stays NeedsReconcile (AGENTS.md: a token-query
    // error is never a zero position). The strict balance read already
    // succeeded; now require the market tick before pricing on it.
    let Some(sell_tick) = market_tick(balance_reader, &claimed.token_id).await else {
        return Ok(Err(SizingOutcome::Rejected(
            "sell market tick metadata unavailable",
        )));
    };
    let mut price = round_price(
        apply_tolerance(
            event_price,
            policy.price_tolerance_bps,
            bounds.tolerance_abs,
            claimed.side,
        ),
        sell_tick,
        claimed.side,
    );
    // On a 0.001-tick market with a sub-cent leader price and a
    // generous absolute tolerance, the floored price can hit 0.
    // Lifting it via the policy band would create a SELL above the
    // leader and above the bids, which never fills and parks the
    // lot to resolution. Use one market tick instead.
    if price <= Decimal::ZERO {
        price = sell_tick;
    }
    // P2-5: enforce the absolute policy band on the post-round
    // price. A clamp result outside (0, 1) is a local rejection
    // (matches the existing SizingOutcome::Rejected surface used
    // for the "no tracked virtual lot" path a few lines above).
    let price = match clamp_to_policy_band(price, bounds.min, bounds.max) {
        Ok(price) => price,
        Err(reason) => {
            return Ok(Err(SizingOutcome::Rejected(reason)));
        }
    };
    // Defense in depth: never hand the venue a price at or above
    // 1.00 even if policy or tick rounding somehow produced one.
    // The Polymarket CLOB rejects 1.00 locally; the executor must
    // do the same so a misconfigured policy cannot trigger the
    // circuit-breaker safety stop.
    let price = match defensively_cap_below_one(price) {
        Ok(price) => price,
        Err(reason) => {
            return Ok(Err(SizingOutcome::Rejected(reason)));
        }
    };
    Ok(Ok(SideSizing {
        qty: sell_qty,
        limit_price: price,
        buy_budget: None,
        available_for_fees: Decimal::ZERO,
        collateral_read: None,
        balancing_applied: false,
        sellable_basis: Some(strict_available),
    }))
}

#[allow(clippy::too_many_arguments)]
async fn size_buy<B: StrictAccountBalanceReader>(
    pool: &SqlitePool,
    balance_reader: &B,
    claimed: &ClaimedIntent,
    policy: &crate::copytrading::plan::PolicySnapshot,
    bounds: &PriceBounds,
    tick_size: Decimal,
    ratio_fak_buy: bool,
    collateral_read_sequence: i64,
) -> Step<SideSizing> {
    let event_size = load_event_size(pool, claimed.intent_id).await?;
    let event_price = load_event_price(pool, claimed.intent_id).await?;
    // EXEC-31 phase 3: a V2-market BUY is held to its own per-order cap on
    // top of the policy's. Lowering the policy cap shrinks proportional and
    // notional sizing; the final check below rejects modes that never shrink.
    let v2_cap = match balance_reader.v2_buy_cap(&claimed.token_id).await {
        Ok(cap) => cap,
        Err(_) => {
            return Ok(Err(SizingOutcome::Rejected(
                "market version unavailable for V2 BUY cap",
            )))
        }
    };
    let capped_policy;
    let policy = match v2_cap {
        Some(cap) => {
            let current: Decimal = policy
                .max_order_notional
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_order_notional"))?;
            let mut capped = policy.clone();
            capped.max_order_notional = current.min(cap).normalize().to_string();
            capped_policy = capped;
            &capped_policy
        }
        None => policy,
    };
    let limit_price = match buy_limit_price(policy, bounds, event_price, tick_size, ratio_fak_buy) {
        Ok(price) => price,
        Err(reason) => return Ok(Err(SizingOutcome::Rejected(reason))),
    };
    let (available_collateral, collateral_read) = propagate!(
        available_collateral(pool, balance_reader, claimed, collateral_read_sequence).await?
    );
    // A marketable BUY is denominated by the CLOB maker-side USDC
    // amount. Round that budget down to cents *before* signing;
    // rounding shares and price independently leaves a maker amount
    // such as 1.72 * 0.58 = 0.9976, which the CLOB rejects.
    // A leader can intentionally cross both outcomes of one
    // condition. In that opt-in mode, close only this account's
    // *outstanding* same-market delta. In particular, do not size
    // every split hedge leg to the sibling's whole position: after a
    // successful first balancing fill that would over-hedge every
    // later leg. Only confirmed virtual lots participate; pending
    // intents, maker-side counterparty data, and uncorrelated chain
    // observations cannot establish a position for sizing.
    let balancing_target = if policy.balance_within_market {
        let (sibling_qty, this_qty) = load_same_market_lot_quantities(pool, claimed).await?;
        (sibling_qty > Decimal::ZERO).then_some((sibling_qty - this_qty).max(Decimal::ZERO))
    } else {
        None
    };
    let balancing_applied = matches!(balancing_target, Some(target) if target > Decimal::ZERO);
    let (buy_budget, pinned_shares) = match balancing_target {
        Some(target_qty) if target_qty > Decimal::ZERO => {
            let budget = round_usdc_down(target_qty * limit_price);
            // Like fixed-share sizing, an explicit balancing target
            // is all-or-nothing: shrinking it would preserve the
            // imbalance the policy was enabled to eliminate.
            if budget > available_collateral {
                return Ok(Err(SizingOutcome::Rejected(
                    "same-market balancing buy budget exceeds available collateral",
                )));
            }
            (budget, None)
        }
        _ => propagate!(policy_buy_budget(
            claimed,
            policy,
            event_size,
            event_price,
            limit_price,
            tick_size,
            available_collateral
        )?),
    };
    if v2_cap.is_some_and(|cap| buy_budget > cap) {
        return Ok(Err(SizingOutcome::Rejected(
            "V2 market buy budget exceeds the V2 per-order cap",
        )));
    }
    let qty = pinned_shares
        .unwrap_or_else(|| market_buy_shares_for_budget(buy_budget, limit_price, tick_size));
    if qty <= Decimal::ZERO {
        // Another intent can exhaust available cash before this one
        // sizes; cent rounding can also leave no executable quantity.
        // Neither is evidence of drift. Reject only this intent so a
        // funded peer can still submit without an account-wide fuse.
        return Ok(Err(SizingOutcome::Rejected(
            "computed buy quantity is not positive",
        )));
    }
    Ok(Ok(SideSizing {
        qty,
        limit_price,
        buy_budget: Some(buy_budget),
        available_for_fees: available_collateral,
        collateral_read,
        balancing_applied,
        sellable_basis: None,
    }))
}

/// The tick-aligned BUY limit inside the leader tolerance and policy band.
fn buy_limit_price(
    policy: &crate::copytrading::plan::PolicySnapshot,
    bounds: &PriceBounds,
    event_price: Decimal,
    tick_size: Decimal,
    ratio_fak_buy: bool,
) -> Result<Decimal, &'static str> {
    let price_ceiling = apply_tolerance(
        event_price,
        policy.price_tolerance_bps,
        bounds.tolerance_abs,
        Side::Buy,
    );
    // Tick alignment must stay inside the authorized BUY ceiling.
    // Rounding up can add almost a full tick beyond the tolerance;
    // the FAK-to-GTD fallback would then inherit that excessive cap.
    let limit_price = if tick_size > Decimal::ZERO {
        (price_ceiling / tick_size).floor() * tick_size
    } else {
        price_ceiling
    };
    if bounds.min > limit_price {
        return Err("buy minimum price exceeds leader tolerance");
    }
    // P2-5: same absolute-band enforcement as the SELL branch.
    let limit_price = clamp_to_policy_band(limit_price, bounds.min, bounds.max)?;
    // Defense in depth: same one-dollar safety rail as SELL.
    let limit_price = defensively_cap_below_one(limit_price)?;
    if ratio_fak_buy && limit_price % tick_size != Decimal::ZERO {
        return Err("size_ratio FAK policy band is not aligned to market tick");
    }
    Ok(limit_price)
}

/// The collateral this BUY may size against, and the strict venue read it
/// came from when neither shared funding nor the venue cash cache answered.
async fn available_collateral<B: StrictAccountBalanceReader>(
    pool: &SqlitePool,
    balance_reader: &B,
    claimed: &ClaimedIntent,
    collateral_read_sequence: i64,
) -> Step<(Decimal, Option<(Decimal, Decimal, i64)>)> {
    let local_funds = match crate::copytrading::shared_funding::available_with_conn(
        &mut *pool
            .acquire()
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?,
        claimed.account_id,
        Some(claimed.intent_id),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    {
        Ok(view) => view,
        // A closed gate is a refusal to act now, not a database fault:
        // the caller must skip this signal without latching the fuse.
        Err(message) if message == crate::copytrading::shared_funding::ADMISSION_CLOSED => {
            return Ok(Err(SizingOutcome::AdmissionClosed));
        }
        Err(message) => return Err(ExecuteError::Database(message)),
    };
    if let Some(view) = local_funds {
        return Ok(Ok((view.available, None)));
    }
    // FUND-10: the opt-in venue cash cache replaces the synchronous
    // collateral read. A cold, stale or errored cache is a
    // recoverable not-admitted outcome: the executor never falls
    // back to a venue request on this path.
    let mut cash_conn = pool
        .acquire()
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    let cash_admission = crate::copytrading::venue_cash_cache::admission_with_conn(
        &mut cash_conn,
        claimed.account_id,
        Some(claimed.intent_id),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(ExecuteError::Database)?;
    drop(cash_conn);
    match cash_admission {
        Some(crate::copytrading::venue_cash_cache::CacheAdmission::Ready(view)) => {
            return Ok(Ok((view.available, None)));
        }
        Some(crate::copytrading::venue_cash_cache::CacheAdmission::NotReady(reason)) => {
            return Ok(Err(SizingOutcome::CashCacheNotReady(reason.as_str())));
        }
        None => {}
    }
    let balance_span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::Balance);
    let strict_collateral = match balance_reader.collateral_balance_strict().await {
        Ok(balance) => balance,
        Err(_) => {
            return Ok(Err(SizingOutcome::NeedsReconcile(
                "strict collateral balance query failed",
            )))
        }
    };
    let strict_allowance = match balance_reader.collateral_allowance_strict().await {
        Ok(allowance) => allowance,
        Err(_) => {
            return Ok(Err(SizingOutcome::NeedsReconcile(
                "strict collateral allowance query failed",
            )))
        }
    };
    drop(balance_span);
    // Availability is derived inside a write transaction, not from a
    // read taken outside one. Reading the balance and every other
    // intent's reservation outside the transaction that writes this
    // intent's decision is what let two concurrent lanes admit
    // against the same money. The value here is still only a
    // *candidate*: `reverify_admission` re-derives it in the very
    // transaction that persists the decision, which is the only place
    // it can be trusted.
    let candidate_collateral = read_collateral_atomically(
        pool,
        claimed.account_id,
        strict_collateral,
        strict_allowance,
        collateral_read_sequence,
    )
    .await?;
    Ok(Ok((
        candidate_collateral.available,
        Some((
            strict_collateral,
            strict_allowance,
            collateral_read_sequence,
        )),
    )))
}

/// The BUY budget the policy's sizing mode authorizes, and the share count
/// it pins when that mode fixes shares rather than USDC.
fn policy_buy_budget(
    claimed: &ClaimedIntent,
    policy: &crate::copytrading::plan::PolicySnapshot,
    event_size: Decimal,
    event_price: Decimal,
    limit_price: Decimal,
    tick_size: Decimal,
    available_collateral: Decimal,
) -> Step<(Decimal, Option<Decimal>)> {
    // Proportional-sizing branch (size_ratio) takes precedence
    // over the flat max_order_shares branch: leader 2's
    // per-leg amounts vary by conviction ($15-36 in the real
    // sequences the redesign handoff cites), and a flat
    // fixed-share treats an exploratory first leg and a
    // confirmed pyramid-add identically. Sizing off the
    // leader's own per-trade amount at least tracks relative
    // conviction between legs. The target stays in shares
    // for attribution and fallback; ratio FAK execution uses
    // a cent-rounded USDC budget, never an exact-share form.
    if let Some(raw_budget) = policy
        .selected_buy_tier
        .as_ref()
        .and_then(|tier| tier.fixed_usdc())
    {
        let budget: Decimal = raw_budget
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("selected_buy_tier.amount_usdc"))?;
        let cap: Decimal = policy
            .max_order_notional
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_order_notional"))?;
        if budget < Decimal::ONE || round_usdc_down(budget) != budget || budget > cap {
            return Ok(Err(SizingOutcome::Rejected(
                "fixed tier amount is outside its configured principal limits",
            )));
        }
        if budget > available_collateral {
            return Ok(Err(SizingOutcome::Rejected(
                "fixed tier buy budget exceeds available collateral",
            )));
        }
        let pinned_shares = policy
            .maker_only
            .then(|| round_order_qty_down(budget / limit_price));
        return Ok(Ok((budget, pinned_shares)));
    }
    if let Some(raw_ratio) = policy.size_ratio.as_deref() {
        return ratio_buy_budget_for_event(
            claimed,
            policy,
            raw_ratio,
            event_size,
            event_price,
            limit_price,
            tick_size,
            available_collateral,
        );
    }
    match policy.max_order_shares.as_deref() {
        Some(raw) => {
            let target_qty: Decimal = raw
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_order_shares"))?;
            let exact_cost = target_qty * limit_price;
            let budget = if policy.maker_only {
                (exact_cost * Decimal::new(100, 0)).ceil() / Decimal::new(100, 0)
            } else {
                round_usdc_down(exact_cost)
            };
            let pinned_shares = policy.maker_only.then_some(target_qty);
            // Fixed-share sizing must either retain its configured
            // target or make no trade. Clamping it to available
            // collateral would silently reintroduce the residual
            // position drift this policy exists to avoid.
            if budget > available_collateral {
                return Ok(Err(SizingOutcome::Rejected(
                    "fixed-share buy budget exceeds available collateral",
                )));
            }
            Ok(Ok((budget, pinned_shares)))
        }
        None => {
            let max_notional: Decimal = policy
                .max_order_notional
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_order_notional"))?;
            let order_notional = max_notional.min(available_collateral);
            Ok(Ok((
                round_usdc_down((event_size * limit_price).min(order_notional)),
                None,
            )))
        }
    }
}

/// size_ratio BUY: the leader's event size times the ratio, capped by the
/// per-order notional, as a budget plus the pinned share target.
#[allow(clippy::too_many_arguments)]
fn ratio_buy_budget_for_event(
    claimed: &ClaimedIntent,
    policy: &crate::copytrading::plan::PolicySnapshot,
    raw_ratio: &str,
    event_size: Decimal,
    event_price: Decimal,
    limit_price: Decimal,
    tick_size: Decimal,
    available_collateral: Decimal,
) -> Step<(Decimal, Option<Decimal>)> {
    let ratio: Decimal = raw_ratio
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.size_ratio"))?;
    let original_target_qty = round_order_qty_down(event_size * ratio);
    if policy.maker_only && original_target_qty <= Decimal::ZERO {
        return Ok(Err(SizingOutcome::Rejected(
            "size_ratio produced a non-positive target",
        )));
    }
    let max_notional: Decimal = policy
        .max_order_notional
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_order_notional"))?;
    // Tolerance is an execution ceiling, not permission to
    // multiply the leader-relative principal at penny prices.
    let reference_price = if policy.maker_only {
        limit_price
    } else {
        round_price(event_price, tick_size, Side::Buy).min(limit_price)
    };
    let original_budget = ratio_buy_budget(original_target_qty, reference_price, policy.maker_only);
    let target_qty = if original_budget > max_notional {
        let capped = max_ratio_qty_for_notional(max_notional, reference_price, policy.maker_only);
        eprintln!(
            "intent {}: size_ratio capped from {} shares to {} shares at leader max_order_notional {} USDC",
            claimed.intent_id, original_target_qty, capped, max_notional,
        );
        capped
    } else {
        original_target_qty
    };
    let target_qty = if policy.maker_only {
        target_qty
    } else {
        let target = target_qty;
        let q = target_qty;
        let cost = round_usdc_down(q * reference_price).normalize();
        if q <= Decimal::ZERO || cost < Decimal::ONE {
            return Ok(Err(SizingOutcome::RejectedDetail(format!(
                "size_ratio target {target} sh rounds to {q} sh at price {limit_price}: {cost} USDC; requires positive shares and at least 1 USDC"
            ))));
        }
        q
    };
    // Maker-only retains its cent-ceiling reservation.
    // FAK rounds only the USDC budget, not the share grid.
    let budget = if policy.maker_only {
        ratio_buy_budget(target_qty, limit_price, true)
    } else {
        round_usdc_down(target_qty * reference_price).normalize()
    };
    if budget > available_collateral {
        return Ok(Err(SizingOutcome::Rejected(
            "size_ratio buy budget exceeds available collateral",
        )));
    }
    if !policy.maker_only && budget > max_notional {
        return Ok(Err(SizingOutcome::RejectedDetail(format!(
            "account per-order notional exceeded: requested={} cap={max_notional}",
            budget
        ))));
    }
    Ok(Ok((budget, Some(target_qty))))
}

/// Re-verifies admission and persists the decision plus its funding hold in
/// one short `BEGIN IMMEDIATE` transaction.
async fn persist_decision(
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
    policy: &crate::copytrading::plan::PolicySnapshot,
    sizing: &SideSizing,
    planned_notional: Decimal,
    fees: Option<crate::venue::fees::TakerFees>,
    planned_fee: Decimal,
) -> Step<()> {
    let SideSizing {
        qty,
        limit_price,
        collateral_read,
        balancing_applied,
        sellable_basis,
        ..
    } = *sizing;
    // `pool.begin()` issues a deferred `BEGIN`, whose read snapshot is taken
    // lazily; a read-modify-write under it could read state, lose the race,
    // and write on top of the winner. `BEGIN IMMEDIATE` takes the write lock
    // up front, matching the submit gate in `persistent.rs`.
    let admission_span =
        crate::copytrading::timing::span(crate::copytrading::timing::Stage::Admission);
    // `begin_with` gives a real SQLx transaction, so every early return and
    // every cancellation after this line rolls back and returns the connection
    // clean. Hand-rolled `BEGIN IMMEDIATE` + `?` did not: an error between the
    // begin and the commit would hand the pool a connection with an open
    // write transaction, which then poisons every later reservation and
    // fuse write on that database.
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    // Linearization point. Everything this decision depends on that another
    // lane can change -- reservations and the same confirmed
    // lots a balancing decision reads -- is re-derived here, in the same
    // short write transaction that persists the decision.
    let refused = match reverify_admission(
        &mut tx,
        claimed,
        policy,
        collateral_read,
        qty,
        limit_price,
        planned_notional,
        planned_fee,
        balancing_applied,
        sellable_basis,
    )
    .await?
    {
        AdmissionReverification::Admitted => None,
        AdmissionReverification::AdmissionClosed => Some(SizingOutcome::AdmissionClosed),
        AdmissionReverification::CashCacheNotReady(reason) => {
            Some(SizingOutcome::CashCacheNotReady(reason))
        }
        AdmissionReverification::Refused(reason) => Some(SizingOutcome::Rejected(reason)),
    };
    if let Some(outcome) = refused {
        tx.rollback()
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
        drop(admission_span);
        return Ok(Err(outcome));
    }
    let updated = sqlx::query(
        "UPDATE copy_intents SET planned_qty = ?, planned_price = ?, tick_size = ?, \
         time_in_force = 'FAK', execution_tif = 'FAK', reserved_qty = ?, planned_notional_usdc = ?, \
         taker_fee_rate = ?, taker_fee_exponent = ?, planned_fee_usdc = ?, \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND status = 'in_progress'",
    )
    .bind(qty.to_string())
    .bind(limit_price.to_string())
    .bind(policy.tick_size.clone())
    .bind(qty.to_string())
    .bind(planned_notional.to_string())
    .bind(fees.map(|fee| fee.rate.to_string()))
    .bind(fees.map(|fee| i64::from(fee.exponent)))
    .bind(planned_fee.to_string())
    .bind(claimed.intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if updated.rows_affected() == 1 {
        if let Err(message) = crate::copytrading::shared_funding::reserve_decision_with_conn(
            &mut tx,
            claimed.intent_id,
            if claimed.side == Side::Buy {
                planned_notional + planned_fee
            } else {
                Decimal::ZERO
            },
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        {
            tx.rollback()
                .await
                .map_err(|error| ExecuteError::Database(error.to_string()))?;
            drop(admission_span);
            if message == crate::copytrading::shared_funding::ADMISSION_CLOSED {
                return Ok(Err(SizingOutcome::AdmissionClosed));
            }
            return Err(ExecuteError::Database(message));
        }
    }
    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    drop(admission_span);

    if updated.rows_affected() == 0 {
        // An expired decision that another path already cancelled is an
        // expiry, not ledger drift; never latch the fuse for it.
        let expired: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM copy_intents WHERE id = ? AND status = 'cancelled' \
             AND rejection_reason = 'decision deadline expired')",
        )
        .bind(claimed.intent_id)
        .fetch_one(pool)
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
        if expired {
            return Ok(Err(SizingOutcome::Expired));
        }
        // Revalidation failed: the intent moved out of in_progress under us
        // (e.g. a concurrent cancellation). Treat as nothing to do rather
        // than proceeding on a stale claim.
        return Ok(Err(SizingOutcome::NeedsReconcile(
            "intent state changed during sizing",
        )));
    }
    Ok(Ok(()))
}

/// Reprices one already-sized fixed-share BUY after the venue explicitly
/// reported that the original FAK had no match. This intentionally does not
/// recompute the leader-price tolerance or policy band: the caller caps the
/// maker price at the original persisted FAK limit. Collateral, allowance,
/// deadline, fixed share target, and CLOB's open (0, 1) price domain remain
/// mandatory.
pub async fn reprice_fixed_share_buy_after_no_fak<B: StrictAccountBalanceReader>(
    pool: &SqlitePool,
    balance_reader: &B,
    claimed: &ClaimedIntent,
    sweep_limit_price: Decimal,
) -> Result<SizingOutcome, ExecuteError> {
    if !attempt_eligibility::deadline_open(
        &mut *pool
            .acquire()
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?,
        claimed.intent_id,
        chrono::Utc::now(),
    )
    .await
    .map_err(ExecuteError::Database)?
    {
        return Ok(SizingOutcome::Expired);
    }
    if claimed.side != Side::Buy {
        return Ok(SizingOutcome::Rejected("no-FAK best-ask retry is BUY-only"));
    }
    let policy = load_policy_snapshot(pool, claimed.intent_id).await?;
    let tier_fixed = policy
        .selected_buy_tier
        .as_ref()
        .and_then(|tier| tier.fixed_usdc())
        .is_some();
    if policy.size_ratio.is_none() && policy.max_order_shares.is_none() && !tier_fixed {
        return Ok(SizingOutcome::Rejected(
            "no-FAK maker fallback requires a shares-pinned policy",
        ));
    }
    let Some((mut qty, _, mut original_fak_budget)) = claimed.existing_decision else {
        return Ok(SizingOutcome::NeedsReconcile(
            "no-FAK retry is missing its persisted fixed-share decision",
        ));
    };
    if qty <= Decimal::ZERO {
        return Ok(SizingOutcome::NeedsReconcile(
            "persisted share quantity is non-positive",
        ));
    }
    // A proportional BUY is also shares-pinned. Its original target was
    // derived from the event once and persisted; never recalculate it here or
    // compare it with the lower-priority flat-share field.
    if policy.size_ratio.is_none() && !tier_fixed {
        let target_qty: Decimal = policy
            .max_order_shares
            .as_deref()
            .expect("checked above")
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_order_shares"))?;
        if qty != target_qty {
            return Ok(SizingOutcome::NeedsReconcile(
                "persisted quantity differs from fixed-share policy snapshot",
            ));
        }
    }
    if sweep_limit_price <= Decimal::ZERO || sweep_limit_price >= Decimal::ONE {
        return Ok(SizingOutcome::Rejected(
            "fresh-book sweep limit is outside the CLOB open price interval",
        ));
    }
    // Every crossing retry is still bounded by the original FAK, not by
    // the cheaper previous GTD reservation written back into the intent.
    let original: Option<(String, String)> = sqlx::query_as(
        "SELECT json_extract(envelope_json, '$.size'), json_extract(envelope_json, '$.buy_budget_usdc') \
         FROM order_attempts WHERE intent_id = ? AND json_extract(envelope_json, '$.order_type') = 'FAK' \
         ORDER BY attempt_number LIMIT 1",
    ).bind(claimed.intent_id).fetch_optional(pool).await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if let Some((shares, budget)) = original {
        let original_qty = shares
            .parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("FAK envelope.size"))?;
        if policy.size_ratio.is_none() && !tier_fixed && original_qty != qty {
            return Ok(SizingOutcome::NeedsReconcile(
                "fixed-share target differs from original FAK",
            ));
        }
        qty = original_qty;
        original_fak_budget = budget
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("FAK envelope.buy_budget_usdc"))?;
    }
    if tier_fixed {
        // Limit orders accept two-decimal shares; preserve the original budget
        // while truncating the informational FAK share estimate.
        qty = round_order_qty_down(qty);
    }
    if policy.size_ratio.is_some() {
        // Preserve the existing ratio-budget affordability rule. Fixed-share
        // policies never shrink their target to obtain a higher maker price.
        qty = qty.min(round_order_qty_down(
            original_fak_budget / sweep_limit_price,
        ));
    }
    // This path prepares a GTD limit order, not an FAK market order.
    // Tick-aligned price times two-decimal shares may cost fractional cents.
    // Keep that exact cost; the caller checks the GTD market minimum shares.
    let budget = (qty * sweep_limit_price).normalize();
    if budget <= Decimal::ZERO {
        return Ok(SizingOutcome::Rejected("GTD maker cost must be positive"));
    }
    if policy.size_ratio.is_none() && budget > original_fak_budget {
        return Ok(SizingOutcome::Rejected(
            "GTD maker cost exceeds original FAK reservation",
        ));
    }
    match balance_reader.v2_buy_cap(&claimed.token_id).await {
        Ok(Some(cap)) if budget > cap => {
            return Ok(SizingOutcome::Rejected(
                "V2 market buy budget exceeds the V2 per-order cap",
            ))
        }
        Ok(_) => {}
        Err(_) => {
            return Ok(SizingOutcome::Rejected(
                "market version unavailable for V2 BUY cap",
            ))
        }
    }
    let local_funds = match crate::copytrading::shared_funding::available_with_conn(
        &mut *pool
            .acquire()
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?,
        claimed.account_id,
        Some(claimed.intent_id),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    {
        Ok(view) => view,
        Err(message) if message == crate::copytrading::shared_funding::ADMISSION_CLOSED => {
            return Ok(SizingOutcome::AdmissionClosed);
        }
        Err(message) => return Err(ExecuteError::Database(message)),
    };
    let available = if let Some(view) = local_funds {
        view.available
    } else {
        // FUND-10: the no-FAK maker fallback uses the same venue cash cache as
        // the first sizing pass, so it also makes no collateral request. A cold
        // or stale cache refuses the fallback instead of falling back to a
        // synchronous venue read.
        let mut cash_conn = pool
            .acquire()
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?;
        let cash_admission = crate::copytrading::venue_cash_cache::admission_with_conn(
            &mut cash_conn,
            claimed.account_id,
            Some(claimed.intent_id),
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        .map_err(ExecuteError::Database)?;
        drop(cash_conn);
        match cash_admission {
            Some(crate::copytrading::venue_cash_cache::CacheAdmission::Ready(view)) => {
                view.available
            }
            Some(crate::copytrading::venue_cash_cache::CacheAdmission::NotReady(reason)) => {
                return Ok(SizingOutcome::CashCacheNotReady(reason.as_str()));
            }
            None => {
                let balance_span =
                    crate::copytrading::timing::span(crate::copytrading::timing::Stage::Balance);
                let collateral = match balance_reader.collateral_balance_strict().await {
                    Ok(value) => value,
                    Err(_) => {
                        return Ok(SizingOutcome::NeedsReconcile(
                            "strict collateral balance query failed",
                        ))
                    }
                };
                let allowance = match balance_reader.collateral_allowance_strict().await {
                    Ok(value) => value,
                    Err(_) => {
                        return Ok(SizingOutcome::NeedsReconcile(
                            "strict collateral allowance query failed",
                        ))
                    }
                };
                drop(balance_span);
                let other_reserved = sum_other_active_buy_reservation_notional(
                    pool,
                    claimed.account_id,
                    claimed.intent_id,
                )
                .await?;
                (collateral.min(allowance) - other_reserved).max(Decimal::ZERO)
            }
        }
    };
    if budget > available {
        return Ok(SizingOutcome::Rejected(
            "fresh-book sweep fixed-share buy exceeds available collateral",
        ));
    }

    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    // Preflight may predate another reservation, withdrawal or cache expiry.
    // Re-read under the writer lock before changing this fixed-share budget.
    match crate::copytrading::venue_cash_cache::admission_with_conn(
        &mut tx,
        claimed.account_id,
        Some(claimed.intent_id),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(ExecuteError::Database)?
    {
        Some(crate::copytrading::venue_cash_cache::CacheAdmission::NotReady(reason)) => {
            tx.rollback()
                .await
                .map_err(|e| ExecuteError::Database(e.to_string()))?;
            return Ok(SizingOutcome::CashCacheNotReady(reason.as_str()));
        }
        Some(crate::copytrading::venue_cash_cache::CacheAdmission::Ready(view))
            if budget > view.available =>
        {
            tx.rollback()
                .await
                .map_err(|e| ExecuteError::Database(e.to_string()))?;
            return Ok(SizingOutcome::Rejected(
                "fresh-book sweep fixed-share buy exceeds available collateral",
            ));
        }
        _ => {}
    }
    if let Err(message) = crate::copytrading::shared_funding::reserve_decision_with_conn(
        &mut tx,
        claimed.intent_id,
        budget,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    {
        tx.rollback()
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?;
        if message == crate::copytrading::shared_funding::ADMISSION_CLOSED {
            return Ok(SizingOutcome::AdmissionClosed);
        }
        return Err(ExecuteError::Database(message));
    }
    let updated = sqlx::query(
        "UPDATE copy_intents SET planned_qty = ?, planned_price = ?, reserved_qty = ?, \
         planned_notional_usdc = ?, planned_fee_usdc = '0', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND status = 'in_progress'",
    )
    .bind(qty.to_string())
    .bind(sweep_limit_price.to_string())
    .bind(qty.to_string())
    .bind(budget.to_string())
    .bind(claimed.intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if updated.rows_affected() != 1 {
        return Ok(SizingOutcome::NeedsReconcile(
            "intent state changed during no-FAK fresh-book sweep repricing",
        ));
    }
    tx.commit()
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    Ok(SizingOutcome::Decision(SizedDecision {
        intent_id: claimed.intent_id,
        token_id: claimed.token_id.clone(),
        side: Side::Buy,
        qty,
        limit_price: sweep_limit_price,
        buy_budget: Some(budget),
        buy_shares_exact: true,
        // reprice_fixed_share_buy_after_no_fak is only reachable for
        // non-maker-only fixed-shares retries (the maker_only=true leader
        // skips FAK entirely and goes straight to GTD via the new
        // maker-only branch in execute_one_intent_with_marker). A resumed
        // maker_only retry path, if ever added, would thread `policy.maker_only`
        // through here instead of hard-coding false.
        maker_only: false,
        tick_size: None,
    }))
}
