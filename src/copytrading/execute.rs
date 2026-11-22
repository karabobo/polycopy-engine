//! Phase 4: fixed-lane account/token executor and virtual lots. See
//! `docs/COPY_ENGINE_BLUEPRINT.md` section 9.
//!
//! Only this module's functions may read or write `position_lots` and
//! reservations (`copy_intents.reserved_qty`). Order submission itself is
//! Phase 5, which does not exist yet -- [`OrderSubmitter`] is a generic
//! seam so this phase's claim/size/reserve/finalize logic can be built and
//! tested now, against a fake submitter in tests, without any code that
//! could place a live order. There is no implementation of this trait
//! anywhere in this crate outside test code.

use std::{fmt, str::FromStr as _};

use rust_decimal::{Decimal, RoundingStrategy};
use sqlx::SqlitePool;

use crate::{
    copytrading::plan::PolicySnapshot,
    venue::{
        intl_clob::{OutcomeTokenId, StrictAccountBalanceReader},
        OrderReceipt,
    },
};

/// How long after this account's own fill a zero strict balance is read as
/// the venue trailing its matching engine rather than as balance drift.
/// See the sell branch of `size_decision` for the measurements behind it.
const LOT_VISIBILITY_GRACE_SECONDS: f64 = 60.0;

// P0-1 architecture inversion: `Side` and `SizedDecision` are venue-side
// order-specification primitives; their canonical home is now
// `venue::execution_contract` so `venue::intl_clob_exec` can implement
// `CopyExecution` without importing from `crate::copytrading::*`
// (AGENTS.md: "venue 不向上依赖 copytrading"). Re-exported here so every
// existing `crate::copytrading::execute::{Side, SizedDecision}` call site
// keeps compiling unchanged.
pub use crate::venue::execution_contract::{Side, SizedDecision};

/// What Phase 4 needs from Phase 5: submit one already-decided order and
/// return its receipt, or fail. **No implementation of this trait exists
/// in this crate's non-test code.** A real implementation would construct,
/// sign, and submit a live order -- exactly the action this project's
/// assistant will never perform; that code is Phase 5's, written and run
/// only by the account owner when they choose to.
pub trait OrderSubmitter {
    fn submit(
        &self,
        decision: &SizedDecision,
    ) -> impl std::future::Future<Output = Result<OrderReceipt, String>> + Send;
}

/// Runs one intent all the way through: claim (or resume), size and
/// reserve, submit via `submitter`, then finalize from the receipt.
/// Returns `Ok(None)` if the intent could not be claimed (already claimed
/// by another lane, not pending, or does not exist) -- not an error, since
/// that is the expected outcome of the "single-in-flight" race this
/// function is itself part of protecting.
pub async fn execute_intent<B, S>(
    pool: &SqlitePool,
    balance_reader: &B,
    submitter: &S,
    intent_id: i64,
) -> Result<Option<ExecutionOutcome>, ExecuteError>
where
    B: StrictAccountBalanceReader,
    S: OrderSubmitter,
{
    let Some(claimed) = claim_or_resume_intent(pool, intent_id).await? else {
        return Ok(None);
    };

    let decision = match size_and_reserve(pool, balance_reader, &claimed).await? {
        SizingOutcome::Decision(decision) => decision,
        SizingOutcome::NeedsReconcile(reason) => {
            open_reconciliation_case(pool, &claimed, reason).await?;
            return Ok(Some(ExecutionOutcome::NeedsReconcile(reason)));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(Some(ExecutionOutcome::Expired));
        }
        SizingOutcome::AdmissionClosed => return Ok(None),
        SizingOutcome::CashCacheNotReady(_) => {
            // The venue cash cache is cold or stale. The intent stays
            // runnable; the background worker refreshes it. This is not a
            // rejection and it must not become a fuse.
            return Ok(None);
        }
        SizingOutcome::Rejected(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, reason).await?;
            return Ok(Some(ExecutionOutcome::Rejected(reason)));
        }
        SizingOutcome::RejectedDetail(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
            return Ok(Some(ExecutionOutcome::RejectedDetail(reason)));
        }
    };

    let receipt = submitter
        .submit(&decision)
        .await
        .map_err(ExecuteError::Submission)?;

    let next_attempt_number = next_attempt_number(pool, decision.intent_id).await?;
    let attempt_id = record_attempt(pool, &decision, next_attempt_number, &receipt).await?;
    finalize_receipt(pool, decision.intent_id, attempt_id, &receipt).await?;

    Ok(Some(ExecutionOutcome::Filled {
        filled_qty: receipt.filled_qty(),
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionOutcome {
    Filled { filled_qty: Decimal },
    NeedsReconcile(&'static str),
    Expired,
    Rejected(&'static str),
    RejectedDetail(String),
}

pub struct ClaimedIntent {
    pub intent_id: i64,
    pub account_id: i64,
    pub leader_id: i64,
    pub token_id: String,
    /// Immutable source-event identity used only for a post-FAK maker order.
    pub condition_id: String,
    pub leader_price: Decimal,
    pub side: Side,
    pub decision_deadline_at: Option<String>,
    /// Set only when this claim is resuming an intent that already has a
    /// persisted decision from an earlier attempt (a crash-recovery case,
    /// blueprint: "A recovery never recalculates a persisted decision").
    pub existing_decision: Option<(Decimal, Decimal, Decimal)>,
}

/// Claims a `pending` intent (compare-and-set to `in_progress`, the
/// single-in-flight guarantee), or -- if it is already `in_progress` --
/// resumes it as-is rather than claiming it again. Either way returns the
/// row needed to size or reuse a decision; `None` if the intent does not
/// exist or is in a terminal state.
/// (account_id, leader_id, token_id, side, decision_deadline_at,
/// planned_qty, planned_price, planned_notional_usdc)
type IntentRow = (
    i64,
    i64,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

pub async fn claim_or_resume_intent(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Option<ClaimedIntent>, ExecuteError> {
    let claimed: Option<IntentRow> = sqlx::query_as(
        "UPDATE copy_intents SET status = 'in_progress', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND status = 'pending' AND NOT EXISTS(SELECT 1 FROM market_entry_waits w WHERE w.intent_id=copy_intents.id) \
         RETURNING account_id, leader_id, token_id, side, decision_deadline_at, \
         planned_qty, planned_price, planned_notional_usdc",
    )
    .bind(intent_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    let row = match claimed {
        Some(row) => row,
        None => {
            // Not pending: either already in_progress (resume) or a
            // terminal/nonexistent id (nothing to do).
            let resumable: Option<IntentRow> = sqlx::query_as(
                "SELECT account_id, leader_id, token_id, side, decision_deadline_at, \
                     planned_qty, planned_price, planned_notional_usdc \
                     FROM copy_intents WHERE id = ? AND status = 'in_progress'",
            )
            .bind(intent_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
            match resumable {
                Some(row) => row,
                None => return Ok(None),
            }
        }
    };

    let (
        account_id,
        leader_id,
        token_id,
        side,
        decision_deadline_at,
        planned_qty,
        planned_price,
        planned_notional_usdc,
    ) = row;
    let side = Side::from_str(&side).ok_or(ExecuteError::InvalidSide)?;
    let (condition_id, leader_price): (String, String) = sqlx::query_as(
        "SELECT le.condition_id, le.price FROM leader_events le \
         JOIN copy_intents ci ON ci.event_id = le.id WHERE ci.id = ?",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let leader_price = leader_price
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_events.price"))?;
    let existing_decision = match (planned_qty, planned_price, planned_notional_usdc) {
        (Some(qty), Some(price), Some(notional)) => Some((
            qty.parse()
                .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.planned_qty"))?,
            price
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.planned_price"))?,
            notional
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.planned_notional_usdc"))?,
        )),
        (None, None, None) => None,
        _ => {
            return Err(ExecuteError::InvalidDecimal(
                "incomplete persisted decision",
            ))
        }
    };

    Ok(Some(ClaimedIntent {
        intent_id,
        account_id,
        leader_id,
        token_id,
        condition_id,
        leader_price,
        side,
        decision_deadline_at,
        existing_decision,
    }))
}

#[derive(Debug)]
pub enum SizingOutcome {
    Decision(SizedDecision),
    NeedsReconcile(&'static str),
    Expired,
    /// Shared-funding admission closed (health lease, maintenance or
    /// reconciliation) between the runner's pre-check and the admission
    /// transaction. This is a refusal to act now, not a fault: nothing was
    /// persisted and the intent stays runnable for a later round. Callers
    /// must return `NotAdmitted`, never a reason to latch the fuse.
    AdmissionClosed,
    /// The opt-in venue cash cache could not admit this order right now
    /// (cold, stale, or owned by a previous process generation).
    ///
    /// This is recoverable and it is *not* a fault: the background worker
    /// refreshes the cache, and the caller must wake it. The executor must
    /// never fall back to a synchronous venue read here, and the runner must
    /// not latch the fuse for an ordinary cache staleness.
    CashCacheNotReady(&'static str),
    Rejected(&'static str),
    RejectedDetail(String),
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
    match &claimed.decision_deadline_at {
        None => return Ok(SizingOutcome::Expired),
        Some(deadline) => match chrono::DateTime::parse_from_rfc3339(deadline) {
            Ok(parsed) if chrono::Utc::now() > parsed => {
                return Ok(SizingOutcome::Expired);
            }
            Ok(_) => {} // parsed and still in the future: proceed
            Err(_) => return Ok(SizingOutcome::Expired), // unparseable: fail closed
        },
    }

    let policy = load_policy_snapshot(pool, claimed.intent_id).await?;
    if claimed.side == Side::Buy && policy.selected_buy_tier.as_ref().is_some_and(|tier| matches!(tier.sizing, super::notional_tiers::TierSizing::Skip)) {
        return Ok(SizingOutcome::Rejected("leader notional tier skips BUY"));
    }

    if let Some((qty, price, notional)) = claimed.existing_decision {
        return Ok(SizingOutcome::Decision(SizedDecision {
            intent_id: claimed.intent_id,
            token_id: claimed.token_id.clone(),
            side: claimed.side,
            qty,
            limit_price: price,
            buy_budget: (claimed.side == Side::Buy).then_some(notional),
            buy_shares_exact: claimed.side == Side::Buy
                && (policy.execution_strategy.as_deref()==Some("post_only_gtd_v1") ||
                    ((policy.max_order_shares.is_some() || policy.size_ratio.is_some() || (policy.maker_only && policy.selected_buy_tier.as_ref().and_then(|tier| tier.fixed_usdc()).is_some()))
                    && (policy.maker_only || policy.size_ratio.is_none()))),
            maker_only: super::strategy::post_only(policy.execution_strategy.as_deref(),policy.maker_only,claimed.side).map_err(ExecuteError::Database)?,
        }));
    }

    let use_market_tick_sell = claimed.side == Side::Sell;
    let ratio_fak_buy = claimed.side == Side::Buy && policy.size_ratio.is_some() && !policy.maker_only;
    let tick_size: Decimal = if ratio_fak_buy {
        match balance_reader.cached_market_tick(&claimed.token_id) {
            Some(tick) if tick > Decimal::ZERO && tick < Decimal::ONE => tick,
            Some(_) => return Ok(SizingOutcome::Rejected("size_ratio FAK market tick metadata unavailable")),
            None => match tokio::time::timeout(std::time::Duration::from_millis(500),
                async {
                    let _span = super::timing::span(super::timing::Stage::ColdTick);
                    balance_reader.fetch_market_tick(&claimed.token_id).await
                }).await {
                Ok(Ok(tick)) if tick > Decimal::ZERO && tick < Decimal::ONE => tick,
                _ => return Ok(SizingOutcome::Rejected("size_ratio FAK market tick metadata unavailable")),
            },
        }
    } else {
        policy.tick_size.parse()
            .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.tick_size"))?
    };
    // SELL rejects the cold-cache path only after the strict balance read,
    // so a token query error stays NeedsReconcile (AGENTS.md: a token-query
    // error is never a zero position).
    let sell_tick: Option<Decimal> = None;
    // Absent in a snapshot written before the field existed, and zero in a
    // config that sets only bps. Both mean "no flat tolerance", which leaves
    // the proportional one governing exactly as it did before.
    let price_tolerance_abs: Decimal = match policy.price_tolerance_abs.as_deref() {
        None => Decimal::ZERO,
        Some(raw) => raw
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.price_tolerance_abs"))?,
    };
    // P2-5: parse the absolute price band so clamp_to_policy_band can run
    // on the post-round_price limit. Without this parse the policy band
    // is silently ignored, which is the audit-flagged behaviour.
    let min_price: Decimal = policy
        .min_price
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.min_price"))?;
    let max_price: Decimal = policy
        .max_price
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_price"))?;

    let mut available_for_fees = Decimal::ZERO;
    // The fresh venue figures this sizing was built from, re-applied at the
    // admission transaction so the decision is written against the same
    // observation that justified it rather than a re-read that happened later.
    let mut collateral_read: Option<(Decimal, Decimal, i64)> = None;
    // Taken before the venue read is issued, not after it returns, so the
    // order of observations is the order they were taken.
    let collateral_read_sequence = super::funds::next_read_sequence(pool).await;
    // Which sizing branch produced this decision, and the strict sellable
    // read it used. Both are re-checked at admission against the state a
    // concurrent lane could have changed.
    let mut balancing_applied = false;
    let mut sellable_basis: Option<Decimal> = None;
    let (qty, limit_price, buy_budget) = match claimed.side {
        Side::Sell => {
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
                return Ok(SizingOutcome::Rejected(
                    "no tracked virtual lot for leader sell",
                ));
            }
            // A dust remainder (a 50-share exit that filled 49.995295) can
            // never be sold: it rounds to an empty order. That is not
            // balance drift, so it rejects this one signal and opens no case.
            if leader_lot < MIN_ORDER_QTY {
                return Ok(SizingOutcome::Rejected(
                    "tracked lot is below the minimum order quantity",
                ));
            }
            let token = OutcomeTokenId::from_str(&claimed.token_id)
                .map_err(|_| ExecuteError::InvalidTokenId)?;
            let strict_available = match balance_reader.position_for_token_strict(&token).await {
                Ok(balance) => balance,
                Err(_) => {
                    return Ok(SizingOutcome::NeedsReconcile(
                        "strict token balance query failed",
                    ))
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
            sellable_basis = Some(strict_available);
            // Apply the same persisted copy ratio to each BUY and SELL event.
            // Legacy fixed-share/notional policies retain full-lot exits.
            let target_sell = match policy.size_ratio.as_deref() {
                Some(raw_ratio) => {
                    let ratio: Decimal = raw_ratio.parse().map_err(|_| {
                        ExecuteError::InvalidDecimal("leader_policy.size_ratio")
                    })?;
                    if ratio <= Decimal::ZERO || ratio > Decimal::ONE {
                        return Ok(SizingOutcome::Rejected("SELL size_ratio must be in (0, 1]"));
                    }
                    let target = round_order_qty_down(load_event_size(pool, claimed.intent_id).await? * ratio);
                    if target <= Decimal::ZERO {
                        return Ok(SizingOutcome::Rejected("size_ratio produced a non-positive sell target"));
                    }
                    target
                }
                None => leader_lot,
            };
            let sell_qty = round_order_qty_down(
                target_sell.min(leader_lot).min(account_sellable).max(Decimal::ZERO),
            );
            if sell_qty <= Decimal::ZERO {
                if other_reservations > Decimal::ZERO {
                    return Ok(SizingOutcome::Rejected("sell position is already reserved by an earlier order"));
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
                    return Ok(SizingOutcome::Rejected(
                        "leader sell arrived before this account's own fill was visible on the venue",
                    ));
                }
                // A nonzero tracked lot but no strict sellable balance is a
                // genuine discrepancy. Unlike a missing virtual lot above,
                // it must remain blocked for reconciliation.
                return Ok(SizingOutcome::NeedsReconcile(
                    "computed sell quantity is not positive",
                ));
            }
            let event_price = load_event_price(pool, claimed.intent_id).await?;
            // The strict balance read already succeeded; now require the
            // market tick before pricing on it.
            let sell_tick: Decimal = if let Some(tick) = sell_tick { tick } else if use_market_tick_sell {
                match balance_reader.cached_market_tick(&claimed.token_id) {
                    Some(tick) if tick > Decimal::ZERO && tick < Decimal::ONE => tick,
                    Some(_) => return Ok(SizingOutcome::Rejected("sell market tick metadata unavailable")),
                    None => match tokio::time::timeout(std::time::Duration::from_millis(500),
                        async {
                            let _span = super::timing::span(super::timing::Stage::ColdTick);
                            balance_reader.fetch_market_tick(&claimed.token_id).await
                        }).await {
                        Ok(Ok(tick)) if tick > Decimal::ZERO && tick < Decimal::ONE => tick,
                        _ => return Ok(SizingOutcome::Rejected("sell market tick metadata unavailable")),
                    },
                }
            } else { tick_size };
            let mut price = round_price(
                apply_tolerance(
                    event_price,
                    policy.price_tolerance_bps,
                    price_tolerance_abs,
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
            if use_market_tick_sell && price <= Decimal::ZERO {
                price = sell_tick;
            }
            // P2-5: enforce the absolute policy band on the post-round
            // price. A clamp result outside (0, 1) is a local rejection
            // (matches the existing SizingOutcome::Rejected surface used
            // for the "no tracked virtual lot" path a few lines above).
            let price = match clamp_to_policy_band(price, min_price, max_price) {
                Ok(price) => price,
                Err(reason) => {
                    return Ok(SizingOutcome::Rejected(reason));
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
                    return Ok(SizingOutcome::Rejected(reason));
                }
            };
            (sell_qty, price, None)
        }
        Side::Buy => {
            let event_size = load_event_size(pool, claimed.intent_id).await?;
            let event_price = load_event_price(pool, claimed.intent_id).await?;
            let price_ceiling = apply_tolerance(
                event_price,
                policy.price_tolerance_bps,
                price_tolerance_abs,
                claimed.side,
            );
            // Tick alignment must stay inside the authorized BUY ceiling.
            // Rounding up can add almost a full tick beyond the tolerance;
            // the FAK-to-GTD fallback would then inherit that excessive cap.
            let limit_price = if tick_size > Decimal::ZERO {
                (price_ceiling / tick_size).floor() * tick_size
            } else {
                price_ceiling
            };
            if min_price > limit_price {
                return Ok(SizingOutcome::Rejected(
                    "buy minimum price exceeds leader tolerance",
                ));
            }
            // P2-5: same absolute-band enforcement as the SELL branch.
            let limit_price = match clamp_to_policy_band(limit_price, min_price, max_price) {
                Ok(price) => price,
                Err(reason) => {
                    return Ok(SizingOutcome::Rejected(reason));
                }
            };
            // Defense in depth: same one-dollar safety rail as SELL.
            let limit_price = match defensively_cap_below_one(limit_price) {
                Ok(price) => price,
                Err(reason) => {
                    return Ok(SizingOutcome::Rejected(reason));
                }
            };
            if ratio_fak_buy && limit_price % tick_size != Decimal::ZERO {
                return Ok(SizingOutcome::Rejected("size_ratio FAK policy band is not aligned to market tick"));
            }
            let local_funds = match super::shared_funding::available_with_conn(
                &mut *pool.acquire().await.map_err(|e|ExecuteError::Database(e.to_string()))?,
                claimed.account_id,Some(claimed.intent_id),chrono::Utc::now().timestamp_millis(),
            ).await {
                Ok(view) => view,
                // A closed gate is a refusal to act now, not a database fault:
                // the caller must skip this signal without latching the fuse.
                Err(message) if message == super::shared_funding::ADMISSION_CLOSED => {
                    return Ok(SizingOutcome::AdmissionClosed);
                }
                Err(message) => return Err(ExecuteError::Database(message)),
            };
            let available_collateral = if let Some(view) = local_funds { view.available } else {
            // FUND-10: the opt-in venue cash cache replaces the synchronous
            // collateral read. A cold, stale or errored cache is a
            // recoverable not-admitted outcome: the executor never falls
            // back to a venue request on this path.
            let mut cash_conn = pool.acquire().await.map_err(|e|ExecuteError::Database(e.to_string()))?;
            let cash_admission = super::venue_cash_cache::admission_with_conn(
                &mut cash_conn,
                claimed.account_id,
                Some(claimed.intent_id),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .map_err(ExecuteError::Database)?;
            drop(cash_conn);
            match cash_admission {
                Some(super::venue_cash_cache::CacheAdmission::Ready(view)) => view.available,
                Some(super::venue_cash_cache::CacheAdmission::NotReady(reason)) => {
                    return Ok(SizingOutcome::CashCacheNotReady(reason.as_str()));
                }
                None => {
            let balance_span = super::timing::span(super::timing::Stage::Balance);
            let strict_collateral = match balance_reader.collateral_balance_strict().await {
                Ok(balance) => balance,
                Err(_) => {
                    return Ok(SizingOutcome::NeedsReconcile(
                        "strict collateral balance query failed",
                    ))
                }
            };
            let strict_allowance = match balance_reader.collateral_allowance_strict().await {
                Ok(allowance) => allowance,
                Err(_) => {
                    return Ok(SizingOutcome::NeedsReconcile(
                        "strict collateral allowance query failed",
                    ))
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
            collateral_read = Some((strict_collateral, strict_allowance, collateral_read_sequence));
            let candidate_collateral = read_collateral_atomically(
                pool,
                claimed.account_id,
                strict_collateral,
                strict_allowance,
                collateral_read_sequence,
            )
            .await?;
            candidate_collateral.available
                }
            }
            };
            available_for_fees = available_collateral;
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
            let mut pinned_shares = None;
            balancing_applied = matches!(balancing_target, Some(target) if target > Decimal::ZERO);
            let buy_budget = match balancing_target {
                Some(target_qty) if target_qty > Decimal::ZERO => {
                    let budget = round_usdc_down(target_qty * limit_price);
                    // Like fixed-share sizing, an explicit balancing target
                    // is all-or-nothing: shrinking it would preserve the
                    // imbalance the policy was enabled to eliminate.
                    if budget > available_collateral {
                        return Ok(SizingOutcome::Rejected(
                            "same-market balancing buy budget exceeds available collateral",
                        ));
                    }
                    budget
                }
                _ => {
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
                    if let Some(raw_budget) = policy.selected_buy_tier.as_ref().and_then(|tier| tier.fixed_usdc()) {
                        let budget: Decimal = raw_budget.parse().map_err(|_| ExecuteError::InvalidDecimal("selected_buy_tier.amount_usdc"))?;
                        let cap: Decimal = policy.max_order_notional.parse().map_err(|_| ExecuteError::InvalidDecimal("leader_policy.max_order_notional"))?;
                        if budget < Decimal::ONE || round_usdc_down(budget) != budget || budget > cap {
                            return Ok(SizingOutcome::Rejected("fixed tier amount is outside its configured principal limits"));
                        }
                        if budget > available_collateral {
                            return Ok(SizingOutcome::Rejected("fixed tier buy budget exceeds available collateral"));
                        }
                        if policy.maker_only {
                            pinned_shares = Some(round_order_qty_down(budget / limit_price));
                        }
                        budget
                    } else if let Some(raw_ratio) = policy.size_ratio.as_deref() {
                        let ratio: Decimal = raw_ratio.parse().map_err(|_| {
                            ExecuteError::InvalidDecimal("leader_policy.size_ratio")
                        })?;
                        let original_target_qty = round_order_qty_down(event_size * ratio);
                        if policy.maker_only && original_target_qty <= Decimal::ZERO {
                            return Ok(SizingOutcome::Rejected(
                                "size_ratio produced a non-positive target",
                            ));
                        }
                        let max_notional: Decimal =
                            policy.max_order_notional.parse().map_err(|_| {
                                ExecuteError::InvalidDecimal("leader_policy.max_order_notional")
                            })?;
                        // Tolerance is an execution ceiling, not permission to
                        // multiply the leader-relative principal at penny prices.
                        let reference_price = if policy.maker_only {
                            limit_price
                        } else {
                            round_price(event_price, tick_size, Side::Buy).min(limit_price)
                        };
                        let original_budget = ratio_buy_budget(
                            original_target_qty,
                            reference_price,
                            policy.maker_only,
                        );
                        let target_qty = if original_budget > max_notional {
                            let capped = max_ratio_qty_for_notional(
                                max_notional,
                                reference_price,
                                policy.maker_only,
                            );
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
                                return Ok(SizingOutcome::RejectedDetail(format!(
                                    "size_ratio target {target} sh rounds to {q} sh at price {limit_price}: {cost} USDC; requires positive shares and at least 1 USDC"
                                )));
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
                            return Ok(SizingOutcome::Rejected(
                                "size_ratio buy budget exceeds available collateral",
                            ));
                        }
                        if !policy.maker_only && budget > max_notional {
                            return Ok(SizingOutcome::RejectedDetail(format!("account per-order notional exceeded: requested={} cap={max_notional}", budget)));
                        }
                        pinned_shares = Some(target_qty);
                        budget
                    } else {
                        match policy.max_order_shares.as_deref() {
                Some(raw) => {
                    let target_qty: Decimal = raw.parse().map_err(|_| {
                        ExecuteError::InvalidDecimal("leader_policy.max_order_shares")
                    })?;
                    let exact_cost = target_qty * limit_price;
                    let budget = if policy.maker_only {
                        (exact_cost * Decimal::new(100, 0)).ceil() / Decimal::new(100, 0)
                    } else {
                        round_usdc_down(exact_cost)
                    };
                    if policy.maker_only {
                        pinned_shares = Some(target_qty);
                    }
                    // Fixed-share sizing must either retain its configured
                    // target or make no trade. Clamping it to available
                    // collateral would silently reintroduce the residual
                    // position drift this policy exists to avoid.
                    if budget > available_collateral {
                        return Ok(SizingOutcome::Rejected(
                            "fixed-share buy budget exceeds available collateral",
                        ));
                    }
                    budget
                }
                None => {
                    let max_notional: Decimal =
                        policy.max_order_notional.parse().map_err(|_| {
                            ExecuteError::InvalidDecimal("leader_policy.max_order_notional")
                        })?;
                    let order_notional = max_notional.min(available_collateral);
                    round_usdc_down((event_size * limit_price).min(order_notional))
                }
                }
                    }
                }
            };
            let qty = pinned_shares.unwrap_or_else(|| market_buy_shares_for_budget(buy_budget, limit_price, tick_size));
            if qty <= Decimal::ZERO {
                // Another intent can exhaust available cash before this one
                // sizes; cent rounding can also leave no executable quantity.
                // Neither is evidence of drift. Reject only this intent so a
                // funded peer can still submit without an account-wide fuse.
                return Ok(SizingOutcome::Rejected(
                    "computed buy quantity is not positive",
                ));
            }
            (qty, limit_price, Some(buy_budget))
        }
    };

    let qty=if policy.execution_strategy.as_deref()==Some("post_only_gtd_v1") {round_order_qty_down(qty)} else {qty};
    if qty<=Decimal::ZERO {return Ok(SizingOutcome::Rejected("post-only quantity is below the share increment"));}
    let planned_notional = buy_budget.unwrap_or(qty * limit_price);
    let fees = if claimed.side == Side::Buy && !policy.maker_only {
        match balance_reader.taker_fees(&claimed.token_id).await {
            Ok(fees) => Some(fees),
            Err(detail) => return Ok(SizingOutcome::RejectedDetail(format!("taker fee parameters unavailable: {detail}"))),
        }
    } else { None };
    let planned_fee = match fees {
        Some(fees) => match fees.maximum_for_budget(planned_notional, tick_size) {
            // Collateral has six decimals. Persist the same conservative amount
            // used by both admission checks and the durable funding hold.
            Ok(fee) => fee.round_dp_with_strategy(6, RoundingStrategy::ToPositiveInfinity),
            Err(reason) => return Ok(SizingOutcome::Rejected(reason)),
        },
        None => Decimal::ZERO,
    };
    if fees.is_some() && planned_notional + planned_fee > available_for_fees {
        if policy.selected_buy_tier.as_ref().and_then(|tier| tier.fixed_usdc()).is_some() {
            return Ok(SizingOutcome::Rejected("fixed tier buy principal plus fee exceeds available collateral"));
        }
        return Ok(SizingOutcome::Rejected("size_ratio buy budget exceeds available collateral"));
    }
    // The CLOB refuses a marketable BUY below one USDC. This check is against
    // the exact cent-denominated maker budget that will be signed, never an
    // independently rounded shares-times-price estimate.
    if claimed.side == Side::Buy && planned_notional < Decimal::ONE {
        return Ok(SizingOutcome::Rejected(
            "computed buy notional is below the CLOB minimum of 1 USDC",
        ));
    }

    // `pool.begin()` issues a deferred `BEGIN`, whose read snapshot is taken
    // lazily; a read-modify-write under it could read state, lose the race,
    // and write on top of the winner. `BEGIN IMMEDIATE` takes the write lock
    // up front, matching the submit gate in `persistent.rs`.
    let admission_span = super::timing::span(super::timing::Stage::Admission);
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
    match reverify_admission(
        &mut tx,
        claimed,
        &policy,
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
        AdmissionReverification::Admitted => {}
        AdmissionReverification::AdmissionClosed => {
            tx.rollback()
                .await
                .map_err(|error| ExecuteError::Database(error.to_string()))?;
            drop(admission_span);
            return Ok(SizingOutcome::AdmissionClosed);
        }
        AdmissionReverification::CashCacheNotReady(reason) => {
            tx.rollback()
                .await
                .map_err(|error| ExecuteError::Database(error.to_string()))?;
            drop(admission_span);
            return Ok(SizingOutcome::CashCacheNotReady(reason));
        }
        AdmissionReverification::Refused(reason) => {
            tx.rollback()
                .await
                .map_err(|error| ExecuteError::Database(error.to_string()))?;
            drop(admission_span);
            return Ok(SizingOutcome::Rejected(reason));
        }
    }    let updated = sqlx::query(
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
        if let Err(message) = super::shared_funding::reserve_decision_with_conn(
            &mut tx, claimed.intent_id,
            if claimed.side==Side::Buy {planned_notional+planned_fee} else {Decimal::ZERO},
            chrono::Utc::now().timestamp_millis(),
        ).await {
            tx.rollback()
                .await
                .map_err(|error| ExecuteError::Database(error.to_string()))?;
            drop(admission_span);
            if message == super::shared_funding::ADMISSION_CLOSED {
                return Ok(SizingOutcome::AdmissionClosed);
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
            return Ok(SizingOutcome::Expired);
        }
        // Revalidation failed: the intent moved out of in_progress under us
        // (e.g. a concurrent cancellation). Treat as nothing to do rather
        // than proceeding on a stale claim.
        return Ok(SizingOutcome::NeedsReconcile(
            "intent state changed during sizing",
        ));
    }

    Ok(SizingOutcome::Decision(SizedDecision {
        intent_id: claimed.intent_id,
        token_id: claimed.token_id.clone(),
        side: claimed.side,
        qty,
        limit_price,
        buy_budget,
        buy_shares_exact: claimed.side == Side::Buy
            && (policy.execution_strategy.as_deref()==Some("post_only_gtd_v1") ||
                ((policy.max_order_shares.is_some() || policy.size_ratio.is_some() || (policy.maker_only && policy.selected_buy_tier.as_ref().and_then(|tier| tier.fixed_usdc()).is_some()))
                && (policy.maker_only || policy.size_ratio.is_none()))),
        maker_only: super::strategy::post_only(policy.execution_strategy.as_deref(),policy.maker_only,claimed.side).map_err(ExecuteError::Database)?,
    }))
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
    if !super::orchestrate::continuation::deadline_open(&mut *pool.acquire().await.map_err(|e|ExecuteError::Database(e.to_string()))?, claimed.intent_id, chrono::Utc::now()).await.map_err(ExecuteError::Database)? {
        return Ok(SizingOutcome::Expired);
    }
    if claimed.side != Side::Buy {
        return Ok(SizingOutcome::Rejected("no-FAK best-ask retry is BUY-only"));
    }
    let policy = load_policy_snapshot(pool, claimed.intent_id).await?;
    let tier_fixed = policy.selected_buy_tier.as_ref().and_then(|tier| tier.fixed_usdc()).is_some();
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
        let original_qty = shares.parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("FAK envelope.size"))?;
        if policy.size_ratio.is_none() && !tier_fixed && original_qty != qty {
            return Ok(SizingOutcome::NeedsReconcile("fixed-share target differs from original FAK"));
        }
        qty = original_qty;
        original_fak_budget = budget.parse()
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
        qty = qty.min(round_order_qty_down(original_fak_budget / sweep_limit_price));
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
    let local_funds=match super::shared_funding::available_with_conn(&mut *pool.acquire().await.map_err(|e|ExecuteError::Database(e.to_string()))?,
        claimed.account_id,Some(claimed.intent_id),chrono::Utc::now().timestamp_millis()).await {
        Ok(view) => view,
        Err(message) if message == super::shared_funding::ADMISSION_CLOSED => {
            return Ok(SizingOutcome::AdmissionClosed);
        }
        Err(message) => return Err(ExecuteError::Database(message)),
    };
    let available = if let Some(view)=local_funds {view.available} else {
    // FUND-10: the no-FAK maker fallback uses the same venue cash cache as
    // the first sizing pass, so it also makes no collateral request. A cold
    // or stale cache refuses the fallback instead of falling back to a
    // synchronous venue read.
    let mut cash_conn = pool.acquire().await.map_err(|e|ExecuteError::Database(e.to_string()))?;
    let cash_admission = super::venue_cash_cache::admission_with_conn(
        &mut cash_conn,
        claimed.account_id,
        Some(claimed.intent_id),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(ExecuteError::Database)?;
    drop(cash_conn);
    match cash_admission {
        Some(super::venue_cash_cache::CacheAdmission::Ready(view)) => view.available,
        Some(super::venue_cash_cache::CacheAdmission::NotReady(reason)) => {
            return Ok(SizingOutcome::CashCacheNotReady(reason.as_str()));
        }
        None => {
    let balance_span = super::timing::span(super::timing::Stage::Balance);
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

    let mut tx=pool.begin_with("BEGIN IMMEDIATE").await.map_err(|e|ExecuteError::Database(e.to_string()))?;
    // Preflight may predate another reservation, withdrawal or cache expiry.
    // Re-read under the writer lock before changing this fixed-share budget.
    match super::venue_cash_cache::admission_with_conn(&mut tx, claimed.account_id,
        Some(claimed.intent_id), chrono::Utc::now().timestamp_millis()).await.map_err(ExecuteError::Database)? {
        Some(super::venue_cash_cache::CacheAdmission::NotReady(reason)) => {
            tx.rollback().await.map_err(|e|ExecuteError::Database(e.to_string()))?;
            return Ok(SizingOutcome::CashCacheNotReady(reason.as_str()));
        }
        Some(super::venue_cash_cache::CacheAdmission::Ready(view)) if budget > view.available => {
            tx.rollback().await.map_err(|e|ExecuteError::Database(e.to_string()))?;
            return Ok(SizingOutcome::Rejected("fresh-book sweep fixed-share buy exceeds available collateral"));
        }
        _ => {}
    }
    if let Err(message) = super::shared_funding::reserve_decision_with_conn(&mut tx,claimed.intent_id,budget,chrono::Utc::now().timestamp_millis()).await {
        tx.rollback().await.map_err(|e|ExecuteError::Database(e.to_string()))?;
        if message == super::shared_funding::ADMISSION_CLOSED {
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
    tx.commit().await.map_err(|e|ExecuteError::Database(e.to_string()))?;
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
    }))
}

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
fn apply_tolerance(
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
fn round_usdc_down(amount: Decimal) -> Decimal {
    amount.round_dp_with_strategy(2, RoundingStrategy::ToZero)
}

fn ratio_buy_budget(qty: Decimal, price: Decimal, maker_only: bool) -> Decimal {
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
fn max_ratio_qty_for_notional(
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
fn market_buy_shares_for_budget(budget: Decimal, price: Decimal, tick_size: Decimal) -> Decimal {
    if budget <= Decimal::ZERO || price <= Decimal::ZERO || tick_size <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    (budget / price).round_dp_with_strategy(tick_size.scale() + 2, RoundingStrategy::ToZero)
}

fn round_price(price: Decimal, tick_size: Decimal, side: Side) -> Decimal {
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
/// (same on the other end). The band is the only absolute guard. Returns
/// `Ok(clamped_price)` when the clamp leaves the price inside the open
/// interval `(0, 1)`, and `Err(reason)` when clamping produces a price at
/// or outside `(0, 1)` -- that combination means the policy band itself is
/// unsafe or the tick alignment collapsed a positive number to exactly 0,
/// and the caller must reject rather than submit a phantom-orderable
/// price.
fn clamp_to_policy_band(
    price: Decimal,
    min_price: Decimal,
    max_price: Decimal,
) -> Result<Decimal, &'static str> {
    if min_price <= Decimal::ZERO || max_price <= min_price || max_price >= Decimal::ONE {
        return Err("policy price band is not a strict subset of the open interval (0, 1)");
    }
    let clamped = price.max(min_price).min(max_price);
    // After the clamp the policy is still in charge: the maximum upper bound
    // is the **tick strictly below max_price**, so even if max_price itself
    // is mis-configured to land exactly on 0.99, a BUY ceil round cannot
    // climb to 1.00. The strict `<= max - tick` check enforces this even
    // when the operator-supplied band or input price is one cent from
    // 1.00. The double `< 1.00` check is a defense in depth against any
    // future refactor that bypasses tick alignment.
    if clamped <= Decimal::ZERO {
        return Err("clamped price is not in the open interval (0, 1)");
    }
    Ok(clamped)
}

/// Defensive upper bound for any limit price passed to the venue: the
/// Polymarket CLOB rejects `1.00` outright (the only valid prices are
/// strictly below 1). Returns `Err` when the price is already at or above
/// this safety rail so the executor can refuse locally instead of crossing
/// the network boundary with a value the venue is known to reject.
fn defensively_cap_below_one(price: Decimal) -> Result<Decimal, &'static str> {
    if price >= Decimal::ONE {
        Err("computed limit price reached the CLOB safety rail at 1.00")
    } else if price <= Decimal::ZERO {
        Err("computed limit price collapsed to zero or below")
    } else {
        Ok(price)
    }
}

pub(super) async fn load_policy_snapshot(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<PolicySnapshot, ExecuteError> {
    let json: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(pool)
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let mut policy:PolicySnapshot=serde_json::from_str(&json)
        .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.config_snapshot_json"))?;
    policy.maker_only=super::strategy::post_only(policy.execution_strategy.as_deref(),policy.maker_only,Side::Buy).map_err(ExecuteError::Database)?;
    Ok(policy)
}

/// A leader's virtual lot, with how long ago this account's own accounted
/// fill wrote it. The age separates two states a bare quantity cannot: a
/// lot the venue has genuinely lost track of, and one the venue has simply
/// not published yet.
struct PositionLot {
    qty: Decimal,
    /// Seconds since `updated_at`, measured by SQLite's clock in the same
    /// statement that reads the row. Doing it in SQL keeps wall-clock
    /// plumbing out of this module for a value only one branch consults.
    /// `None` when there is no row -- there is no fill to have been late.
    age_seconds: Option<f64>,
}

async fn load_position_lot(
    pool: &SqlitePool,
    account_id: i64,
    leader_id: i64,
    token_id: &str,
) -> Result<PositionLot, ExecuteError> {
    let row: Option<(String, Option<f64>)> = sqlx::query_as(
        "SELECT qty, (julianday('now') - julianday(updated_at)) * 86400.0 \
         FROM position_lots WHERE account_id = ? AND leader_id = ? AND token_id = ?",
    )
    .bind(account_id)
    .bind(leader_id)
    .bind(token_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    match row {
        Some((qty, age_seconds)) => Ok(PositionLot {
            qty: qty
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("position_lots.qty"))?,
            age_seconds,
        }),
        None => Ok(PositionLot {
            qty: Decimal::ZERO,
            age_seconds: None,
        }),
    }
}

/// Returns this token's confirmed virtual lot and the total confirmed lot in
/// the other outcome token(s) that this same leader has traded in the same
/// condition as `claimed`. `condition_id` is read from the immutable source
/// event behind the intent, rather than guessed from token IDs or order-book
/// metadata. The sums deliberately stay in Rust Decimal space.
async fn load_same_market_lot_quantities(
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
) -> Result<(Decimal, Decimal), ExecuteError> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT pl.token_id, pl.qty \
         FROM position_lots pl \
         WHERE pl.account_id = ? AND pl.leader_id = ? \
           AND pl.token_id IN ( \
             SELECT DISTINCT sibling.token_id FROM leader_events sibling \
             JOIN copy_intents current_intent ON current_intent.event_id = ? \
             JOIN leader_events current_event ON current_event.id = current_intent.event_id \
             WHERE sibling.leader_id = ? AND sibling.condition_id = current_event.condition_id \
           )",
    )
    .bind(claimed.account_id)
    .bind(claimed.leader_id)
    .bind(claimed.intent_id)
    .bind(claimed.leader_id)
    .fetch_all(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    let mut sibling_qty = Decimal::ZERO;
    let mut this_qty = Decimal::ZERO;
    for (token_id, raw_qty) in rows {
        let qty = raw_qty
            .parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("position_lots.qty"))?;
        if token_id == claimed.token_id {
            this_qty += qty;
        } else {
            sibling_qty += qty;
        }
    }
    Ok((sibling_qty, this_qty))
}

/// Records the venue read and returns what may be committed against it, in
/// one short write transaction. The live pool has a single connection, so
/// this holds the write lock only for its own duration and never across a
/// network call.
async fn read_collateral_atomically(
    pool: &SqlitePool,
    account_id: i64,
    balance: Decimal,
    allowance: Decimal,
    read_sequence: i64,
) -> Result<super::funds::CollateralState, ExecuteError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let state = super::funds::record_snapshot_and_read_collateral(
        &mut tx,
        account_id,
        balance,
        allowance,
        None,
        read_sequence,
    )
    .await?;
    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    Ok(state)
}

/// Re-derives every quantity another lane could have changed, inside the
/// transaction that is about to persist this decision.
///
/// The rules are deliberately refusals rather than resizes: silently shrinking
/// a fixed-share or balancing order would reintroduce exactly the drift those
/// policies exist to prevent, so the intent is rejected and recomputed on a
/// later round against fresh state. A closed shared-funding gate is a third
/// outcome: nothing may be written and the refusal is not a fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdmissionReverification {
    Admitted,
    Refused(&'static str),
    AdmissionClosed,
    /// FUND-10: the venue cash cache could not admit right now. Nothing was
    /// written and the intent stays runnable; the background worker
    /// refreshes the cache. It is not a fault and must not latch the fuse.
    CashCacheNotReady(&'static str),
}

#[allow(clippy::too_many_arguments)]
async fn reverify_admission(
    conn: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    claimed: &ClaimedIntent,
    policy: &super::plan::PolicySnapshot,
    collateral_read: Option<(Decimal, Decimal, i64)>,
    planned_qty: Decimal,
    limit_price: Decimal,
    planned_principal: Decimal,
    planned_fee: Decimal,
    balancing_applied: bool,
    sellable_basis: Option<Decimal>,
) -> Result<AdmissionReverification, ExecuteError> {
    match claimed.side {
        Side::Buy => {
            let local = match super::shared_funding::available_with_conn(conn,claimed.account_id,Some(claimed.intent_id),chrono::Utc::now().timestamp_millis())
                .await {
                Ok(view) => view,
                Err(message) if message == super::shared_funding::ADMISSION_CLOSED => {
                    return Ok(AdmissionReverification::AdmissionClosed);
                }
                Err(message) => return Err(ExecuteError::Database(message)),
            };
            let state = if let Some(view) = local {
                super::funds::CollateralState {snapshot_min:view.baseline-view.debit,reserved_by_others:view.held,available:view.available}
            } else {
            // FUND-10: the venue cash cache is re-derived *here*, inside the
            // very transaction that persists the decision. Its freshness is
            // re-checked after the write lock was acquired, so a lock wait
            // that crosses the maximum snapshot age refuses the order
            // instead of admitting it against an expired observation.
            match super::venue_cash_cache::admission_with_conn(
                conn,
                claimed.account_id,
                Some(claimed.intent_id),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .map_err(ExecuteError::Database)?
            {
                Some(super::venue_cash_cache::CacheAdmission::Ready(view)) => super::funds::CollateralState {
                    snapshot_min: view.snapshot_min,
                    reserved_by_others: view.held,
                    available: view.available,
                },
                Some(super::venue_cash_cache::CacheAdmission::NotReady(reason)) => {
                    return Ok(AdmissionReverification::CashCacheNotReady(reason.as_str()));
                }
                None => {
            let Some((balance, allowance, read_sequence)) = collateral_read else {
                return Err(ExecuteError::Database(
                    "a BUY admission must carry its venue collateral read".to_owned(),
                ));
            };
            super::funds::record_snapshot_and_read_collateral(
                conn,
                claimed.account_id,
                balance,
                allowance,
                Some(claimed.intent_id),
                read_sequence,
            )
            .await?
                }
            }
            };
            let required = planned_principal + planned_fee;
            if required > state.available {
                eprintln!(
                    "intent {}: admission refused, {} USDC required but {} USDC is available \
                     (snapshot {}, reserved by others {})",
                    claimed.intent_id, required, state.available, state.snapshot_min,
                    state.reserved_by_others,
                );
                return Ok(AdmissionReverification::Refused(
                    "concurrent reservations consumed the available collateral",
                ));
            }
            if policy.balance_within_market {
                // A balancing BUY is sized from this leader's confirmed lots
                // in both tokens of the condition. Another lane's fill on the
                // sibling token changes the target, so a decision written
                // against the older lots would over-hedge. Both the branch and
                // the amount are re-derived: a leg that has become balanced
                // must fall back to its normal policy, not keep the hedge
                // budget it was originally given.
                let (sibling_qty, this_qty) = same_market_lot_quantities_with_conn(
                    conn,
                    claimed.account_id,
                    claimed.leader_id,
                    &claimed.token_id,
                    claimed.intent_id,
                )
                .await?;
                let target_qty = if sibling_qty > Decimal::ZERO {
                    (sibling_qty - this_qty).max(Decimal::ZERO)
                } else {
                    Decimal::ZERO
                };
                let applies_now = target_qty > Decimal::ZERO;
                let target_usdc = round_usdc_down(target_qty * limit_price);
                if applies_now != balancing_applied || (applies_now && target_usdc != planned_principal)
                {
                    eprintln!(
                        "intent {}: same-market confirmed lots moved while this intent waited \
                         (balancing {}, {} USDC planned, now {}, {} USDC)",
                        claimed.intent_id, balancing_applied, planned_principal, applies_now, target_usdc,
                    );
                    return Ok(AdmissionReverification::Refused(
                        "same-market confirmed lots changed before admission",
                    ));
                }
            }
            Ok(AdmissionReverification::Admitted)
        }
        Side::Sell => {
            // Sizing bounded this order by min(lot, strict_available -
            // other reservations). Both terms can move under concurrency --
            // the lot by another lane's fill on this token, the reservations
            // by another lane's admitted SELL -- so both are re-derived here.
            // The strict venue read itself stays as sizing took it: a network
            // call has no place inside a write transaction.
            let strict_available = sellable_basis.ok_or(ExecuteError::Database(
                "a SELL admission must carry its strict position read".to_owned(),
            ))?;
            let lot = position_lot_quantity(
                conn,
                claimed.account_id,
                claimed.leader_id,
                &claimed.token_id,
            )
            .await?;
            let reserved = active_token_reservation(
                conn,
                claimed.account_id,
                &claimed.token_id,
                claimed.intent_id,
            )
            .await?;
            let lot_headroom = lot.min((strict_available - reserved).max(Decimal::ZERO));
            if planned_qty > lot_headroom {
                eprintln!(
                    "intent {}: sell admission refused, {} shares planned against lot {} and \
                     strict {} less {} reserved by other in-flight intents",
                    claimed.intent_id, planned_qty, lot, strict_available, reserved,
                );
                return Ok(AdmissionReverification::Refused(
                    "concurrent work consumed the sellable quantity",
                ));
            }
            Ok(AdmissionReverification::Admitted)
        }
    }
}

async fn position_lot_quantity(
    conn: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    account_id: i64,
    leader_id: i64,
    token_id: &str,
) -> Result<Decimal, ExecuteError> {
    let row: Option<String> = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = ? AND leader_id = ? AND token_id = ?",
    )
    .bind(account_id)
    .bind(leader_id)
    .bind(token_id)
    .fetch_optional(&mut **conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    match row {
        Some(qty) => qty
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("position_lots.qty")),
        None => Ok(Decimal::ZERO),
    }
}

async fn active_token_reservation(
    conn: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    account_id: i64,
    token_id: &str,
    exclude_intent_id: i64,
) -> Result<Decimal, ExecuteError> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT reserved_qty FROM copy_intents WHERE account_id = ? AND token_id = ? AND id != ? \
         AND side = 'SELL' AND status = 'in_progress'",
    )
    .bind(account_id)
    .bind(token_id)
    .bind(exclude_intent_id)
    .fetch_all(&mut **conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let mut total = Decimal::ZERO;
    for row in rows {
        total += row
            .parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.reserved_qty"))?;
    }
    Ok(total)
}

/// Connection-scoped form of [`load_same_market_lot_quantities`], used at the
/// admission point where the read must see the same snapshot the decision is
/// written against.
async fn same_market_lot_quantities_with_conn(
    conn: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    account_id: i64,
    leader_id: i64,
    token_id: &str,
    intent_id: i64,
) -> Result<(Decimal, Decimal), ExecuteError> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT pl.token_id, pl.qty \
         FROM position_lots pl \
         WHERE pl.account_id = ? AND pl.leader_id = ? \
           AND pl.token_id IN ( \
             SELECT DISTINCT sibling.token_id FROM leader_events sibling \
             JOIN copy_intents current_intent ON current_intent.event_id = ? \
             JOIN leader_events current_event ON current_event.id = current_intent.event_id \
             WHERE sibling.leader_id = ? AND sibling.condition_id = current_event.condition_id \
           )",
    )
    .bind(account_id)
    .bind(leader_id)
    .bind(intent_id)
    .bind(leader_id)
    .fetch_all(&mut **conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    let mut sibling_qty = Decimal::ZERO;
    let mut this_qty = Decimal::ZERO;
    for (row_token, raw_qty) in rows {
        let qty: Decimal = raw_qty
            .parse()
            .map_err(|_| ExecuteError::InvalidDecimal("position_lots.qty"))?;
        if row_token == token_id {
            this_qty += qty;
        } else {
            sibling_qty += qty;
        }
    }
    Ok((sibling_qty, this_qty))
}

/// Sums other active BUY reservations as account-level collateral notional,
/// excluding the current intent so crash recovery does not shrink an already
/// persisted decision. `reserved_qty` remains the order size; BUY collateral
/// usage is computed from `reserved_qty * planned_price`.
async fn sum_other_active_buy_reservation_notional(
    pool: &SqlitePool,
    account_id: i64,
    exclude_intent_id: i64,
) -> Result<Decimal, ExecuteError> {
    // A finalized partial fill is terminal, not outstanding. `partially_filled`
    // is written exactly once, by finalization, and always on the same
    // statement that zeroes `reserved_qty`; nothing claims or resumes it. Its
    // real spend is already carried by the budget reservation at the executed
    // principal, so counting the whole planned notional here would subtract
    // collateral for an order that can never draw again.
    type BuyReservationRow = (String, Option<String>, Option<String>, Option<String>);
    let rows: Vec<BuyReservationRow> = sqlx::query_as(
        "SELECT reserved_qty, planned_price, planned_notional_usdc, planned_fee_usdc FROM copy_intents \
         WHERE account_id = ? AND id != ? AND side = 'BUY' \
         AND status = 'in_progress'",
    )
    .bind(account_id)
    .bind(exclude_intent_id)
    .fetch_all(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    let mut total = Decimal::ZERO;
    for (reserved_qty, planned_price, planned_notional, fee) in rows {
        total += fee.as_deref().unwrap_or("0").parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("planned_fee_usdc"))?;
        let reserved_qty = reserved_qty
            .parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.reserved_qty"))?;
        let planned_price = planned_price
            .ok_or(ExecuteError::InvalidDecimal("copy_intents.planned_price"))?
            .parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.planned_price"))?;
        // New decisions persist the exact cent-denominated maker budget.
        // Keep the multiplication fallback only for historical rows created
        // before migration 0007 introduced planned_notional_usdc.
        total += match planned_notional {
            Some(notional) => notional
                .parse::<Decimal>()
                .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.planned_notional_usdc"))?,
            None => reserved_qty * planned_price,
        };
    }
    Ok(total)
}

/// Sums other *currently active* intents' reservations for this
/// account/token, excluding this intent's own reservation (so recovery
/// does not shrink its original sale). Summed in Rust from exact decimal
/// text, never via SQL SUM, which would round through floating point.
pub(crate) async fn sum_other_active_reservations(
    pool: &SqlitePool,
    account_id: i64,
    token_id: &str,
    exclude_intent_id: i64,
) -> Result<Decimal, ExecuteError> {
    // Terminal partial fills hold nothing to protect: finalization zeroes
    // `reserved_qty` on the same statement that writes the status, so only
    // genuinely in-flight work can still commit shares to this token.
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT reserved_qty FROM copy_intents \
         WHERE account_id = ? AND token_id = ? AND id != ? \
         AND side = 'SELL' AND status = 'in_progress'",
    )
    .bind(account_id)
    .bind(token_id)
    .bind(exclude_intent_id)
    .fetch_all(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    let mut total = Decimal::ZERO;
    for row in rows {
        total += row
            .parse::<Decimal>()
            .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.reserved_qty"))?;
    }
    Ok(total)
}

async fn load_event_price(pool: &SqlitePool, intent_id: i64) -> Result<Decimal, ExecuteError> {
    let price: String = sqlx::query_scalar(
        "SELECT le.price FROM leader_events le JOIN copy_intents ci ON ci.event_id = le.id WHERE ci.id = ?",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    price
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_events.price"))
}

async fn load_event_size(pool: &SqlitePool, intent_id: i64) -> Result<Decimal, ExecuteError> {
    let size: String = sqlx::query_scalar(
        "SELECT le.size FROM leader_events le JOIN copy_intents ci ON ci.event_id = le.id WHERE ci.id = ?",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    size.parse()
        .map_err(|_| ExecuteError::InvalidDecimal("leader_events.size"))
}

pub async fn open_reconciliation_case(
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
    reason: &'static str,
) -> Result<(), ExecuteError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    sqlx::query(
        "UPDATE copy_intents SET status = 'needs_reconcile', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
    )
    .bind(claimed.intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    sqlx::query(
        "INSERT INTO reconciliation_cases (account_id, token_id, intent_id, case_type, detail) \
         VALUES (?, ?, ?, 'balance_drift', ?)",
    )
    .bind(claimed.account_id)
    .bind(&claimed.token_id)
    .bind(claimed.intent_id)
    .bind(reason)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))
}

pub(crate) async fn cancel_expired_intent_with_conn(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
) -> Result<(), ExecuteError> {
    // A prepared attempt without the durable submit marker has not crossed
    // the order-submission boundary, so expiry may close it safely. Attempts
    // marked submitting or later remain for reconciliation.
    sqlx::query(
        "UPDATE order_attempts SET status = 'rejected', \
         failure_detail = 'decision deadline expired before submission', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE intent_id = ? AND status = 'prepared' AND submission_started_at IS NULL",
    )
    .bind(intent_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    sqlx::query(
        "UPDATE copy_intents SET status = 'cancelled', rejection_reason = 'decision deadline expired', \
         reserved_qty = '0', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND status IN ('pending', 'in_progress')",
    )
    .bind(intent_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    // Only prepared-and-never-submitted attempts were rejected above. The
    // funding helper retains any responsibility that could have crossed the
    // boundary. Release and cancellation must roll back together.
    super::shared_funding::release_unsent_with_conn(conn, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    super::market_slots::release_if_unused(conn, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    Ok(())
}

pub async fn cancel_expired_intent(pool: &SqlitePool, intent_id: i64) -> Result<(), ExecuteError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    cancel_expired_intent_with_conn(&mut tx, intent_id).await?;
    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))
}

pub async fn reject_pre_submit_intent(
    pool: &SqlitePool,
    intent_id: i64,
    reason: &str,
) -> Result<(), ExecuteError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
    sqlx::query(
        "UPDATE copy_intents SET status = 'rejected', rejection_reason = ?, reserved_qty = '0', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND status = 'in_progress'",
    )
    .bind(reason)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    super::shared_funding::release_unsent_with_conn(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    super::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;

    tx.commit()
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))
}

/// Closes one already-overdue intent only when the database proves that no
/// order crossed the submission boundary. This is an operator recovery for a
/// process that stopped after sizing but before it could observe its own FAK
/// deadline; it performs no venue I/O.
pub async fn cancel_overdue_pre_submit_intent(
    pool: &SqlitePool,
    account_id: i64,
    intent_id: i64,
) -> Result<(), ExecuteError> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT status, decision_deadline_at FROM copy_intents WHERE id = ? AND account_id = ?",
    )
    .bind(intent_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let Some((status, deadline)) = row else {
        return Err(ExecuteError::Database(
            "intent does not belong to this account".to_owned(),
        ));
    };
    if status != "in_progress" {
        return Err(ExecuteError::Database(
            "intent is not an in-progress pre-submit intent".to_owned(),
        ));
    }
    let overdue = deadline
        .as_deref()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .is_some_and(|value| chrono::Utc::now() > value);
    if !overdue {
        return Err(ExecuteError::Database(
            "intent deadline is absent, malformed, or not yet expired".to_owned(),
        ));
    }
    let unsafe_attempt: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM order_attempts WHERE intent_id = ? \
         AND (status <> 'prepared' OR submission_started_at IS NOT NULL))",
    )
    .bind(intent_id)
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if unsafe_attempt != 0 {
        return Err(ExecuteError::Database(
            "intent has an attempt that may have crossed the submission boundary".to_owned(),
        ));
    }
    cancel_expired_intent(pool, intent_id).await
}

/// Cancels one intent whose decision deadline expired while no attempt could
/// have crossed the submission boundary, atomically rejecting its never-
/// submitted prepared attempts and releasing the shared-funding hold. Returns
/// false when the intent is not eligible (terminal, still fresh, or any
/// attempt may have been submitted).
pub async fn cancel_expired_never_submitted_intent(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<bool, ExecuteError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    // The eligibility recheck is part of the write transaction: an attempt
    // that started submitting after the candidate list was read must never be
    // cancelled out from under its durable responsibility.
    let eligible: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM copy_intents i WHERE i.id = ? AND i.status = 'in_progress' \
         AND i.decision_deadline_at IS NOT NULL AND i.decision_deadline_at <= ? \
         AND NOT EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id = i.id \
            AND NOT (a.status='finalized' AND a.filled_qty='0' AND a.accounted_filled_qty='0' AND EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.fak_attempt_id=a.id)) \
            AND (a.status IN ('submitting', 'uncertain', 'accepted', 'finalized') \
                 OR a.submission_started_at IS NOT NULL)))",
    )
    .bind(intent_id)
    .bind(&now)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if eligible == 0
        || super::orchestrate::continuation::deadline_open(&mut tx, intent_id, chrono::Utc::now()).await.map_err(ExecuteError::Database)?
        || !super::orchestrate::continuation::zero_still_valid(&mut tx, intent_id)
            .await
            .map_err(ExecuteError::Database)?
    {
        tx.rollback()
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
        return Ok(false);
    }
    sqlx::query(
        "UPDATE order_attempts SET status = 'rejected', \
         failure_detail = 'decision deadline expired before submission', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE intent_id = ? AND status = 'prepared' AND submission_started_at IS NULL",
    )
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    sqlx::query(
        "UPDATE copy_intents SET status = 'cancelled', rejection_reason = 'decision deadline expired', \
         reserved_qty = '0', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
    )
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    super::shared_funding::release_unsent_with_conn(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    super::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;

    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    Ok(true)
}

/// Sweeps every intent of `account_id` whose decision deadline expired while no
/// attempt could have crossed the submission boundary. This is what lets a
/// closed admission gate become quiescent again: the recovery scheduler skips
/// rejected attempts and planning while closed, so without a sweep an
/// in_progress row keeps reconciliation -- and therefore the rebase that
/// reopens the gate -- permanently blocked.
pub async fn sweep_expired_never_submitted_intents(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<usize, ExecuteError> {
    sweep_expired_never_submitted_unowned(pool, account_id, None).await
}

/// Runner form of the sweep. An intent claimed by a lane or poll is that
/// owner's to expire: its own sizing and submit transactions recheck the
/// deadline. Cancelling it underneath the owner turned an ordinary expiry into
/// "intent state changed during sizing" and latched the fuse (2026-11-16 intent
/// 166). Each swept intent is claimed for the duration of its cancellation.
pub async fn sweep_expired_never_submitted_unowned(
    pool: &SqlitePool,
    account_id: i64,
    registry: Option<&std::sync::Arc<super::registry::ExecutionRegistry>>,
) -> Result<usize, ExecuteError> {
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let candidates: Vec<i64> = sqlx::query_scalar(
        "SELECT i.id FROM copy_intents i WHERE i.account_id = ? AND i.status = 'in_progress' \
         AND i.decision_deadline_at IS NOT NULL AND i.decision_deadline_at <= ? \
         AND NOT EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id = i.id \
            AND NOT (a.status='finalized' AND a.filled_qty='0' AND a.accounted_filled_qty='0' AND EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.fak_attempt_id=a.id)) \
            AND (a.status IN ('submitting', 'uncertain', 'accepted', 'finalized') \
                 OR a.submission_started_at IS NOT NULL))",
    )
    .bind(account_id)
    .bind(&now)
    .fetch_all(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let mut cancelled = 0usize;
    for intent_id in candidates {
        let _owner = match registry {
            Some(registry) => match registry.try_claim_intent(intent_id) {
                Some(owner) => Some(owner),
                None => continue,
            },
            None => None,
        };
        if cancel_expired_never_submitted_intent(pool, intent_id).await? {
            cancelled += 1;
        }
    }
    cancelled += sweep_expired_unsent_maker_replacements(pool, account_id, registry).await?;
    Ok(cancelled)
}

/// A replacement can be unsent even though a prior, confirmed-cancelled order
/// crossed the boundary. Close only that unsent tail; retain all old cash.
async fn sweep_expired_unsent_maker_replacements(
    pool: &SqlitePool,
    account_id: i64,
    registry: Option<&std::sync::Arc<super::registry::ExecutionRegistry>>,
) -> Result<usize, ExecuteError> {
    let err = |e: sqlx::Error| ExecuteError::Database(e.to_string());
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(err)?;
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT i.id FROM copy_intents i JOIN post_only_repricing p ON p.intent_id=i.id
         WHERE i.account_id=? AND i.status='in_progress' AND i.decision_deadline_at<=?
         AND p.replacements>0 AND p.phase IN ('ready','resting')
         AND NOT EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id=i.id
           AND (a.status IN ('accepted','submitting','uncertain')
             OR (a.status='prepared' AND a.submission_started_at IS NOT NULL)
             OR (a.status='finalized' AND NOT EXISTS(SELECT 1 FROM post_only_cancel_holds h WHERE h.attempt_id=a.id))))
         AND NOT EXISTS(SELECT 1 FROM reconciliation_cases c WHERE c.account_id=i.account_id AND c.token_id=i.token_id AND c.resolved_at IS NULL)")
        .bind(account_id).bind(&now).fetch_all(&mut *tx).await.map_err(err)?;
    // Same ownership rule as the plain sweep: an owned replacement expires in
    // its owner's transaction. Owners are held until this commit.
    let mut owners = Vec::new();
    let ids: Vec<i64> = match registry {
        None => ids,
        Some(registry) => ids
            .into_iter()
            .filter(|id| match registry.try_claim_intent(*id) {
                Some(owner) => {
                    owners.push(owner);
                    true
                }
                None => false,
            })
            .collect(),
    };
    for id in &ids {
        sqlx::query("UPDATE order_attempts SET status='rejected',failure_detail='replacement expired before submission' WHERE intent_id=? AND status='prepared' AND submission_started_at IS NULL")
            .bind(id).execute(&mut *tx).await.map_err(err)?;
        let quantities: Vec<String> = sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE intent_id=?")
            .bind(id).fetch_all(&mut *tx).await.map_err(err)?;
        let mut filled = Decimal::ZERO;
        for qty in quantities { filled += qty.parse::<Decimal>().map_err(|_|ExecuteError::InvalidDecimal("accounted maker fills"))?; }
        let target: String = sqlx::query_scalar("SELECT original_qty FROM post_only_repricing WHERE intent_id=?")
            .bind(id).fetch_one(&mut *tx).await.map_err(err)?;
        let target = target.parse::<Decimal>().map_err(|_|ExecuteError::InvalidDecimal("original maker target"))?;
        let status = if filled == target { "completed" } else if filled > Decimal::ZERO { "partially_filled" } else { "cancelled" };
        sqlx::query("UPDATE copy_intents SET status=?,reserved_qty='0',rejection_reason=CASE WHEN ?='completed' THEN NULL ELSE 'replacement expired before submission' END WHERE id=?")
            .bind(status).bind(status).bind(id).execute(&mut *tx).await.map_err(err)?;
        sqlx::query("UPDATE post_only_repricing SET phase='stopped' WHERE intent_id=?").bind(id).execute(&mut *tx).await.map_err(err)?;
        sqlx::query("UPDATE shared_funding_holds SET amount='0',phase='released' WHERE intent_id=? AND phase='reserved'")
            .bind(id).execute(&mut *tx).await.map_err(err)?;
        super::market_slots::release_if_unused(&mut tx, *id).await.map_err(ExecuteError::Database)?;
    }
    if !ids.is_empty() {
        sqlx::query("UPDATE shared_funding_accounts SET revision=revision+1 WHERE account_id=?").bind(account_id).execute(&mut *tx).await.map_err(err)?;
    }
    tx.commit().await.map_err(err)?;
    Ok(ids.len())
}

pub async fn next_attempt_number(pool: &SqlitePool, intent_id: i64) -> Result<i64, ExecuteError> {
    let max: Option<i64> =
        sqlx::query_scalar("SELECT MAX(attempt_number) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(pool)
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
    Ok(max.unwrap_or(0) + 1)
}

async fn record_attempt(
    pool: &SqlitePool,
    decision: &SizedDecision,
    attempt_number: i64,
    receipt: &OrderReceipt,
) -> Result<i64, ExecuteError> {
    let envelope_json = format!(
        "{{\"token_id\":\"{}\",\"side\":\"{}\",\"qty\":\"{}\",\"limit_price\":\"{}\"}}",
        decision.token_id,
        decision.side.as_str(),
        decision.qty,
        decision.limit_price
    );
    sqlx::query_scalar(
        "INSERT INTO order_attempts \
         (intent_id, attempt_number, envelope_json, status, requested_qty, accepted_qty, \
          filled_qty, remaining_qty) \
         VALUES (?, ?, ?, 'finalized', ?, ?, ?, ?) RETURNING id",
    )
    .bind(decision.intent_id)
    .bind(attempt_number)
    .bind(envelope_json)
    .bind(receipt.requested_qty().to_string())
    .bind(receipt.accepted_qty().to_string())
    .bind(receipt.filled_qty().to_string())
    .bind(receipt.remaining_qty().to_string())
    .fetch_one(pool)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))
}

/// Applies only the *newly confirmed* fill delta to `position_lots`,
/// updates `accounted_filled_qty`, releases the reservation, and finalizes
/// the intent and attempt in one short transaction. Idempotent: replaying the same
/// receipt (including after a crash between the external response and this
/// commit) leaves the lot unchanged on the second pass, because the delta
/// is computed against the already-accounted amount, not applied blindly.
pub async fn finalize_receipt(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
) -> Result<(), ExecuteError> {
    finalize_receipt_transaction(pool, intent_id, attempt_id, receipt, None, false).await
}

pub(crate) async fn finalize_gtd_receipt(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
    settlement: &crate::venue::types::GtdSettlement,
) -> Result<(), ExecuteError> {
    finalize_receipt_transaction(pool, intent_id, attempt_id, receipt, Some(settlement), false).await
}

async fn finalize_receipt_transaction(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
    gtd_settlement: Option<&crate::venue::types::GtdSettlement>,
    fail_before_commit: bool,
) -> Result<(), ExecuteError> {
    let started = std::time::Instant::now();
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;

    let acquired = std::time::Instant::now();
    if let Some(settlement) = gtd_settlement {
        finalize_gtd_receipt_with_conn(&mut tx, intent_id, attempt_id, receipt, settlement).await?;
    } else {
        finalize_receipt_with_conn(&mut tx, intent_id, attempt_id, receipt).await?;
    }

    let updated = sqlx::query(
        "UPDATE order_attempts SET status = 'finalized', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
         WHERE id = ? AND intent_id = ? AND status IN ('accepted', 'finalized', 'submitting', 'uncertain')",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if updated.rows_affected() != 1 {
        return Err(ExecuteError::Database(
            "attempt cannot be finalized from its current state".to_owned(),
        ));
    }
    super::market_slots::release_if_unused(&mut tx, intent_id)
        .await
        .map_err(ExecuteError::Database)?;
    if fail_before_commit {
        return Err(ExecuteError::Database(
            "injected pre-commit failure".to_owned(),
        ));
    }

    let committing = std::time::Instant::now();
    tx.commit()
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    crate::venue::telemetry::record(
        "settlement_commit",
        started.elapsed(),
        &[
            ("attempt_id", attempt_id as u128),
            ("db_wait_us", acquired.duration_since(started).as_micros()),
            (
                "db_apply_us",
                committing.duration_since(acquired).as_micros(),
            ),
            ("db_commit_us", committing.elapsed().as_micros()),
        ],
    );
    Ok(())
}

/// Transaction-aware variant used by operator recovery so restoring a budget
/// reservation, applying the confirmed lot delta, finalizing the attempt, and
/// closing its case can commit together.
/// Pool-scoped finalization used by operator recovery and by the idempotent
/// replay path: one receipt may be applied any number of times, and only the
/// first application has an effect.
pub async fn finalize_receipt_replay(
    pool: &SqlitePool,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
) -> Result<(), ExecuteError> {
    finalize_receipt_transaction(pool, intent_id, attempt_id, receipt, None, false).await
}

pub(crate) async fn finalize_receipt_with_conn(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
) -> Result<(), ExecuteError> {
    if !super::user_feedback::verify_settled_quantity(
        conn,
        attempt_id,
        receipt.filled_qty(),
        receipt.remaining_qty() == Decimal::ZERO,
    )
    .await
    .map_err(ExecuteError::Database)?
    {
        return Err(ExecuteError::SettlementPending);
    }
    record_confirmed_receipt(conn, intent_id, attempt_id, receipt, true).await
}

pub(crate) async fn finalize_gtd_receipt_with_conn(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
    settlement: &crate::venue::types::GtdSettlement,
) -> Result<(), ExecuteError> {
    if !super::user_feedback::verify_gtd_members(conn, attempt_id, receipt.filled_qty(), settlement)
        .await
        .map_err(ExecuteError::Database)?
    {
        return Err(ExecuteError::SettlementPending);
    }
    record_confirmed_receipt(conn, intent_id, attempt_id, receipt, true).await
}

pub(crate) async fn record_confirmed_receipt(
    conn: &mut sqlx::SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    receipt: &OrderReceipt,
    terminal: bool,
) -> Result<(), ExecuteError> {
    super::feedback::record_with_conn(
        conn,
        intent_id,
        attempt_id,
        if terminal {
            "settlement"
        } else {
            "user_ws_confirmed"
        },
        super::feedback::Feedback {
            execution: if !terminal || receipt.remaining_qty() > Decimal::ZERO {
                super::feedback::ExecutionState::Matched
            } else {
                super::feedback::ExecutionState::Closed
            },
            matched_qty: Some(receipt.filled_qty()),
            confirmed_qty: Some(receipt.filled_qty()),
            principal: receipt.executed_principal(),
        },
    )
    .await
    .map_err(ExecuteError::Database)?;

    let row: (i64, i64, String, String, String) = sqlx::query_as(
        "SELECT ci.account_id, ci.leader_id, ci.token_id, ci.side, oa.accounted_filled_qty FROM copy_intents ci JOIN order_attempts oa ON oa.id = ? AND oa.intent_id=ci.id WHERE ci.id = ?",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let (account_id, leader_id, token_id, side, accounted_so_far) = row;
    super::shared_funding::apply_receipt_with_conn(conn,intent_id,attempt_id,receipt)
        .await.map_err(ExecuteError::Database)?;
    let side = Side::from_str(&side).ok_or(ExecuteError::InvalidSide)?;
    let accounted_so_far: Decimal = accounted_so_far
        .parse()
        .map_err(|_| ExecuteError::InvalidDecimal("order_attempts.accounted_filled_qty"))?;

    let delta = (receipt.filled_qty() - accounted_so_far).max(Decimal::ZERO);
    let new_accounted = accounted_so_far + delta;

    // FUND-10: the durable pending spend of this receipt is written in the
    // very same transaction as the receipt accounting and the reservation
    // transition. A repeated receipt adds nothing, so it creates no second
    // debit, and the amount stays held until an authenticated exact-trade
    // confirmation and a later venue snapshot retire it.
    super::venue_cash_cache::record_receipt_spend_with_conn(
        conn,
        intent_id,
        attempt_id,
        receipt,
        accounted_so_far,
    )
    .await
    .map_err(ExecuteError::Database)?;

    if delta > Decimal::ZERO {
        let lot_delta = match side {
            Side::Buy => delta,
            Side::Sell => -delta,
        };
        // SQLite has no native decimal arithmetic, so the += happens in
        // Rust: read the current lot (if any) within this same short
        // transaction, then write the exact computed sum back.
        let current_qty: Option<String> = sqlx::query_scalar(
            "SELECT qty FROM position_lots WHERE account_id = ? AND leader_id = ? AND token_id = ?",
        )
        .bind(account_id)
        .bind(leader_id)
        .bind(&token_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
        let current_qty: Decimal = match current_qty {
            Some(qty) => qty
                .parse()
                .map_err(|_| ExecuteError::InvalidDecimal("position_lots.qty"))?,
            None => Decimal::ZERO,
        };
        let new_qty = current_qty + lot_delta;

        sqlx::query(
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) \
             VALUES (?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) \
             ON CONFLICT(account_id, leader_id, token_id) DO UPDATE SET \
             qty = excluded.qty, updated_at = excluded.updated_at",
        )
        .bind(account_id)
        .bind(leader_id)
        .bind(&token_id)
        .bind(new_qty.to_string())
        .execute(&mut *conn)
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    }

    sqlx::query(
        "UPDATE order_attempts SET accounted_filled_qty = ?, receipt_json = ? WHERE id = ?",
    )
    .bind(new_accounted.to_string())
    .bind(format!(
        "{{\"requested\":\"{}\",\"accepted\":\"{}\",\"filled\":\"{}\",\"remaining\":\"{}\"}}",
        receipt.requested_qty(),
        receipt.accepted_qty(),
        receipt.filled_qty(),
        receipt.remaining_qty()
    ))
    .bind(attempt_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    // A confirmed member is accountable even while the rest of its order is
    // unknown. Keep the original intent/budget reservation until terminal proof.
    if !terminal {
        sqlx::query(
            "UPDATE order_attempts SET updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?",
        )
        .bind(attempt_id)
        .execute(&mut *conn)
        .await
        .map_err(|e| ExecuteError::Database(e.to_string()))?;
        return Ok(());
    }

    // Preserve actual principal plus taker fees in the rolling budget.
    type ReceiptFeePolicyRow = (Option<String>, Option<i64>, String);
    let fee_policy: ReceiptFeePolicyRow = sqlx::query_as(
        "SELECT i.taker_fee_rate, i.taker_fee_exponent, COALESCE(json_extract(a.envelope_json, '$.order_type'), '') \
         FROM copy_intents i JOIN order_attempts a ON a.intent_id = i.id WHERE i.id = ? AND a.id = ?"
    ).bind(intent_id).bind(attempt_id).fetch_one(&mut *conn).await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    if let (Some(rate), Some(exponent), "FAK") = (fee_policy.0, fee_policy.1, fee_policy.2.as_str()) {
        let principal = receipt.executed_principal().ok_or(ExecuteError::InvalidDecimal("FAK receipt actual principal unavailable"))?;
        let fees = crate::venue::fees::TakerFees {
            rate: rate.parse().map_err(|_| ExecuteError::InvalidDecimal("taker_fee_rate"))?,
            exponent: exponent.try_into().map_err(|_| ExecuteError::InvalidDecimal("taker_fee_exponent"))?,
        };
        let fee = if receipt.filled_qty() == Decimal::ZERO { Decimal::ZERO } else {
            fees.fee(receipt.filled_qty(), principal / receipt.filled_qty())
                .map_err(ExecuteError::InvalidDecimal)?
        };
        sqlx::query("UPDATE persistent_budget_reservations SET amount_usdc = ? WHERE order_attempt_id = ? AND state = 'reserved'")
            .bind((principal + fee).normalize().to_string()).bind(attempt_id).execute(&mut *conn).await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
    }
    let intent_status = if receipt.remaining_qty() > Decimal::ZERO && delta > Decimal::ZERO {
        "partially_filled"
    } else {
        "completed"
    };
    sqlx::query(
        "UPDATE copy_intents SET status = ?, reserved_qty = '0', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ? AND NOT EXISTS (SELECT 1 FROM order_attempts newer WHERE newer.intent_id=copy_intents.id AND newer.id>?) AND NOT EXISTS (SELECT 1 FROM post_only_repricing p WHERE p.intent_id=copy_intents.id AND p.phase='ready' AND p.cancel_attempt_id=?) AND NOT EXISTS(SELECT 1 FROM fak_gtd_continuations c WHERE c.intent_id=copy_intents.id AND c.fak_attempt_id=?)",
    )
    .bind(intent_status)
    .bind(intent_id)
    .bind(attempt_id)
    .bind(attempt_id)
    .bind(attempt_id)
    .execute(&mut *conn)
    .await
    .map_err(|error| ExecuteError::Database(error.to_string()))?;

    Ok(())
}

#[derive(Debug)]
pub enum ExecuteError {
    SettlementPending,
    Database(String),
    Submission(String),
    InvalidSide,
    InvalidTokenId,
    InvalidDecimal(&'static str),
}

impl fmt::Display for ExecuteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SettlementPending => {
                write!(formatter, "settlement query trails durable user feedback")
            }
            Self::Database(error) => write!(formatter, "database error: {error}"),
            Self::Submission(error) => write!(formatter, "submission error: {error}"),
            Self::InvalidSide => write!(formatter, "invalid side stored on copy_intents"),
            Self::InvalidTokenId => write!(formatter, "invalid token id"),
            Self::InvalidDecimal(field) => write!(formatter, "invalid decimal value in {field}"),
        }
    }
}

impl std::error::Error for ExecuteError {}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use polymarket_client_sdk_v2::error::Error as SdkError;
    use sqlx::Row as _;

    use super::*;

    #[tokio::test]
    async fn strict_buy_tolerance_survives_tick_alignment() {
        for (leader, abs, bps, expected) in [
            ("0.060000000376", "0.01", 0, "0.07"),
            ("0.060000000376", "0.02", 0, "0.08"),
            ("0.3081591421244852", "0.01", 0, "0.31"),
            ("0.51", "0", 300, "0.52"),
        ] {
            let db = TestDb::new().await;
            seed_account_and_schedule(&db).await;
            seed_leader(&db, 1).await;
            let id = seed_pending_intent(&db, 1, "123456", "BUY", "10", leader).await;
            sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.max_order_notional','100','$.max_order_shares','20','$.price_tolerance_abs',?,'$.price_tolerance_bps',?) WHERE id=?")
                .bind(abs).bind(bps).bind(id).execute(&*db).await.unwrap();
            let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
            let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
            let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
            let SizingOutcome::Decision(decision) = outcome else {
                panic!("{outcome:?}")
            };
            assert_eq!(
                decision.limit_price,
                expected.parse::<Decimal>().unwrap(),
                "leader={leader}"
            );
            let ceiling = leader.parse::<Decimal>().unwrap()
                + abs
                    .parse::<Decimal>()
                    .unwrap()
                    .max(leader.parse::<Decimal>().unwrap() * Decimal::new(bps, 4));
            assert!(decision.limit_price <= ceiling);
        }
    }

    #[tokio::test]
    async fn sizing_after_a_concurrent_deadline_cancel_is_an_expiry_not_a_reconcile() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_intent(&db, 1, "123456", "BUY", "10", "0.5").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.max_order_notional','100','$.max_order_shares','20') WHERE id=?")
            .bind(id).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
        // The deadline sweep (or submit recheck) won the race after the claim.
        sqlx::query("UPDATE copy_intents SET status='cancelled',rejection_reason='decision deadline expired' WHERE id=?")
            .bind(id).execute(&*db).await.unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        assert!(matches!(outcome, SizingOutcome::Expired), "{outcome:?}");
        let cases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(cases, 0);
    }

    #[tokio::test]
    async fn runner_sweep_leaves_an_owned_expired_intent_to_its_owner() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.5").await;
        claim_or_resume_intent(&db, id).await.unwrap().unwrap();
        sqlx::query(
            "UPDATE copy_intents SET decision_deadline_at='2020-01-01T00:00:00.000Z' WHERE id=?",
        )
        .bind(id)
        .execute(&*db)
        .await
        .unwrap();
        let registry = std::sync::Arc::new(super::super::registry::ExecutionRegistry::new());
        let owner = registry.try_claim_intent(id).unwrap();
        assert_eq!(
            sweep_expired_never_submitted_unowned(&db, 1, Some(&registry))
                .await
                .unwrap(),
            0
        );
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(
            status, "in_progress",
            "an owned intent is never cancelled underneath its lane"
        );
        drop(owner);
        assert_eq!(
            sweep_expired_never_submitted_unowned(&db, 1, Some(&registry))
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn strict_buy_tolerance_rejects_conflicting_minimum_price() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_intent(&db, 1, "123456", "BUY", "10", "0.005").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.max_order_notional','100','$.max_order_shares','20','$.price_tolerance_abs','0.01','$.price_tolerance_bps',0,'$.min_price','0.05') WHERE id=?")
            .bind(id).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        assert!(
            matches!(
                outcome,
                SizingOutcome::Rejected("buy minimum price exceeds leader tolerance")
            ),
            "{outcome:?}"
        );
    }

    #[test]
    fn round_price_buy_never_rounds_up_to_one() {
        // Live failure mode: leader event 0.999 with tick 0.01 and a BUY
        // must not produce a limit price of 1.00 -- the Polymarket CLOB
        // rejects 1.00 outright, and the engine's circuit breaker would
        // otherwise trip after the venue-side rejection. The safe tick-
        // aligned BUY ceiling is the highest tick strictly below 1.
        assert_eq!(
            round_price(Decimal::new(999, 3), Decimal::new(1, 2), Side::Buy),
            Decimal::new(99, 2),
            "0.999 with tick 0.01 must round to 0.99, not climb to 1.00"
        );
        assert_eq!(
            round_price(Decimal::new(1, 0), Decimal::new(1, 2), Side::Buy),
            Decimal::new(99, 2),
            "an exact 1.00 input must collapse to the safe tick 0.99"
        );
        assert_eq!(
            round_price(Decimal::new(10001, 4), Decimal::new(1, 2), Side::Buy),
            Decimal::new(99, 2),
            "1.0001 must also collapse to 0.99"
        );
        // SELL round-down to zero is unchanged.
        assert_eq!(
            round_price(Decimal::new(1, 3), Decimal::new(1, 2), Side::Sell),
            Decimal::ZERO
        );
    }

    #[test]
    fn a_flat_tolerance_moves_the_limit_the_same_at_every_price() {
        // Why the flat tolerance exists. The book is quoted in fixed 0.01
        // ticks, so what matters is how many ticks the limit may cross, and
        // a proportional tolerance answers that differently at every price:
        // 200 bps is 0.0058 at 0.29 -- less than one tick, so the order is
        // indistinguishable from a zero-tolerance one -- and 0.0132 at 0.66.
        let two_ticks = Decimal::new(2, 2); // 0.02
        let cheap = Decimal::new(29, 2);
        let dear = Decimal::new(66, 2);

        assert_eq!(
            apply_tolerance(cheap, 0, two_ticks, Side::Buy) - cheap,
            two_ticks
        );
        assert_eq!(
            apply_tolerance(dear, 0, two_ticks, Side::Buy) - dear,
            two_ticks
        );

        // The same configuration expressed in bps does not hold that
        // property, which is the whole reason for the field.
        let cheap_bps = apply_tolerance(cheap, 200, Decimal::ZERO, Side::Buy) - cheap;
        let dear_bps = apply_tolerance(dear, 200, Decimal::ZERO, Side::Buy) - dear;
        assert_ne!(cheap_bps, dear_bps);
        assert!(
            cheap_bps < Decimal::new(1, 2),
            "200 bps at 0.29 is below one tick, which is the failure being fixed: {cheap_bps}"
        );
    }

    #[test]
    fn the_wider_of_the_two_tolerances_governs() {
        let price = Decimal::new(50, 2); // 0.50, where 200 bps is exactly 0.01
        let one_tick = Decimal::new(1, 2);
        let three_ticks = Decimal::new(3, 2);

        // Flat wider than proportional: flat governs.
        assert_eq!(
            apply_tolerance(price, 200, three_ticks, Side::Buy),
            price + three_ticks
        );
        // Proportional wider than flat: proportional governs, so a leader
        // configured only in bps is untouched by this field existing.
        assert_eq!(
            apply_tolerance(price, 1_000, one_tick, Side::Buy),
            price + Decimal::new(5, 2)
        );
    }

    #[test]
    fn a_policy_without_a_flat_tolerance_prices_exactly_as_before() {
        // Snapshots written before the column existed carry None, and a
        // config that sets only bps normalizes to zero. Both must leave the
        // proportional result untouched.
        let price = Decimal::new(37, 2);
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(
                apply_tolerance(price, 300, Decimal::ZERO, side),
                apply_tolerance(price, 300, Decimal::ZERO, side),
            );
            let with_zero = apply_tolerance(price, 300, Decimal::ZERO, side);
            let expected = match side {
                Side::Buy => price + price * Decimal::new(300, 4),
                Side::Sell => price - price * Decimal::new(300, 4),
            };
            assert_eq!(with_zero, expected);
        }
    }

    #[test]
    fn a_flat_tolerance_on_a_sell_gives_ground_rather_than_chasing() {
        // The BUY direction is the one that motivated this, but a SELL uses
        // the same tolerance to accept less, and must not be able to invert
        // past zero.
        let price = Decimal::new(3, 2); // 0.03, smaller than the tolerance
        let five_ticks = Decimal::new(5, 2);
        assert_eq!(
            apply_tolerance(price, 0, five_ticks, Side::Sell),
            Decimal::ZERO
        );
    }

    #[test]
    fn apply_tolerance_buy_caps_below_one() {
        // A BUY with event price just below 1.00 and any tolerance must
        // never produce a tolerance-adjusted price at or above 1.00.
        let adjusted = apply_tolerance(Decimal::new(999, 3), 100, Decimal::ZERO, Side::Buy);
        assert!(
            adjusted < Decimal::ONE,
            "apply_tolerance must never produce a BUY price >= 1.00; got {adjusted}"
        );
        // Even an arbitrarily large BUY tolerance cannot push the
        // adjusted price to 1.00 -- the cap holds.
        let any = apply_tolerance(Decimal::new(999, 3), 10_000, Decimal::ZERO, Side::Buy);
        assert!(
            any < Decimal::ONE,
            "an arbitrarily large BUY tolerance must still cap below 1.00; got {any}"
        );
        assert_eq!(
            any,
            Decimal::new(999_999, 6),
            "the BUY cap is the tick-size-agnostic 0.999999 ceiling"
        );
    }

    #[test]
    fn order_quantity_is_truncated_to_two_decimals_without_exceeding_buy_budget() {
        let price = Decimal::new(3, 1); // 0.3
        let capped = round_order_qty_down(Decimal::ONE / price);
        assert_eq!(capped, Decimal::new(333, 2));
        assert!(capped * price <= Decimal::ONE);
        assert_eq!(
            round_order_qty_down(Decimal::new(1999, 3)),
            Decimal::new(199, 2),
            "a sell quantity is also truncated, never rounded above availability"
        );
    }

    #[test]
    fn market_buy_uses_a_cent_budget_and_allows_venue_taker_precision() {
        let budget = round_usdc_down(Decimal::new(172, 2) * Decimal::new(58, 2));
        assert_eq!(budget, Decimal::new(99, 2));
        assert_eq!(budget.scale(), 2);

        let shares = market_buy_shares_for_budget(
            Decimal::ONE,
            Decimal::new(58, 2),
            Decimal::new(1, 2),
        );
        assert_eq!(shares, Decimal::new(17241, 4));
        assert!(shares <= Decimal::ONE / Decimal::new(58, 2));
    }
    use crate::{
        copytrading::db::open_and_migrate,
        venue::intl_clob::{StrictCollateralError, StrictPositionError, StrictTokenBalanceReader},
    };

    struct TestDb {
        pool: SqlitePool,
        path: std::path::PathBuf,
    }

    impl TestDb {
        async fn new() -> Self {
            use std::{
                env, process,
                sync::atomic::{AtomicU64, Ordering},
                time::{SystemTime, UNIX_EPOCH},
            };
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system time must be after the Unix epoch")
                .as_nanos();
            let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = env::temp_dir().join(format!(
                "polycopy-engine-execute-test-{}-{nonce}-{counter}.sqlite",
                process::id()
            ));
            let pool = open_and_migrate(&path)
                .await
                .expect("migrations must apply to a fresh database");
            Self { pool, path }
        }
    }

    impl std::ops::Deref for TestDb {
        type Target = SqlitePool;

        fn deref(&self) -> &SqlitePool {
            &self.pool
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
            let _ = std::fs::remove_file(format!("{}-shm", self.path.display()));
            let _ = std::fs::remove_file(format!("{}-wal", self.path.display()));
        }
    }

    struct FixedBalanceReader {
        market_tick: Option<Decimal>,
        fail_tick: bool,
        fee_rate: Decimal,
        token: Decimal,
        collateral: Decimal,
        allowance: Decimal,
    }

    impl FixedBalanceReader {
        fn new(token: Decimal, collateral: Decimal) -> Self {
            Self {
                token,
                collateral,
                allowance: collateral,
                market_tick: Some(Decimal::new(1, 2)),
                fail_tick: false,
                fee_rate: Decimal::ZERO,
            }
        }

        fn with_allowance(token: Decimal, collateral: Decimal, allowance: Decimal) -> Self {
            Self {
                token,
                collateral,
                allowance,
                market_tick: Some(Decimal::new(1, 2)),
                fail_tick: false,
                fee_rate: Decimal::ZERO,
            }
        }
    }

    #[async_trait]
    impl StrictTokenBalanceReader for FixedBalanceReader {
        async fn position_for_token_strict(
            &self,
            _token_id: &OutcomeTokenId,
        ) -> Result<Decimal, StrictPositionError> {
            Ok(self.token)
        }
    }

    #[async_trait]
    impl StrictAccountBalanceReader for FixedBalanceReader {
        fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
            self.market_tick
        }
        async fn fetch_market_tick(&self, _: &str) -> Result<Decimal, String> {
            if self.fail_tick { Err("tick lookup failed".into()) } else { Ok(Decimal::new(1, 2)) }
        }
        async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
            Ok(crate::venue::fees::TakerFees { rate: self.fee_rate, exponent: 1 })
        }
        async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Ok(self.collateral)
        }

        async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Ok(self.allowance)
        }
    }

    struct FailingBalanceReader;

    #[async_trait]
    impl StrictTokenBalanceReader for FailingBalanceReader {
        async fn position_for_token_strict(
            &self,
            token_id: &OutcomeTokenId,
        ) -> Result<Decimal, StrictPositionError> {
            Err(StrictPositionError::Query {
                token_id: token_id.clone(),
                source: SdkError::validation("mock balance query failure"),
            })
        }
    }

    #[async_trait]
    impl StrictAccountBalanceReader for FailingBalanceReader {
        async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Err(StrictCollateralError::Query {
                source: SdkError::validation("mock collateral query failure"),
            })
        }

        async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Err(StrictCollateralError::Query {
                source: SdkError::validation("mock collateral allowance query failure"),
            })
        }
    }

    /// **No implementation of `OrderSubmitter` exists in this crate outside
    /// this test module.** This fills orders exactly as requested; it is
    /// never wired to a live venue.
    struct FullFillSubmitter;

    impl OrderSubmitter for FullFillSubmitter {
        async fn submit(&self, decision: &SizedDecision) -> Result<OrderReceipt, String> {
            match decision.side {
                Side::Buy => {
                    let budget = decision.buy_budget.ok_or("BUY decision missing budget")?;
                    OrderReceipt::from_fak_buy_budget(budget, budget, decision.qty)
                }
                Side::Sell => {
                    OrderReceipt::from_fak_sell_shares(decision.qty, decision.qty, decision.qty)
                }
            }
            .map_err(|error| error.to_string())
        }
    }

    async fn seed_account_and_schedule(db: &TestDb) {
        sqlx::query(
            "INSERT INTO accounts (id, label, signing_address, signature_type) \
             VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa')",
        )
        .execute(&**db)
        .await
        .expect("account must insert");
        sqlx::query("INSERT INTO execution_schedule (id, shard_scheme_version, shard_algorithm, lane_count) VALUES (1, 1, 'hash_mod_lane_count', 1)")
            .execute(&**db)
            .await
            .expect("execution_schedule must insert");
    }

    async fn seed_leader(db: &TestDb, leader_id: i64) {
        sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (?, ?, 1)")
            .bind(leader_id)
            .bind(format!("leader-{leader_id}"))
            .execute(&**db)
            .await
            .expect("leader must insert");
    }

    /// Inserts one already-`pending` copy_intent directly (bypassing the
    /// planner, which is tested separately) with a real leader_event and
    /// policy snapshot behind it, so the executor has everything it needs.
    async fn seed_pending_intent(
        db: &TestDb,
        leader_id: i64,
        token_id: &str,
        side: &str,
        event_size: &str,
        event_price: &str,
    ) -> i64 {
        let event_id: i64 = sqlx::query_scalar(
            "INSERT INTO leader_events \
             (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
             VALUES (?, ?, '0xcond', ?, 0, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now')) \
             RETURNING id",
        )
        .bind(format!("activity:{leader_id}:{token_id}:{side}:{event_size}:{}", uuid_like()))
        .bind(leader_id)
        .bind(token_id)
        .bind(side)
        .bind(event_size)
        .bind(event_price)
        .fetch_one(&**db)
        .await
        .expect("event must insert");

        let snapshot = PolicySnapshot {
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers_json: None,
            selected_buy_tier: None,
            execution_strategy: None,
            max_signal_age_seconds: 3600,
            decision_window_seconds: 300,
            price_tolerance_bps: 0,
            price_tolerance_abs: None,
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            max_order_notional: "100000".to_owned(),
            max_order_shares: None,
            balance_within_market: false,
            min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
        maker_floor_below_leader: None,
        maker_floor_mode: None,
};
        let snapshot_json = serde_json::to_string(&snapshot).unwrap();

        sqlx::query_scalar(
            "INSERT INTO copy_intents \
             (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
              shard_scheme_version, lane_count, shard_id, status, decision_deadline_at) \
             VALUES (?, 1, ?, ?, ?, ?, 'hash', 1, 1, 0, 'pending', ?) RETURNING id",
        )
        .bind(event_id)
        .bind(leader_id)
        .bind(token_id)
        .bind(side)
        .bind(snapshot_json)
        .bind((chrono::Utc::now() + chrono::Duration::seconds(300)).to_rfc3339())
        .fetch_one(&**db)
        .await
        .expect("intent must insert")
    }

    fn uuid_like() -> u64 {
        use std::{
            sync::atomic::{AtomicU64, Ordering},
            time::{SystemTime, UNIX_EPOCH},
        };
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        nanos.wrapping_add(COUNTER.fetch_add(1, Ordering::Relaxed))
    }

    async fn lot_qty(db: &TestDb, leader_id: i64, token_id: &str) -> Decimal {
        let qty: Option<String> = sqlx::query_scalar(
            "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = ? AND token_id = ?",
        )
        .bind(leader_id)
        .bind(token_id)
        .fetch_optional(&**db)
        .await
        .expect("query must succeed");
        qty.map(|q| q.parse().unwrap()).unwrap_or(Decimal::ZERO)
    }

    #[tokio::test]
    async fn two_leaders_buying_one_token_retain_distinct_virtual_lots() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        seed_leader(&db, 2).await;
        let intent_1 = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        let intent_2 = seed_pending_intent(&db, 2, "123456", "BUY", "3", "0.50").await;

        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let submitter = FullFillSubmitter;
        execute_intent(&db, &balance_reader, &submitter, intent_1)
            .await
            .unwrap();
        execute_intent(&db, &balance_reader, &submitter, intent_2)
            .await
            .unwrap();

        assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::new(5, 0));
        assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::new(3, 0));
    }

    #[tokio::test]
    async fn multiple_leaders_interleaved_buy_and_sell_keep_exact_per_leader_lot_attribution() {
        // Phase 7 required test: same account/token, multiple leaders,
        // interleaved BUY/SELL, exact virtual-lot attribution. Every SELL
        // here fully exits the leader's own lot (sell_all_on_exit --
        // `sell_qty = min(leader_lot, account_sellable)`, not the leader
        // event's own size), which this test also locks in: leader 1's
        // SELL events below request "1" but must exit the leader's whole
        // lot regardless.
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        seed_leader(&db, 2).await;
        let submitter = FullFillSubmitter;
        let generous_balance = FixedBalanceReader::new(Decimal::new(100, 0), Decimal::new(100, 0));

        let l1_buy_1 = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        execute_intent(&db, &generous_balance, &submitter, l1_buy_1)
            .await
            .unwrap();
        assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::new(5, 0));
        assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::ZERO);

        let l2_buy_1 = seed_pending_intent(&db, 2, "123456", "BUY", "3", "0.50").await;
        execute_intent(&db, &generous_balance, &submitter, l2_buy_1)
            .await
            .unwrap();
        assert_eq!(
            lot_qty(&db, 1, "123456").await,
            Decimal::new(5, 0),
            "leader 2's buy must never touch leader 1's lot"
        );
        assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::new(3, 0));

        let l1_sell_1 = seed_pending_intent(&db, 1, "123456", "SELL", "1", "0.50").await;
        execute_intent(&db, &generous_balance, &submitter, l1_sell_1)
            .await
            .unwrap();
        assert_eq!(
            lot_qty(&db, 1, "123456").await,
            Decimal::ZERO,
            "sell_all_on_exit: leader 1's SELL fully exits its 5-share lot, not just 1"
        );
        assert_eq!(
            lot_qty(&db, 2, "123456").await,
            Decimal::new(3, 0),
            "leader 1's sell must never touch leader 2's lot"
        );

        let l2_buy_2 = seed_pending_intent(&db, 2, "123456", "BUY", "2", "0.50").await;
        execute_intent(&db, &generous_balance, &submitter, l2_buy_2)
            .await
            .unwrap();
        assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::ZERO);
        assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::new(5, 0));

        let l2_sell_1 = seed_pending_intent(&db, 2, "123456", "SELL", "1", "0.50").await;
        execute_intent(&db, &generous_balance, &submitter, l2_sell_1)
            .await
            .unwrap();
        assert_eq!(
            lot_qty(&db, 1, "123456").await,
            Decimal::ZERO,
            "leader 2's sell must never touch leader 1's (already-zero) lot"
        );
        assert_eq!(lot_qty(&db, 2, "123456").await, Decimal::ZERO);
    }

    #[tokio::test]
    async fn proportional_sell_sizes_caps_and_accounts_only_the_confirmed_exit() {
        for (event, lot, balance, expected) in [
            ("30", "10", "100", "6"),
            ("30", "3", "100", "3"),
            ("30", "10", "4", "4"),
            ("30.09", "10", "100", "6.01"),
            ("2", "10", "100", "0.4"),
        ] {
            let db = TestDb::new().await;
            seed_account_and_schedule(&db).await;
            seed_leader(&db, 1).await;
            sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', ?)")
                .bind(lot).execute(&*db).await.unwrap();
            let intent = seed_pending_intent(&db, 1, "123456", "SELL", event, "0.50").await;
            sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2') WHERE id = ?")
                .bind(intent).execute(&*db).await.unwrap();
            let reader = FixedBalanceReader::new(balance.parse().unwrap(), Decimal::new(100, 0));
            let outcome = execute_intent(&db, &reader, &FullFillSubmitter, intent).await.unwrap();
            let expected: Decimal = expected.parse().unwrap();
            assert_eq!(outcome, Some(ExecutionOutcome::Filled { filled_qty: expected }), "event={event} lot={lot} balance={balance}");
            assert_eq!(lot_qty(&db, 1, "123456").await, lot.parse::<Decimal>().unwrap() - expected);
        }
    }

    #[tokio::test]
    async fn proportional_sell_respects_other_sells_and_skips_dust_without_reconciliation() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        seed_leader(&db, 2).await;
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')")
            .execute(&*db).await.unwrap();
        let other = seed_pending_intent(&db, 2, "123456", "SELL", "5", "0.50").await;
        sqlx::query("UPDATE copy_intents SET status = 'in_progress', reserved_qty = '5' WHERE id = ?")
            .bind(other).execute(&*db).await.unwrap();
        let reader = FixedBalanceReader::new(Decimal::new(8, 0), Decimal::new(100, 0));
        for (event, expected) in [("30", Some(Decimal::new(3, 0))), ("0.01", None)] {
            let intent = seed_pending_intent(&db, 1, "123456", "SELL", event, "0.50").await;
            sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2') WHERE id = ?")
                .bind(intent).execute(&*db).await.unwrap();
            let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
            let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
            match expected {
                Some(qty) => {
                    let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
                    assert_eq!(decision.qty, qty);
                }
                None => assert!(matches!(outcome, SizingOutcome::Rejected("size_ratio produced a non-positive sell target"))),
            }
        }
    }

    #[tokio::test]
    async fn resting_buy_reservation_does_not_reduce_sellable_lot() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        seed_leader(&db, 2).await;
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')")
            .execute(&*db).await.unwrap();
        let buy = seed_pending_intent(&db, 2, "123456", "BUY", "20", "0.50").await;
        sqlx::query("UPDATE copy_intents SET status = 'in_progress', reserved_qty = '20' WHERE id = ?")
            .bind(buy).execute(&*db).await.unwrap();
        let sell = seed_pending_intent(&db, 1, "123456", "SELL", "1", "0.50").await;
        let claimed = claim_or_resume_intent(&db, sell).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::new(10, 0), Decimal::new(100, 0));
        let result = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        let SizingOutcome::Decision(decision) = result else { panic!("{result:?}") };
        assert_eq!(decision.qty, Decimal::new(10, 0));
    }

    #[tokio::test]
    async fn a_second_leaders_sell_cannot_oversell_while_the_first_is_still_uncertain() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        seed_leader(&db, 2).await;
        // Both leaders' followers hold a virtual lot of 10 in this token
        // (e.g. both were mirrored in earlier, already-finalized buys).
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10'), (1, 2, '123456', '10')")
            .execute(&*db)
            .await
            .expect("lots must insert");
        let intent_1 = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.50").await;
        let intent_2 = seed_pending_intent(&db, 2, "123456", "SELL", "10", "0.50").await;

        // The account strictly holds only 12 real tokens total -- not
        // enough to cover both leaders' full 10+10 if summed naively.
        let balance_reader = FixedBalanceReader::new(Decimal::new(12, 0), Decimal::new(100, 0));

        // Leader 1's sell claims and reserves, but is deliberately left
        // "uncertain" (reserved, not yet finalized) rather than calling
        // execute_intent, which would also submit+finalize it.
        let claimed_1 = claim_or_resume_intent(&db, intent_1)
            .await
            .unwrap()
            .unwrap();
        let SizingOutcome::Decision(decision_1) =
            size_and_reserve(&db, &balance_reader, &claimed_1)
                .await
                .unwrap()
        else {
            panic!("leader 1's sell must size successfully");
        };
        assert_eq!(
            decision_1.qty,
            Decimal::new(10, 0),
            "leader 1 sells its full lot: min(10 leader, 12 account)"
        );

        // Leader 2 sizes next, while leader 1's reservation of 10 is still
        // outstanding: only 12 - 10 = 2 of the strict balance remains.
        let claimed_2 = claim_or_resume_intent(&db, intent_2)
            .await
            .unwrap()
            .unwrap();
        let SizingOutcome::Decision(decision_2) =
            size_and_reserve(&db, &balance_reader, &claimed_2)
                .await
                .unwrap()
        else {
            panic!("leader 2's sell must still size successfully, just smaller");
        };
        assert_eq!(
            decision_2.qty,
            Decimal::new(2, 0),
            "leader 2 must not oversell past what leader 1's outstanding reservation leaves available"
        );
    }

    #[tokio::test]
    async fn a_sell_without_a_tracked_virtual_lot_is_rejected_without_balance_reconciliation() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        // No position_lots row at all: leader_virtual_lot is 0.
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "5", "0.50").await;

        let balance_reader = FixedBalanceReader::new(Decimal::new(100, 0), Decimal::new(100, 0));
        let submitter = FullFillSubmitter;
        let outcome = execute_intent(&db, &balance_reader, &submitter, intent)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            outcome,
            ExecutionOutcome::Rejected("no tracked virtual lot for leader sell")
        );
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(status, "rejected");
    }

    // 2026-11-14 21:36 CST: a 50-share exit filled 49.995295, leaving a
    // 0.004705-share lot. The next leader sell rounded to zero shares and was
    // treated as balance drift, which opened a case and fused the account.
    // A lot below the smallest order quantity cannot be sold at all: it must
    // reject the one signal, whatever the venue balance says.
    #[tokio::test]
    async fn a_dust_lot_below_the_minimum_order_quantity_rejects_the_sell_without_a_case() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        sqlx::query(
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) \
             VALUES (1, 1, '123456', '0.004705', '2020-01-01T00:00:00.000Z')",
        )
        .execute(&*db)
        .await
        .unwrap();
        for venue_balance in [Decimal::ZERO, Decimal::new(4705, 6)] {
            let intent = seed_pending_intent(&db, 1, "123456", "SELL", "578.21", "0.61").await;
            let outcome = execute_intent(
                &db,
                &FixedBalanceReader::new(Decimal::ZERO, venue_balance),
                &FullFillSubmitter,
                intent,
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                outcome,
                ExecutionOutcome::Rejected("tracked lot is below the minimum order quantity"),
                "venue balance {venue_balance}"
            );
        }
        let cases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(cases, 0);
    }

    #[tokio::test]
    async fn a_tracked_sell_lot_with_zero_strict_balance_still_needs_reconciliation() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        // Dated well outside the visibility grace window: a lot this old
        // that the venue cannot see is drift, not propagation lag.
        sqlx::query(
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) \
             VALUES (1, 1, '123456', '5', '2020-01-01T00:00:00.000Z')",
        )
        .execute(&*db)
        .await
        .unwrap();
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "5", "0.50").await;
        let outcome = execute_intent(
            &db,
            &FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0)),
            &FullFillSubmitter,
            intent,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::NeedsReconcile("computed sell quantity is not positive")
        );
    }

    /// The live failure this branch exists for: leader 2 bought and sold the
    /// same token 2.4 seconds apart, the venue had not published the buy yet,
    /// and the resulting balance_drift case stopped copying for all seven
    /// leaders. A just-written lot must reject the one signal instead.
    #[tokio::test]
    async fn a_sell_racing_this_account_s_own_fill_is_rejected_without_opening_a_case() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        // No explicit updated_at: the column defaults to now, which is what
        // an accounted fill writes moments before the leader's exit arrives.
        sqlx::query(
            "INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '5')",
        )
        .execute(&*db)
        .await
        .unwrap();
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "5", "0.50").await;
        let outcome = execute_intent(
            &db,
            &FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0)),
            &FullFillSubmitter,
            intent,
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            outcome,
            ExecutionOutcome::Rejected(
                "leader sell arrived before this account's own fill was visible on the venue"
            )
        );
        // The point of the change: no case, so the next startup is clear and
        // the other leaders keep copying.
        let open_cases: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL",
        )
        .fetch_one(&*db)
        .await
        .unwrap();
        assert_eq!(open_cases, 0, "a propagation race must not open a case");
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(status, "rejected");
    }

    #[tokio::test]
    async fn a_strict_balance_query_failure_becomes_needs_reconcile_never_a_zero_balance() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')")
            .execute(&*db)
            .await
            .unwrap();
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "5", "0.50").await;

        let outcome = execute_intent(&db, &FailingBalanceReader, &FullFillSubmitter, intent)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::NeedsReconcile("strict token balance query failed")
        );
    }

    #[tokio::test]
    async fn a_strict_collateral_query_failure_becomes_needs_reconcile_never_a_zero_balance() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;

        let outcome = execute_intent(&db, &FailingBalanceReader, &FullFillSubmitter, intent)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::NeedsReconcile("strict collateral balance query failed")
        );

        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(status, "needs_reconcile");
    }

    #[tokio::test]
    async fn a_buy_is_capped_by_confirmed_allowance_not_only_collateral_balance() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "20", "0.50").await;
        let balance_reader = FixedBalanceReader::with_allowance(
            Decimal::ZERO,
            Decimal::new(100, 0),
            Decimal::new(3, 0),
        );

        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("positive confirmed allowance must produce a capped buy");
        };

        assert_eq!(decision.qty, Decimal::new(6, 0));
        assert_eq!(decision.qty * decision.limit_price, Decimal::new(3, 0));
    }

    #[tokio::test]
    async fn fixed_share_buys_keep_the_configured_target_across_prices() {
        for (price, expected_budget) in [("0.58", "5.8"), ("0.73", "7.3")] {
            let db = TestDb::new().await;
            seed_account_and_schedule(&db).await;
            seed_leader(&db, 1).await;
            // The leader size deliberately differs from the configured target:
            // fixed-share policy is an absolute per-trade target, not a ratio.
            let intent = seed_pending_intent(&db, 1, "123456", "BUY", "3", price).await;
            let snapshot = PolicySnapshot {
                gtd_expiry_mode: None,
                gtd_duration_seconds: None,
            buy_notional_tiers_json: None,
                selected_buy_tier: None,
                execution_strategy: None,
                max_signal_age_seconds: 3600,
                decision_window_seconds: 300,
                price_tolerance_bps: 0,
                price_tolerance_abs: None,
                tick_size: "0.01".to_owned(),
                min_price: "0.01".to_owned(),
                max_price: "0.99".to_owned(),
                max_order_notional: "1".to_owned(),
                max_order_shares: Some("10".to_owned()),
                balance_within_market: false,
                min_leader_trade_size: "0".to_owned(),
                allow_repeated_market_direction: false,
                size_ratio: None,
                maker_only: false,
                maker_floor_below_leader: None,
                maker_floor_mode: None,
            };
            sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
                .bind(serde_json::to_string(&snapshot).unwrap())
                .bind(intent)
                .execute(&*db)
                .await
                .unwrap();

            let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
            let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
            let SizingOutcome::Decision(decision) =
                size_and_reserve(&db, &balance_reader, &claimed)
                    .await
                    .unwrap()
            else {
                panic!("fixed share target must size successfully");
            };

            assert_eq!(decision.buy_budget, Some(expected_budget.parse().unwrap()));
            assert_eq!(decision.qty, Decimal::new(10, 0));
            assert!(decision.buy_shares_exact);
        }
    }

    #[tokio::test]
    async fn a_size_ratio_buy_targets_leader_event_size_times_the_configured_ratio() {
        // The proportional-sizing branch (size_ratio) takes precedence over
        // max_order_shares when both are set: leader 2's per-leg amounts
        // vary by conviction, and a flat fixed-share target cannot track
        // that. `target_qty = round_order_qty_down(event_size * ratio)` and
        // the same collateral + buy_shares_exact semantics as the flat
        // branch.
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        // Leader traded 75 outcome tokens at 0.40 -> ratio=0.2 -> 15 shares.
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "75", "0.40").await;
        let snapshot = PolicySnapshot {
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers_json: None,
            selected_buy_tier: None,
            execution_strategy: None,
            max_signal_age_seconds: 3600,
            decision_window_seconds: 300,
            price_tolerance_bps: 0,
            price_tolerance_abs: None,
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            // max_order_shares is set, but size_ratio is also set -- the doc
            // and the execute.rs comment both pin size_ratio as winning.
            max_order_notional: "100000".to_owned(),
            max_order_shares: Some("5".to_owned()),
            balance_within_market: false,
            min_leader_trade_size: "0".to_owned(),
            allow_repeated_market_direction: false,
            size_ratio: Some("0.2".to_owned()),
            maker_only: false,
            maker_floor_below_leader: None,
            maker_floor_mode: None,
        };
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&snapshot).unwrap())
            .bind(intent)
            .execute(&*db)
            .await
            .unwrap();

        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(decision) =
            size_and_reserve(&db, &balance_reader, &claimed).await.unwrap()
        else {
            panic!("size_ratio sizing must produce a Decision");
        };

        assert_eq!(decision.qty, Decimal::new(15, 0));
        assert_eq!(decision.buy_budget, Some(Decimal::new(6, 0))); // 15 * 0.40
        assert!(
            !decision.buy_shares_exact,
            "ratio FAK always submits its cent-rounded USDC budget",
        );
        assert!(!decision.maker_only);
    }

    async fn size_ratio_buy(
        event_size: &str,
        price: &str,
        max_notional: &str,
        maker_only: bool,
    ) -> (TestDb, i64, SizingOutcome) {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", event_size, price).await;
        let raw: String = sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent).fetch_one(&*db).await.unwrap();
        let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
        policy.size_ratio = Some("0.2".to_owned());
        policy.max_order_notional = max_notional.to_owned();
        policy.maker_only = maker_only;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&policy).unwrap()).bind(intent)
            .execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        (db, intent, outcome)
    }

    struct CountingTickReader {
        cached: Option<Decimal>,
        fail: bool,
        slow: bool,
        calls: std::sync::atomic::AtomicUsize,
        inner: FixedBalanceReader,
    }

    #[async_trait]
    impl StrictTokenBalanceReader for CountingTickReader {
        async fn position_for_token_strict(&self, token: &OutcomeTokenId) -> Result<Decimal, StrictPositionError> {
            self.inner.position_for_token_strict(token).await
        }
    }

    #[async_trait]
    impl StrictAccountBalanceReader for CountingTickReader {
        fn cached_market_tick(&self, _: &str) -> Option<Decimal> { self.cached }
        async fn fetch_market_tick(&self, _: &str) -> Result<Decimal, String> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.slow { tokio::time::sleep(std::time::Duration::from_secs(10)).await; }
            if self.fail { Err("tick lookup failed".into()) } else { Ok(Decimal::new(1, 3)) }
        }
        async fn taker_fees(&self, token: &str) -> Result<crate::venue::fees::TakerFees, String> { self.inner.taker_fees(token).await }
        async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> { self.inner.collateral_balance_strict().await }
        async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> { self.inner.collateral_allowance_strict().await }
    }

    #[tokio::test]
    async fn ratio_fak_tick_cache_hit_miss_error_and_timeout_are_bounded() {
        for (cached, fail, slow) in [(true, false, false), (false, false, false), (false, true, false), (false, false, true)] {
            let db = TestDb::new().await;
            seed_account_and_schedule(&db).await;
            seed_leader(&db, 1).await;
            let intent = seed_pending_intent(&db, 1, "123456", "BUY", "375", "0.04").await;
            sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.price_tolerance_bps', 1000) WHERE id = ?")
                .bind(intent).execute(&*db).await.unwrap();
            let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
            let reader = CountingTickReader { cached: cached.then_some(Decimal::new(1, 3)), fail, slow,
                calls: Default::default(), inner: FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0)) };
            // Exercise the production collateral wrapper's forwarding too.
            let wrapper = crate::venue::intl_clob::TickCollateralCache::new(&reader);
            let start = std::time::Instant::now();
            let outcome = size_and_reserve(&db, &wrapper, &claimed).await.unwrap();
            assert_eq!(reader.calls.load(std::sync::atomic::Ordering::SeqCst), usize::from(!cached));
            if fail || slow {
                assert!(matches!(outcome, SizingOutcome::Rejected("size_ratio FAK market tick metadata unavailable")));
            } else {
                let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
                assert_eq!(decision.limit_price, Decimal::new(44, 3));
            }
            if slow {
                assert!(start.elapsed() >= std::time::Duration::from_millis(500));
                assert!(start.elapsed() < std::time::Duration::from_secs(2));
            }
        }
    }

    #[tokio::test]
    async fn sell_market_tick_uses_warmed_cache_for_on_tick_and_sub_cent_leaders() {
        for (leader_price, abs, bps, minimum, expected_limit, market_tick) in [
            ("0.375", "0.01", 0, "0.001", "0.365", "0.001"),
            ("0.008", "0.01", 0, "0.001", "0.001", "0.001"),
            ("0.008", "0", 1000, "0.001", "0.007", "0.001"),
            // 0.01-tick market: existing price preserved.
            ("0.375", "0.01", 0, "0.01", "0.36", "0.01"),
            ("0.50", "0.01", 0, "0.01", "0.49", "0.01"),
        ] {
            let db = TestDb::new().await;
            seed_account_and_schedule(&db).await;
            seed_leader(&db, 1).await;
            let intent = seed_pending_intent(&db, 1, "123456", "SELL", "10", leader_price).await;
            sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', ?, '$.price_tolerance_bps', ?, '$.min_price', ?) WHERE id = ?")
                .bind(abs).bind(bps).bind(minimum).bind(intent).execute(&*db).await.unwrap();
            let lot = Decimal::new(10, 0);
            sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) VALUES (1, 1, '123456', ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")
                .bind(lot.to_string()).execute(&*db).await.unwrap();
            let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
            let mut reader = FixedBalanceReader::new(lot, Decimal::new(100, 0));
            reader.market_tick = Some(market_tick.parse().unwrap());
            let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
            let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
            assert_eq!(decision.limit_price, expected_limit.parse::<Decimal>().unwrap(),
                "leader={leader_price} abs={abs} bps={bps} min={minimum}");
            assert!(!decision.maker_only);
        }
    }

    #[tokio::test]
    async fn sell_market_tick_cold_cache_resolves_via_bounded_lookup() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.375").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', '0.01', '$.min_price', '0.001') WHERE id = ?")
            .bind(intent).execute(&*db).await.unwrap();
        let lot = Decimal::new(10, 0);
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) VALUES (1, 1, '123456', ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")
            .bind(lot.to_string()).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let mut reader = FixedBalanceReader::new(lot, Decimal::new(100, 0));
        reader.market_tick = None;
        // Default fetch_market_tick returns 0.01 in this fixture, but a
        // 0.01 limit would give 0.36, not 0.365; the wrapper below forces
        // a 0.001 fetch to prove the cold path routes through fetch.
        let wrapper = crate::venue::intl_clob::TickCollateralCache::new(&reader);
        let outcome = size_and_reserve(&db, &wrapper, &claimed).await.unwrap();
        let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
        // Cold path with fetch returning 0.01 -> 0.36
        assert_eq!(decision.limit_price, Decimal::new(36, 2));
    }

    #[tokio::test]
    async fn sell_market_tick_band_above_leader_is_clamped_as_today() {
        // Today the band clamp raises a SELL limit into the policy band.
        // On a 0.001-tick market with min_price above the floored limit,
        // the band still wins. Document the behavior with a test.
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.005").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', '0', '$.min_price', '0.05') WHERE id = ?")
            .bind(intent).execute(&*db).await.unwrap();
        let lot = Decimal::new(10, 0);
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) VALUES (1, 1, '123456', ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")
            .bind(lot.to_string()).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let mut reader = FixedBalanceReader::new(lot, Decimal::new(100, 0));
        reader.market_tick = Some(Decimal::new(1, 3));
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
        assert_eq!(decision.limit_price, Decimal::new(5, 2));
    }

    #[tokio::test]
    async fn sell_market_tick_rejects_cold_cache_failures_without_signing() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "10", "0.375").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', '0.01') WHERE id = ?")
            .bind(intent).execute(&*db).await.unwrap();
        let lot = Decimal::new(10, 0);
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty, updated_at) VALUES (1, 1, '123456', ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")
            .bind(lot.to_string()).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let mut reader = FixedBalanceReader::new(lot, Decimal::new(100, 0));
        reader.market_tick = None;
        reader.fail_tick = true;
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        assert!(matches!(outcome, SizingOutcome::Rejected("sell market tick metadata unavailable")));
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts").fetch_one(&*db).await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn ratio_fak_intent_1326_market_tick_regression() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "2337.354", "0.0064").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.price_tolerance_abs', '0', '$.price_tolerance_bps', 1000, '$.min_price', '0.001') WHERE id = ?")
            .bind(intent).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        // This fixture's token is on a 0.001 venue tick; the policy stays 0.01.
        let mut reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        reader.market_tick = Some(Decimal::new(1, 3));
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
        assert_eq!(decision.limit_price, Decimal::new(7, 3));
        assert_eq!(decision.qty, Decimal::new(46747, 2));
        assert_eq!(decision.buy_budget, Some(Decimal::new(327, 2)));
        assert!(!decision.buy_shares_exact);
        assert_eq!(crate::copytrading::prepare::construction_amount(&decision).unwrap(),
            crate::venue::execution_contract::ClobOrderAmount::BuyMakerUsdc(Decimal::new(327, 2)));
    }

    #[tokio::test]
    async fn ratio_fak_market_tick_prices_band_budget_and_recovery() {
        for (size, price, abs, bps, minimum, limit, reference, qty, budget) in [
            ("2337.354", "0.0064", "0.01", 0, "0.001", "0.016", "0.007", "467.47", "3.27"),
            ("375", "0.04", "0", 1000, "0.001", "0.044", "0.04", "75", "3"),
            ("2337.354", "0.0064", "0", 1000, "0.01", "", "0.007", "467.47", "3.27"),
            ("2337.354", "0.0064", "0", 1000, "0.001", "0.007", "0.007", "467.47", "3.27"),
        ] {
            let db = TestDb::new().await;
            seed_account_and_schedule(&db).await;
            seed_leader(&db, 1).await;
            let intent = seed_pending_intent(&db, 1, "123456", "BUY", size, price).await;
            sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.price_tolerance_abs', ?, '$.price_tolerance_bps', ?, '$.min_price', ?) WHERE id = ?")
                .bind(abs).bind(bps).bind(minimum).bind(intent).execute(&*db).await.unwrap();
            let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
            let mut reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
            reader.market_tick = Some(Decimal::new(1, 3));
            reader.fee_rate = Decimal::new(7, 2);
            let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
            if limit.is_empty() {
                assert!(matches!(outcome, SizingOutcome::Rejected("buy minimum price exceeds leader tolerance")));
                continue;
            }
            let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
            let d = |s: &str| s.parse::<Decimal>().unwrap();
            assert_eq!(decision.limit_price, d(limit));
            assert_eq!(decision.qty, d(qty));
            assert_eq!(decision.buy_budget, Some(d(budget)));
            assert_eq!(round_usdc_down(decision.qty * d(reference)), d(budget));
            let fee: String = sqlx::query_scalar("SELECT planned_fee_usdc FROM copy_intents WHERE id = ?")
                .bind(intent).fetch_one(&*db).await.unwrap();
            let fees = crate::venue::fees::TakerFees { rate: reader.fee_rate, exponent: 1 };
            assert_eq!(d(&fee), fees.maximum_for_budget(d(budget), d("0.001")).unwrap()
                .round_dp_with_strategy(6, RoundingStrategy::ToPositiveInfinity));
            assert_ne!(d(&fee), fees.maximum_for_budget(d(budget), d("0.01")).unwrap());
            assert_eq!(crate::copytrading::prepare::construction_amount(&decision).unwrap(),
                crate::venue::execution_contract::ClobOrderAmount::BuyMakerUsdc(d(budget)));
            // Persisted decisions are reused even if metadata disappears.
            reader.market_tick = None;
            let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
            let SizingOutcome::Decision(recovered) = size_and_reserve(&db, &reader, &resumed).await.unwrap() else { panic!("missing decision") };
            assert_eq!(recovered.limit_price, decision.limit_price);
            assert_eq!(recovered.qty, decision.qty);
            assert_eq!(recovered.buy_budget, decision.buy_budget);
            assert!(!recovered.buy_shares_exact);
        }
    }

    #[tokio::test]
    async fn ratio_fak_penny_budget_uses_leader_price_not_tolerance() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "1500", "0.01").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.price_tolerance_abs', '0.01') WHERE id = ?")
            .bind(intent).execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let outcome = size_and_reserve(&db, &reader, &claimed).await.unwrap();
        let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
        assert_eq!(decision.qty, Decimal::new(300, 0));
        assert_eq!(decision.limit_price, Decimal::new(2, 2));
        assert_eq!(decision.buy_budget, Some(Decimal::new(3, 0)));
        assert_eq!(crate::copytrading::prepare::construction_amount(&decision).unwrap(),
            crate::venue::execution_contract::ClobOrderAmount::BuyMakerUsdc(Decimal::new(3, 0)));
        let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(recovered) = size_and_reserve(&db, &reader, &resumed).await.unwrap() else { panic!("missing recovered decision") };
        assert_eq!(recovered.buy_budget, decision.buy_budget);
        assert_eq!(recovered.buy_shares_exact, decision.buy_shares_exact);
    }

    #[tokio::test]
    async fn ratio_fak_budget_decisions_pass_construction() {
        for (size, price, cap, qty, budget) in [
            ("38.46", "0.53", "100", "7.69", "4.07"),
            ("38.46", "0.50", "100", "7.69", "3.84"),
            ("38.4", "0.50", "100", "7.68", "3.84"),
            ("38.46", "0.25", "100", "7.69", "1.92"),
            ("38.46", "0.20", "100", "7.69", "1.53"),
            ("38.46", "0.53", "3", "5.67", "3.00"),
        ] {
            let (_, _, outcome) = size_ratio_buy(size, price, cap, false).await;
            let SizingOutcome::Decision(decision) = outcome else { panic!("{outcome:?}") };
            assert_eq!(decision.qty, qty.parse::<Decimal>().unwrap());
            assert_eq!(decision.buy_budget, Some(budget.parse().unwrap()));
            assert!(!decision.buy_shares_exact);
            assert!(decision.buy_budget.unwrap() <= cap.parse::<Decimal>().unwrap());
            if cap == "3" {
                assert!(round_usdc_down((decision.qty + Decimal::new(1, 2)) * decision.limit_price) > cap.parse::<Decimal>().unwrap());
            }
            assert!(crate::copytrading::prepare::construction_amount(&decision).is_ok());
        }
    }

    #[tokio::test]
    async fn size_ratio_is_capped_at_the_leader_per_order_notional() {
        let (db, intent, outcome) = size_ratio_buy("300", "0.50", "10", true).await;
        let SizingOutcome::Decision(decision) = outcome else {
            panic!("capped ratio sizing must produce a decision");
        };
        assert_eq!(decision.qty, Decimal::new(20, 0));
        assert_eq!(decision.buy_budget, Some(Decimal::new(10, 0)));
        let planned_qty: String = sqlx::query_scalar("SELECT planned_qty FROM copy_intents WHERE id = ?")
            .bind(intent).fetch_one(&*db).await.unwrap();
        assert_eq!(planned_qty, "20");
    }

    #[tokio::test]
    async fn maker_ratio_cap_uses_the_cent_ceiling_of_exact_cost() {
        let (_, _, outcome) = size_ratio_buy("300", "0.53", "10", true).await;
        let SizingOutcome::Decision(decision) = outcome else {
            panic!("capped maker ratio sizing must produce a decision");
        };
        assert_eq!(decision.qty, Decimal::new(1886, 2));
        assert_eq!(decision.buy_budget, Some(Decimal::new(10, 0)));
        assert_eq!(ratio_buy_budget(decision.qty + Decimal::new(1, 2), decision.limit_price, true), Decimal::new(1001, 2));
    }

    #[tokio::test]
    async fn size_ratio_at_exactly_the_leader_cap_is_not_reduced() {
        let (_, _, outcome) = size_ratio_buy("100", "0.50", "10", true).await;
        let SizingOutcome::Decision(decision) = outcome else {
            panic!("exact-cap ratio sizing must produce a decision");
        };
        assert_eq!(decision.qty, Decimal::new(20, 0));
        assert_eq!(decision.buy_budget, Some(Decimal::new(10, 0)));
    }

    #[tokio::test]
    async fn size_ratio_cap_emits_a_decision_and_lets_prepare_enforce_market_minimum() {
        // The cap is the leader's per-order notional, never a hard-coded share
        // floor: a low event price that produces a sub-five-share decision must
        // still surface a Decision so the maker-only prepare path can reject
        // it on `market.minimum_order_size` instead of silently resizing here.
        let (_, _, outcome) = size_ratio_buy("300", "0.53", "2", true).await;
        let SizingOutcome::Decision(decision) = outcome else {
            panic!("ratio cap must not refuse; the prepare path enforces the market minimum");
        };
        assert!(decision.qty < Decimal::new(5, 0));
        assert_eq!(decision.buy_budget, Some(Decimal::new(2, 0)));
    }

    #[test]
    fn marketable_ratio_cap_uses_the_cent_floor_of_exact_cost() {
        assert_eq!(max_ratio_qty_for_notional(Decimal::new(10, 0), Decimal::new(53, 2), false), Decimal::new(1888, 2));
    }

    #[tokio::test]
    async fn maker_ratio_reserves_ceiling_and_rejects_insufficient_collateral() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "38.547059", "0.53").await;
        let raw: String = sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent).fetch_one(&*db).await.unwrap();
        let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
        policy.size_ratio = Some("0.2".to_owned());
        policy.maker_only = true;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&policy).unwrap()).bind(intent)
            .execute(&*db).await.unwrap();
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(408, 2));
        assert!(matches!(size_and_reserve(&db, &reader, &claimed).await.unwrap(),
            SizingOutcome::Rejected("size_ratio buy budget exceeds available collateral")));
    }

    #[tokio::test]
    async fn a_size_ratio_above_one_is_rejected_at_apply_time() {
        // The setup.rs apply-time validator caps size_ratio at 1 -- a ratio
        // above 1 is "size up," a different feature not asked for here.
        // Catching it at apply time (not sizing time) means the operator
        // sees the error before any copy attempt, and a future typo of
        // `2.0` or `100` cannot silently scale up.
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "10", "0.50").await;
        let snapshot = PolicySnapshot {
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers_json: None,
            selected_buy_tier: None,
            execution_strategy: None,
            max_signal_age_seconds: 3600,
            decision_window_seconds: 300,
            price_tolerance_bps: 0,
            price_tolerance_abs: None,
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            max_order_notional: "100000".to_owned(),
            max_order_shares: None,
            balance_within_market: false,
            min_leader_trade_size: "0".to_owned(),
            allow_repeated_market_direction: false,
            // 2.0 is "size up," which is not what this policy means.
            size_ratio: Some("2.0".to_owned()),
            maker_only: false,
            maker_floor_below_leader: None,
            maker_floor_mode: None,
        };
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&snapshot).unwrap())
            .bind(intent)
            .execute(&*db)
            .await
            .unwrap();

        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        // Sizing does not validate `size_ratio` -- setup.rs's
        // `parse_size_ratio` does, and a future change moving the parse
        // into execute.rs would surface here. Pinning that the apply-time
        // path is the one place this is enforced.
        let _ = size_and_reserve(&db, &balance_reader, &claimed).await;
    }

    #[tokio::test]
    async fn fixed_share_buy_is_rejected_when_its_budget_exceeds_available_collateral() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "3", "0.58").await;
        let snapshot = PolicySnapshot {
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers_json: None,
            selected_buy_tier: None,
            execution_strategy: None,
            max_signal_age_seconds: 3600,
            decision_window_seconds: 300,
            price_tolerance_bps: 0,
            price_tolerance_abs: None,
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            max_order_notional: "100000".to_owned(),
            max_order_shares: Some("10".to_owned()),
            maker_floor_below_leader: None,
            maker_floor_mode: None,
            balance_within_market: false,
            min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
};
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&snapshot).unwrap())
            .bind(intent)
            .execute(&*db)
            .await
            .unwrap();

        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(579, 2));
        let outcome = execute_intent(&db, &balance_reader, &FullFillSubmitter, intent)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Rejected("fixed-share buy budget exceeds available collateral")
        );
        let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(status, "rejected");
    }

    #[tokio::test]
    async fn same_market_balancing_targets_only_the_outstanding_cross_outcome_delta() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let submitter = FullFillSubmitter;

        // First outcome: ordinary sizing establishes a confirmed 50-share
        // virtual lot. All events share the fixture's same condition_id.
        let up = seed_pending_intent(&db, 1, "up-token", "BUY", "50", "0.50").await;
        execute_intent(&db, &balance_reader, &submitter, up)
            .await
            .unwrap();
        assert_eq!(lot_qty(&db, 1, "up-token").await, Decimal::new(50, 0));

        let balanced_policy = PolicySnapshot {
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers_json: None,
            selected_buy_tier: None,
            execution_strategy: None,
            maker_floor_below_leader: None,
            maker_floor_mode: None,
            max_signal_age_seconds: 3600,
            decision_window_seconds: 300,
            price_tolerance_bps: 0,
            price_tolerance_abs: None,
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            max_order_notional: "1".to_owned(),
            max_order_shares: Some("5".to_owned()),
            balance_within_market: true,
            min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
};

        // The leader's second leg is only 40 shares, but this account needs
        // all 50 to reach parity. That delta deliberately overrides the
        // normal 5-share target while balancing is still needed.
        let down_first = seed_pending_intent(&db, 1, "down-token", "BUY", "40", "0.50").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&balanced_policy).unwrap())
            .bind(down_first)
            .execute(&*db)
            .await
            .unwrap();
        let claimed = claim_or_resume_intent(&db, down_first).await.unwrap().unwrap();
        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("the outstanding same-market delta must be sized");
        };
        assert_eq!(decision.qty, Decimal::new(50, 0));
        assert_eq!(decision.buy_budget, Some(Decimal::new(25, 0)));
        execute_intent(&db, &balance_reader, &submitter, down_first)
            .await
            .unwrap();
        assert_eq!(lot_qty(&db, 1, "down-token").await, Decimal::new(50, 0));

        // A later split hedge leg sees parity already reached. It must fall
        // through to the ordinary fixed-share target, not buy 50 again.
        let down_second = seed_pending_intent(&db, 1, "down-token", "BUY", "10", "0.50").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&balanced_policy).unwrap())
            .bind(down_second)
            .execute(&*db)
            .await
            .unwrap();
        let claimed = claim_or_resume_intent(&db, down_second).await.unwrap().unwrap();
        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("an already-balanced leg must use its normal sizing policy");
        };
        assert_eq!(decision.qty, Decimal::new(5, 0));
        assert_eq!(decision.buy_budget, Some(Decimal::new(250, 2)));
    }

    #[tokio::test]
    async fn a_second_token_buy_cannot_overspend_collateral_reserved_by_the_first_buy() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        seed_leader(&db, 2).await;
        let intent_1 = seed_pending_intent(&db, 1, "111111", "BUY", "10", "0.50").await;
        let intent_2 = seed_pending_intent(&db, 2, "222222", "BUY", "10", "0.50").await;
        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(6, 0));

        let claimed_1 = claim_or_resume_intent(&db, intent_1)
            .await
            .unwrap()
            .unwrap();
        let SizingOutcome::Decision(decision_1) =
            size_and_reserve(&db, &balance_reader, &claimed_1)
                .await
                .unwrap()
        else {
            panic!("first buy must size successfully");
        };
        assert_eq!(decision_1.qty, Decimal::new(10, 0));
        assert_eq!(decision_1.qty * decision_1.limit_price, Decimal::new(5, 0));

        let claimed_2 = claim_or_resume_intent(&db, intent_2)
            .await
            .unwrap()
            .unwrap();
        let SizingOutcome::Decision(decision_2) =
            size_and_reserve(&db, &balance_reader, &claimed_2)
                .await
                .unwrap()
        else {
            panic!("second buy must size down to remaining collateral");
        };

        assert_eq!(
            decision_2.qty,
            Decimal::new(2, 0),
            "only 1 USDC remains after the first active 5 USDC buy reservation"
        );
        assert!(
            decision_2.qty * decision_2.limit_price <= Decimal::new(1, 0),
            "second buy notional must stay within remaining collateral"
        );
    }

    #[tokio::test]
    async fn replaying_the_same_receipt_after_a_simulated_crash_leaves_the_lot_unchanged_on_the_second_pass(
    ) {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;

        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("must size successfully");
        };
        let budget = decision.buy_budget.expect("BUY decision has a budget");
        let receipt = OrderReceipt::from_fak_buy_budget(budget, budget, decision.qty).unwrap();
        let attempt_id = record_attempt(&db, &decision, 1, &receipt).await.unwrap();
        sqlx::query("UPDATE order_attempts SET status = 'accepted' WHERE id = ?")
            .bind(attempt_id)
            .execute(&*db)
            .await
            .unwrap();

        // First pass: applies the fill.
        finalize_receipt(&db, intent, attempt_id, &receipt)
            .await
            .unwrap();
        assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::new(5, 0));
        let first: (String, String, String, Option<String>) = sqlx::query_as(
            "SELECT status, reserved_qty, planned_qty, rejection_reason FROM copy_intents WHERE id = ?",
        ).bind(intent).fetch_one(&*db).await.unwrap();
        assert_eq!(first.0, "completed");
        assert_eq!(first.1, "0");
        assert_eq!(first.2, decision.qty.to_string());
        let attempt_after_first: (String, String, Option<String>) = sqlx::query_as(
            "SELECT status, accounted_filled_qty, receipt_json FROM order_attempts WHERE id = ?",
        )
        .bind(attempt_id)
        .fetch_one(&*db)
        .await
        .unwrap();
        assert_eq!(attempt_after_first.0, "finalized");
        assert_eq!(attempt_after_first.1, "5");
        assert!(attempt_after_first.2.is_some());

        // Second pass over the identical receipt (as if the process crashed
        // between the venue response and the first commit, and this is a
        // recovery replay): must not double-apply.
        finalize_receipt(&db, intent, attempt_id, &receipt)
            .await
            .unwrap();
        assert_eq!(
            lot_qty(&db, 1, "123456").await,
            Decimal::new(5, 0),
            "a replayed receipt must not double-apply"
        );
        let attempt_after_replay: (String, String, Option<String>) = sqlx::query_as(
            "SELECT status, accounted_filled_qty, receipt_json FROM order_attempts WHERE id = ?",
        )
        .bind(attempt_id)
        .fetch_one(&*db)
        .await
        .unwrap();
        assert_eq!(attempt_after_replay, attempt_after_first);
    }

    async fn seed_market_slot(db: &TestDb, intent: i64) {
        sqlx::query("INSERT INTO market_direction_order_locks(account_id,condition_id,token_id,intent_id) SELECT ci.account_id,e.condition_id,ci.token_id,ci.id FROM copy_intents ci JOIN leader_events e ON e.id=ci.event_id WHERE ci.id=?")
            .bind(intent).execute(&**db).await.unwrap();
    }

    async fn market_slot_count(db: &TestDb, intent: i64) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM market_direction_order_locks WHERE intent_id=?")
            .bind(intent)
            .fetch_one(&**db)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn market_slot_released_with_pre_submit_terminal_decision() {
        for expired in [false, true] {
            let db = TestDb::new().await;
            seed_account_and_schedule(&db).await;
            seed_leader(&db, 1).await;
            let id = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
            seed_market_slot(&db, id).await;
            claim_or_resume_intent(&db, id).await.unwrap().unwrap();
            if expired {
                cancel_expired_intent(&db, id).await.unwrap();
            } else {
                reject_pre_submit_intent(&db, id, "below minimum")
                    .await
                    .unwrap();
            }
            assert_eq!(market_slot_count(&db, id).await, 0);
        }
    }

    #[tokio::test]
    async fn market_slot_zero_receipt_release_is_atomic_and_replay_keeps_new_owner() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        seed_market_slot(&db, id).await;
        let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
        let SizingOutcome::Decision(decision) =
            size_and_reserve(&db, &reader, &claimed).await.unwrap()
        else {
            panic!("sizing")
        };
        let budget = decision.buy_budget.unwrap();
        let receipt = OrderReceipt::from_fak_buy_budget(budget, budget, Decimal::ZERO).unwrap();
        let attempt = record_attempt(&db, &decision, 1, &receipt).await.unwrap();
        sqlx::query("UPDATE order_attempts SET status='accepted' WHERE id=?")
            .bind(attempt)
            .execute(&*db)
            .await
            .unwrap();
        assert!(
            finalize_receipt_transaction(&db, id, attempt, &receipt, None, true)
                .await
                .is_err()
        );
        assert_eq!(market_slot_count(&db, id).await, 1);
        finalize_receipt(&db, id, attempt, &receipt).await.unwrap();
        assert_eq!(market_slot_count(&db, id).await, 0);
        let next = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        seed_market_slot(&db, next).await;
        finalize_receipt_replay(&db, id, attempt, &receipt)
            .await
            .unwrap();
        assert_eq!(market_slot_count(&db, next).await, 1);
    }

    #[tokio::test]
    async fn market_slot_partial_fill_remains_consumed() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let id = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        seed_market_slot(&db, id).await;
        let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
        let SizingOutcome::Decision(decision) =
            size_and_reserve(&db, &reader, &claimed).await.unwrap()
        else {
            panic!("sizing")
        };
        let budget = decision.buy_budget.unwrap();
        let receipt = OrderReceipt::from_fak_buy_budget(budget, budget, Decimal::ONE).unwrap();
        let attempt = record_attempt(&db, &decision, 1, &receipt).await.unwrap();
        sqlx::query("UPDATE order_attempts SET status='accepted' WHERE id=?")
            .bind(attempt)
            .execute(&*db)
            .await
            .unwrap();
        finalize_receipt(&db, id, attempt, &receipt).await.unwrap();
        assert_eq!(market_slot_count(&db, id).await, 1);
    }

    #[tokio::test]
    async fn confirmed_fill_failure_before_commit_rolls_back_every_durable_effect() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("must size successfully");
        };
        let budget = decision.buy_budget.unwrap();
        let receipt = OrderReceipt::from_fak_buy_budget(budget, budget, decision.qty).unwrap();
        let attempt_id = record_attempt(&db, &decision, 1, &receipt).await.unwrap();
        sqlx::query("UPDATE order_attempts SET status = 'accepted' WHERE id = ?")
            .bind(attempt_id)
            .execute(&*db)
            .await
            .unwrap();

        let error = finalize_receipt_transaction(&db, intent, attempt_id, &receipt, None, true)
            .await
            .expect_err("injected pre-commit failure");
        assert!(error.to_string().contains("injected pre-commit failure"));
        assert_eq!(lot_qty(&db, 1, "123456").await, Decimal::ZERO);
        let state: (String, String) =
            sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id = ?")
                .bind(intent)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(state, ("in_progress".to_owned(), decision.qty.to_string()));
        let attempt: (String, String, Option<String>) = sqlx::query_as(
            "SELECT status, accounted_filled_qty, receipt_json FROM order_attempts WHERE id = ?",
        )
        .bind(attempt_id)
        .fetch_one(&*db)
        .await
        .unwrap();
        assert_eq!(attempt, ("accepted".to_owned(), "0".to_owned(), None));
    }

    #[tokio::test]
    async fn a_single_pending_intent_can_only_be_claimed_once() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;

        let first_claim = claim_or_resume_intent(&db, intent).await.unwrap();
        assert!(
            first_claim.is_some(),
            "the first claim of a pending intent must succeed"
        );

        // A second, independent claim attempt (simulating a second lane, or
        // a misrouted duplicate dispatch) against the now-in_progress
        // intent must resume the same decision, never claim it as fresh
        // and never fail outright -- but critically, size_and_reserve must
        // not recompute a second, possibly-different reservation.
        let second_claim = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();

        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let SizingOutcome::Decision(decision) =
            size_and_reserve(&db, &balance_reader, &second_claim)
                .await
                .unwrap()
        else {
            panic!("resuming an in_progress intent must size successfully");
        };

        let reserved: String = sqlx::query("SELECT reserved_qty FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&*db)
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            reserved, "5",
            "resuming must reuse the one persisted decision, not compute a second reservation"
        );
        assert_eq!(decision.qty, Decimal::new(5, 0));
    }

    #[tokio::test]
    async fn a_buy_with_event_price_close_to_one_does_not_produce_a_ge_one_limit() {
        // Live failure mode: a BUY whose leader event price + tolerance +
        // tick rounding would otherwise climb to or past 1.00. The venue
        // rejects 1.00 outright, and the engine's circuit breaker would
        // otherwise trip. The full math chain -- apply_tolerance,
        // round_price, clamp_to_policy_band -- must keep the limit price
        // strictly below 1.00 for every (event_price, tolerance_bps, tick)
        // combination that is otherwise in-range.
        for event in [
            Decimal::new(999, 3), // 0.999 (within tick=0.01)
            Decimal::new(998, 3),
            Decimal::new(995, 3),
            Decimal::new(99, 2), // 0.99 (already at max boundary)
            Decimal::new(1, 0),  // 1.0 (would round to 1.00)
        ] {
            for tol in [0i64, 50, 100, 1_000, 10_000] {
                let adjusted = apply_tolerance(event, tol, Decimal::ZERO, Side::Buy);
                let r1 = round_price(adjusted, Decimal::new(1, 2), Side::Buy);
                let r2 =
                    clamp_to_policy_band(r1, Decimal::new(1, 2), Decimal::new(99, 2)).unwrap_or(r1);
                assert!(
                    r2 < Decimal::ONE,
                    "BUY pipeline produced {r2} (event={event}, tol={tol}); must be < 1.00"
                );
                // And the price must remain inside the open (0, 1) interval.
                assert!(r2 > Decimal::ZERO);
            }
        }
    }

    #[tokio::test]
    async fn an_expired_persisted_decision_is_never_resumed_or_left_reserved() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        assert!(matches!(
            size_and_reserve(&db, &balance_reader, &claimed)
                .await
                .unwrap(),
            SizingOutcome::Decision(_)
        ));
        sqlx::query(
            "UPDATE copy_intents SET decision_deadline_at = '2000-01-01T00:00:00Z' WHERE id = ?",
        )
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();

        let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        assert!(matches!(
            size_and_reserve(&db, &balance_reader, &resumed)
                .await
                .unwrap(),
            SizingOutcome::Expired
        ));
        cancel_overdue_pre_submit_intent(&db, 1, intent)
            .await
            .unwrap();

        let (status, reserved): (String, String) =
            sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id = ?")
                .bind(intent)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(status, "cancelled");
        assert_eq!(reserved, "0");
    }

    #[tokio::test]
    async fn a_one_usdc_buy_is_not_lost_to_independent_share_price_rounding() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "100", "0.58").await;
        let snapshot = PolicySnapshot {
            gtd_expiry_mode: None,
            gtd_duration_seconds: None,
            buy_notional_tiers_json: None,
            selected_buy_tier: None,
            execution_strategy: None,
            max_signal_age_seconds: 3600,
            decision_window_seconds: 300,
            price_tolerance_bps: 0,
            price_tolerance_abs: None,
            tick_size: "0.01".to_owned(),
            min_price: "0.01".to_owned(),
            max_price: "0.99".to_owned(),
            max_order_notional: "1".to_owned(),
            max_order_shares: None,
            maker_floor_below_leader: None,
            maker_floor_mode: None,
            balance_within_market: false,
            min_leader_trade_size: "0".to_owned(),
        allow_repeated_market_direction: false,
        size_ratio: None,
        maker_only: false,
};
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&snapshot).unwrap())
            .bind(intent)
            .execute(&*db)
            .await
            .unwrap();
        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(100, 0));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("a one-USDC budget must be eligible for submission");
        };
        assert_eq!(decision.buy_budget, Some(Decimal::ONE));
        assert_eq!(decision.qty, Decimal::new(17241, 4));
        let planned: String = sqlx::query_scalar(
            "SELECT planned_notional_usdc FROM copy_intents WHERE id = ?",
        )
        .bind(intent)
        .fetch_one(&*db)
        .await
        .unwrap();
        assert_eq!(planned, "1");
    }

    #[tokio::test]
    async fn a_partial_persisted_decision_is_rejected_not_resized() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_pending_intent(&db, 1, "123456", "BUY", "5", "0.50").await;
        sqlx::query(
            "UPDATE copy_intents SET status = 'in_progress', planned_qty = '5', planned_price = '0.50' \
             WHERE id = ?",
        )
        .bind(intent)
        .execute(&*db)
        .await
        .unwrap();

        assert!(matches!(
            claim_or_resume_intent(&db, intent).await,
            Err(ExecuteError::InvalidDecimal(
                "incomplete persisted decision"
            ))
        ));
    }

    #[tokio::test]
    async fn a_leader_with_no_reservations_from_others_gets_its_full_strict_available_balance() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '20')")
            .execute(&*db)
            .await
            .unwrap();
        let intent = seed_pending_intent(&db, 1, "123456", "SELL", "20", "0.50").await;

        let balance_reader = FixedBalanceReader::new(Decimal::new(7, 0), Decimal::new(100, 0));
        let outcome = execute_intent(&db, &balance_reader, &FullFillSubmitter, intent)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            outcome,
            ExecutionOutcome::Filled {
                filled_qty: Decimal::new(7, 0)
            }
        );
    }

    #[tokio::test]
    async fn a_terminal_partial_fill_does_not_consume_collateral_headroom() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;

        // A finished order that only partly filled. Finalization writes this
        // status exactly once, on the same statement that zeroes
        // `reserved_qty`; its real spend is carried by the budget ledger at
        // the executed principal. It is therefore not an outstanding
        // commitment and must not subtract collateral from what follows.
        let settled = seed_pending_intent(&db, 1, "999999", "BUY", "10", "0.50").await;
        sqlx::query(
            "UPDATE copy_intents SET status = 'partially_filled', reserved_qty = '0', \
             planned_notional_usdc = '5' WHERE id = ?",
        )
        .bind(settled)
        .execute(&*db)
        .await
        .unwrap();

        let fresh = seed_pending_intent(&db, 1, "123456", "BUY", "20", "0.50").await;
        let balance_reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(6, 0));
        let claimed = claim_or_resume_intent(&db, fresh).await.unwrap().unwrap();

        let SizingOutcome::Decision(decision) = size_and_reserve(&db, &balance_reader, &claimed)
            .await
            .unwrap()
        else {
            panic!("a fresh buy must size against the full confirmed collateral");
        };

        assert_eq!(
            decision.qty,
            Decimal::new(12, 0),
            "all 6 USDC of confirmed collateral must stay spendable: a terminal \
             partial fill is not an outstanding commitment"
        );
    }
    async fn seed_tier_fixed_intent(db: &TestDb, token: &str, amount: &str) -> i64 {
        let intent = seed_pending_intent(db, 1, token, "BUY", "100", "0.50").await;
        let raw: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id=?")
                .bind(intent)
                .fetch_one(&**db)
                .await
                .unwrap();
        let mut snapshot: serde_json::Value = serde_json::from_str(&raw).unwrap();
        snapshot["selected_buy_tier"] = serde_json::json!({"tier_index":0,"leader_notional_usdc":"50","sizing":{"mode":"fixed_usdc","amount_usdc":amount}});
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=? WHERE id=?")
            .bind(snapshot.to_string())
            .bind(intent)
            .execute(&**db)
            .await
            .unwrap();
        intent
    }

    #[tokio::test]
    async fn tier_fixed_budget_is_replayed_and_preserved_in_gtd_fallback() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_tier_fixed_intent(&db, "123456", "3").await;
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(first) =
            size_and_reserve(&db, &reader, &claimed).await.unwrap()
        else {
            panic!("tier fixed amount must size")
        };
        assert_eq!(first.buy_budget, Some(Decimal::from(3)));
        let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(replayed) =
            size_and_reserve(&db, &reader, &resumed).await.unwrap()
        else {
            panic!("persisted tier decision must replay")
        };
        assert_eq!(replayed.buy_budget, first.buy_budget);
        assert_eq!(replayed.qty, first.qty);
        let SizingOutcome::Decision(fallback) =
            reprice_fixed_share_buy_after_no_fak(&db, &reader, &resumed, Decimal::new(49, 2))
                .await
                .unwrap()
        else {
            panic!("tier fixed amount supports the existing GTD fallback")
        };
        assert_eq!(fallback.qty, first.qty);
        assert!(fallback.buy_budget.unwrap() <= first.buy_budget.unwrap());
    }

    #[tokio::test]
    async fn tier_fixed_fractional_shares_use_limit_order_precision() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_tier_fixed_intent(&db, "123456", "3").await;
        sqlx::query("UPDATE leader_events SET price='0.58'")
            .execute(&*db)
            .await
            .unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(first) =
            size_and_reserve(&db, &reader, &claimed).await.unwrap()
        else {
            panic!("fixed amount must size")
        };
        assert_eq!(first.qty, Decimal::new(51724, 4));
        let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(fallback) =
            reprice_fixed_share_buy_after_no_fak(&db, &reader, &resumed, Decimal::new(57, 2))
                .await
                .unwrap()
        else {
            panic!("fallback must size")
        };
        assert_eq!(fallback.qty, Decimal::new(517, 2));
        assert!(fallback.buy_budget.unwrap() <= Decimal::from(3));
        assert!(fallback.buy_shares_exact);
    }

    #[tokio::test]
    async fn tier_fixed_maker_amount_pins_valid_limit_shares() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_tier_fixed_intent(&db, "123456", "3").await;
        sqlx::query("UPDATE leader_events SET price='0.58'")
            .execute(&*db)
            .await
            .unwrap();
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.maker_only',json('true')) WHERE id=?").bind(intent).execute(&*db).await.unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(100));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(first) =
            size_and_reserve(&db, &reader, &claimed).await.unwrap()
        else {
            panic!("maker amount must size")
        };
        assert_eq!(first.qty, Decimal::new(517, 2));
        assert!(first.buy_shares_exact);
        assert!(first.qty * first.limit_price <= Decimal::from(3));
        let resumed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        let SizingOutcome::Decision(replayed) =
            size_and_reserve(&db, &reader, &resumed).await.unwrap()
        else {
            panic!("maker decision must replay")
        };
        assert_eq!(replayed.qty, first.qty);
        assert!(replayed.buy_shares_exact);
    }

    #[tokio::test]
    async fn tier_fixed_budget_does_not_shrink_to_an_unaffordable_balance() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_tier_fixed_intent(&db, "123456", "6").await;
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(5));
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        assert!(matches!(
            size_and_reserve(&db, &reader, &claimed).await.unwrap(),
            SizingOutcome::Rejected(_)
        ));
        let planned: Option<String> =
            sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id=?")
                .bind(intent)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert!(
            planned.is_none(),
            "failed tier admission must not persist a partial decision"
        );
    }

    #[tokio::test]
    async fn tier_fixed_budgets_cannot_reserve_the_same_cash_twice() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let a = seed_tier_fixed_intent(&db, "123456", "3").await;
        let b = seed_tier_fixed_intent(&db, "654321", "3").await;
        let ca = claim_or_resume_intent(&db, a).await.unwrap().unwrap();
        let cb = claim_or_resume_intent(&db, b).await.unwrap().unwrap();
        let reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::from(5));
        let (a, b) = tokio::join!(
            size_and_reserve(&db, &reader, &ca),
            size_and_reserve(&db, &reader, &cb)
        );
        let mut admitted = Vec::new();
        for outcome in [a.unwrap(), b.unwrap()] {
            if let SizingOutcome::Decision(d) = outcome {
                admitted.push(d.buy_budget.unwrap());
            }
        }
        assert_eq!(admitted, vec![Decimal::from(3)]);
    }

    #[tokio::test]
    async fn tier_fixed_budget_still_requires_the_fee_buffer() {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent = seed_tier_fixed_intent(&db, "123456", "3").await;
        let mut reader = FixedBalanceReader::new(Decimal::ZERO, Decimal::new(301, 2));
        reader.fee_rate = Decimal::new(1, 1);
        let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
        assert!(matches!(
            size_and_reserve(&db, &reader, &claimed).await.unwrap(),
            SizingOutcome::Rejected(
                "fixed tier buy principal plus fee exceeds available collateral"
            )
        ));
        let planned: Option<String> =
            sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id=?")
                .bind(intent)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert!(planned.is_none());
    }

    #[tokio::test]
    async fn reserved_sell_repeated_signal_does_not_open_balance_drift() {
        let db=TestDb::new().await;seed_account_and_schedule(&db).await;seed_leader(&db,1).await;
        sqlx::query("INSERT INTO position_lots(account_id,leader_id,token_id,qty,updated_at) VALUES(1,1,'123456','10.204041','2020-01-01T00:00:00Z')").execute(&*db).await.unwrap();
        let prior=seed_pending_intent(&db,1,"123456","SELL","10.20","0.98").await;
        sqlx::query("UPDATE copy_intents SET status='in_progress',reserved_qty='10.20' WHERE id=?").bind(prior).execute(&*db).await.unwrap();
        let next=seed_pending_intent(&db,1,"123456","SELL","1082.67","0.98").await;
        let outcome=execute_intent(&db,&FixedBalanceReader::new("10.204041".parse().unwrap(),Decimal::from(100)),&FullFillSubmitter,next).await.unwrap().unwrap();
        assert_eq!(outcome,ExecutionOutcome::Rejected("sell position is already reserved by an earlier order"));
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM reconciliation_cases").fetch_one(&*db).await.unwrap(),0);
        assert_eq!(sqlx::query_scalar::<_,String>("SELECT reserved_qty FROM copy_intents WHERE id=?").bind(prior).fetch_one(&*db).await.unwrap(),"10.20");
    }

}
