use super::*;

pub(in crate::copytrading) async fn load_policy_snapshot(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<PolicySnapshot, ExecuteError> {
    let json: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(pool)
            .await
            .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let mut policy: PolicySnapshot = serde_json::from_str(&json)
        .map_err(|_| ExecuteError::InvalidDecimal("copy_intents.config_snapshot_json"))?;
    policy.maker_only = crate::copytrading::strategy::post_only(
        policy.execution_strategy.as_deref(),
        policy.maker_only,
        Side::Buy,
    )
    .map_err(ExecuteError::Database)?;
    Ok(policy)
}

/// A leader's virtual lot, with how long ago this account's own accounted
/// fill wrote it. The age separates two states a bare quantity cannot: a
/// lot the venue has genuinely lost track of, and one the venue has simply
/// not published yet.
pub(super) struct PositionLot {
    pub(super) qty: Decimal,
    /// Seconds since `updated_at`, measured by SQLite's clock in the same
    /// statement that reads the row. Doing it in SQL keeps wall-clock
    /// plumbing out of this module for a value only one branch consults.
    /// `None` when there is no row -- there is no fill to have been late.
    pub(super) age_seconds: Option<f64>,
}

pub(super) async fn load_position_lot(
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
pub(super) async fn load_same_market_lot_quantities(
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
pub(super) async fn read_collateral_atomically(
    pool: &SqlitePool,
    account_id: i64,
    balance: Decimal,
    allowance: Decimal,
    read_sequence: i64,
) -> Result<crate::copytrading::funds::CollateralState, ExecuteError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| ExecuteError::Database(error.to_string()))?;
    let state = crate::copytrading::funds::record_snapshot_and_read_collateral(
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
pub(super) enum AdmissionReverification {
    Admitted,
    Refused(&'static str),
    AdmissionClosed,
    /// FUND-10: the venue cash cache could not admit right now. Nothing was
    /// written and the intent stays runnable; the background worker
    /// refreshes the cache. It is not a fault and must not latch the fuse.
    CashCacheNotReady(&'static str),
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn reverify_admission(
    conn: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    claimed: &ClaimedIntent,
    policy: &crate::copytrading::plan::PolicySnapshot,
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
            let local = match crate::copytrading::shared_funding::available_with_conn(
                conn,
                claimed.account_id,
                Some(claimed.intent_id),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            {
                Ok(view) => view,
                Err(message) if message == crate::copytrading::shared_funding::ADMISSION_CLOSED => {
                    return Ok(AdmissionReverification::AdmissionClosed);
                }
                Err(message) => return Err(ExecuteError::Database(message)),
            };
            let state = if let Some(view) = local {
                crate::copytrading::funds::CollateralState {
                    snapshot_min: view.baseline - view.debit,
                    reserved_by_others: view.held,
                    available: view.available,
                }
            } else {
                // FUND-10: the venue cash cache is re-derived *here*, inside the
                // very transaction that persists the decision. Its freshness is
                // re-checked after the write lock was acquired, so a lock wait
                // that crosses the maximum snapshot age refuses the order
                // instead of admitting it against an expired observation.
                match crate::copytrading::venue_cash_cache::admission_with_conn(
                    conn,
                    claimed.account_id,
                    Some(claimed.intent_id),
                    chrono::Utc::now().timestamp_millis(),
                )
                .await
                .map_err(ExecuteError::Database)?
                {
                    Some(crate::copytrading::venue_cash_cache::CacheAdmission::Ready(view)) => {
                        crate::copytrading::funds::CollateralState {
                            snapshot_min: view.snapshot_min,
                            reserved_by_others: view.held,
                            available: view.available,
                        }
                    }
                    Some(crate::copytrading::venue_cash_cache::CacheAdmission::NotReady(
                        reason,
                    )) => {
                        return Ok(AdmissionReverification::CashCacheNotReady(reason.as_str()));
                    }
                    None => {
                        let Some((balance, allowance, read_sequence)) = collateral_read else {
                            return Err(ExecuteError::Database(
                                "a BUY admission must carry its venue collateral read".to_owned(),
                            ));
                        };
                        crate::copytrading::funds::record_snapshot_and_read_collateral(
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
                    claimed.intent_id,
                    required,
                    state.available,
                    state.snapshot_min,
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
                if applies_now != balancing_applied
                    || (applies_now && target_usdc != planned_principal)
                {
                    eprintln!(
                        "intent {}: same-market confirmed lots moved while this intent waited \
                         (balancing {}, {} USDC planned, now {}, {} USDC)",
                        claimed.intent_id,
                        balancing_applied,
                        planned_principal,
                        applies_now,
                        target_usdc,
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

pub(super) async fn position_lot_quantity(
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

pub(super) async fn active_token_reservation(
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
pub(super) async fn same_market_lot_quantities_with_conn(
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
pub(super) async fn sum_other_active_buy_reservation_notional(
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
        total += fee
            .as_deref()
            .unwrap_or("0")
            .parse::<Decimal>()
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

pub(super) async fn load_event_price(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Decimal, ExecuteError> {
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

pub(super) async fn load_event_size(
    pool: &SqlitePool,
    intent_id: i64,
) -> Result<Decimal, ExecuteError> {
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
