//! Phase 3: Transactional intent planning. See
//! `docs/COPY_ENGINE_BLUEPRINT.md` section 8.
//!
//! `plan_next_batch` reads the event ledger by cursor. It never mutates
//! `position_lots` or sends orders (Phase 4/5). For each event past the
//! cursor it durably records an explainable rejection or pending intent for
//! a live WS or REST event. Historical audit rows stay non-executable until
//! a new live observation enqueues them. It does **not** compute
//! `planned_qty`/`planned_price`/tick-rounded limit price/TIF: the
//! blueprint assigns that to the lane (Phase 4), because those depend on
//! live account state and market data, not on the event alone.

use std::{
    collections::hash_map::DefaultHasher,
    fmt,
    hash::{Hash as _, Hasher as _},
};

use sqlx::{FromRow, SqlitePool};

const DEFAULT_BATCH_SIZE: i64 = 200;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PlanSummary {
    pub processed: usize,
    pub pending: usize,
    pub rejected: usize,
}

pub(crate) struct PlanSlice {
    pub summary: PlanSummary,
    #[cfg(any(test, feature = "execute"))]
    pub has_more: bool,
}

#[cfg(any(test, feature = "execute"))]
pub(crate) async fn plan_next_slice(
    pool: &SqlitePool,
    account_id: i64,
    budget: std::time::Duration,
) -> Result<PlanSlice, PlanError> {
    plan_batch(pool, account_id, 16, Some(budget)).await
}

/// Plans up to [`DEFAULT_BATCH_SIZE`] events past `account_id`'s cursor.
pub async fn plan_next_batch(pool: &SqlitePool, account_id: i64) -> Result<PlanSummary, PlanError> {
    plan_next_batch_with_limit(pool, account_id, DEFAULT_BATCH_SIZE).await
}

pub async fn plan_next_batch_with_limit(
    pool: &SqlitePool,
    account_id: i64,
    batch_size: i64,
) -> Result<PlanSummary, PlanError> {
    Ok(plan_batch(pool, account_id, batch_size, None)
        .await?
        .summary)
}

/// A budget is checked between complete event transactions, never by cancelling one.
/// Fetch one extra candidate for bounded slices so a coalesced hint can drain
/// both the cursor and the durable re-observation queue without sleeping.
async fn plan_batch(
    pool: &SqlitePool,
    account_id: i64,
    batch_size: i64,
    budget: Option<std::time::Duration>,
) -> Result<PlanSlice, PlanError> {
    let started = tokio::time::Instant::now();
    let fetch_size = if budget.is_some() {
        batch_size + 1
    } else {
        batch_size
    };
    let schedule = load_execution_schedule(pool).await?;

    let cursor: i64 =
        sqlx::query_scalar("SELECT last_event_id FROM planner_cursor WHERE account_id = ?")
            .bind(account_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| PlanError::Database(error.to_string()))?
            .unwrap_or(0);

    let events: Vec<LeaderEventRow> = sqlx::query_as(
        "WITH candidates AS (\
           SELECT id FROM (SELECT id FROM leader_events WHERE id > ? ORDER BY id LIMIT ?) \
           UNION SELECT event_id FROM (SELECT event_id FROM leader_event_execution_queue \
               WHERE account_id = ? ORDER BY event_id LIMIT ?)\
         ) SELECT e.id, e.canonical_event_key, e.leader_id, e.condition_id, e.token_id, e.side, e.size, e.price, \
           e.occurred_at, e.observed_at, e.realtime_observed, \
           EXISTS(SELECT 1 FROM leader_event_execution_queue q \
                  WHERE q.account_id = ? AND q.event_id = e.id) AS execution_queued \
         FROM leader_events e JOIN candidates c ON c.id = e.id ORDER BY e.id LIMIT ?",
    )
    .bind(cursor)
    .bind(fetch_size)
    .bind(account_id)
    .bind(fetch_size)
    .bind(account_id)
    .bind(fetch_size)
    .fetch_all(pool)
    .await
    .map_err(|error| PlanError::Database(error.to_string()))?;

    let mut summary = PlanSummary::default();

    for event in &events {
        if budget.is_some_and(|budget| {
            summary.processed > 0
                && (summary.processed >= batch_size as usize || started.elapsed() >= budget)
        }) {
            break;
        }
        // Legacy audit-only rows do not become executable on migration.
        // New live REST/WS observations use the durable queue, including
        // observations of canonical rows already behind this cursor.
        if !event.realtime_observed && !event.execution_queued {
            advance_cursor(pool, account_id, event.id).await?;
            summary.processed += 1;
            continue;
        }
        #[cfg(feature = "execute")]
        let plan_started = tokio::time::Instant::now();
        let decision = evaluate_event(pool, account_id, event, &schedule).await?;

        let mut tx = pool
            .begin()
            .await
            .map_err(|error| PlanError::Database(error.to_string()))?;

        let inserted = sqlx::query(
            "INSERT OR IGNORE INTO copy_intents \
             (event_id, account_id, leader_id, token_id, side, config_snapshot_json, \
              config_snapshot_hash, shard_scheme_version, lane_count, shard_id, status, \
              rejection_reason, decision_deadline_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(event.id)
        .bind(account_id)
        .bind(event.leader_id)
        .bind(&event.token_id)
        .bind(&event.side)
        .bind(&decision.config_snapshot_json)
        .bind(&decision.config_snapshot_hash)
        .bind(schedule.shard_scheme_version)
        .bind(schedule.lane_count)
        .bind(decision.shard_id)
        .bind(decision.status())
        .bind(decision.rejection_reason)
        .bind(&decision.decision_deadline_at)
        .execute(&mut *tx)
        .await
        .map_err(|error| PlanError::Database(error.to_string()))?;

        // BUY entry slots are shared across Leaders; SELL exits do not take
        // them. Signal claims remain immutable even after a no-fill slot is
        // released, so old rejected signals cannot become new orders.
        // Claim and intent live in the same transaction, including rejected
        // intents. A restart/replay cannot recycle a consumed group credit.
        sqlx::query(
            "INSERT OR IGNORE INTO signal_group_claims(account_id,group_id,slot,intent_id) \
            SELECT ci.account_id,s.group_id,s.slot,ci.id FROM signal_group_slots s \
            JOIN copy_intents ci ON ci.event_id=s.event_id WHERE ci.account_id=? AND ci.event_id=?",
        )
        .bind(account_id)
        .bind(event.id)
        .execute(&mut *tx)
        .await
        .map_err(|e| PlanError::Database(e.to_string()))?;

        let market_limit_rejected = if decision.rejection_reason.is_none()
            && inserted.rows_affected() == 1
            && !decision.allow_repeated_market_direction
            && event.side == "BUY"
        {
            let intent_id: i64 = sqlx::query_scalar(
                "SELECT id FROM copy_intents WHERE event_id = ? AND account_id = ?",
            )
            .bind(event.id)
            .bind(account_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| PlanError::Database(error.to_string()))?;
            let claimed = super::market_slots::claim_buy(
                &mut tx,
                account_id,
                &event.condition_id,
                &event.token_id,
                intent_id,
            )
            .await
            .map_err(PlanError::Database)?;
            if claimed {
                false
            } else if !super::market_slots::has_confirmed_entry(
                &mut tx,
                account_id,
                &event.condition_id,
                &event.token_id,
            )
            .await
            .map_err(PlanError::Database)?
            {
                sqlx::query("INSERT INTO market_entry_waits(intent_id) VALUES(?)")
                    .bind(intent_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| PlanError::Database(e.to_string()))?;
                sqlx::query("UPDATE copy_intents SET rejection_reason='waiting for prior market direction order' WHERE id=?")
                    .bind(intent_id).execute(&mut *tx).await.map_err(|e|PlanError::Database(e.to_string()))?;
                false
            } else {
                let rejected = sqlx::query(
                    "UPDATE copy_intents SET status = 'rejected', \
                     rejection_reason = 'market direction already has a confirmed fill for this account', \
                     decision_deadline_at = NULL, \
                     updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
                     WHERE id = ? AND status = 'pending'",
                )
                .bind(intent_id)
                .execute(&mut *tx)
                .await
                .map_err(|error| PlanError::Database(error.to_string()))?;
                if rejected.rows_affected() != 1 {
                    return Err(PlanError::Database(
                        "new market-direction-limited intent was not pending".to_owned(),
                    ));
                }
                true
            }
        } else {
            false
        };

        sqlx::query(
            "INSERT INTO planner_cursor (account_id, last_event_id) VALUES (?, ?) \
             ON CONFLICT(account_id) DO UPDATE SET \
             last_event_id = MAX(planner_cursor.last_event_id, excluded.last_event_id), \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
        )
        .bind(account_id)
        .bind(event.id)
        .execute(&mut *tx)
        .await
        .map_err(|error| PlanError::Database(error.to_string()))?;

        sqlx::query(
            "DELETE FROM leader_event_execution_queue WHERE account_id = ? AND event_id = ?",
        )
        .bind(account_id)
        .bind(event.id)
        .execute(&mut *tx)
        .await
        .map_err(|error| PlanError::Database(error.to_string()))?;

        tx.commit()
            .await
            .map_err(|error| PlanError::Database(error.to_string()))?;

        #[cfg(feature = "execute")]
        if inserted.rows_affected() == 1 {
            super::timing::observe_planned(&event.canonical_event_key, account_id, plan_started);
        }
        summary.processed += 1;
        if decision.rejection_reason.is_some() || market_limit_rejected {
            summary.rejected += 1;
        } else {
            summary.pending += 1;
        }
    }

    Ok(PlanSlice {
        #[cfg(any(test, feature = "execute"))]
        has_more: summary.processed < events.len(),
        summary,
    })
}

async fn advance_cursor(
    pool: &SqlitePool,
    account_id: i64,
    event_id: i64,
) -> Result<(), PlanError> {
    sqlx::query(
        "INSERT INTO planner_cursor (account_id, last_event_id) VALUES (?, ?) \
         ON CONFLICT(account_id) DO UPDATE SET \
         last_event_id = MAX(planner_cursor.last_event_id, excluded.last_event_id), \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
    )
    .bind(account_id)
    .bind(event_id)
    .execute(pool)
    .await
    .map_err(|error| PlanError::Database(error.to_string()))?;
    Ok(())
}

#[derive(Debug, FromRow)]
struct LeaderEventRow {
    price: String,
    id: i64,
    #[cfg(feature = "execute")]
    canonical_event_key: String,
    leader_id: i64,
    condition_id: String,
    token_id: String,
    side: String,
    size: String,
    occurred_at: String,
    observed_at: String,
    realtime_observed: bool,
    execution_queued: bool,
}

struct ExecutionSchedule {
    shard_scheme_version: i64,
    lane_count: i64,
}

async fn load_execution_schedule(pool: &SqlitePool) -> Result<ExecutionSchedule, PlanError> {
    sqlx::query_as("SELECT shard_scheme_version, lane_count FROM execution_schedule WHERE id = 1")
        .fetch_optional(pool)
        .await
        .map_err(|error| PlanError::Database(error.to_string()))?
        .map(|(shard_scheme_version, lane_count)| ExecutionSchedule {
            shard_scheme_version,
            lane_count,
        })
        .ok_or(PlanError::NoExecutionSchedule)
}

/// Refuses to proceed when the configured `execution_schedule` no longer
/// matches what a non-terminal intent was originally sharded under.
///
/// Blueprint (section 12, "startup with a different lane count, shard
/// algorithm, or scheme version must refuse to run while any older
/// non-terminal intent exists"): an intent's `shard_id` is computed once,
/// at planning time, from the `lane_count` active then
/// (`plan_next_batch_with_limit` above). If the operator later changes
/// `lane_count` or `shard_scheme_version` while an old intent is still
/// `pending`/`in_progress`/`needs_reconcile`, that
/// intent's `shard_id` no longer means what a lane worker under the new
/// scheme would assume -- two lanes could both believe they own it, or none
/// could. `completed`/`rejected`/`cancelled`/`dead_letter` intents are
/// exempt: a terminal intent's shard assignment can no longer be acted on
/// by anything, so a stale value there is inert, not a hazard.
/// `partially_filled` is exempt for the same reason: finalization writes it
/// once and nothing claims or resumes it, so its shard can no longer be acted
/// on either.
///
/// This is a read-only check with no side effects; a caller (the process
/// startup sequence, not this function) decides what "refuse to run" means.
pub async fn verify_schedule_compatible_with_pending_work(
    pool: &SqlitePool,
) -> Result<(), PlanError> {
    let schedule = load_execution_schedule(pool).await?;

    let mismatched: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM copy_intents \
         WHERE status IN ('pending', 'in_progress', 'needs_reconcile') \
           AND (shard_scheme_version != ? OR lane_count != ?)",
    )
    .bind(schedule.shard_scheme_version)
    .bind(schedule.lane_count)
    .fetch_one(pool)
    .await
    .map_err(|error| PlanError::Database(error.to_string()))?;

    if mismatched > 0 {
        return Err(PlanError::ScheduleChangedWithPendingWork {
            stale_intent_count: mismatched,
        });
    }

    Ok(())
}

struct Decision {
    config_snapshot_json: String,
    config_snapshot_hash: String,
    shard_id: i64,
    rejection_reason: Option<&'static str>,
    decision_deadline_at: Option<String>,
    /// Whether the leader's policy opts out of the market_direction_order_locks
    /// safety backstop for this event. When true, plan_next_batch_with_limit
    /// skips the INSERT (and the rejection-on-second-signal logic). Mirrors
    /// `PolicySnapshot::allow_repeated_market_direction` -- the snapshot is
    /// read once in evaluate_event, so we thread the decision-relevant subset
    /// here to keep plan_next_batch_with_limit a single round-trip per event.
    allow_repeated_market_direction: bool,
}

impl Decision {
    fn status(&self) -> &'static str {
        if self.rejection_reason.is_some() {
            "rejected"
        } else {
            "pending"
        }
    }
}

/// Leader-level BUY filter (`leader_policy.min_first_buy_notional_usdc`).
/// When set, only the Leader's first observed BUY on this token can be copied,
/// and only when its own `size x price` reaches the threshold. A later, larger
/// add after a small first buy is not treated as a new entry. "First" is
/// judged from this database's `leader_events` (all aliases of the Leader,
/// audit-only rows included), ordered by `occurred_at` then `id`. Local
/// indexed lookup only; no network call. Rejections happen before the BUY
/// entry slot is claimed.
async fn first_buy_filter(
    pool: &SqlitePool,
    event: &LeaderEventRow,
    size: rust_decimal::Decimal,
) -> Result<Option<&'static str>, PlanError> {
    let raw: Option<String> = sqlx::query_scalar(
        "SELECT min_first_buy_notional_usdc FROM leader_policy WHERE leader_id = ?",
    )
    .bind(event.leader_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| PlanError::Database(error.to_string()))?
    .flatten();
    let Some(raw) = raw else {
        return Ok(None);
    };
    let min: rust_decimal::Decimal = raw
        .parse()
        .map_err(|_| PlanError::InvalidDecimal("leader_policy.min_first_buy_notional_usdc"))?;
    let earlier: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM leader_events WHERE leader_id = ?1 AND token_id = ?2 \
         AND side = 'BUY' AND id <> ?3 AND (occurred_at < ?4 OR (occurred_at = ?4 AND id < ?3)))",
    )
    .bind(event.leader_id)
    .bind(&event.token_id)
    .bind(event.id)
    .bind(&event.occurred_at)
    .fetch_one(pool)
    .await
    .map_err(|error| PlanError::Database(error.to_string()))?;
    if earlier {
        return Ok(Some(
            "leader buy is not the leader's first buy on this token",
        ));
    }
    let price: rust_decimal::Decimal = event
        .price
        .parse()
        .map_err(|_| PlanError::InvalidDecimal("leader_events.price"))?;
    let notional = size
        .checked_mul(price)
        .ok_or(PlanError::InvalidDecimal("leader notional overflow"))?;
    if notional < min {
        return Ok(Some("leader first buy notional below policy minimum"));
    }
    Ok(None)
}

/// Validates one event against the leader's policy and the account/leader
/// enable state, and computes the deterministic shard for it. Never
/// silently skips: every path returns a `Decision`, accepted or rejected
/// with a reason.
async fn evaluate_event(
    pool: &SqlitePool,
    account_id: i64,
    event: &LeaderEventRow,
    schedule: &ExecutionSchedule,
) -> Result<Decision, PlanError> {
    let shard_id = shard_for(account_id, &event.token_id, schedule.lane_count);

    let leader_enabled: Option<bool> =
        sqlx::query_scalar("SELECT enabled FROM leader_config WHERE id = ?")
            .bind(event.leader_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| PlanError::Database(error.to_string()))?;

    let Some(true) = leader_enabled else {
        return Ok(reject(shard_id, "leader is disabled"));
    };

    let policy = sqlx::query_as::<_, PolicySnapshot>(
        "SELECT max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
                tick_size, min_price, max_price, max_order_notional, max_order_shares, balance_within_market, min_leader_trade_size, \
                price_tolerance_abs, allow_repeated_market_direction, size_ratio, maker_only, maker_floor_below_leader, maker_floor_mode, buy_notional_tiers_json, gtd_expiry_mode, gtd_duration_seconds, \
                COALESCE(execution_strategy, (SELECT execution_strategy FROM accounts WHERE id=?2)) AS execution_strategy \
         FROM leader_policy WHERE leader_id = ?1",
    )
    .bind(event.leader_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| PlanError::Database(error.to_string()))?;

    let Some(mut policy) = policy else {
        return Ok(reject(shard_id, "no policy configured for this leader"));
    };
    if super::strategy::is_retired_post_only(policy.execution_strategy.as_deref()) {
        return Ok(reject(
            shard_id,
            "execution strategy post_only_gtd_v1 is retired",
        ));
    }

    let occurred_at = parse_rfc3339(&event.occurred_at).ok_or(PlanError::InvalidTimestamp)?;
    let observed_at = parse_rfc3339(&event.observed_at).ok_or(PlanError::InvalidTimestamp)?;
    let now = chrono::Utc::now();

    let age_seconds = (now - occurred_at).num_seconds();
    if age_seconds > policy.max_signal_age_seconds {
        return Ok(reject(shard_id, "signal age exceeds policy"));
    }

    let size: rust_decimal::Decimal = event
        .size
        .parse()
        .map_err(|_| PlanError::InvalidDecimal("leader_events.size"))?;
    let min_size: rust_decimal::Decimal = policy
        .min_leader_trade_size
        .parse()
        .map_err(|_| PlanError::InvalidDecimal("leader_policy.min_leader_trade_size"))?;
    if size < min_size {
        return Ok(reject(shard_id, "leader trade size below policy minimum"));
    }

    if event.side == "BUY" {
        if let Some(reason) = first_buy_filter(pool, event, size).await? {
            return Ok(reject(shard_id, reason));
        }
        if let Some(raw) = &policy.buy_notional_tiers_json {
            let tiers: Vec<super::notional_tiers::BuyNotionalTier> = serde_json::from_str(raw)
                .map_err(|_| PlanError::InvalidDecimal("buy_notional_tiers"))?;
            let price: rust_decimal::Decimal = event
                .price
                .parse()
                .map_err(|_| PlanError::InvalidDecimal("leader_events.price"))?;
            let notional = size
                .checked_mul(price)
                .ok_or(PlanError::InvalidDecimal("leader notional overflow"))?;
            let selected = super::notional_tiers::select(&tiers, notional)
                .map_err(PlanError::InvalidDecimal)?;
            match &selected.sizing {
                super::notional_tiers::TierSizing::Ratio { ratio } => {
                    policy.size_ratio = Some(ratio.clone());
                    policy.max_order_shares = None;
                }
                super::notional_tiers::TierSizing::FixedUsdc { .. } => {
                    policy.size_ratio = None;
                    policy.max_order_shares = None;
                }
                super::notional_tiers::TierSizing::Skip => {}
            }
            policy.selected_buy_tier = Some(selected);
        }
    }

    // The complete policy, not a subset: Phase 4 must size and price using
    // exactly what this decision was made under, immune to a later policy
    // edit (blueprint section 3's "immutable configuration snapshot").
    let config_snapshot_json = serde_json::to_string(&policy)
        .map_err(|_| PlanError::InvalidDecimal("leader_policy snapshot"))?;
    let config_snapshot_hash = format!("{:016x}", hash_str(&config_snapshot_json));

    let decision_deadline_at =
        observed_at + chrono::Duration::seconds(policy.decision_window_seconds);

    Ok(Decision {
        config_snapshot_json,
        config_snapshot_hash,
        shard_id,
        rejection_reason: if policy
            .selected_buy_tier
            .as_ref()
            .is_some_and(|tier| matches!(tier.sizing, super::notional_tiers::TierSizing::Skip))
        {
            Some("leader notional tier skips BUY")
        } else {
            None
        },
        decision_deadline_at: Some(
            decision_deadline_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ),
        allow_repeated_market_direction: policy.allow_repeated_market_direction,
    })
}

fn reject(shard_id: i64, reason: &'static str) -> Decision {
    Decision {
        config_snapshot_json: "{}".to_owned(),
        config_snapshot_hash: format!("{:016x}", hash_str("{}")),
        shard_id,
        rejection_reason: Some(reason),
        decision_deadline_at: None,
        // A rejection never reaches the market_direction_order_locks INSERT
        // (the `if decision.rejection_reason.is_none() && inserted.rows_affected() == 1`
        // guard short-circuits before the INSERT), so the flag value here
        // is inert. Mirror the accept path's default (off) so a future
        // refactor that drops the guard fails loud instead of inheriting a
        // surprising default.
        allow_repeated_market_direction: false,
    }
}

/// The complete policy a planning decision (and later, Phase 4's sizing) is
/// made under. Serialized verbatim into `copy_intents.config_snapshot_json`
/// so a later edit to `leader_policy` never retroactively changes an
/// already-planned intent's behavior; deserialized back out by whatever
/// reads that snapshot rather than re-querying live policy.
#[derive(Debug, Clone, FromRow, serde::Serialize, serde::Deserialize)]
pub struct PolicySnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gtd_expiry_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gtd_duration_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buy_notional_tiers_json: Option<String>,
    #[sqlx(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_buy_tier: Option<super::notional_tiers::SelectedBuyTier>,
    /// Effective Leader override or account strategy captured at planning. None
    /// retains the historical per-leader BUY-only maker setting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_strategy: Option<String>,
    pub max_signal_age_seconds: i64,
    pub decision_window_seconds: i64,
    pub price_tolerance_bps: i64,
    pub tick_size: String,
    pub min_price: String,
    pub max_price: String,
    pub max_order_notional: String,
    /// Absolute price tolerance in the market's own units, taken alongside
    /// `price_tolerance_bps`; execution uses whichever is larger. Optional so
    /// that intents snapshotted before this field existed still deserialize,
    /// where absent means zero and behaviour is unchanged.
    #[serde(default)]
    pub price_tolerance_abs: Option<String>,
    /// Optional per-leader fixed BUY share target. Defaulting keeps snapshots
    /// written before this field was introduced executable.
    #[serde(default)]
    pub max_order_shares: Option<String>,
    /// Opt-in same-market hedge sizing. When a BUY has a confirmed virtual
    /// lot in this leader's other outcome of the same condition, execution
    /// targets only the remaining quantity needed for parity. Defaulting
    /// keeps snapshots written before this field executable.
    #[serde(default)]
    pub balance_within_market: bool,
    pub min_leader_trade_size: String,
    /// Opt-out for the account-wide market_direction_order_locks safety
    /// backstop, scoped per leader. Default false leaves the backstop on;
    /// true skips the INSERT in plan_next_batch_with_limit so this leader's
    /// repeated same-direction signals each become a new copy order. See
    /// migrations/0018 for the safety-net removal note.
    #[serde(default)]
    pub allow_repeated_market_direction: bool,
    /// Optional proportional-sizing mode for a leader's BUY. When present
    /// (and leader 2's case, "0.2" = 1/5), execute.rs's BUY branch sizes
    /// target_qty = leader_event_size * ratio. When both this and
    /// max_order_shares are set, `size_ratio` wins. Defaulting keeps
    /// snapshots written before this field executable.
    #[serde(default)]
    pub size_ratio: Option<String>,
    /// When true, orchestrate/mod.rs branches the persisted decision onto
    /// the maker-only GTD path. Read from `leader_policy.maker_only` once at
    /// planning time and snapshotted here so size_and_reserve (which reads
    /// the persisted snapshot, not live policy) can populate SizedDecision
    /// without a second DB round-trip. See migrations/0019 + the leader-2
    /// redesign handoff Part 3.
    #[serde(default)]
    pub maker_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maker_floor_below_leader: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maker_floor_mode: Option<String>,
}

fn shard_for(account_id: i64, token_id: &str, lane_count: i64) -> i64 {
    if lane_count <= 1 {
        return 0;
    }
    let mut hasher = DefaultHasher::new();
    account_id.hash(&mut hasher);
    token_id.hash(&mut hasher);
    (hasher.finish() % lane_count.unsigned_abs()) as i64
}

fn hash_str(value: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

fn parse_rfc3339(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|dt| dt.with_timezone(&chrono::Utc))
}

#[derive(Debug)]
pub enum PlanError {
    Database(String),
    NoExecutionSchedule,
    ScheduleChangedWithPendingWork { stale_intent_count: i64 },
    InvalidTimestamp,
    InvalidDecimal(&'static str),
}

impl fmt::Display for PlanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "database error: {error}"),
            Self::NoExecutionSchedule => write!(
                formatter,
                "no execution_schedule row exists yet; the planner refuses to guess a lane count"
            ),
            Self::ScheduleChangedWithPendingWork { stale_intent_count } => write!(
                formatter,
                "execution_schedule changed while {stale_intent_count} non-terminal intent(s) were \
                 planned under the old lane count/shard scheme; refusing to start until they reach \
                 a terminal status"
            ),
            Self::InvalidTimestamp => {
                write!(formatter, "a stored event timestamp is not valid RFC 3339")
            }
            Self::InvalidDecimal(field) => write!(formatter, "invalid decimal value in {field}"),
        }
    }
}

impl std::error::Error for PlanError {}

#[cfg(test)]
mod tests {
    use sqlx::Row as _;

    use super::*;
    use crate::copytrading::db::open_and_migrate;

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
                "polycopy-engine-plan-test-{}-{nonce}-{counter}.sqlite",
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

    async fn seed_account_and_leader(db: &TestDb) {
        sqlx::query(
            "INSERT INTO accounts (id, label, signing_address, signature_type) \
             VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa')",
        )
        .execute(&**db)
        .await
        .expect("account must insert");
        sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (1, 'leader-one', 1)")
            .execute(&**db)
            .await
            .expect("leader must insert");
        sqlx::query("INSERT INTO execution_schedule (id, shard_scheme_version, shard_algorithm, lane_count) VALUES (1, 1, 'hash_mod_lane_count', 1)")
            .execute(&**db)
            .await
            .expect("execution_schedule must insert");
    }

    async fn seed_policy(db: &TestDb, max_signal_age_seconds: i64, min_leader_trade_size: &str) {
        sqlx::query(
            "INSERT INTO leader_policy \
             (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
              tick_size, max_order_notional, min_leader_trade_size) \
             VALUES (1, ?, 300, 100, '0.01', '1000', ?)",
        )
        .bind(max_signal_age_seconds)
        .bind(min_leader_trade_size)
        .execute(&**db)
        .await
        .expect("policy must insert");
    }

    /// Seeds two leaders (1, 2) and their policies so a single
    /// plan_next_batch_with_limit call can exercise both leaders'
    /// `allow_repeated_market_direction` settings in isolation. Leader 1
    /// keeps the backstop on; leader 2 opts out. Returns nothing; the
    /// caller arranges events and leader_config rows before this.
    async fn seed_two_leaders_with_repeat_policy(
        db: &TestDb,
        leader1_repeat: bool,
        leader2_repeat: bool,
    ) {
        // leader_config rows: leader 2 mirrors leader 1 (enabled, label
        // chosen so config-driven tests elsewhere still parse).
        sqlx::query(
            "INSERT INTO leader_config (id, label, enabled) VALUES (2, 'leader-2-test', 1)",
        )
        .execute(&**db)
        .await
        .expect("leader_config 2 must insert");
        // Two distinct policies, one per leader. Each row sets
        // max_signal_age wide enough (3600s) that a freshly-inserted
        // event is never stale; the backstop under test is the
        // market_direction_order_locks INSERT, which depends only on
        // allow_repeated_market_direction.
        for (leader_id, repeat) in [(1, leader1_repeat), (2, leader2_repeat)] {
            sqlx::query(
                "INSERT INTO leader_policy \
                 (leader_id, max_signal_age_seconds, decision_window_seconds, \
                  price_tolerance_bps, tick_size, max_order_notional, \
                  min_leader_trade_size, allow_repeated_market_direction) \
                 VALUES (?, 3600, 300, 100, '0.01', '1000', '0', ?)",
            )
            .bind(leader_id)
            .bind(if repeat { 1i64 } else { 0i64 })
            .execute(&**db)
            .await
            .expect("policy must insert");
        }
    }

    async fn insert_event(db: &TestDb, size: &str, occurred_at: &str) -> i64 {
        sqlx::query_scalar(
            "INSERT INTO leader_events \
             (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, \
              price, occurred_at, observed_at) \
             VALUES (?, 1, '0xcond', '123', 0, 'BUY', ?, '0.5', ?, ?) RETURNING id",
        )
        .bind(format!("activity:{}", uuid_like()))
        .bind(size)
        .bind(occurred_at)
        .bind(occurred_at)
        .fetch_one(&**db)
        .await
        .expect("event must insert")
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

    #[tokio::test]
    async fn leader_strategy_override_is_scoped_inherited_and_frozen_for_both_sides() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_two_leaders_with_repeat_policy(&db, true, true).await;
        sqlx::query("UPDATE leader_policy SET execution_strategy='fak_first_v1',maker_only=1 WHERE leader_id=2").execute(&*db).await.unwrap();
        for (generation, expected) in [
            (0, [None, Some("fak_first_v1")]),
            (1, [Some("fak_first_v1"), Some("fak_first_v1")]),
            (2, [Some("fak_first_v1"), Some("fak_first_v1")]),
        ] {
            if generation == 1 {
                sqlx::query("UPDATE accounts SET execution_strategy='fak_first_v1'")
                    .execute(&*db)
                    .await
                    .unwrap();
            } else if generation == 2 {
                sqlx::query("UPDATE leader_policy SET execution_strategy=NULL WHERE leader_id=2")
                    .execute(&*db)
                    .await
                    .unwrap();
            }
            for leader_id in [1i64, 2] {
                for side in ["BUY", "SELL"] {
                    let id = insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
                    sqlx::query("UPDATE leader_events SET leader_id=?,side=? WHERE id=?")
                        .bind(leader_id)
                        .bind(side)
                        .bind(id)
                        .execute(&*db)
                        .await
                        .unwrap();
                    plan_next_batch(&db, 1).await.unwrap();
                    let raw: String = sqlx::query_scalar(
                        "SELECT config_snapshot_json FROM copy_intents WHERE event_id=?",
                    )
                    .bind(id)
                    .fetch_one(&*db)
                    .await
                    .unwrap();
                    let policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
                    assert_eq!(
                        policy.execution_strategy.as_deref(),
                        expected[(leader_id - 1) as usize]
                    );
                }
            }
        }
        let old: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents ORDER BY id LIMIT 1")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(
            serde_json::from_str::<PolicySnapshot>(&old)
                .unwrap()
                .execution_strategy,
            None
        );
    }

    #[tokio::test]
    async fn retired_post_only_strategy_is_rejected_at_planning() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        sqlx::query("UPDATE accounts SET execution_strategy='post_only_gtd_v1'")
            .execute(&*db)
            .await
            .unwrap();
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1).await.unwrap();
        let (status, reason): (String, Option<String>) = sqlx::query_as(
            "SELECT status, rejection_reason FROM copy_intents ORDER BY id DESC LIMIT 1",
        )
        .fetch_one(&*db)
        .await
        .unwrap();
        assert_eq!(status, "rejected");
        assert_eq!(
            reason.as_deref(),
            Some("execution strategy post_only_gtd_v1 is retired")
        );
    }

    #[tokio::test]
    async fn planning_slice_yields_at_a_committed_event_when_time_budget_expires() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        for _ in 0..3 {
            insert_event(&db, "0.1", &chrono::Utc::now().to_rfc3339()).await;
        }
        // A zero soft budget still completes one atomic event, then yields.
        for remaining in (0..3).rev() {
            let slice = plan_next_slice(&db, 1, std::time::Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(slice.summary.processed, 1);
            assert_eq!(slice.summary.rejected, 1);
            assert_eq!(slice.has_more, remaining > 0);
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents")
                .fetch_one(&*db)
                .await
                .unwrap();
            assert_eq!(count, 3 - remaining);
        }
        let replay = plan_next_slice(&db, 1, std::time::Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(replay.summary.processed, 0);
        assert!(!replay.has_more);
    }

    #[tokio::test]
    async fn planning_slice_drains_old_queued_events_in_bounded_persisted_order() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        for _ in 0..33 {
            insert_event(&db, "0.1", &chrono::Utc::now().to_rfc3339()).await;
        }
        sqlx::query("UPDATE leader_events SET realtime_observed=0")
            .execute(&*db)
            .await
            .unwrap();
        assert_eq!(plan_next_batch(&db, 1).await.unwrap().processed, 33);
        sqlx::query("INSERT INTO leader_event_execution_queue SELECT 1, id FROM leader_events")
            .execute(&*db)
            .await
            .unwrap();
        for (processed, remaining) in [(16, 17), (16, 1), (1, 0)] {
            let slice = plan_next_slice(&db, 1, std::time::Duration::from_secs(60))
                .await
                .unwrap();
            assert_eq!(slice.summary.processed, processed);
            assert_eq!(slice.has_more, remaining > 0);
            let queued: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM leader_event_execution_queue")
                    .fetch_one(&*db)
                    .await
                    .unwrap();
            assert_eq!(queued, remaining);
        }
        let events: Vec<i64> = sqlx::query_scalar("SELECT event_id FROM copy_intents ORDER BY id")
            .fetch_all(&*db)
            .await
            .unwrap();
        assert_eq!(events, (1..=33).collect::<Vec<_>>());
        let cursor: i64 =
            sqlx::query_scalar("SELECT last_event_id FROM planner_cursor WHERE account_id=1")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(cursor, 33, "re-observations must not rewind the cursor");
        assert!(
            !plan_next_slice(&db, 1, std::time::Duration::ZERO)
                .await
                .unwrap()
                .has_more
        );
    }

    #[tokio::test]
    async fn refuses_to_plan_without_an_execution_schedule() {
        let db = TestDb::new().await;
        sqlx::query(
            "INSERT INTO accounts (id, label, signing_address, signature_type) \
             VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa')",
        )
        .execute(&*db)
        .await
        .expect("account must insert");

        let result = plan_next_batch(&db, 1).await;
        assert!(matches!(result, Err(PlanError::NoExecutionSchedule)));
    }

    #[tokio::test]
    async fn an_event_from_a_leader_with_no_policy_is_a_durable_rejection() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        insert_event(&db, "5", "2026-08-31T00:00:00.000Z").await;

        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(
            summary,
            PlanSummary {
                processed: 1,
                pending: 0,
                rejected: 1
            }
        );

        let reason: String =
            sqlx::query_scalar("SELECT rejection_reason FROM copy_intents LIMIT 1")
                .fetch_one(&*db)
                .await
                .expect("intent must exist");
        assert_eq!(reason, "no policy configured for this leader");
    }

    #[tokio::test]
    async fn a_disabled_leaders_event_is_a_durable_rejection() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        sqlx::query("UPDATE leader_config SET enabled = 0 WHERE id = 1")
            .execute(&*db)
            .await
            .expect("leader must update");
        insert_event(&db, "5", "2026-08-31T00:00:00.000Z").await;

        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(summary.rejected, 1);
    }

    #[tokio::test]
    async fn an_event_smaller_than_the_policy_minimum_is_a_durable_rejection() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "10").await;
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;

        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(summary.rejected, 1);
    }

    #[tokio::test]
    async fn a_stale_event_beyond_max_signal_age_is_a_durable_rejection_not_a_current_order() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 60, "1").await; // 60-second max signal age
        let ancient = (chrono::Utc::now() - chrono::Duration::hours(1)).to_rfc3339();
        insert_event(&db, "5", &ancient).await;

        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(summary.rejected, 1);

        let reason: String =
            sqlx::query_scalar("SELECT rejection_reason FROM copy_intents LIMIT 1")
                .fetch_one(&*db)
                .await
                .expect("intent must exist");
        assert_eq!(reason, "signal age exceeds policy");
    }

    #[tokio::test]
    async fn a_fresh_qualifying_event_becomes_a_pending_intent_with_a_deadline() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;

        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(
            summary,
            PlanSummary {
                processed: 1,
                pending: 1,
                rejected: 0
            }
        );

        let (status, deadline): (String, Option<String>) =
            sqlx::query_as("SELECT status, decision_deadline_at FROM copy_intents LIMIT 1")
                .fetch_one(&*db)
                .await
                .expect("intent must exist");
        assert_eq!(status, "pending");
        assert!(
            deadline.is_some(),
            "a pending intent must have a decision deadline"
        );
    }

    #[tokio::test]
    async fn a_second_signal_in_the_same_market_waits_without_taking_funds() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        let now = chrono::Utc::now().to_rfc3339();
        insert_event(&db, "5", &now).await;
        insert_event(&db, "5", &now).await;

        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(
            summary,
            PlanSummary {
                processed: 2,
                pending: 2,
                rejected: 0
            }
        );
        let intents: Vec<(String, Option<String>)> =
            sqlx::query_as("SELECT status, rejection_reason FROM copy_intents ORDER BY id")
                .fetch_all(&*db)
                .await
                .expect("intents must be queryable");
        assert_eq!(intents[0].0, "pending");
        assert_eq!(intents[1].0, "pending");
        assert_eq!(
            intents[1].1.as_deref(),
            Some("waiting for prior market direction order"),
        );
        let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM market_direction_order_locks")
            .fetch_one(&*db)
            .await
            .expect("market-direction lock must be queryable");
        assert_eq!(locks, 1);
        let waiter:(String,Option<String>,i64)=sqlx::query_as("SELECT i.reserved_qty,i.decision_deadline_at,(SELECT COUNT(*) FROM order_attempts a WHERE a.intent_id=i.id) FROM market_entry_waits w JOIN copy_intents i ON i.id=w.intent_id").fetch_one(&*db).await.unwrap();
        assert_eq!(waiter.0, "0");
        assert!(waiter.1.is_some());
        assert_eq!(waiter.2, 0);
    }

    #[tokio::test]
    async fn market_slot_sell_exit_bypasses_buy_lock_and_keeps_event_dedup() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        let now = chrono::Utc::now().to_rfc3339();
        insert_event(&db, "5", &now).await;
        let sell = insert_event(&db, "5", &now).await;
        sqlx::query("UPDATE leader_events SET side='SELL' WHERE id=?")
            .bind(sell)
            .execute(&*db)
            .await
            .unwrap();
        let summary = plan_next_batch(&db, 1).await.unwrap();
        assert_eq!(
            summary.pending, 2,
            "a BUY entry must not reject its SELL exit"
        );
        sqlx::query("INSERT INTO leader_event_execution_queue(account_id,event_id) VALUES (1,?)")
            .bind(sell)
            .execute(&*db)
            .await
            .unwrap();
        plan_next_batch(&db, 1).await.unwrap();
        let intents: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents")
            .fetch_one(&*db)
            .await
            .unwrap();
        let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM market_direction_order_locks")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!((intents, locks), (2, 1));
    }

    #[tokio::test]
    async fn market_slot_sell_does_not_claim_entry_and_buy_gate_is_account_wide() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_two_leaders_with_repeat_policy(&db, false, false).await;
        let now = chrono::Utc::now().to_rfc3339();
        let sell = insert_event(&db, "5", &now).await;
        sqlx::query("UPDATE leader_events SET side='SELL' WHERE id=?")
            .bind(sell)
            .execute(&*db)
            .await
            .unwrap();
        assert_eq!(plan_next_batch(&db, 1).await.unwrap().pending, 1);
        let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM market_direction_order_locks")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(locks, 0);
        insert_event(&db, "5", &now).await;
        let other_leader = insert_event(&db, "5", &now).await;
        sqlx::query("UPDATE leader_events SET leader_id=2 WHERE id=?")
            .bind(other_leader)
            .execute(&*db)
            .await
            .unwrap();
        let summary = plan_next_batch(&db, 1).await.unwrap();
        assert_eq!((summary.pending, summary.rejected), (2, 0));
    }

    #[tokio::test]
    async fn market_slot_reclaims_terminal_no_order_without_replaying_old_rejection() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        let now = chrono::Utc::now().to_rfc3339();
        let first = insert_event(&db, "5", &now).await;
        let rejected = insert_event(&db, "5", &now).await;
        assert_eq!(plan_next_batch(&db, 1).await.unwrap().pending, 2);
        // Model an already-expired waiting signal; later planning must not replay it.
        sqlx::query("UPDATE copy_intents SET status='cancelled',decision_deadline_at='2000-01-01T00:00:00.000Z' WHERE event_id=?").bind(rejected).execute(&*db).await.unwrap();
        sqlx::query(
            "UPDATE copy_intents SET status='cancelled', reserved_qty='0' WHERE event_id=?",
        )
        .bind(first)
        .execute(&*db)
        .await
        .unwrap();
        let fresh = insert_event(&db, "5", &now).await;
        let summary = plan_next_batch(&db, 1).await.unwrap();
        assert_eq!(
            summary.pending, 1,
            "safe historical no-order lock is reusable by a new signal"
        );
        sqlx::query("INSERT INTO leader_event_execution_queue(account_id,event_id) VALUES (1,?)")
            .bind(rejected)
            .execute(&*db)
            .await
            .unwrap();
        plan_next_batch(&db, 1).await.unwrap();
        let statuses: Vec<(i64, String)> =
            sqlx::query_as("SELECT event_id,status FROM copy_intents ORDER BY id")
                .fetch_all(&*db)
                .await
                .unwrap();
        assert_eq!(
            statuses,
            vec![
                (first, "cancelled".into()),
                (rejected, "cancelled".into()),
                (fresh, "pending".into())
            ]
        );
    }

    #[tokio::test]
    async fn the_opposite_outcome_in_one_market_remains_eligible() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        let now = chrono::Utc::now().to_rfc3339();
        insert_event(&db, "5", &now).await;
        let opposite_event_id = insert_event(&db, "5", &now).await;
        sqlx::query("UPDATE leader_events SET token_id = '456', outcome_index = 1 WHERE id = ?")
            .bind(opposite_event_id)
            .execute(&*db)
            .await
            .expect("opposite outcome must update");

        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(
            summary,
            PlanSummary {
                processed: 2,
                pending: 2,
                rejected: 0
            }
        );
        let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM market_direction_order_locks")
            .fetch_one(&*db)
            .await
            .expect("market-direction locks must be queryable");
        assert_eq!(locks, 2);
    }

    #[tokio::test]
    async fn allow_repeated_market_direction_is_a_leader_scoped_opt_out() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_two_leaders_with_repeat_policy(&db, false, true).await;

        // Two real-time events from each leader, all targeting the same
        // (condition_id, token_id) -> same market direction. Insert the
        // leader-1 pair first so the lock (or absence of it) is observed
        // before leader 2's batch lands.
        let now = chrono::Utc::now().to_rfc3339();
        let l1_e1 = insert_event(&db, "5", &now).await;
        let l1_e2 = insert_event(&db, "5", &now).await;
        let l2_e1 = insert_event(&db, "5", &now).await;
        let l2_e2 = insert_event(&db, "5", &now).await;
        sqlx::query("UPDATE leader_events SET leader_id = 2 WHERE id IN (?, ?)")
            .bind(l2_e1)
            .bind(l2_e2)
            .execute(&*db)
            .await
            .expect("leader 2 event re-tagging must succeed");

        // cursor starts at 0; planning 4 events.
        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(
            summary,
            PlanSummary {
                processed: 4,
                pending: 4,
                rejected: 0
            },
            "leader 1: one runnable and one waiting; leader 2: both runnable",
        );

        // The pending rows must come from both leaders, not all from one.
        let leader_1_pending: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM copy_intents WHERE leader_id = 1 AND status = 'pending'",
        )
        .fetch_one(&*db)
        .await
        .unwrap();
        let leader_2_pending: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM copy_intents WHERE leader_id = 2 AND status = 'pending'",
        )
        .fetch_one(&*db)
        .await
        .unwrap();
        let leader_1_rejected: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM copy_intents WHERE leader_id = 1 \
             AND status = 'rejected' AND rejection_reason LIKE 'market direction already%'",
        )
        .fetch_one(&*db)
        .await
        .unwrap();
        assert_eq!(leader_1_pending, 2, "leader 1: first event wins the lock");
        assert_eq!(
            leader_1_rejected, 0,
            "leader 1: second signal waits for the first outcome",
        );
        assert_eq!(
            leader_2_pending, 2,
            "leader 2 opted out: both same-direction signals become pending intents",
        );

        // The decisive assertion: market_direction_order_locks holds exactly
        // one row (leader 1's winning signal) and zero rows for leader 2's
        // repeated same-direction signals. This is the only assertion that
        // catches a silent regression of the leader-scoping, because the
        // pending/rejected counts above can pass if both leaders' rows are
        // accidentally stored under one leader_id by a buggy test seed.
        let lock_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM market_direction_order_locks")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(
            lock_count, 1,
            "exactly one lock exists -- leader 1's first event; leader 2's opt-out took none",
        );
        let waits: Vec<i64> = sqlx::query_scalar(
            "SELECT i.leader_id FROM market_entry_waits w JOIN copy_intents i ON i.id=w.intent_id",
        )
        .fetch_all(&*db)
        .await
        .unwrap();
        assert_eq!(waits, vec![1]);
        let _ = (l1_e1, l1_e2); // silence unused-bind warnings if any
    }

    #[tokio::test]
    async fn the_config_snapshot_captures_the_complete_policy_not_a_subset() {
        // A later leader_policy edit must never retroactively change an
        // already-planned intent (blueprint section 3): that only holds if
        // every field Phase 4 needs (tick_size, price_tolerance_bps,
        // max_order_notional, ...) is actually in the snapshot, not just
        // the subset the planner itself happens to check.
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        sqlx::query("UPDATE leader_policy SET max_order_shares = '10' WHERE leader_id = 1")
            .execute(&*db)
            .await
            .expect("fixed-share policy must update");
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");

        let snapshot_json: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents LIMIT 1")
                .fetch_one(&*db)
                .await
                .expect("intent must exist");
        let snapshot: PolicySnapshot =
            serde_json::from_str(&snapshot_json).expect("snapshot must deserialize");
        assert_eq!(snapshot.tick_size, "0.01");
        assert_eq!(snapshot.price_tolerance_bps, 100);
        assert_eq!(snapshot.max_order_notional, "1000");
        assert_eq!(snapshot.max_order_shares.as_deref(), Some("10"));
    }

    #[tokio::test]
    async fn strategy_version_is_pinned_when_account_configuration_changes() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1).await.unwrap();
        sqlx::query("UPDATE accounts SET execution_strategy='fak_first_v1'")
            .execute(&*db)
            .await
            .unwrap();
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1).await.unwrap();
        let raw: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents ORDER BY id LIMIT 1")
                .fetch_one(&*db)
                .await
                .unwrap();
        let snapshot: PolicySnapshot = serde_json::from_str(&raw).unwrap();
        assert_eq!(snapshot.execution_strategy, None);
    }

    #[tokio::test]
    async fn maker_floor_is_snapshotted_and_legacy_json_is_unchanged() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        sqlx::query("UPDATE leader_policy SET maker_only = 1, maker_floor_below_leader = '0.015', maker_floor_mode = 'shadow'")
            .execute(&*db).await.unwrap();
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1).await.unwrap();
        sqlx::query("UPDATE leader_policy SET maker_floor_mode = 'enforce'")
            .execute(&*db)
            .await
            .unwrap();
        let raw: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents LIMIT 1")
                .fetch_one(&*db)
                .await
                .unwrap();
        let policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
        assert_eq!(policy.maker_floor_below_leader.as_deref(), Some("0.015"));
        assert_eq!(policy.maker_floor_mode.as_deref(), Some("shadow"));
        let mut legacy: serde_json::Value = serde_json::from_str(&raw).unwrap();
        legacy
            .as_object_mut()
            .unwrap()
            .remove("maker_floor_below_leader");
        legacy.as_object_mut().unwrap().remove("maker_floor_mode");
        let policy: PolicySnapshot = serde_json::from_value(legacy.clone()).unwrap();
        assert!(policy.maker_floor_below_leader.is_none());
        assert_eq!(serde_json::to_value(policy).unwrap(), legacy);
    }

    #[tokio::test]
    async fn replaying_the_same_batch_creates_no_second_intent_and_the_cursor_does_not_regress() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;

        let first = plan_next_batch(&db, 1).await.expect("first planning run");
        let second = plan_next_batch(&db, 1)
            .await
            .expect("second planning run over the same events");

        assert_eq!(first.processed, 1);
        assert_eq!(
            second.processed, 0,
            "no new events past the cursor to replan"
        );

        let intent_count: i64 = sqlx::query("SELECT COUNT(*) FROM copy_intents")
            .fetch_one(&*db)
            .await
            .expect("intent count must be queryable")
            .get(0);
        assert_eq!(intent_count, 1);
    }

    #[tokio::test]
    async fn the_cursor_advances_past_every_processed_event_in_a_batch() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        for _ in 0..3 {
            insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        }

        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");
        assert_eq!(summary.processed, 3);

        let max_event_id: i64 = sqlx::query("SELECT MAX(id) FROM leader_events")
            .fetch_one(&*db)
            .await
            .expect("max id must be queryable")
            .get(0);
        let cursor: i64 =
            sqlx::query("SELECT last_event_id FROM planner_cursor WHERE account_id = 1")
                .fetch_one(&*db)
                .await
                .expect("cursor must be queryable")
                .get(0);
        assert_eq!(
            cursor, max_event_id,
            "the cursor must advance to the last processed event"
        );
    }

    #[tokio::test]
    async fn a_crash_between_intent_insert_and_cursor_advance_leaves_neither_persisted() {
        // Phase 7 required test: "cursor crash injection." `plan_next_batch`
        // wraps the intent insert and the cursor advance for one event in a
        // single transaction (see the loop body above) so a real process
        // crash between the two writes cannot happen -- SQLite rolls back
        // everything an uncommitted transaction did the moment the
        // connection that opened it goes away, which is exactly what
        // dropping a `Transaction` without calling `.commit()` simulates
        // here.
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        let event_id = insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;

        {
            let mut tx = db.begin().await.expect("transaction must open");
            sqlx::query(
                "INSERT INTO copy_intents \
                 (event_id, account_id, leader_id, token_id, side, config_snapshot_json, \
                  config_snapshot_hash, shard_scheme_version, lane_count, shard_id, status) \
                 VALUES (?, 1, 1, '123', 'BUY', '{}', 'hash', 1, 1, 0, 'pending')",
            )
            .bind(event_id)
            .execute(&mut *tx)
            .await
            .expect("intent insert must succeed inside the open transaction");
            sqlx::query(
                "INSERT INTO planner_cursor (account_id, last_event_id) VALUES (1, ?) \
                 ON CONFLICT(account_id) DO UPDATE SET last_event_id = excluded.last_event_id",
            )
            .bind(event_id)
            .execute(&mut *tx)
            .await
            .expect("cursor update must succeed inside the open transaction");
            // No `tx.commit()` -- dropping `tx` here is the crash.
        }

        let intent_count: i64 = sqlx::query("SELECT COUNT(*) FROM copy_intents")
            .fetch_one(&*db)
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            intent_count, 0,
            "the uncommitted intent must not survive the crash"
        );

        let cursor: Option<i64> =
            sqlx::query_scalar("SELECT last_event_id FROM planner_cursor WHERE account_id = 1")
                .fetch_optional(&*db)
                .await
                .unwrap();
        assert_eq!(
            cursor, None,
            "the uncommitted cursor advance must not survive the crash"
        );

        // Recovery: a fresh plan_next_batch call sees the event as still
        // unprocessed (cursor never advanced past it) and processes it
        // exactly once, from scratch -- no manual repair needed.
        seed_policy(&db, 3600, "1").await;
        let summary = plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed after the crash");
        assert_eq!(summary.processed, 1);
        let intent_count: i64 = sqlx::query("SELECT COUNT(*) FROM copy_intents")
            .fetch_one(&*db)
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            intent_count, 1,
            "recovery must produce exactly one intent, not zero or two"
        );
    }

    #[tokio::test]
    async fn refuses_to_start_when_a_non_terminal_intent_was_planned_under_a_different_lane_count()
    {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");

        // The operator changes lane_count while the intent above is still
        // pending -- its stamped shard_id was computed under lane_count=1
        // and no longer means what a lane worker under the new scheme
        // would assume.
        sqlx::query("UPDATE execution_schedule SET lane_count = 4 WHERE id = 1")
            .execute(&*db)
            .await
            .unwrap();

        let result = verify_schedule_compatible_with_pending_work(&db).await;
        assert!(matches!(
            result,
            Err(PlanError::ScheduleChangedWithPendingWork {
                stale_intent_count: 1
            })
        ));
    }

    #[tokio::test]
    async fn allows_starting_once_the_stale_intent_reaches_a_terminal_status() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");

        sqlx::query("UPDATE copy_intents SET status = 'completed'")
            .execute(&*db)
            .await
            .unwrap();
        sqlx::query("UPDATE execution_schedule SET lane_count = 4 WHERE id = 1")
            .execute(&*db)
            .await
            .unwrap();

        verify_schedule_compatible_with_pending_work(&db)
            .await
            .expect("a terminal intent's stale shard stamp is inert, not a hazard");
    }

    #[tokio::test]
    async fn allows_starting_when_the_only_unfinished_looking_intent_is_a_terminal_partial_fill() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");

        // Finalization writes this status once, and nothing claims or resumes
        // it, so its stamped shard can no longer be acted on.
        sqlx::query("UPDATE copy_intents SET status = 'partially_filled'")
            .execute(&*db)
            .await
            .unwrap();
        sqlx::query("UPDATE execution_schedule SET lane_count = 4 WHERE id = 1")
            .execute(&*db)
            .await
            .unwrap();

        verify_schedule_compatible_with_pending_work(&db)
            .await
            .expect("a terminal partial fill's stale shard stamp is inert, not a hazard");
    }

    #[tokio::test]
    async fn allows_starting_when_the_schedule_never_changed() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1)
            .await
            .expect("planning must succeed");

        verify_schedule_compatible_with_pending_work(&db)
            .await
            .expect("an unchanged schedule must never block startup");
    }

    #[tokio::test]
    async fn rest_audit_event_advances_cursor_without_creating_an_intent() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "1").await;
        let audit_event_id = insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;
        sqlx::query("UPDATE leader_events SET realtime_observed = 0 WHERE id = ?")
            .bind(audit_event_id)
            .execute(&*db)
            .await
            .unwrap();
        let realtime_event_id = insert_event(&db, "5", &chrono::Utc::now().to_rfc3339()).await;

        let summary = plan_next_batch(&db, 1).await.unwrap();
        assert_eq!(summary.processed, 2);
        assert_eq!(summary.pending, 1);
        assert_eq!(summary.rejected, 0);
        let audit_intents: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents WHERE event_id = ?")
                .bind(audit_event_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(audit_intents, 0);
        let realtime_intents: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents WHERE event_id = ?")
                .bind(realtime_event_id)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(realtime_intents, 1);
        let cursor: i64 =
            sqlx::query_scalar("SELECT last_event_id FROM planner_cursor WHERE account_id = 1")
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(cursor, realtime_event_id);
    }
    fn tier_json() -> String {
        r#"[{"min_leader_notional_usdc":"10","sizing":{"mode":"fixed_usdc","amount_usdc":"3"}},
            {"min_leader_notional_usdc":"100","sizing":{"mode":"ratio","ratio":"0.1"}},
            {"min_leader_notional_usdc":"1000","sizing":{"mode":"skip"}}]"#
            .into()
    }

    #[tokio::test]
    async fn notional_tiers_choose_by_money_and_freeze_the_effective_buy_policy() {
        for (size, expected_mode) in [("20", "fixed_usdc"), ("200", "ratio")] {
            let db = TestDb::new().await;
            seed_account_and_leader(&db).await;
            seed_policy(&db, 3600, "0").await;
            sqlx::query("UPDATE leader_policy SET buy_notional_tiers_json=?,max_order_shares='10' WHERE leader_id=1").bind(tier_json()).execute(&*db).await.unwrap();
            insert_event(&db, size, &chrono::Utc::now().to_rfc3339()).await;
            assert_eq!(plan_next_batch(&db, 1).await.unwrap().pending, 1);
            let raw: String = sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents")
                .fetch_one(&*db)
                .await
                .unwrap();
            let p: PolicySnapshot = serde_json::from_str(&raw).unwrap();
            let selected = p.selected_buy_tier.unwrap();
            assert_eq!(
                serde_json::to_value(&selected.sizing).unwrap()["mode"],
                expected_mode
            );
            assert_eq!(
                p.size_ratio.as_deref(),
                if expected_mode == "ratio" {
                    Some("0.1")
                } else {
                    None
                }
            );
            assert!(p.max_order_shares.is_none());
            sqlx::query("UPDATE leader_policy SET buy_notional_tiers_json=NULL,size_ratio='0.9' WHERE leader_id=1").execute(&*db).await.unwrap();
            assert_eq!(plan_next_batch(&db, 1).await.unwrap().processed, 0);
            let after: String = sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents")
                .fetch_one(&*db)
                .await
                .unwrap();
            assert_eq!(
                after, raw,
                "live policy changes must not reselect an already-planned tier"
            );
        }
    }

    async fn reason_for(db: &TestDb, event_id: i64) -> (String, Option<String>) {
        sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE event_id = ?")
            .bind(event_id)
            .fetch_one(&**db)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn first_buy_notional_filter_copies_only_a_large_first_buy_per_token() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "0").await;
        sqlx::query("UPDATE leader_policy SET min_first_buy_notional_usdc='1000', max_order_shares='100' WHERE leader_id=1")
            .execute(&*db).await.unwrap();
        let at = |secs: i64| (chrono::Utc::now() - chrono::Duration::seconds(secs)).to_rfc3339();
        // Token 123: the first buy is 999.99 USDC (1999.98 x 0.5), a later
        // 5000 USDC add is not a first buy, so neither is copied.
        let small_first = insert_event(&db, "1999.98", &at(30)).await;
        let big_add = insert_event(&db, "10000", &at(20)).await;
        // Token 456: the first buy is exactly the threshold and is copied.
        let big_first = insert_event(&db, "2000", &at(10)).await;
        sqlx::query("UPDATE leader_events SET token_id='456', condition_id='0xcond2' WHERE id=?")
            .bind(big_first)
            .execute(&*db)
            .await
            .unwrap();
        // A SELL is never filtered by this BUY-only rule.
        let sell = insert_event(&db, "1", &at(5)).await;
        sqlx::query("UPDATE leader_events SET side='SELL' WHERE id=?")
            .bind(sell)
            .execute(&*db)
            .await
            .unwrap();
        plan_next_batch(&db, 1).await.unwrap();

        assert_eq!(
            reason_for(&db, small_first).await,
            (
                "rejected".into(),
                Some("leader first buy notional below policy minimum".into())
            )
        );
        assert_eq!(
            reason_for(&db, big_add).await,
            (
                "rejected".into(),
                Some("leader buy is not the leader's first buy on this token".into())
            )
        );
        assert_eq!(reason_for(&db, big_first).await.0, "pending");
        let sell_reason = reason_for(&db, sell).await.1;
        assert!(
            !sell_reason
                .as_deref()
                .is_some_and(|r| r.contains("first buy")),
            "{sell_reason:?}"
        );
        let raw: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE event_id=?")
                .bind(big_first)
                .fetch_one(&*db)
                .await
                .unwrap();
        assert_eq!(
            serde_json::from_str::<PolicySnapshot>(&raw)
                .unwrap()
                .max_order_shares
                .as_deref(),
            Some("100")
        );
        // Filtered BUYs never take the token's entry slot.
        let locks: Vec<String> =
            sqlx::query_scalar("SELECT token_id FROM market_direction_order_locks")
                .fetch_all(&*db)
                .await
                .unwrap();
        assert_eq!(locks, vec!["456".to_owned()]);
    }

    #[tokio::test]
    async fn first_buy_filter_counts_earlier_same_second_and_audit_only_buys() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "0").await;
        sqlx::query("UPDATE leader_policy SET min_first_buy_notional_usdc='10' WHERE leader_id=1")
            .execute(&*db)
            .await
            .unwrap();
        let same = chrono::Utc::now().to_rfc3339();
        // An audit-only earlier buy is not planned but still makes the next
        // buy a non-first buy; same-second ties break by event id.
        let audit = insert_event(&db, "100", &same).await;
        sqlx::query("UPDATE leader_events SET realtime_observed=0 WHERE id=?")
            .bind(audit)
            .execute(&*db)
            .await
            .unwrap();
        let tie = insert_event(&db, "100", &same).await;
        plan_next_batch(&db, 1).await.unwrap();
        assert_eq!(
            reason_for(&db, tie).await.1.as_deref(),
            Some("leader buy is not the leader's first buy on this token")
        );
        // Disabling the filter restores the previous behaviour for new signals.
        sqlx::query("UPDATE leader_policy SET min_first_buy_notional_usdc=NULL WHERE leader_id=1")
            .execute(&*db)
            .await
            .unwrap();
        let later = insert_event(&db, "1", &chrono::Utc::now().to_rfc3339()).await;
        plan_next_batch(&db, 1).await.unwrap();
        assert_eq!(reason_for(&db, later).await, ("pending".into(), None));
    }

    #[tokio::test]
    async fn skipped_notional_tier_does_not_consume_a_direction_lock() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "0").await;
        sqlx::query("UPDATE leader_policy SET buy_notional_tiers_json=? WHERE leader_id=1")
            .bind(tier_json())
            .execute(&*db)
            .await
            .unwrap();
        insert_event(&db, "19.99", &chrono::Utc::now().to_rfc3339()).await;
        let first = plan_next_batch(&db, 1).await.unwrap();
        assert_eq!(first.rejected, 1);
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM market_direction_order_locks")
            .fetch_one(&*db)
            .await
            .unwrap();
        assert_eq!(count, 0);
        insert_event(&db, "20", &chrono::Utc::now().to_rfc3339()).await;
        assert_eq!(plan_next_batch(&db, 1).await.unwrap().pending, 1);
    }

    #[tokio::test]
    async fn sell_snapshots_keep_the_original_ratio_instead_of_buy_tiers() {
        let db = TestDb::new().await;
        seed_account_and_leader(&db).await;
        seed_policy(&db, 3600, "0").await;
        sqlx::query(
            "UPDATE leader_policy SET buy_notional_tiers_json=?,size_ratio='0.2' WHERE leader_id=1",
        )
        .bind(tier_json())
        .execute(&*db)
        .await
        .unwrap();
        let event = insert_event(&db, "20", &chrono::Utc::now().to_rfc3339()).await;
        sqlx::query("UPDATE leader_events SET side='SELL' WHERE id=?")
            .bind(event)
            .execute(&*db)
            .await
            .unwrap();
        plan_next_batch(&db, 1).await.unwrap();
        let raw: String = sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents")
            .fetch_one(&*db)
            .await
            .unwrap();
        let p: PolicySnapshot = serde_json::from_str(&raw).unwrap();
        assert!(p.selected_buy_tier.is_none());
        assert_eq!(p.size_ratio.as_deref(), Some("0.2"));
    }

    #[cfg(feature = "execute")]
    mod entry_wait_tests {
        use super::*;
        include!("plan_market_wait_tests.rs");
    }
}
