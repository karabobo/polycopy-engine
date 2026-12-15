//! Poll accepted FAKs; proved zero-fill records a durable GTD continuation.
use super::*;
use std::str::FromStr;

const SETTLEMENT_WAIT: chrono::Duration = chrono::Duration::minutes(45);

pub(crate) enum AcceptedFetch {
    Fak(FakFetch),
    Gtd(GtdStatusFetch),
}

pub(crate) struct FakFetch {
    pub intent_id: i64,
    pub attempt_id: i64,
    pub observation: Result<Option<OrderReceipt>, String>,
}

pub(crate) async fn fetch_any<E: CopyExecution>(
    pool: &SqlitePool,
    execution: &E,
    intent_id: i64,
) -> Result<Option<AcceptedFetch>, OrchestrateError> {
    if let Some(fetched) = fetch(pool, execution, intent_id).await? {
        return Ok(Some(AcceptedFetch::Fak(fetched)));
    }
    Ok(fetch_accepted_gtd_status(pool, execution, intent_id)
        .await?
        .map(AcceptedFetch::Gtd))
}

pub(super) fn poll_is_due(submitted: Option<&str>, last: Option<&str>, now: DateTime<Utc>) -> bool {
    let submitted = submitted.and_then(|s| DateTime::parse_from_rfc3339(s).ok());
    let last = last.and_then(|s| DateTime::parse_from_rfc3339(s).ok());
    !submitted.is_some_and(|s| now.signed_duration_since(s) >= chrono::Duration::minutes(30))
        || !last.is_some_and(|s| {
            now >= s && now.signed_duration_since(s) < chrono::Duration::seconds(60)
        })
}

pub(crate) async fn fetch<E: CopyExecution>(
    pool: &SqlitePool,
    execution: &E,
    intent_id: i64,
) -> Result<Option<FakFetch>, OrchestrateError> {
    let Some(attempt) = load_latest_attempt(pool, intent_id).await? else {
        return Ok(None);
    };
    if attempt.status != "accepted" || attempt.envelope.order_type != "FAK" {
        return Ok(None);
    }
    let (submitted, last): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT submission_started_at,last_polled_at FROM order_attempts WHERE id=?",
    )
    .bind(attempt.id)
    .fetch_one(pool)
    .await
    .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    let now = Utc::now();
    if !poll_is_due(submitted.as_deref(), last.as_deref(), now) {
        return Ok(None);
    }
    let submitted = submitted
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|s| s.with_timezone(&Utc));
    // Authenticated user-channel terminal first: it needs no venue request.
    if let Some(receipt) =
        super::super::feedback::confirmed_members::fak_ws_terminal(pool, attempt.id)
            .await
            .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?
    {
        return Ok(Some(FakFetch {
            intent_id,
            attempt_id: attempt.id,
            observation: Ok(Some(receipt)),
        }));
    }
    // EXEC-26: an authenticated CANCELLATION with no trade lets the complete
    // history decide a zero seconds after it, not 30 minutes after submit.
    let zero_from =
        super::super::feedback::confirmed_members::fak_cancellation_zero_from(pool, attempt.id)
            .await
            .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e)))?;
    let observation = match submitted {
        Some(started) if started <= now => tokio::time::timeout(
            std::time::Duration::from_secs(5),
            recover_delayed_fak_with_retry(execution, &attempt.envelope, started, now, zero_from),
        )
        .await
        .unwrap_or_else(|_| Err("delayed FAK query timed out".into())),
        _ => Err("invalid delayed FAK submission time".into()),
    };
    Ok(Some(FakFetch {
        intent_id,
        attempt_id: attempt.id,
        observation,
    }))
}

/// Read-only strict delayed-FAK recovery with the bounded retry budget. It
/// never submits or writes; the last error is returned once the budget is
/// exhausted.
async fn recover_delayed_fak_with_retry<E: CopyExecution>(
    execution: &E,
    envelope: &PreparedOrderEnvelope,
    submitted: DateTime<Utc>,
    now: DateTime<Utc>,
    zero_from: Option<DateTime<Utc>>,
) -> Result<Option<OrderReceipt>, String> {
    let mut attempts = 0usize;
    loop {
        match execution
            .recover_delayed_fak(envelope, submitted, now, zero_from)
            .await
        {
            Ok(value) => return Ok(value),
            Err(error) => match crate::copytrading::query_retry::retry_delay(attempts) {
                Some(delay) => {
                    attempts += 1;
                    tokio::time::sleep(delay).await;
                }
                None => return Err(error),
            },
        }
    }
}

pub(crate) async fn apply(
    pool: &SqlitePool,
    fetched: FakFetch,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    // Another intent's open case isolates this token. This read-only poll
    // waits; it neither applies evidence nor latches the account fuse.
    if token_has_open_reconciliation_lock(pool, fetched.intent_id).await? {
        return Ok(OrchestrateOutcome::Resting);
    }
    let Some(attempt) = load_latest_attempt(pool, fetched.intent_id).await? else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };
    if attempt.id != fetched.attempt_id
        || attempt.status != "accepted"
        || attempt.envelope.order_type != "FAK"
    {
        return Ok(OrchestrateOutcome::NotClaimed);
    }
    let (status, submitted): (String, Option<String>) = sqlx::query_as(
        "SELECT ci.status, oa.submission_started_at FROM copy_intents ci JOIN order_attempts oa ON oa.intent_id=ci.id WHERE oa.id=?")
        .bind(attempt.id).fetch_one(pool).await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    if status != "in_progress" {
        return Ok(OrchestrateOutcome::NotClaimed);
    }
    sqlx::query("UPDATE order_attempts SET last_polled_at=? WHERE id=?")
        .bind(now.to_rfc3339())
        .bind(attempt.id)
        .execute(pool)
        .await
        .map_err(|e| OrchestrateError::Execute(ExecuteError::Database(e.to_string())))?;
    if let Ok(Some(receipt)) = fetched.observation {
        match continuation::record_zero(pool, fetched.intent_id, attempt.id, &receipt, now).await {
            Ok(Some(outcome)) => {
                resolve_isolation(pool, attempt.id).await?;
                return Ok(outcome);
            }
            Err(ExecuteError::SettlementPending) => {
                return settlement_wait(
                    pool,
                    fetched.intent_id,
                    attempt.id,
                    submitted.as_deref(),
                    now,
                )
                .await
            }
            Ok(None) => {}
            Err(error) => return Err(error.into()),
        }
        match finalize_receipt(pool, fetched.intent_id, attempt.id, &receipt).await {
            Err(ExecuteError::SettlementPending) => {
                return settlement_wait(
                    pool,
                    fetched.intent_id,
                    attempt.id,
                    submitted.as_deref(),
                    now,
                )
                .await
            }
            result => result?,
        }
        resolve_isolation(pool, attempt.id).await?;
        return Ok(OrchestrateOutcome::Filled {
            filled_qty: receipt.filled_qty(),
        });
    }
    settlement_wait(
        pool,
        fetched.intent_id,
        attempt.id,
        submitted.as_deref(),
        now,
    )
    .await
}

async fn settlement_wait(
    pool: &SqlitePool,
    intent: i64,
    attempt: i64,
    submitted: Option<&str>,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let within_wait = submitted
        .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
        .is_some_and(|started| {
            now >= started && now.signed_duration_since(started) < SETTLEMENT_WAIT
        });
    if within_wait {
        return Ok(OrchestrateOutcome::Resting);
    }
    // No venue terminal yet. Isolate only this account/token: the open case
    // blocks new work on the token and stays visible, while this intent keeps
    // its reservation, confirmed accounting and its own polling. The account
    // keeps trading other markets; the case resolves itself when terminal
    // venue evidence arrives. Never infer zero fill from 404 or a timer.
    isolate_token(pool, intent, attempt, ISOLATION_DETAIL).await?;
    Ok(OrchestrateOutcome::Resting)
}

/// FAK isolation case identity. Startup/resume exemption comes from the
/// `auto_recoverable` flag set by `isolate_token`, not from this text.
pub(crate) const ISOLATION_CASE: &str = "unknown_submission";
pub(crate) const ISOLATION_DETAIL: &str =
    "accepted FAK has no venue terminal evidence after settlement wait; token isolated";

/// What [`resolve_isolated_fak`] found and, with `apply`, did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IsolatedFakResolution {
    pub intent_id: i64,
    /// Confirmed shares in the exact-order history (equal to the WS members).
    pub filled_qty: Decimal,
    pub history_trades: usize,
    /// `None` on a dry run.
    pub outcome: Option<OrchestrateOutcome>,
}

/// Operator close of one isolated accepted FAK (EVIDENCE-02). A FAK cannot
/// rest, so once the settlement wait is over the authenticated account's
/// complete, unfiltered trade history for the exact order hash is its final
/// fill. That confirmed history must equal the durable WS members trade by
/// trade (none for a zero fill); any maker reference, unconfirmed, mismatched
/// or out-of-limit trade refuses. The resulting receipt goes through the same
/// [`apply`] path as a WS terminal: zero fill schedules the original GTD continuation, a fill finalizes, and the isolation case
/// resolves. No order, cancellation or chain read is made. Without `apply`
/// nothing is written.
pub async fn resolve_isolated_fak<R>(
    pool: &SqlitePool,
    reader: &R,
    account_id: i64,
    attempt_id: i64,
    now: DateTime<Utc>,
    apply_changes: bool,
) -> Result<IsolatedFakResolution, String>
where
    R: crate::venue::intl_clob::StrictTradeHistoryReader + ?Sized,
{
    use crate::venue::intl_clob::{AccountTradeRole, AccountTradeSide, AccountTradeStatus};
    type IsolatedRow = (i64, String, Option<String>, Option<String>, String);
    let row: Option<IsolatedRow> = sqlx::query_as(
        "SELECT oa.intent_id, oa.envelope_json, oa.submission_started_at, oa.venue_order_id, ci.status \
         FROM order_attempts oa JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ? AND oa.status = 'accepted'",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())?;
    let (intent_id, raw, submitted, venue_order_id, intent_status) =
        row.ok_or("no accepted attempt with this id for this account")?;
    let envelope: PreparedOrderEnvelope =
        serde_json::from_str(&raw).map_err(|_| "invalid attempt envelope")?;
    if envelope.order_type != "FAK" || intent_status != "in_progress" {
        return Err("attempt is not an in-progress accepted FAK".into());
    }
    let order_id = envelope.expected_taker_order_id.clone();
    if order_id.trim().is_empty() || venue_order_id.as_deref() != Some(order_id.as_str()) {
        return Err("attempt has no venue order id equal to its signed order hash".into());
    }
    let latest = load_latest_attempt(pool, intent_id)
        .await
        .map_err(|e| e.to_string())?;
    if latest.map(|a| a.id) != Some(attempt_id) {
        return Err("attempt is not the intent's latest attempt".into());
    }
    let isolated: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM reconciliation_cases WHERE order_attempt_id = ? \
         AND intent_id = ? AND case_type = ? AND detail = ? AND resolved_at IS NULL)",
    )
    .bind(attempt_id)
    .bind(intent_id)
    .bind(ISOLATION_CASE)
    .bind(ISOLATION_DETAIL)
    .fetch_one(pool)
    .await
    .map_err(|e| e.to_string())?;
    if !isolated {
        return Err("attempt has no open FAK token-isolation case".into());
    }
    let started = submitted
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|s| s.with_timezone(&Utc))
        .ok_or("attempt has no valid submission time")?;
    if started > now || now.signed_duration_since(started) < SETTLEMENT_WAIT {
        return Err("the FAK settlement wait has not elapsed".into());
    }
    let token = crate::venue::intl_clob::OutcomeTokenId::from_str(&envelope.token_id)
        .map_err(|_| "invalid envelope token id")?;
    let after = started
        - chrono::Duration::seconds(
            crate::copytrading::reconcile::TRADE_HISTORY_TIMESTAMP_SKEW_SECONDS,
        );
    let trades = reader
        .trades_between_unfiltered(&token, after, now)
        .await
        .map_err(|e| format!("strict unfiltered trade history failed: {e}"))?;
    let side = match envelope.side.as_str() {
        "BUY" => AccountTradeSide::Buy,
        "SELL" => AccountTradeSide::Sell,
        _ => return Err("invalid envelope side".into()),
    };
    let limit = Decimal::from_str(&envelope.price).map_err(|_| "invalid envelope price")?;
    let mut members: Vec<(String, Decimal, Decimal)> = Vec::new();
    for trade in &trades {
        if trade.maker_orders.iter().any(|m| m.order_id == order_id) {
            return Err(format!(
                "trade {} lists this FAK as a maker order; refusing",
                trade.trade_id
            ));
        }
        if trade.taker_order_id != order_id {
            continue;
        }
        let within_limit = match side {
            AccountTradeSide::Buy => trade.price <= limit,
            _ => trade.price >= limit,
        };
        if trade.token_id.to_string() != envelope.token_id
            || trade.side != side
            || trade.role != AccountTradeRole::Taker
            || trade.status != AccountTradeStatus::Confirmed
            || trade.match_time < after
            || trade.match_time > now
            || !within_limit
            || trade.size <= Decimal::ZERO
        {
            return Err(format!(
                "trade {} for this order is not a confirmed in-limit taker fill of this token; refusing",
                trade.trade_id
            ));
        }
        let member = (trade.trade_id.clone(), trade.price, trade.size);
        match members.iter().find(|m| m.0 == member.0) {
            Some(seen) if *seen != member => {
                return Err(format!("conflicting duplicate trade {}", member.0))
            }
            Some(_) => {}
            None => members.push(member),
        }
    }
    let receipt = super::super::feedback::confirmed_members::fak_history_terminal(pool, attempt_id, &members)
        .await?
        .ok_or(
            "authenticated confirmed history does not match the durable WS members for this order; refusing",
        )?;
    let filled_qty = members.iter().map(|m| m.2).sum();
    let mut resolution = IsolatedFakResolution {
        intent_id,
        filled_qty,
        history_trades: members.len(),
        outcome: None,
    };
    if !apply_changes {
        return Ok(resolution);
    }
    let outcome = apply(
        pool,
        FakFetch {
            intent_id,
            attempt_id,
            observation: Ok(Some(receipt)),
        },
        now,
    )
    .await
    .map_err(|e| e.to_string())?;
    let open: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM reconciliation_cases WHERE order_attempt_id = ? \
         AND case_type = ? AND detail = ? AND resolved_at IS NULL)",
    )
    .bind(attempt_id)
    .bind(ISOLATION_CASE)
    .bind(ISOLATION_DETAIL)
    .fetch_one(pool)
    .await
    .map_err(|e| e.to_string())?;
    if open {
        return Err(format!(
            "evidence was applied but the attempt is still open ({outcome:?}); nothing was closed"
        ));
    }
    sqlx::query(
        "UPDATE reconciliation_cases SET resolution = ? WHERE order_attempt_id = ? \
         AND case_type = ? AND detail = ? AND resolution = 'venue terminal evidence applied'",
    )
    .bind(format!(
        "operator: authenticated trade history for the exact order equals the durable WS members ({} trades, {} shares)",
        members.len(),
        filled_qty
    ))
    .bind(attempt_id)
    .bind(ISOLATION_CASE)
    .bind(ISOLATION_DETAIL)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    resolution.outcome = Some(outcome);
    Ok(resolution)
}
