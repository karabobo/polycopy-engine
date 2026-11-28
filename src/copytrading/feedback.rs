//! Transactional execution facts, separate from confirmed position accounting.
//! Callers apply these facts in the same transaction as attempt/funding changes.
//! No network, no second cash balance, no signed payloads in the event journal.
pub(crate) mod confirmed_members;
mod evidence;
pub(crate) use evidence::{has_execution_evidence, verify_gtd_members, verify_settled_quantity};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{SqliteConnection, SqlitePool};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionState {
    Submitting,
    Unknown,
    Accepted,
    Delayed,
    Matched,
    Rejected,
    Closed,
}
impl ExecutionState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Submitting => "submitting",
            Self::Unknown => "unknown",
            Self::Accepted => "accepted",
            Self::Delayed => "delayed",
            Self::Matched => "matched",
            Self::Rejected => "rejected",
            Self::Closed => "closed",
        }
    }
}

/// Cumulative, exact-order evidence. `None` means quantity unavailable, not zero.
#[derive(Debug, Clone, Serialize)]
pub struct Feedback {
    pub execution: ExecutionState,
    pub matched_qty: Option<Decimal>,
    pub confirmed_qty: Option<Decimal>,
    pub principal: Option<Decimal>,
}
impl Feedback {
    pub fn state(execution: ExecutionState) -> Self {
        Self {
            execution,
            matched_qty: None,
            confirmed_qty: None,
            principal: None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct ExecutionSnapshot {
    pub execution_state: String,
    pub settlement_state: String,
    pub matched_qty: Option<String>,
    pub confirmed_qty: String,
    pub source: String,
}

pub async fn snapshot(
    pool: &SqlitePool,
    attempt_id: i64,
) -> Result<Option<ExecutionSnapshot>, String> {
    sqlx::query_as("SELECT execution_state,settlement_state,matched_qty,confirmed_qty,source FROM order_execution_state WHERE attempt_id=?")
        .bind(attempt_id).fetch_optional(pool).await.map_err(|e| e.to_string())
}

/// Append and project atomically in the caller's transaction. Duplicate evidence
/// is harmless. Confirmation contradicting a known terminal match is rejected;
/// it must not silently release that obligation or erase a confirmed fill.
pub(crate) fn record_with_conn<'a>(
    conn: &'a mut SqliteConnection,
    intent_id: i64,
    attempt_id: i64,
    source: &'a str,
    feedback: Feedback,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
    Box::pin(async move {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM order_attempts WHERE id=? AND intent_id=?)",
        )
        .bind(attempt_id)
        .bind(intent_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| e.to_string())?;
        if !exists {
            return Err("feedback attempt does not belong to intent".into());
        }
        if [
            feedback.matched_qty,
            feedback.confirmed_qty,
            feedback.principal,
        ]
        .into_iter()
        .flatten()
        .any(|n| n < Decimal::ZERO)
        {
            return Err("negative execution feedback quantity".into());
        }
        let old: Option<ExecutionSnapshot> = sqlx::query_as("SELECT execution_state,settlement_state,matched_qty,confirmed_qty,source FROM order_execution_state WHERE attempt_id=?")
        .bind(attempt_id).fetch_optional(&mut *conn).await.map_err(|e|e.to_string())?;
        let parse = |s: &str| {
            s.parse::<Decimal>()
                .map_err(|_| "invalid execution feedback decimal".to_owned())
        };
        let old_confirmed = old
            .as_ref()
            .map(|s| parse(&s.confirmed_qty))
            .transpose()?
            .unwrap_or_default();
        let old_matched = old
            .as_ref()
            .and_then(|s| s.matched_qty.as_deref())
            .map(parse)
            .transpose()?;
        if feedback.confirmed_qty.is_some_and(|n| n < old_confirmed)
            || (feedback.execution == ExecutionState::Closed
                && feedback
                    .confirmed_qty
                    .zip(old_matched)
                    .is_some_and(|(a, b)| a < b))
            || (feedback.execution == ExecutionState::Rejected
                && (old_matched.is_some_and(|n| n > Decimal::ZERO)
                    || old_confirmed > Decimal::ZERO
                    || old.as_ref().is_some_and(|s| s.execution_state == "matched")))
        {
            return Err("execution feedback contradicts recorded fill; reconcile required".into());
        }
        if old
            .as_ref()
            .is_some_and(|s| s.execution_state == "rejected")
            && feedback.matched_qty.is_some_and(|n| n > Decimal::ZERO)
            || old
                .as_ref()
                .is_some_and(|s| s.settlement_state == "confirmed")
                && feedback.confirmed_qty.is_none()
                && feedback.matched_qty.is_some_and(|n| n > old_confirmed)
        {
            return Err(
                "late execution feedback contradicts terminal accounting; reconcile required"
                    .into(),
            );
        }
        // Later execution-only deliveries cannot undo settled facts. Per-member
        // failure/retry evidence is maintained by the user-feedback projection.
        let stale = old
            .as_ref()
            .is_some_and(|s| s.settlement_state == "confirmed" || s.execution_state == "rejected")
            && feedback.confirmed_qty.is_none();
        let matched = match (old_matched, feedback.matched_qty) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        let confirmed = feedback.confirmed_qty.unwrap_or(old_confirmed);
        let state = feedback.execution.as_str();
        let settlement =
            if feedback.confirmed_qty.is_some() && feedback.execution == ExecutionState::Closed {
                "confirmed"
            } else if feedback.execution == ExecutionState::Rejected {
                "none"
            } else {
                "pending"
            };
        let canonical = Feedback {
            execution: feedback.execution,
            matched_qty: feedback.matched_qty.map(|n| n.normalize()),
            confirmed_qty: feedback.confirmed_qty.map(|n| n.normalize()),
            principal: feedback.principal.map(|n| n.normalize()),
        };
        let payload = serde_json::to_string(&canonical).map_err(|e| e.to_string())?;
        let key = payload.clone();
        let inserted = sqlx::query("INSERT INTO order_feedback_events(attempt_id,event_key,payload_json,source,applied_at) VALUES(?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now')) ON CONFLICT(attempt_id,event_key) DO NOTHING")
        .bind(attempt_id).bind(key).bind(payload).bind(source).execute(&mut *conn).await.map_err(|e|e.to_string())?;
        if inserted.rows_affected() == 0 {
            return Ok(());
        }
        if !stale {
            // Preserve a known match across delayed/accepted/unknown observations.
            let state = if feedback.confirmed_qty.is_none()
                && (matched.is_some_and(|n| n > Decimal::ZERO)
                    || old.as_ref().is_some_and(|s| s.execution_state == "matched"))
            {
                "matched"
            } else {
                state
            };
            sqlx::query("INSERT INTO order_execution_state(attempt_id,execution_state,settlement_state,matched_qty,confirmed_qty,source,updated_at) VALUES(?,?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now')) ON CONFLICT(attempt_id) DO UPDATE SET execution_state=excluded.execution_state,settlement_state=excluded.settlement_state,matched_qty=excluded.matched_qty,confirmed_qty=excluded.confirmed_qty,source=excluded.source,updated_at=excluded.updated_at")
            .bind(attempt_id).bind(state).bind(settlement).bind(matched.map(|n|n.normalize().to_string()))
            .bind(confirmed.normalize().to_string()).bind(source).execute(&mut *conn).await.map_err(|e|e.to_string())?;
        }
        Ok(())
    })
}
