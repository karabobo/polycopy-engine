use super::*;

/// A submit marker that also honours the shared admission gate.
///
/// The gate is checked here, at the last step before the venue boundary, and
/// not only where the runner decided to dispatch. An order that has been
/// waiting on a token lock, a same-market lock or a collateral read has been
/// past the runner's decision point for an unbounded time; the only place that
/// still knows whether it may cross the boundary is here.
pub struct PersistentSubmitMarker<'a> {
    pub config: &'a PersistentRuntimeConfig,
    /// `None` only where there is no supervisor to report to (unit tests and
    /// operator tools that drive one deterministic submission).
    pub gate: Option<Arc<SupervisorGate>>,
}

/// Owned form of [`PersistentSubmitMarker`].
///
/// A lane task outlives the stack frame that started it, so the production
/// runner cannot borrow the runtime config out of `main`. Holding the same
/// validated values keeps the submit gate identical -- this is a lifetime
/// change only, never a second configuration source.
pub struct OwnedPersistentSubmitMarker {
    pub config: PersistentRuntimeConfig,
    pub gate: Option<Arc<SupervisorGate>>,
}

/// Refuses a submission whose supervisor has closed admission.
///
/// This is deliberately not an error the runner treats as a fault: nothing
/// crossed the network boundary and no budget reservation was taken, so the
/// attempt closes out and the intent stays runnable for the next cycle.
pub(super) fn admission_is_closed(gate: Option<&Arc<SupervisorGate>>) -> bool {
    gate.is_some_and(|gate| !gate.admission_is_open())
}

impl SubmitAttemptMarker for OwnedPersistentSubmitMarker {
    fn allows_repricing(&self) -> bool { !admission_is_closed(self.gate.as_ref()) }

    fn mark_submitting<'a>(
        &'a self,
        pool: &'a SqlitePool,
        intent_id: i64,
        attempt_id: i64,
        now: DateTime<Utc>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), OrchestrateError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if admission_is_closed(self.gate.as_ref()) {
                return Err(OrchestrateError::Persistent(PersistentError::AdmissionClosed));
            }
            reserve_budget_and_mark_submitting(pool, &self.config, intent_id, attempt_id, now)
                .await
                .map_err(|error| match error {
                    PersistentError::BudgetExceeded { requested, .. }
                        if requested > self.config.max_order_notional =>
                    {
                        OrchestrateError::Persistent(PersistentError::OrderNotionalExceeded {
                            requested,
                            cap: self.config.max_order_notional,
                        })
                    }
                    error => OrchestrateError::Persistent(error),
                })
        })
    }
}

impl SubmitAttemptMarker for PersistentSubmitMarker<'_> {
    fn allows_repricing(&self) -> bool { !admission_is_closed(self.gate.as_ref()) }

    fn mark_submitting<'a>(
        &'a self,
        pool: &'a SqlitePool,
        intent_id: i64,
        attempt_id: i64,
        now: DateTime<Utc>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), OrchestrateError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if admission_is_closed(self.gate.as_ref()) {
                return Err(OrchestrateError::Persistent(PersistentError::AdmissionClosed));
            }
            reserve_budget_and_mark_submitting(pool, self.config, intent_id, attempt_id, now)
                .await
                .map_err(|error| match error {
                    PersistentError::BudgetExceeded { requested, .. }
                        if requested > self.config.max_order_notional =>
                    {
                        OrchestrateError::Persistent(PersistentError::OrderNotionalExceeded {
                            requested,
                            cap: self.config.max_order_notional,
                        })
                    }
                    error => OrchestrateError::Persistent(error),
                })
        })
    }
}

pub async fn rolling_reserved_total(
    pool: &SqlitePool,
    account_id: i64,
    window: Duration,
    now: DateTime<Utc>,
) -> Result<Decimal, PersistentError> {
    let cutoff = now - chrono::Duration::seconds(window.as_secs() as i64);
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT amount_usdc FROM persistent_budget_reservations \
         WHERE account_id = ? AND state = 'reserved' AND reserved_at >= ?",
    )
    .bind(account_id)
    .bind(cutoff.to_rfc3339_opts(SecondsFormat::Millis, true))
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let mut total = Decimal::ZERO;
    for row in rows {
        let amount = row
            .parse::<Decimal>()
            .map_err(|_| PersistentError::MalformedBudgetState)?;
        // A finalized zero-fill FAK retains its audit row with zero actual spend.
        if amount < Decimal::ZERO {
            return Err(PersistentError::MalformedBudgetState);
        }
        total += amount;
    }
    Ok(total)
}

pub async fn reserve_budget_and_mark_submitting(
    pool: &SqlitePool,
    config: &PersistentRuntimeConfig,
    intent_id: i64,
    attempt_id: i64,
    now: DateTime<Utc>,
) -> Result<(), PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let result: Result<(), PersistentError> = async {
        let row: (i64, Option<String>, Option<String>, String, i64, String) = sqlx::query_as(
            "SELECT account_id, decision_deadline_at, planned_notional_usdc, status, leader_id, \
             side FROM copy_intents WHERE id = ?",
        )
        .bind(intent_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if row.0 != config.account_id {
            return Err(PersistentError::ConfigMismatch);
        }
        let fuse_open: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM persistent_execution_fuse WHERE account_id = ?)",
        )
        .bind(config.account_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if fuse_open != 0 {
            return Err(PersistentError::FuseOpen);
        }
        if !crate::copytrading::orchestrate::continuation::deadline_open(&mut conn, intent_id, now)
            .await.map_err(PersistentError::Database)? {
            if row.1.as_deref().and_then(|v|DateTime::parse_from_rfc3339(v).ok()).is_some_and(|d|now>d) {
                sqlx::query("UPDATE copy_intents SET status='cancelled',rejection_reason='decision deadline expired',updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
                    .bind(intent_id).execute(&mut *conn).await.map_err(db_err)?;
            }
            return Err(PersistentError::DecisionExpired);
        }
        if row.3 != "in_progress" {
            return Err(PersistentError::InvalidAttemptTransition);
        }
        let fee: Option<String> = sqlx::query_scalar("SELECT planned_fee_usdc FROM copy_intents WHERE id = ?")
            .bind(intent_id).fetch_one(&mut *conn).await.map_err(db_err)?;
        let fee: Decimal = fee.as_deref().unwrap_or("0").parse().map_err(|_| PersistentError::MalformedBudgetState)?;
        let principal = row
            .2
            .ok_or(PersistentError::MalformedBudgetState)?
            .parse::<Decimal>()
            .map_err(|_| PersistentError::MalformedBudgetState)?;
        let amount = principal + fee;
        // The per-order ceiling bounds how much new exposure one signal may
        // open, so it applies to buys only. A sell closes a position that
        // already exists: it cannot lose more than is already at risk, and
        // its notional is not something configuration controls -- it is the
        // lot times whatever the outcome is now worth. Holding a sell to the
        // buy ceiling therefore fails on exactly the positions that did well.
        // It did: a 5 USDC buy of 11.36 shares at 0.50 became an 8.52 USDC
        // exit at 0.75, tripped this check, and stopped copying for all seven
        // Leaders -- the better the trade, the surer the halt. The sell stays
        // bounded where it should be, by the tracked lot and the strict venue
        // balance in execute.rs's sizing.
        let closes_a_position = row.5 == "SELL";
        if principal <= Decimal::ZERO || (!closes_a_position && principal > config.max_order_notional) {
            return Err(PersistentError::BudgetExceeded {
                used: Decimal::ZERO,
                requested: principal,
                cap: config.max_order_notional,
            });
        }

        let leader_id = row.4;
        // A Leader with no budget of its own is bound only by the account
        // ceiling, which is how every Leader behaved before this existed.
        let leader_budget: Option<(Option<String>, Option<i64>)> = sqlx::query_as(
            "SELECT rolling_budget_usdc, budget_window_seconds \
             FROM leader_policy WHERE leader_id = ?",
        )
        .bind(leader_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        if let Some((Some(budget_text), window_seconds)) = leader_budget {
            let leader_cap = budget_text
                .parse::<Decimal>()
                .map_err(|_| PersistentError::MalformedBudgetState)?;
            if leader_cap <= Decimal::ZERO {
                return Err(PersistentError::MalformedBudgetState);
            }
            let leader_window = window_seconds
                .filter(|seconds| *seconds > 0)
                .map(|seconds| seconds as u64)
                .unwrap_or_else(|| config.budget_window.as_secs());
            let leader_cutoff = now - chrono::Duration::seconds(leader_window as i64);
            let leader_rows: Vec<String> = sqlx::query_scalar(
                "SELECT amount_usdc FROM persistent_budget_reservations \
                 WHERE leader_id = ? AND state = 'reserved' AND reserved_at >= ?",
            )
            .bind(leader_id)
            .bind(leader_cutoff.to_rfc3339_opts(SecondsFormat::Millis, true))
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            let mut leader_used = Decimal::ZERO;
            for entry in leader_rows {
                let existing = entry
                    .parse::<Decimal>()
                    .map_err(|_| PersistentError::MalformedBudgetState)?;
                if existing < Decimal::ZERO {
                    return Err(PersistentError::MalformedBudgetState);
                }
                leader_used += existing;
            }
            if leader_used + amount > leader_cap {
                return Err(PersistentError::LeaderBudgetExhausted {
                    leader_id,
                    used: leader_used,
                    requested: amount,
                    cap: leader_cap,
                });
            }
        }

        let cutoff = now - chrono::Duration::seconds(config.budget_window.as_secs() as i64);
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT amount_usdc FROM persistent_budget_reservations \
             WHERE account_id = ? AND state = 'reserved' AND reserved_at >= ?",
        )
        .bind(config.account_id)
        .bind(cutoff.to_rfc3339_opts(SecondsFormat::Millis, true))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut used = Decimal::ZERO;
        for row in rows {
            let existing = row
                .parse::<Decimal>()
                .map_err(|_| PersistentError::MalformedBudgetState)?;
            if existing < Decimal::ZERO {
                return Err(PersistentError::MalformedBudgetState);
            }
            used += existing;
        }
        if used + amount > config.rolling_budget {
            // The ceiling itself stays exact: nothing past it has been
            // reserved and nothing has crossed the venue boundary. The
            // reaction (skip this signal, keep running) is the orchestrator's
            // job -- see submit_prepared's intercept arm in orchestrate/mod.rs.
            // Hitting this is the limit doing its job, not a fault.
            return Err(PersistentError::AccountBudgetExhausted {
                used,
                requested: amount,
                cap: config.rolling_budget,
            });
        }

        // Recheck the live lease after the write lock and budget reads;
        // the caller timestamp may predate a contended lock.
        crate::copytrading::venue_cash_cache::ensure_submit_with_conn(&mut conn,intent_id).await
            .map_err(|message| if message == crate::copytrading::shared_funding::ADMISSION_CLOSED { PersistentError::AdmissionClosed } else { PersistentError::Database(message) })?;
        crate::copytrading::shared_funding::mark_submitting_with_conn(&mut conn,intent_id,attempt_id,Utc::now().timestamp_millis())
            .await.map_err(|message|if message==crate::copytrading::shared_funding::ADMISSION_CLOSED {PersistentError::AdmissionClosed} else {PersistentError::Database(message)})?;
        let update = sqlx::query(
            "UPDATE order_attempts SET status = 'submitting', submission_started_at = ?, \
             updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
             WHERE id = ? AND intent_id = ? AND status = 'prepared'",
        )
        .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
        .bind(attempt_id)
        .bind(intent_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if update.rows_affected() != 1 {
            return Err(PersistentError::InvalidAttemptTransition);
        }
        sqlx::query(
            "INSERT INTO persistent_budget_reservations \
             (order_attempt_id, account_id, leader_id, amount_usdc, reserved_at, state) \
             VALUES (?, ?, ?, ?, ?, 'reserved')",
        )
        .bind(attempt_id)
        .bind(config.account_id)
        .bind(leader_id)
        .bind(amount.to_string())
        .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }
    .await;

    match &result {
        Ok(()) => {
            let commit_result = sqlx::query("COMMIT").execute(&mut *conn).await;
            if let Err(commit_error) = commit_result {
                // P2-1: COMMIT itself failed (rare -- e.g. I/O error
                // mid-flush). Best-effort ROLLBACK so the pooled
                // connection is never handed back with an open BEGIN
                // IMMEDIATE transaction. The original commit error is
                // what the caller wants.
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Err(db_err(commit_error));
            }
        }
        Err(PersistentError::DecisionExpired) => {
            let commit_result = sqlx::query("COMMIT").execute(&mut *conn).await;
            if let Err(commit_error) = commit_result {
                // P2-1: same leak guard as the Ok arm -- the expired-
                // decision path intentionally commits (it persists the
                // expired state), but a failed commit must still unwind
                // the connection instead of leaking the transaction.
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Err(db_err(commit_error));
            }
        }
        Err(_) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        }
    }
    result
}

pub async fn release_pre_boundary_failure(
    pool: &SqlitePool,
    attempt_id: i64,
    reason: &str,
) -> Result<(), PersistentError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    release_pre_boundary_failure_with_conn(&mut conn, attempt_id, reason).await
}

/// Transaction-aware variant of [`release_pre_boundary_failure`]. Used by
/// the orchestrator's `Local` arm so the rolling-budget release and the
/// `local_submission_failure` reconciliation case open atomically in a
/// single SQLite transaction -- otherwise a crash between the two writes
/// could leave a freed reservation with no audit case (or vice versa),
/// violating AGENTS.md's "atomic" invariant for receipt accounting,
/// reservation release, and intent finalization.
pub async fn release_pre_boundary_failure_with_conn(
    conn: &mut sqlx::SqliteConnection,
    attempt_id: i64,
    reason: &str,
) -> Result<(), PersistentError> {
    let reason = non_empty(reason, "reason")?;
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    sqlx::query(
        "UPDATE persistent_budget_reservations \
         SET state = 'released_pre_boundary', release_reason = ?, released_at = ? \
         WHERE order_attempt_id = ? AND state = 'reserved'",
    )
    .bind(reason)
    .bind(now)
    .bind(attempt_id)
    .execute(&mut *conn)
    .await
    .map(|_| ())
    .map_err(db_err)
}

/// Releases a rolling-budget reservation only for an attempt with a durable,
/// definitive venue rejection. It is intentionally unavailable for uncertain
/// or merely prepared attempts, which could still require reconciliation.
pub async fn release_definitive_rejection(
    pool: &SqlitePool,
    account_id: i64,
    attempt_id: i64,
) -> Result<(), PersistentError> {
    let definitive: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ? AND oa.status = 'rejected' \
           AND oa.submission_started_at IS NOT NULL \
           AND oa.failure_detail IS NOT NULL AND trim(oa.failure_detail) <> '')",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_one(pool)
    .await
    .map_err(db_err)?;
    if definitive == 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    release_pre_boundary_failure(
        pool,
        attempt_id,
        "operator verified definitive venue rejection",
    )
    .await
}
