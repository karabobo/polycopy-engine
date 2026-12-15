//! Read-only summary of every independent gate that can close new-order
//! admission (audit item A5).
//!
//! The gates stay separate at runtime on purpose: each has its own close and
//! reopen rule (a feed reconnect clears only feed admission, a latched breaker
//! needs an operator decision, shared funding needs a verified reconciliation,
//! the venue cash cache expires on a timer). What was missing is one place an
//! operator can look to answer "which gate is holding admission closed right
//! now, and why".
//!
//! This module only reads. It never renews a lease, never clears a gate and
//! never touches the engine lock.
//!
//! ## What an out-of-process reader can and cannot see
//!
//! The shared-funding health lease and the venue cash cache both record the
//! synthetic session id of the process that wrote them. From an operator
//! command or the panel that session belongs to the trading process, not to
//! us, so comparing it against our own [`process_session`] would always
//! mismatch. The summary therefore checks what is observable from outside --
//! the durable gate state, the lease/observation timestamp and whether a
//! session is recorded at all -- and reports the in-process
//! [`SupervisorGate`] atomics as [`GateState::NotObserved`] unless the caller
//! supplies the live gate.

use chrono::Utc;
use sqlx::SqlitePool;

use crate::copytrading::gate::SupervisorGate;
use crate::copytrading::persistent::blocking_recovery_counts;
use crate::copytrading::venue_cash_cache;

fn db(error: sqlx::Error) -> String {
    format!("admission status database: {error}")
}

/// The state of one admission gate as far as this process can observe it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateState {
    /// The gate is not holding new orders back.
    Open,
    /// The gate is closed, with the reason it reports.
    Closed(String),
    /// The account has not enabled this gate (shared funding not enrolled,
    /// venue cash cache disabled).
    NotApplicable,
    /// The gate only exists inside the trading process (the in-memory
    /// supervisor gate) and cannot be read from another process.
    NotObserved,
}

impl GateState {
    pub fn is_closed(&self) -> bool {
        matches!(self, Self::Closed(_))
    }

    pub fn is_open(&self) -> bool {
        matches!(self, Self::Open)
    }

    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Closed(reason) => Some(reason.as_str()),
            _ => None,
        }
    }
}

/// All admission gates of one account, each with its own state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionStatus {
    pub persistent_fuse: GateState,
    pub shared_funding: GateState,
    pub reconciliation: GateState,
    pub venue_cash_cache: GateState,
    pub runtime_gate: GateState,
    /// Open cases the engine's own polling is expected to resolve. They do
    /// not block startup or the `reconciliation` gate, but an operator still
    /// wants to know they are pending.
    pub auto_recoverable_cases: i64,
}

impl AdmissionStatus {
    /// Every gate in a stable display order.
    pub fn gates(&self) -> [(&'static str, &GateState); 5] {
        [
            ("persistent_fuse", &self.persistent_fuse),
            ("shared_funding", &self.shared_funding),
            ("reconciliation", &self.reconciliation),
            ("venue_cash_cache", &self.venue_cash_cache),
            ("runtime_gate", &self.runtime_gate),
        ]
    }

    /// True when no observed gate is closed. `NotApplicable` and
    /// `NotObserved` do not close admission.
    pub fn is_open(&self) -> bool {
        self.gates()
            .into_iter()
            .all(|(_, state)| !state.is_closed())
    }

    /// Closed gates with their reasons, in display order.
    pub fn closed(&self) -> Vec<(&'static str, &str)> {
        self.gates()
            .into_iter()
            .filter_map(|(name, state)| state.reason().map(|reason| (name, reason)))
            .collect()
    }

    /// One-line, grep-friendly summary for `persistent_control status`.
    pub fn summary_line(&self) -> String {
        let closed = self.closed();
        if !closed.is_empty() {
            let reasons = closed
                .into_iter()
                .map(|(name, reason)| format!("{name}: {reason}"))
                .collect::<Vec<_>>()
                .join("; ");
            return format!("admission: closed ({reasons})");
        }
        let states = self
            .gates()
            .into_iter()
            .map(|(name, state)| match state {
                GateState::Open => format!("{name}=open"),
                GateState::NotApplicable => match name {
                    "shared_funding" => "shared_funding=not-enrolled".to_owned(),
                    "venue_cash_cache" => "venue_cash_cache=disabled".to_owned(),
                    _ => format!("{name}=n/a"),
                },
                GateState::NotObserved => format!("{name}=not-observed"),
                GateState::Closed(_) => unreachable!("closed gates are handled above"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("admission: open ({states})")
    }
}

/// Reads the durable admission gates for one account.
///
/// The runtime-only supervisor gate is reported as [`GateState::NotObserved`]
/// because this process is not the trading process. Use
/// [`load_with_gate`] when the caller holds the live gate.
pub async fn load(pool: &SqlitePool, account_id: i64) -> Result<AdmissionStatus, String> {
    load_with_gate(pool, account_id, None).await
}

/// Like [`load`], but also reports the in-process supervisor gate when the
/// caller supplies it.
pub async fn load_with_gate(
    pool: &SqlitePool,
    account_id: i64,
    gate: Option<&SupervisorGate>,
) -> Result<AdmissionStatus, String> {
    let now_ms = Utc::now().timestamp_millis();
    let persistent_fuse = persistent_fuse_state(pool, account_id).await?;
    let shared_funding = shared_funding_state(pool, account_id, now_ms).await?;
    let (reconciliation, auto_recoverable_cases) = reconciliation_state(pool, account_id).await?;
    let venue_cash_cache = venue_cash_cache_state(pool, account_id, now_ms).await?;
    let runtime_gate = runtime_gate_state(gate);
    Ok(AdmissionStatus {
        persistent_fuse,
        shared_funding,
        reconciliation,
        venue_cash_cache,
        runtime_gate,
        auto_recoverable_cases,
    })
}

async fn persistent_fuse_state(pool: &SqlitePool, account_id: i64) -> Result<GateState, String> {
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT reason, paused_at FROM persistent_execution_fuse WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    Ok(match row {
        None => GateState::Open,
        Some((reason, paused_at)) => GateState::Closed(format!("paused at {paused_at}: {reason}")),
    })
}

async fn shared_funding_state(
    pool: &SqlitePool,
    account_id: i64,
    now_ms: i64,
) -> Result<GateState, String> {
    type Row = (String, i64, i64, String, String);
    let row: Option<Row> = sqlx::query_as(
        "SELECT gate, operator_maintenance, health_until_ms, process_session, reason \
         FROM shared_funding_accounts WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    let Some((gate, operator_maintenance, health_until_ms, session, reason)) = row else {
        return Ok(GateState::NotApplicable);
    };
    if operator_maintenance != 0 || gate == "maintenance" {
        return Ok(GateState::Closed(if reason.trim().is_empty() {
            "operator maintenance".to_owned()
        } else {
            format!("operator maintenance: {reason}")
        }));
    }
    match gate.as_str() {
        "reconcile" => Ok(GateState::Closed(if reason.trim().is_empty() {
            "gate is reconcile".to_owned()
        } else {
            format!("reconcile: {reason}")
        })),
        "ready" => {
            if session.is_empty() {
                return Ok(GateState::Closed(
                    "ready but no process session is recorded".to_owned(),
                ));
            }
            if health_until_ms <= now_ms {
                return Ok(GateState::Closed(
                    "ready but the health lease has expired".to_owned(),
                ));
            }
            Ok(GateState::Open)
        }
        other => Ok(GateState::Closed(format!("unknown gate value {other}"))),
    }
}

async fn reconciliation_state(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<(GateState, i64), String> {
    let (blocking_cases, nonterminal) = blocking_recovery_counts(pool, account_id)
        .await
        .map_err(db)?;
    let auto_recoverable: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE account_id = ? AND resolved_at IS NULL AND auto_recoverable = 1",
    )
    .bind(account_id)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    let state = if blocking_cases == 0 && nonterminal == 0 {
        GateState::Open
    } else {
        GateState::Closed(format!(
            "{blocking_cases} blocking open case(s), {nonterminal} submitting/uncertain attempt(s)"
        ))
    };
    Ok((state, auto_recoverable))
}

async fn venue_cash_cache_state(
    pool: &SqlitePool,
    account_id: i64,
    now_ms: i64,
) -> Result<GateState, String> {
    let settings = match venue_cash_cache::load_settings(pool, account_id).await {
        Ok(Some(settings)) => settings,
        Ok(None) => return Ok(GateState::NotApplicable),
        Err(error) => return Ok(GateState::Closed(format!("invalid settings: {error}"))),
    };
    type Row = (String, Option<String>, Option<String>, i64);
    let row: Option<Row> = sqlx::query_as(
        "SELECT process_session, observed_balance, observed_allowance, observed_issued_at_ms \
         FROM venue_cash_cache_state WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    let Some((session, balance, allowance, issued_at_ms)) = row else {
        return Ok(GateState::Closed(
            "cold: no snapshot adopted yet".to_owned(),
        ));
    };
    if session.is_empty() || balance.is_none() || allowance.is_none() {
        return Ok(GateState::Closed(
            "cold: no snapshot adopted yet".to_owned(),
        ));
    }
    if issued_at_ms + settings.max_age_ms <= now_ms {
        return Ok(GateState::Closed(
            "stale: adopted snapshot is older than max age".to_owned(),
        ));
    }
    Ok(GateState::Open)
}

fn runtime_gate_state(gate: Option<&SupervisorGate>) -> GateState {
    let Some(gate) = gate else {
        return GateState::NotObserved;
    };
    if gate.stop_is_requested() {
        return GateState::Closed("stop requested".to_owned());
    }
    if gate.breaker_is_latched() {
        return GateState::Closed("circuit breaker latched".to_owned());
    }
    if !gate.admission_is_open() {
        return GateState::Closed("execution feed admission closed".to_owned());
    }
    GateState::Open
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::copytrading::db::open_and_migrate;
    use crate::copytrading::shared_funding::process_session;

    struct TestDb {
        pool: SqlitePool,
        path: std::path::PathBuf,
    }

    impl TestDb {
        async fn new() -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "polycopy-engine-admission-status-test-{}-{}.sqlite",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            let pool = open_and_migrate(&path).await.expect("migrate");
            sqlx::query(
                "INSERT INTO accounts (id, label, signing_address, funder_address, signature_type) \
                 VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', \
                 '0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 'gnosis_safe')",
            )
            .execute(&pool)
            .await
            .expect("account");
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
            let _ = std::fs::remove_file(format!("{}-wal", self.path.display()));
            let _ = std::fs::remove_file(format!("{}-shm", self.path.display()));
        }
    }

    #[tokio::test]
    async fn an_account_with_no_gate_rows_is_open() {
        let db = TestDb::new().await;
        let status = load(&db, 1).await.unwrap();
        assert!(status.is_open());
        assert!(status.closed().is_empty());
        assert_eq!(status.persistent_fuse, GateState::Open);
        assert_eq!(status.shared_funding, GateState::NotApplicable);
        assert_eq!(status.reconciliation, GateState::Open);
        assert_eq!(status.venue_cash_cache, GateState::NotApplicable);
        assert_eq!(status.runtime_gate, GateState::NotObserved);
        assert_eq!(status.auto_recoverable_cases, 0);
        let line = status.summary_line();
        assert!(line.starts_with("admission: open"), "{line}");
        assert!(line.contains("shared_funding=not-enrolled"), "{line}");
        assert!(line.contains("venue_cash_cache=disabled"), "{line}");
        assert!(line.contains("runtime_gate=not-observed"), "{line}");
    }

    #[tokio::test]
    async fn a_paused_fuse_names_itself_as_the_closed_gate() {
        let db = TestDb::new().await;
        crate::copytrading::persistent::pause_fuse(&db, 1, "manual stop", "test")
            .await
            .unwrap();
        let status = load(&db, 1).await.unwrap();
        assert!(!status.is_open());
        let reason = status.persistent_fuse.reason().expect("closed");
        assert!(reason.contains("manual stop"), "{reason}");
        assert_eq!(status.closed(), vec![("persistent_fuse", reason)]);
        let line = status.summary_line();
        assert!(line.starts_with("admission: closed ("), "{line}");
        assert!(line.contains("persistent_fuse: paused at"), "{line}");
    }

    #[tokio::test]
    async fn shared_funding_reports_reconcile_maintenance_and_lease_expiry() {
        let db = TestDb::new().await;
        let now_ms = Utc::now().timestamp_millis();
        let insert = |gate: &'static str,
                      maintenance: i64,
                      health_until_ms: i64,
                      session: &'static str,
                      reason: &'static str| {
            let pool = db.pool.clone();
            async move {
                sqlx::query(
                    "INSERT INTO shared_funding_accounts \
                     (account_id, gate, operator_maintenance, reason, binding_json, baseline, \
                      health_until_ms, process_session) \
                     VALUES (1, ?, ?, ?, '{}', '0', ?, ?) \
                     ON CONFLICT(account_id) DO UPDATE SET gate = excluded.gate, \
                     operator_maintenance = excluded.operator_maintenance, \
                     reason = excluded.reason, health_until_ms = excluded.health_until_ms, \
                     process_session = excluded.process_session",
                )
                .bind(gate)
                .bind(maintenance)
                .bind(reason)
                .bind(health_until_ms)
                .bind(session)
                .execute(&pool)
                .await
                .unwrap();
            }
        };

        insert("reconcile", 0, 0, "", "restart requires reconciliation").await;
        let status = load(&db, 1).await.unwrap();
        assert_eq!(
            status.shared_funding,
            GateState::Closed("reconcile: restart requires reconciliation".to_owned())
        );

        insert("maintenance", 1, 0, "", "operator paused").await;
        let status = load(&db, 1).await.unwrap();
        assert_eq!(
            status.shared_funding,
            GateState::Closed("operator maintenance: operator paused".to_owned())
        );

        // Ready with a live lease and a recorded session is open.
        insert("ready", 0, now_ms + 30_000, process_session(), "health ok").await;
        let status = load(&db, 1).await.unwrap();
        assert_eq!(status.shared_funding, GateState::Open);

        // Ready but the lease is already expired closes the gate.
        insert("ready", 0, now_ms - 1, process_session(), "health ok").await;
        let status = load(&db, 1).await.unwrap();
        assert_eq!(
            status.shared_funding,
            GateState::Closed("ready but the health lease has expired".to_owned())
        );
        assert!(status.summary_line().contains("shared_funding: ready but"));
    }

    #[tokio::test]
    async fn reconciliation_counts_blocking_cases_and_auto_recoverable_ones_separately() {
        let db = TestDb::new().await;
        // The auto-recoverable exemption only applies to a case that still
        // points at the accepted latest attempt of an in-progress intent.
        sqlx::query("INSERT INTO leader_config (id, label, enabled) VALUES (1, 'leader', 1)")
            .execute(&*db)
            .await
            .unwrap();
        let event_id: i64 = sqlx::query_scalar(
            "INSERT INTO leader_events \
             (canonical_event_key, leader_id, condition_id, token_id, outcome_index, side, size, price, occurred_at, observed_at) \
             VALUES ('evt-1', 1, '0xcond', '123456', 0, 'BUY', '1', '1', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z') RETURNING id",
        )
        .fetch_one(&*db)
        .await
        .unwrap();
        let intent_id: i64 = sqlx::query_scalar(
            "INSERT INTO copy_intents \
             (event_id, account_id, leader_id, token_id, side, config_snapshot_json, config_snapshot_hash, \
              planned_qty, planned_price, planned_notional_usdc, reserved_qty, shard_scheme_version, lane_count, shard_id, status, decision_deadline_at) \
             VALUES (?, 1, 1, '123456', 'BUY', '{}', 'hash', '1', '1', '1', '1', 1, 1, 0, 'in_progress', '2099-01-01T00:00:00.000Z') RETURNING id",
        )
        .bind(event_id)
        .fetch_one(&*db)
        .await
        .unwrap();
        let attempt_id: i64 = sqlx::query_scalar(
            "INSERT INTO order_attempts \
             (intent_id, attempt_number, envelope_json, status, requested_qty) \
             VALUES (?, 1, '{}', 'accepted', '1') RETURNING id",
        )
        .bind(intent_id)
        .fetch_one(&*db)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO reconciliation_cases \
             (account_id, token_id, intent_id, order_attempt_id, case_type, detail, opened_at, auto_recoverable) \
             VALUES (1, '123456', ?, ?, 'unknown_submission', 'auto recoverable isolation', '2026-01-01T00:00:00.000Z', 1)",
        )
        .bind(intent_id)
        .bind(attempt_id)
        .execute(&*db)
        .await
        .unwrap();

        // An auto-recoverable case in that shape does not close the gate.
        let status = load(&db, 1).await.unwrap();
        assert_eq!(status.reconciliation, GateState::Open);
        assert_eq!(status.auto_recoverable_cases, 1);
        assert!(status.is_open());

        // A blocking case closes it and names the counts.
        sqlx::query(
            "INSERT INTO reconciliation_cases \
             (account_id, token_id, intent_id, order_attempt_id, case_type, detail, opened_at, auto_recoverable) \
             VALUES (1, '123456', NULL, NULL, 'unknown_submission', 'blocking case', '2026-01-01T00:00:00.000Z', 0)",
        )
        .execute(&*db)
        .await
        .unwrap();
        let status = load(&db, 1).await.unwrap();
        assert_eq!(
            status.reconciliation,
            GateState::Closed(
                "1 blocking open case(s), 0 submitting/uncertain attempt(s)".to_owned()
            )
        );
        assert!(!status.is_open());
        assert_eq!(status.auto_recoverable_cases, 1);
    }

    #[tokio::test]
    async fn venue_cash_cache_reports_cold_stale_and_ready_when_enabled() {
        let db = TestDb::new().await;
        sqlx::query("UPDATE accounts SET venue_cash_cache_enabled = 1 WHERE id = 1")
            .execute(&*db)
            .await
            .unwrap();

        let status = load(&db, 1).await.unwrap();
        assert_eq!(
            status.venue_cash_cache,
            GateState::Closed("cold: no snapshot adopted yet".to_owned())
        );

        let now_ms = Utc::now().timestamp_millis();
        let observe = |issued_at_ms: i64| {
            let pool = db.pool.clone();
            async move {
                sqlx::query(
                    "INSERT INTO venue_cash_cache_state \
                     (account_id, process_session, observed_balance, observed_allowance, \
                      observed_issued_at_ms) \
                     VALUES (1, ?, '100', '100', ?) \
                     ON CONFLICT(account_id) DO UPDATE SET process_session = excluded.process_session, \
                     observed_balance = excluded.observed_balance, \
                     observed_allowance = excluded.observed_allowance, \
                     observed_issued_at_ms = excluded.observed_issued_at_ms",
                )
                .bind(process_session())
                .bind(issued_at_ms)
                .execute(&pool)
                .await
                .unwrap();
            }
        };

        observe(now_ms).await;
        let status = load(&db, 1).await.unwrap();
        assert_eq!(status.venue_cash_cache, GateState::Open);

        observe(now_ms - venue_cash_cache::DEFAULT_MAX_AGE_MS - 1_000).await;
        let status = load(&db, 1).await.unwrap();
        assert_eq!(
            status.venue_cash_cache,
            GateState::Closed("stale: adopted snapshot is older than max age".to_owned())
        );
    }

    #[test]
    fn a_supplied_runtime_gate_is_reported_and_blocks_when_closed() {
        let gate = SupervisorGate::new();
        assert_eq!(runtime_gate_state(Some(&gate)), GateState::Open);
        gate.close_admission();
        assert_eq!(
            runtime_gate_state(Some(&gate)),
            GateState::Closed("execution feed admission closed".to_owned())
        );
        gate.latch_breaker();
        assert_eq!(
            runtime_gate_state(Some(&gate)),
            GateState::Closed("circuit breaker latched".to_owned())
        );
        gate.request_stop();
        assert_eq!(
            runtime_gate_state(Some(&gate)),
            GateState::Closed("stop requested".to_owned())
        );
    }
}
