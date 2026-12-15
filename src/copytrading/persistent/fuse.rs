use super::*;

pub async fn init_config(
    pool: &SqlitePool,
    config: &PersistentRuntimeConfig,
) -> Result<(), PersistentError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM persistent_execution_config")
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
    if exists != 0 {
        return Err(PersistentError::AlreadyConfigured);
    }
    validate_account_and_leaders_tx(&mut tx, config).await?;
    sqlx::query(
        "INSERT INTO persistent_execution_config \
         (id, account_id, enabled, allowed_leader_ids, max_order_notional_usdc, rolling_budget_usdc, \
          budget_window_seconds, tick_seconds, backfill_every_seconds) \
         VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(config.account_id)
    .bind(if config.enabled { 1 } else { 0 })
    .bind(config.allowed_leaders_text())
    .bind(config.max_order_notional.to_string())
    .bind(config.rolling_budget.to_string())
    .bind(config.budget_window.as_secs() as i64)
    .bind(config.tick.as_secs() as i64)
    .bind(config.backfill_every.as_secs() as i64)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    tx.commit().await.map_err(db_err)
}

/// Replaces the database-owned persistent runtime configuration while no
/// execution process owns the database.  This is deliberately a code path,
/// not a manual SQLite edit: the incoming leader set must exactly equal the
/// enabled leaders, recovery must be clean, and an operator cannot lower the
/// rolling ceiling below reservations that are still inside its own window.
pub async fn reconfigure_config(
    pool: &SqlitePool,
    config: &PersistentRuntimeConfig,
) -> Result<(), PersistentError> {
    assert_startup_clear(pool, config.account_id).await?;
    validate_account_and_leaders(pool, config).await?;

    let reserved =
        rolling_reserved_total(pool, config.account_id, config.budget_window, Utc::now()).await?;
    if reserved > config.rolling_budget {
        return Err(PersistentError::BudgetExceeded {
            used: reserved,
            requested: Decimal::ZERO,
            cap: config.rolling_budget,
        });
    }

    let changed = sqlx::query(
        "UPDATE persistent_execution_config SET account_id = ?, enabled = ?, \
         allowed_leader_ids = ?, max_order_notional_usdc = ?, rolling_budget_usdc = ?, \
         budget_window_seconds = ?, tick_seconds = ?, backfill_every_seconds = ? WHERE id = 1",
    )
    .bind(config.account_id)
    .bind(if config.enabled { 1 } else { 0 })
    .bind(config.allowed_leaders_text())
    .bind(config.max_order_notional.to_string())
    .bind(config.rolling_budget.to_string())
    .bind(config.budget_window.as_secs() as i64)
    .bind(config.tick.as_secs() as i64)
    .bind(config.backfill_every.as_secs() as i64)
    .execute(pool)
    .await
    .map_err(db_err)?;
    if changed.rows_affected() != 1 {
        return Err(PersistentError::MissingConfig);
    }
    Ok(())
}

pub async fn verify_config(
    pool: &SqlitePool,
    expected: &PersistentRuntimeConfig,
) -> Result<(), PersistentError> {
    type ConfigRow = (i64, i64, String, String, String, i64, i64, i64);
    let row: Option<ConfigRow> = sqlx::query_as(
        "SELECT account_id, enabled, allowed_leader_ids, max_order_notional_usdc, \
         rolling_budget_usdc, budget_window_seconds, tick_seconds, backfill_every_seconds \
         FROM persistent_execution_config WHERE id = 1",
    )
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;
    let Some(row) = row else {
        return Err(PersistentError::MissingConfig);
    };
    let actual = PersistentRuntimeConfig::from_values(
        row.0,
        row.1 == 1,
        &row.2,
        &row.3,
        &row.4,
        row.5 as u64,
        row.6 as u64,
        row.7 as u64,
    )?;
    if actual != *expected {
        return Err(PersistentError::ConfigMismatch);
    }
    if !actual.enabled {
        return Err(PersistentError::Config(
            "persistent database config is disabled".to_owned(),
        ));
    }
    validate_account_and_leaders(pool, expected).await
}

pub async fn assert_startup_clear(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<(), PersistentError> {
    let (open_cases, nonterminal) = blocking_recovery_counts(pool, account_id)
        .await
        .map_err(db_err)?;
    if open_cases != 0 || nonterminal != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    Ok(())
}

/// Counts the recovery work that blocks startup and `resume`: open cases that
/// are not auto-recoverable (or no longer point at a live accepted attempt),
/// and attempts left `submitting`/`uncertain`. Shared with `admission_status`
/// so the operator view and the startup gate use the same predicate.
pub(crate) async fn blocking_recovery_counts(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<(i64, i64), sqlx::Error> {
    // Every open case blocks startup unless it is explicitly marked
    // `auto_recoverable` AND still points at an accepted latest attempt of an
    // in-progress intent -- the only shape the engine's own polling can
    // resolve. New auto-recoverable case types only need the flag at insert
    // time; this query never matches case_type, detail or order_type text.
    //
    // Migration 0050 backfilled the isolation cases that existed when the flag
    // was added. A binary older than that migration cannot write rows after
    // the backfill: it only embeds migrations through 0048 and sqlx refuses to
    // start against a newer schema, so restoring such a binary also restores
    // the pre-0050 backup that the next upgrade backfills again.
    let open_cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases rc \
         WHERE rc.account_id = ? AND rc.resolved_at IS NULL \
           AND (rc.auto_recoverable = 0 OR NOT EXISTS ( \
               SELECT 1 FROM order_attempts oa \
               JOIN copy_intents ci ON ci.id = oa.intent_id \
               WHERE oa.id = rc.order_attempt_id \
                 AND oa.intent_id = rc.intent_id \
                 AND ci.account_id = rc.account_id AND ci.token_id = rc.token_id \
                 AND oa.status = 'accepted' AND ci.status = 'in_progress' \
                 AND oa.attempt_number = ( \
                     SELECT MAX(latest.attempt_number) FROM order_attempts latest \
                     WHERE latest.intent_id = oa.intent_id) \
           ))",
    )
    .bind(account_id)
    .fetch_one(pool)
    .await?;
    let nonterminal: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE ci.account_id = ? AND oa.status IN ('submitting', 'uncertain')",
    )
    .bind(account_id)
    .fetch_one(pool)
    .await?;
    Ok((open_cases, nonterminal))
}

pub async fn pause_fuse(
    pool: &SqlitePool,
    account_id: i64,
    reason: &str,
    actor_source: &str,
) -> Result<(), PersistentError> {
    let reason = non_empty(reason, "reason")?;
    let actor_source = non_empty(actor_source, "actor_source")?;
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    sqlx::query(
        "INSERT INTO persistent_execution_fuse (account_id, paused_at, reason, actor_source, updated_at) \
         VALUES (?, ?, ?, ?, ?) \
         ON CONFLICT(account_id) DO UPDATE SET \
         paused_at = excluded.paused_at, reason = excluded.reason, \
         actor_source = excluded.actor_source, updated_at = excluded.updated_at",
    )
    .bind(account_id)
    .bind(&now)
    .bind(reason)
    .bind(actor_source)
    .bind(&now)
    .execute(pool)
    .await
    .map(|_| ())
    .map_err(db_err)
}

pub async fn resume_fuse(
    pool: &SqlitePool,
    account_id: i64,
    reason: &str,
) -> Result<(), PersistentError> {
    let _ = non_empty(reason, "reason")?;
    assert_startup_clear(pool, account_id).await?;
    let result = sqlx::query("DELETE FROM persistent_execution_fuse WHERE account_id = ?")
        .bind(account_id)
        .execute(pool)
        .await
        .map_err(db_err)?;
    if result.rows_affected() == 0 {
        return Err(PersistentError::FuseNotOpen);
    }
    Ok(())
}

/// Resolves exactly one account-level reconciliation case that was opened
/// before an order attempt existed. This is deliberately narrower than a
/// general reconciliation control: it cannot resolve a case with any attempt,
/// so it can never bless an order that might have crossed the venue boundary.
/// The caller must first complete a fresh strict collateral/allowance read.
pub async fn resolve_pre_submit_balance_case(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<i64, PersistentError> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    let rows: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT rc.id, rc.intent_id, ci.status \
         FROM reconciliation_cases rc \
         JOIN copy_intents ci ON ci.id = rc.intent_id \
         WHERE rc.account_id = ? AND rc.resolved_at IS NULL \
           AND rc.case_type = 'balance_drift' \
           AND rc.detail = 'strict collateral allowance query failed'",
    )
    .bind(account_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    let [(case_id, intent_id, status)] = rows.as_slice() else {
        return Err(PersistentError::UnresolvedRecovery);
    };
    if status != "needs_reconcile" {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    if attempts != 0 {
        return Err(PersistentError::UnresolvedRecovery);
    }

    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let intent_update = sqlx::query(
        "UPDATE copy_intents SET status = 'rejected', \
         rejection_reason = 'pre-submission allowance failure reconciled; signal is not replayed', \
         updated_at = ? WHERE id = ? AND status = 'needs_reconcile'",
    )
    .bind(&now)
    .bind(intent_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if intent_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    let case_update = sqlx::query(
        "UPDATE reconciliation_cases SET resolved_at = ?, \
         resolution = 'fresh strict collateral and allowance read passed; no order attempt existed' \
         WHERE id = ? AND resolved_at IS NULL",
    )
    .bind(&now)
    .bind(case_id)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;
    if case_update.rows_affected() != 1 {
        return Err(PersistentError::UnresolvedRecovery);
    }
    tx.commit().await.map_err(db_err)?;
    Ok(*case_id)
}

pub async fn fuse_status(
    pool: &SqlitePool,
    account_id: i64,
) -> Result<Option<(String, String, String)>, PersistentError> {
    sqlx::query_as(
        "SELECT paused_at, reason, actor_source FROM persistent_execution_fuse WHERE account_id = ?",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(db_err)
}

pub async fn ensure_fuse_clear(pool: &SqlitePool, account_id: i64) -> Result<(), PersistentError> {
    if fuse_status(pool, account_id).await?.is_some() {
        Err(PersistentError::FuseOpen)
    } else {
        Ok(())
    }
}
