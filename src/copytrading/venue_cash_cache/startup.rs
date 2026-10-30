//! Process startup checks and cache lifecycle, before ingestion or execution.
use std::sync::Arc;
use sqlx::SqlitePool;
use crate::copytrading::persistent::{assert_startup_clear, ensure_fuse_clear, PersistentError};
use crate::venue::intl_clob::{StrictAccountBalanceReader, StrictTradeHistoryReader};
use super::{worker::{spawn_venue_cash_worker, VenueCashWorker}, load_settings};

pub async fn check(pool: &SqlitePool, account: i64) -> Result<(), PersistentError> {
    ensure_fuse_clear(pool, account).await?;
    assert_startup_clear(pool, account).await
}

/// Called after the engine lock, config/schedule and authenticated identity
/// checks, before creating ingestion/metadata warmers or the runner.
pub async fn start<B>(pool: &SqlitePool, account: i64, reader: Arc<B>)
    -> Result<Option<VenueCashWorker>, String>
where B: StrictAccountBalanceReader + StrictTradeHistoryReader + Send + Sync + 'static,
{
    check(pool, account).await.map_err(|e| e.to_string())?;
    let Some(settings) = load_settings(pool, account).await? else { return Ok(None); };
    super::invalidate_after_restart(pool, account).await?;
    super::bootstrap(pool, account, chrono::Utc::now().timestamp_millis()).await?;
    eprintln!("venue cash cache enabled for account {}: refresh {} ms, maximum age {} ms",
        account, settings.refresh_interval_ms, settings.max_age_ms);
    Ok(Some(spawn_venue_cash_worker(pool.clone(), account, reader, settings)))
}
