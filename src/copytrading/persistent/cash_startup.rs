//! Process startup checks and cache lifecycle, before ingestion or execution.
use crate::copytrading::venue_cash_cache::{
    self,
    load_settings,
    worker::{spawn_venue_cash_worker, VenueCashWorker},
};
use super::{assert_startup_clear, ensure_fuse_clear, PersistentError};
use crate::venue::intl_clob::{StrictAccountBalanceReader, StrictTradeHistoryReader};
use sqlx::SqlitePool;
use std::sync::Arc;

pub async fn check(pool: &SqlitePool, account: i64) -> Result<(), PersistentError> {
    assert_startup_clear(pool, account).await?;
    match ensure_fuse_clear(pool, account).await {
        Err(PersistentError::FuseOpen) => {
            // Only the opt-in cache can warm while paused. This does not
            // authorize execution: start() waits below, before runner/ingest.
            if load_settings(pool, account)
                .await
                .map_err(PersistentError::Config)?
                .is_some()
            {
                Ok(())
            } else {
                Err(PersistentError::FuseOpen)
            }
        }
        result => result,
    }
}

/// Called after the engine lock, config/schedule and authenticated identity
/// checks, before creating ingestion/metadata warmers or the runner.
pub async fn start<B>(
    pool: &SqlitePool,
    account: i64,
    reader: Arc<B>,
) -> Result<Option<VenueCashWorker>, String>
where
    B: StrictAccountBalanceReader + StrictTradeHistoryReader + Send + Sync + 'static,
{
    check(pool, account).await.map_err(|e| e.to_string())?;
    let Some(settings) = load_settings(pool, account).await? else {
        return Ok(None);
    };
    venue_cash_cache::invalidate_after_restart(pool, account).await?;
    venue_cash_cache::bootstrap(pool, account, chrono::Utc::now().timestamp_millis()).await?;
    eprintln!(
        "venue cash cache enabled for account {}: refresh {} ms, maximum age {} ms",
        account, settings.refresh_interval_ms, settings.max_age_ms
    );
    let worker = spawn_venue_cash_worker(pool.clone(), account, reader, settings);
    venue_cash_cache::request_refresh();
    let mut announced = false;
    loop {
        if worker.is_finished() {
            return Err("venue cash worker stopped during startup warmup".to_owned());
        }
        match ensure_fuse_clear(pool, account).await {
            Ok(()) => {
                // Recovery facts may have changed while the process waited.
                assert_startup_clear(pool, account)
                    .await
                    .map_err(|e| e.to_string())?;
                return Ok(Some(worker));
            }
            Err(PersistentError::FuseOpen) => {
                if !announced {
                    eprintln!("venue cash startup warmup: fuse paused; ingestion and execution wait for explicit resume");
                    announced = true;
                }
            }
            Err(error) => return Err(error.to_string()),
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}
