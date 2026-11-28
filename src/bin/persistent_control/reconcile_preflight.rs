use polycopy_engine::copytrading::{resolve_pre_submit_balance_case, PersistentRuntimeConfig};
use polycopy_engine::{
    venue::intl_clob::StrictAccountBalanceReader, venue::intl_clob_exec::IntlClobCopyAdapter,
};
use sqlx::SqlitePool;

/// `reconcile-preflight`.
pub async fn run(pool: &SqlitePool) -> Result<(), polycopy_engine::copytrading::PersistentError> {
    let config = PersistentRuntimeConfig::from_env()?;
    polycopy_engine::copytrading::persistent::verify_config(pool, &config).await?;
    let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
        polycopy_engine::copytrading::PersistentError::Config(format!(
            "strict collateral preflight could not authenticate: {error}"
        ))
    })?;
    adapter
        .verify_account_identity(pool, config.account_id)
        .await?;
    let balance = adapter
        .read_adapter()
        .collateral_balance_strict()
        .await
        .map_err(|error| {
            polycopy_engine::copytrading::PersistentError::Config(format!(
                "strict collateral balance preflight failed: {error}"
            ))
        })?;
    let allowance = adapter
        .read_adapter()
        .collateral_allowance_strict()
        .await
        .map_err(|error| {
            polycopy_engine::copytrading::PersistentError::Config(format!(
                "strict collateral allowance preflight failed: {error}"
            ))
        })?;
    let usable = balance.min(allowance);
    if usable < config.max_order_notional {
        return Err(polycopy_engine::copytrading::PersistentError::Config(
            format!(
            "strict preflight usable collateral {usable} is below the configured per-order cap {}",
            config.max_order_notional
        ),
        ));
    }
    let case_id = resolve_pre_submit_balance_case(pool, config.account_id).await?;
    println!("pre-submit reconciliation resolved: case_id={case_id} usable_collateral={usable}");
    Ok(())
}
