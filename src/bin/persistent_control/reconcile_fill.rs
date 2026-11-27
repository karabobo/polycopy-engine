use polycopy_engine::copytrading::{
    inspect_uncertain_attempt_for_operator, require_recovered_fill_expiry_settled,
    OperatorUncertainLookup,
};
use polycopy_engine::venue::intl_clob_exec::IntlClobCopyAdapter;
use sqlx::SqlitePool;

use super::account_id_from_env;

/// `reconcile-fill <attempt-id>`.
pub async fn run(pool: &SqlitePool) -> Result<(), polycopy_engine::copytrading::PersistentError> {
    let account_id = account_id_from_env()?;
    let attempt_id = std::env::args()
        .nth(2)
        .ok_or_else(|| {
            polycopy_engine::copytrading::PersistentError::Config(
                "reconcile-fill requires an attempt id".to_owned(),
            )
        })?
        .parse()
        .map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config(
                "invalid attempt id".to_owned(),
            )
        })?;
    // Refuse before any authenticated lookup: a GTD can still fill
    // until its signed expiry, so history read before the
    // settlement margin cannot be treated as final.
    require_recovered_fill_expiry_settled(pool, account_id, attempt_id)
        .await
        .map_err(|error| {
            polycopy_engine::copytrading::PersistentError::Config(format!(
                "refusing to finalize this attempt from recovered history: {error}"
            ))
        })?;
    let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
        polycopy_engine::copytrading::PersistentError::Config(format!(
            "strict trade-history lookup could not authenticate: {error}"
        ))
    })?;
    adapter.verify_account_identity(pool, account_id).await?;
    let lookup = inspect_uncertain_attempt_for_operator(
        pool,
        adapter.read_adapter(),
        account_id,
        attempt_id,
        chrono::Utc::now(),
    )
    .await
    .map_err(|error| {
        polycopy_engine::copytrading::PersistentError::Config(format!(
            "uncertain attempt remains unresolved; strict lookup did not recover a fill: {error}"
        ))
    })?;
    match lookup {
        OperatorUncertainLookup::NotFound => {
            return Err(polycopy_engine::copytrading::PersistentError::Config(
                "strict history did not recover this envelope; do not invent a fill"
                    .to_owned(),
            ));
        }
        OperatorUncertainLookup::Recovered {
            order_id,
            filled_qty,
            maker_notional_usdc,
            trade_members,
        } => {
            eprintln!(
                "strict recovered fill: attempt_id={attempt_id} venue_order_id={} filled_qty={filled_qty} maker_notional_usdc={maker_notional_usdc}; accounting atomically",
                order_id.0
            );
            let case_id = polycopy_engine::copytrading::persistent::restore_reservation_and_finalize_recovered_fill_with_members(
                pool,
                account_id,
                attempt_id,
                filled_qty,
                maker_notional_usdc,
                trade_members.as_deref(),
            )
            .await?;
            println!(
                "recovered fill accounted: account_id={account_id} attempt_id={attempt_id} venue_order_id={} filled_qty={filled_qty} maker_notional_usdc={maker_notional_usdc} case_id={case_id}; run persistent_control resume <reason> after reviewing remaining recovery state",
                order_id.0
            );
        }
    }
    Ok(())
}
