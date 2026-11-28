use polycopy_engine::copytrading::{
    inspect_uncertain_attempt_for_operator, open_reconciliation_case,
    resolve_operator_confirmed_no_fill, OperatorUncertainLookup,
};
use polycopy_engine::venue::intl_clob_exec::IntlClobCopyAdapter;
use sqlx::SqlitePool;

use super::{account_id_from_env, reconcile_uncertain_arguments};

/// `reconcile-uncertain <attempt-id> [--confirm-no-fill <reason>]`.
pub async fn run(pool: &SqlitePool) -> Result<(), polycopy_engine::copytrading::PersistentError> {
    let account_id = account_id_from_env()?;
    let (attempt_id, confirmation) = reconcile_uncertain_arguments()?;
    if confirmation.is_some() {
        let order_type: Option<String> = sqlx::query_scalar(
            "SELECT json_extract(oa.envelope_json, '$.order_type') FROM order_attempts oa \
             JOIN copy_intents ci ON ci.id = oa.intent_id \
             WHERE oa.id = ? AND ci.account_id = ? AND oa.status = 'uncertain'",
        )
        .bind(attempt_id)
        .bind(account_id)
        .fetch_optional(pool)
        .await
        .map_err(|error| {
            polycopy_engine::copytrading::PersistentError::Database(error.to_string())
        })?;
        if order_type.as_deref() == Some("GTD") {
            return Err(polycopy_engine::copytrading::PersistentError::Config(
                "GTD 不支持人工确认无成交,请使用链上证据命令".to_owned(),
            ));
        }
    }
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
            "uncertain attempt remains unresolved; strict lookup did not prove no-fill: {error}"
        ))
    })?;
    match (lookup, confirmation) {
        (OperatorUncertainLookup::NotFound, confirmation) => {
            let intent_id: i64 = sqlx::query_scalar(
                "SELECT oa.intent_id FROM order_attempts oa \
                 JOIN copy_intents ci ON ci.id = oa.intent_id \
                 WHERE oa.id = ? AND ci.account_id = ? AND oa.status = 'uncertain'",
            )
            .bind(attempt_id)
            .bind(account_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| {
                polycopy_engine::copytrading::PersistentError::Database(error.to_string())
            })?
            .ok_or(polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?;
            open_reconciliation_case(
                pool,
                intent_id,
                Some(attempt_id),
                "unknown_submission",
                "operator strict trade-history lookup contained no exact prepared-order identifier",
            )
            .await
            .map_err(|error| {
                polycopy_engine::copytrading::PersistentError::Config(format!(
                    "could not record no-match reconciliation state: {error}"
                ))
            })?;
            if let Some(reason) = confirmation {
                let case_id =
                    resolve_operator_confirmed_no_fill(pool, account_id, attempt_id, &reason)
                        .await?;
                println!(
                "uncertain attempt resolved as operator-confirmed no-fill: account_id={account_id} attempt_id={attempt_id} case_id={case_id}; the reservation was released with an auditable operator-no-fill state. Run persistent_control resume <reason> separately after reviewing all remaining recovery state."
            );
            } else {
                println!(
                    "uncertain attempt inspected: account_id={account_id} attempt_id={attempt_id} no exact order-hash match in the complete unfiltered authenticated trade-history window; this is NOT proof of no fill for a GTD maker order. An unknown-submission case was opened and the intent remains blocked. Review independent order-hash evidence before any human no-fill confirmation; do not resume on this result."
                );
            }
        }
        (
            OperatorUncertainLookup::Recovered {
                order_id,
                filled_qty,
                ..
            },
            _,
        ) => {
            return Err(polycopy_engine::copytrading::PersistentError::Config(format!(
                "strict history recovered venue order id {} filled_qty={filled_qty}; refusing no-fill resolution; run persistent_control reconcile-fill {attempt_id}",
                order_id.0
            )));
        }
    }
    Ok(())
}
