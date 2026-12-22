//! What a refusal to size or prepare the next order does to its intent.
//! New orders, resumed intents and GTD fallbacks share these rules.
use super::*;

/// Returns the sized decision, or what the refusal means for the intent. A
/// recoverable refusal (`NotAdmitted`) leaves the intent as it is; every other
/// one is persisted first.
pub(super) async fn settle_unsized(
    pool: &SqlitePool,
    claimed: &ClaimedIntent,
    sizing: SizingOutcome,
) -> Result<Result<SizedDecision, OrchestrateOutcome>, OrchestrateError> {
    let intent_id = claimed.intent_id;
    let reason = match sizing {
        SizingOutcome::Decision(decision) => return Ok(Ok(decision)),
        SizingOutcome::NeedsReconcile(reason) => {
            open_execute_case(pool, claimed, reason).await?;
            return Ok(Err(OrchestrateOutcome::NeedsReconcile(reason)));
        }
        SizingOutcome::AccountFundsUnknown(reason) => {
            open_execute_case(pool, claimed, reason).await?;
            return Ok(Err(OrchestrateOutcome::AccountFundsUncertain(reason)));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, intent_id).await?;
            return Ok(Err(OrchestrateOutcome::Expired));
        }
        // FUND-10: a cold or stale venue cash cache refuses this order
        // for now. It is recoverable, it is not a fault, and the intent
        // stays runnable. The background worker refreshes the cache; the
        // executor never falls back to a synchronous venue read.
        SizingOutcome::CashCacheNotReady(reason) => {
            crate::copytrading::venue_cash_cache::request_refresh(claimed.account_id);
            eprintln!(
                "intent {intent_id}: venue cash cache is not ready ({reason}); no order was \
                 prepared and no venue request was made"
            );
            return Ok(Err(OrchestrateOutcome::NotAdmitted));
        }
        SizingOutcome::InsufficientCollateral(reason) => {
            if crate::copytrading::execution_dependencies::cash_may_be_released(pool, intent_id)
                .await
                .map_err(ExecuteError::Database)?
            {
                crate::venue::telemetry::checkpoint("pending_cash_wait");
                // A pending spend may already be confirmed by the venue; ask
                // the worker to confirm it and retire the hold.
                crate::copytrading::venue_cash_cache::request_refresh(claimed.account_id);
                return Ok(Err(OrchestrateOutcome::NotAdmitted));
            }
            reason.to_owned()
        }
        SizingOutcome::Rejected(reason) => reason.to_owned(),
        SizingOutcome::RejectedDetail(reason) => reason,
    };
    reject_pre_submit_intent(pool, intent_id, &reason).await?;
    Ok(Err(OrchestrateOutcome::Rejected))
}

/// Persists why a maker-only order could not be prepared.
pub(super) async fn settle_maker_only_error(
    pool: &SqlitePool,
    intent_id: i64,
    error: MakerOnlyError,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    let reason = match error {
        MakerOnlyError::Expired => {
            cancel_expired_intent(pool, intent_id).await?;
            return Ok(OrchestrateOutcome::Expired);
        }
        MakerOnlyError::BelowLeaderFloor(observation) => {
            reject_pre_submit_intent(pool, intent_id, &observation.rejection_reason()).await?;
            record_maker_book_best_effort(pool, intent_id, &observation).await;
            return Ok(OrchestrateOutcome::Rejected);
        }
        MakerOnlyError::MarketSpec(detail) => {
            format!("maker-only GTD market-end lookup failed: {detail}")
        }
        MakerOnlyError::BestAsk(detail) => format!("maker-only best-ask lookup failed: {detail}"),
        MakerOnlyError::Prepare(detail) => {
            format!("maker-only envelope preparation failed: {detail}")
        }
    };
    reject_pre_submit_intent(pool, intent_id, &reason).await?;
    Ok(OrchestrateOutcome::Rejected)
}
