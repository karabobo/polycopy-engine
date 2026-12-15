use super::*;

/// Claims, sizes, prepares (at most once per attempt), and walks the
/// submission recovery matrix for one intent.
pub async fn execute_one_intent<B, E, F, H>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    trade_history: &H,
    intent_id: i64,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    H: StrictTradeHistoryReader,
{
    execute_one_intent_with_marker(
        pool,
        balance_reader,
        execution,
        envelopes,
        trade_history,
        &StandardSubmitAttemptMarker::default(),
        intent_id,
        now,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_one_intent_with_marker<B, E, F, H, M>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    trade_history: &H,
    marker: &M,
    intent_id: i64,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    H: StrictTradeHistoryReader,
    M: SubmitAttemptMarker,
{
    crate::copytrading::timing::instrument(
        pool,
        intent_id,
        Box::pin(execute_instrumented_intent(
            pool,
            balance_reader,
            execution,
            envelopes,
            trade_history,
            marker,
            intent_id,
            now,
        )),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_instrumented_intent<B, E, F, H, M>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    trade_history: &H,
    marker: &M,
    intent_id: i64,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    H: StrictTradeHistoryReader,
    M: SubmitAttemptMarker,
{
    if token_has_open_reconciliation_lock(pool, intent_id).await? {
        return Ok(OrchestrateOutcome::Blocked(
            "account/token needs reconciliation",
        ));
    }

    let waiting: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM market_entry_waits WHERE intent_id=?)")
            .bind(intent_id)
            .fetch_one(pool)
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?;
    if waiting
        || crate::copytrading::execution_dependencies::waiting(pool, intent_id)
            .await
            .map_err(ExecuteError::Database)?
    {
        crate::venue::telemetry::checkpoint("execution_dependency_wait");
        return Ok(OrchestrateOutcome::NotAdmitted);
    }

    let account: i64 = sqlx::query_scalar("SELECT account_id FROM copy_intents WHERE id=?")
        .bind(intent_id)
        .fetch_one(pool)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    let attempt = load_latest_attempt(pool, intent_id).await?;
    if !crate::copytrading::shared_funding::admission_open(pool, account)
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error)))?
        && !attempt.as_ref().is_some_and(|attempt| {
            matches!(
                attempt.status.as_str(),
                "submitting" | "uncertain" | "accepted" | "finalized"
            )
        })
    {
        return Ok(OrchestrateOutcome::NotAdmitted);
    }
    // Closed funding admission permits only the query/finalize arms of the
    // recovery matrix. Prepared and rejected attempts cannot reach a writer.

    let Some(claimed) = claim_or_resume_intent(pool, intent_id).await? else {
        return Ok(OrchestrateOutcome::NotClaimed);
    };
    match claimed.side {
        crate::copytrading::execute::Side::Buy => crate::copytrading::timing::mark_buy(),
        crate::copytrading::execute::Side::Sell => crate::copytrading::timing::mark_sell(),
    }

    if let Some(attempt) = attempt {
        return walk_existing_attempt(
            pool,
            balance_reader,
            execution,
            envelopes,
            trade_history,
            marker,
            &claimed,
            attempt,
            now,
        )
        .await;
    }

    // Start advisory token lookups alongside sizing's strict collateral read.
    // Sizing keeps its original gate order and remains the only decision writer.
    let (sizing, book) = {
        let sizing = async {
            let _span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::Sizing);
            size_and_reserve(pool, balance_reader, &claimed).await
        };
        let prefetch = async {
            let (book, ()) = tokio::join!(prefetch_maker_book(pool, envelopes, &claimed), async {
                if claimed.side == crate::copytrading::execute::Side::Buy
                    && claimed.existing_decision.is_none()
                {
                    let _span = crate::copytrading::timing::span(
                        crate::copytrading::timing::Stage::MetadataWarm,
                    );
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(500),
                        envelopes.warm_metadata(&claimed.token_id, &claimed.condition_id),
                    )
                    .await;
                }
            });
            book
        };
        tokio::pin!(sizing, prefetch);
        tokio::select! {
            result = &mut sizing => {
                let book = if matches!(result, Ok(SizingOutcome::Decision(_))) {
                    prefetch.await
                } else { None };
                (result, book)
            }
            book = &mut prefetch => (sizing.await, book),
        }
    };
    let decision = match sizing? {
        SizingOutcome::Decision(decision) => decision,
        SizingOutcome::NeedsReconcile(reason) => {
            open_execute_case(pool, &claimed, reason).await?;
            return Ok(sizing_failure_outcome(reason));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(OrchestrateOutcome::Expired);
        }
        SizingOutcome::AdmissionClosed => return Ok(OrchestrateOutcome::NotAdmitted),
        // FUND-10: a cold or stale venue cash cache refuses this order
        // for now. It is recoverable, it is not a fault, and the intent
        // stays runnable. The background worker refreshes the cache; the
        // executor never falls back to a synchronous venue read.
        SizingOutcome::CashCacheNotReady(reason) => {
            crate::copytrading::venue_cash_cache::request_refresh();
            let intent_id = claimed.intent_id;
            eprintln!(
                "intent {intent_id}: venue cash cache is not ready ({reason}); no order was \
                 prepared and no venue request was made"
            );
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        SizingOutcome::Rejected(reason) => {
            if matches!(
                reason,
                "same-market balancing buy budget exceeds available collateral"
                    | "fixed tier buy budget exceeds available collateral"
                    | "fixed tier buy principal plus fee exceeds available collateral"
                    | "size_ratio buy budget exceeds available collateral"
                    | "fixed-share buy budget exceeds available collateral"
                    | "concurrent reservations consumed the available collateral"
            ) && crate::copytrading::execution_dependencies::cash_may_be_released(
                pool,
                claimed.intent_id,
            )
            .await
            .map_err(ExecuteError::Database)?
            {
                crate::venue::telemetry::checkpoint("pending_cash_wait");
                return Ok(OrchestrateOutcome::NotAdmitted);
            }
            reject_pre_submit_intent(pool, claimed.intent_id, reason).await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
        SizingOutcome::RejectedDetail(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
    };

    let envelope = if decision.maker_only {
        match prepare_maker_only_envelope(envelopes, pool, &claimed, &decision, now, book).await {
            Err(MakerOnlyError::BelowLeaderFloor(observation)) => {
                reject_pre_submit_intent(pool, intent_id, &observation.rejection_reason()).await?;
                record_maker_book_best_effort(pool, intent_id, &observation).await;
                return Ok(OrchestrateOutcome::Rejected);
            }
            Ok(maker) => {
                let attempt_number = next_attempt_number(pool, intent_id).await?;
                maker.observation.log_shadow(intent_id, attempt_number);
                load_or_prepare_attempt(pool, intent_id, attempt_number, &maker.envelope).await?;
                let attempt = load_latest_attempt(pool, intent_id).await?.ok_or_else(|| {
                    OrchestrateError::Execute(ExecuteError::Database(
                        "missing attempt after maker-only preparation".into(),
                    ))
                })?;
                persist_expected_venue_order_id(pool, intent_id, attempt.id, &attempt.envelope)
                    .await?;
                let outcome =
                    submit_prepared(pool, execution, marker, intent_id, attempt, now).await;
                record_maker_book_best_effort(pool, intent_id, &maker.observation).await;
                return outcome;
            }
            Err(MakerOnlyError::Expired) => {
                cancel_expired_intent(pool, claimed.intent_id).await?;
                return Ok(OrchestrateOutcome::Expired);
            }
            Err(MakerOnlyError::AdmissionClosed) => return Ok(OrchestrateOutcome::NotAdmitted),
            Err(MakerOnlyError::MarketSpec(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    intent_id,
                    &format!("maker-only GTD market-end lookup failed: {detail}"),
                )
                .await?;
                return Ok(OrchestrateOutcome::Rejected);
            }
            Err(MakerOnlyError::BestAsk(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    intent_id,
                    &format!("maker-only best-ask lookup failed: {detail}"),
                )
                .await?;
                return Ok(OrchestrateOutcome::Rejected);
            }
            Err(MakerOnlyError::Prepare(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    intent_id,
                    &format!("maker-only envelope preparation failed: {detail}"),
                )
                .await?;
                return Ok(OrchestrateOutcome::Rejected);
            }
        }
    } else {
        match envelopes.prepare(&decision).await {
            Ok(envelope) => envelope,
            Err(detail) => {
                // No request has crossed the venue boundary: the decision is
                // reserved but signing/preparation failed locally. Release the
                // reservation atomically with a durable pre-submit rejection;
                // never strand an in_progress intent or propagate an error that
                // a runner might blindly retry.
                reject_pre_submit_intent(
                    pool,
                    intent_id,
                    &format!("envelope preparation failed: {detail}"),
                )
                .await?;
                return Ok(OrchestrateOutcome::Rejected);
            }
        }
    };
    let attempt_number = next_attempt_number(pool, intent_id).await?;
    load_or_prepare_attempt(pool, intent_id, attempt_number, &envelope).await?;
    let attempt = load_latest_attempt(pool, intent_id).await?.ok_or_else(|| {
        OrchestrateError::Execute(ExecuteError::Database(
            "missing attempt after prepare".into(),
        ))
    })?;
    persist_expected_venue_order_id(pool, intent_id, attempt.id, &attempt.envelope).await?;
    let (outcome, book) = submit_with_fallback_book(
        pool,
        execution,
        marker,
        envelopes,
        &claimed,
        attempt.clone(),
        now,
    )
    .await?;
    maybe_retry_no_fak_once(
        pool,
        balance_reader,
        execution,
        envelopes,
        marker,
        &claimed,
        &attempt,
        outcome,
        now,
        book,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn walk_existing_attempt<B, E, F, H, M>(
    pool: &SqlitePool,
    balance_reader: &B,
    execution: &E,
    envelopes: &F,
    trade_history: &H,
    marker: &M,
    claimed: &ClaimedIntent,
    attempt: AttemptRow,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    E: CopyExecution,
    F: EnvelopeFactory,
    H: StrictTradeHistoryReader,
    M: SubmitAttemptMarker,
{
    if attempt.envelope.order_type == "FAK"
        && attempt.status == "finalized"
        && continuation::scheduled(pool, claimed.intent_id).await?
    {
        if !crate::copytrading::shared_funding::admission_open(pool, claimed.account_id)
            .await
            .map_err(ExecuteError::Database)?
        {
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        return submit_post_only_gtd_after_initial_no_fak(
            pool,
            balance_reader,
            execution,
            envelopes,
            marker,
            claimed,
            now,
            None,
        )
        .await;
    }
    if attempt.envelope.order_type == "FAK" && attempt.status == "accepted" {
        return match delayed_fak::fetch(pool, execution, claimed.intent_id).await? {
            Some(fetched) => delayed_fak::apply(pool, fetched, now).await,
            None => Ok(OrchestrateOutcome::NotClaimed),
        };
    }
    if attempt.envelope.order_type == "GTD" && attempt.status == "accepted" {
        // The same fetch/apply split as the poll path: the venue lookup is
        // the only network call here, and the apply half owns every write.
        let order_id = attempt.envelope.expected_taker_order_id.clone();
        let observation = execution
            .order_for_receipt(&crate::venue::types::OrderId(order_id.clone()))
            .await;
        return post_only_repricing::apply_with_repricing(
            pool,
            balance_reader,
            execution,
            envelopes,
            marker,
            GtdStatusFetch {
                intent_id: claimed.intent_id,
                attempt_id: attempt.id,
                order_id,
                observed_at: Utc::now(),
                observation,
            },
            now,
        )
        .await;
    }
    if let Some(outcome) = post_only_repricing::resume_ready(
        pool,
        balance_reader,
        execution,
        envelopes,
        marker,
        claimed,
        now,
    )
    .await?
    {
        return Ok(outcome);
    }
    let window_count = attempts_in_window(pool, claimed.intent_id).await?;
    match permitted_recovery_action(&attempt.status, true, window_count) {
        RecoveryAction::MarkSubmittingThenSubmit => {
            let (outcome, book) = submit_with_fallback_book(
                pool,
                execution,
                marker,
                envelopes,
                claimed,
                attempt.clone(),
                now,
            )
            .await?;
            maybe_retry_no_fak_once(
                pool,
                balance_reader,
                execution,
                envelopes,
                marker,
                claimed,
                &attempt,
                outcome,
                now,
                book,
            )
            .await
        }
        RecoveryAction::QueryFirst => {
            query_first(
                pool,
                execution,
                trade_history,
                claimed.intent_id,
                attempt,
                now,
            )
            .await
        }
        RecoveryAction::ReconcileOrFinalize => {
            reconcile_or_finalize(pool, execution, claimed.intent_id, attempt).await
        }
        RecoveryAction::MayPrepareNewAttempt => {
            if is_explicit_no_fak_rejection(pool, attempt.id).await? {
                return maybe_retry_no_fak_once(
                    pool,
                    balance_reader,
                    execution,
                    envelopes,
                    marker,
                    claimed,
                    &attempt,
                    OrchestrateOutcome::Rejected,
                    now,
                    None,
                )
                .await;
            }
            match prepare_new_attempt(pool, balance_reader, envelopes, claimed, now).await? {
                RetryPreparation::Prepared => {}
                RetryPreparation::Expired => return Ok(OrchestrateOutcome::Expired),
                RetryPreparation::Rejected => return Ok(OrchestrateOutcome::Rejected),
                RetryPreparation::NotAdmitted => return Ok(OrchestrateOutcome::NotAdmitted),
                RetryPreparation::Outcome(outcome) => return Ok(outcome),
            }
            let attempt = load_latest_attempt(pool, claimed.intent_id)
                .await?
                .ok_or_else(|| {
                    OrchestrateError::Execute(ExecuteError::Database(
                        "missing attempt after retry prepare".into(),
                    ))
                })?;
            persist_expected_venue_order_id(pool, claimed.intent_id, attempt.id, &attempt.envelope)
                .await?;
            submit_prepared(pool, execution, marker, claimed.intent_id, attempt, now).await
        }
        RecoveryAction::Blocked(reason) => {
            open_reconciliation_case(
                pool,
                claimed.intent_id,
                Some(attempt.id),
                "blocked_recovery",
                reason,
            )
            .await?;
            Ok(OrchestrateOutcome::Blocked(reason))
        }
    }
}
