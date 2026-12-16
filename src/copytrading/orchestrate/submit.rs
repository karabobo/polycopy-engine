use super::*;
use crate::copytrading::attempt_eligibility;

pub(super) async fn prepare_new_attempt<B, F>(
    pool: &SqlitePool,
    balance_reader: &B,
    envelopes: &F,
    claimed: &ClaimedIntent,
    now: DateTime<Utc>,
) -> Result<RetryPreparation, OrchestrateError>
where
    B: StrictAccountBalanceReader,
    F: EnvelopeFactory,
{
    if (claimed.side == crate::copytrading::execute::Side::Buy
        && no_fak_rejection_count(pool, claimed.intent_id).await? > 0)
        || continuation::scheduled(pool, claimed.intent_id).await?
    {
        return match prepare_fallback_gtd(pool, balance_reader, envelopes, claimed, now, None)
            .await?
        {
            None => Ok(RetryPreparation::Prepared),
            Some(OrchestrateOutcome::Expired) => Ok(RetryPreparation::Expired),
            Some(
                outcome @ (OrchestrateOutcome::NeedsReconcile(_)
                | OrchestrateOutcome::AccountFundsUncertain(_)),
            ) => Ok(RetryPreparation::Outcome(outcome)),
            Some(OrchestrateOutcome::NotAdmitted) => Ok(RetryPreparation::NotAdmitted),
            Some(_) => Ok(RetryPreparation::Rejected),
        };
    }
    let (sizing, book) = tokio::join!(
        size_and_reserve(pool, balance_reader, claimed),
        prefetch_maker_book(pool, envelopes, claimed),
    );
    let decision = match sizing? {
        SizingOutcome::Decision(decision) => decision,
        SizingOutcome::NeedsReconcile(reason) => {
            open_execute_case(pool, claimed, reason).await?;
            return Ok(RetryPreparation::Outcome(sizing_failure_outcome(reason)));
        }
        SizingOutcome::Expired => {
            cancel_expired_intent(pool, claimed.intent_id).await?;
            return Ok(RetryPreparation::Expired);
        }
        // FUND-10: see the fresh-path arm above. A cold or stale venue
        // cash cache defers this retry; it never becomes a venue request.
        SizingOutcome::CashCacheNotReady(reason) => {
            crate::copytrading::venue_cash_cache::request_refresh(claimed.account_id);
            let intent_id = claimed.intent_id;
            eprintln!(
                "intent {intent_id}: venue cash cache is not ready ({reason}); the retry stays \
                 unprepared and no venue request was made"
            );
            return Ok(RetryPreparation::NotAdmitted);
        }
        SizingOutcome::Rejected(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, reason).await?;
            return Ok(RetryPreparation::Rejected);
        }
        SizingOutcome::RejectedDetail(reason) => {
            reject_pre_submit_intent(pool, claimed.intent_id, &reason).await?;
            return Ok(RetryPreparation::Rejected);
        }
    };
    let envelope = if decision.maker_only {
        // `prepare_new_attempt` is only reached for a resumed intent that
        // already cleared the planning-time expiry check (via
        // `claim_or_resume_intent`'s decision_deadline_at gate). Re-running
        // a wall-clock comparison here would either double-gate the same
        // condition or, worse, race the deadline by the few hundred
        // microseconds between resume and prepare. The fresh-path check
        // stands; this resume path inherits it.
        match prepare_maker_only_envelope(envelopes, pool, claimed, &decision, now, book).await {
            Err(MakerOnlyError::BelowLeaderFloor(observation)) => {
                reject_pre_submit_intent(pool, claimed.intent_id, &observation.rejection_reason())
                    .await?;
                record_maker_book_best_effort(pool, claimed.intent_id, &observation).await;
                return Ok(RetryPreparation::Rejected);
            }
            Ok(maker) => {
                record_maker_book_best_effort(pool, claimed.intent_id, &maker.observation).await;
                let attempt_number = next_attempt_number(pool, claimed.intent_id).await?;
                maker
                    .observation
                    .log_shadow(claimed.intent_id, attempt_number);
                load_or_prepare_attempt(pool, claimed.intent_id, attempt_number, &maker.envelope)
                    .await?;
                return Ok(RetryPreparation::Prepared);
            }
            Err(MakerOnlyError::Expired) => {
                cancel_expired_intent(pool, claimed.intent_id).await?;
                return Ok(RetryPreparation::Expired);
            }
            Err(MakerOnlyError::MarketSpec(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("maker-only GTD market-end lookup failed: {detail}"),
                )
                .await?;
                return Ok(RetryPreparation::Rejected);
            }
            Err(MakerOnlyError::BestAsk(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("maker-only best-ask lookup failed: {detail}"),
                )
                .await?;
                return Ok(RetryPreparation::Rejected);
            }
            Err(MakerOnlyError::Prepare(detail)) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("maker-only envelope preparation failed: {detail}"),
                )
                .await?;
                return Ok(RetryPreparation::Rejected);
            }
        }
    } else {
        match envelopes.prepare(&decision).await {
            Ok(envelope) => envelope,
            Err(detail) => {
                reject_pre_submit_intent(
                    pool,
                    claimed.intent_id,
                    &format!("envelope preparation failed: {detail}"),
                )
                .await?;
                return Ok(RetryPreparation::Rejected);
            }
        }
    };
    let attempt_number = next_attempt_number(pool, claimed.intent_id).await?;
    load_or_prepare_attempt(pool, claimed.intent_id, attempt_number, &envelope).await?;
    Ok(RetryPreparation::Prepared)
}

/// Below the 500 ms fallback book deadline in `submit_prepared_with_book`.
const FALLBACK_MARKET_WARM_DEADLINE: std::time::Duration = std::time::Duration::from_millis(450);

pub(super) async fn submit_with_fallback_book<E: CopyExecution, F: EnvelopeFactory>(
    pool: &SqlitePool,
    execution: &E,
    marker: &impl SubmitAttemptMarker,
    envelopes: &F,
    claimed: &ClaimedIntent,
    attempt: AttemptRow,
    now: DateTime<Utc>,
) -> Result<(OrchestrateOutcome, Option<Result<BookObservation, String>>), OrchestrateError> {
    let mut eligible = attempt.envelope.order_type == "FAK"
        && claimed.side == crate::copytrading::execute::Side::Buy;
    if eligible {
        let eligibility = gtd_eligibility::cached_eligibility(
            envelopes,
            &claimed.condition_id,
            attempt.envelope.size.parse::<Decimal>().ok(),
        );
        eligibility.log(claimed.intent_id);
        eligible = !matches!(eligibility, gtd_eligibility::GtdEligibility::FakOnly { .. });
    }
    let mut book = None;
    // A no-match FAK falls back to a GTD that needs both the book and the
    // market spec. Both are read while the FAK is in flight. The market warm
    // is bounded below the 500 ms read deadline so it can never cost the book.
    let read = async {
        if eligible {
            let (book, _) = tokio::join!(
                envelopes.fetch_best_ask_for_maker_only(&claimed.token_id, claimed.leader_price),
                tokio::time::timeout(
                    FALLBACK_MARKET_WARM_DEADLINE,
                    envelopes.warm_gtd_market(&claimed.condition_id),
                ),
            );
            Some(book)
        } else {
            None
        }
    };
    let outcome = submit_prepared_with_book(
        pool,
        execution,
        marker,
        claimed.intent_id,
        claimed.account_id,
        attempt,
        now,
        read,
        &mut book,
    )
    .await?;
    Ok((outcome, book))
}

pub(super) async fn submit_prepared<E: CopyExecution>(
    pool: &SqlitePool,
    execution: &E,
    marker: &impl SubmitAttemptMarker,
    intent_id: i64,
    account_id: i64,
    attempt: AttemptRow,
    now: DateTime<Utc>,
) -> Result<OrchestrateOutcome, OrchestrateError> {
    submit_prepared_with_book(
        pool,
        execution,
        marker,
        intent_id,
        account_id,
        attempt,
        now,
        std::future::ready(None),
        &mut None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn submit_prepared_with_book<E, R>(
    pool: &SqlitePool,
    execution: &E,
    marker: &impl SubmitAttemptMarker,
    intent_id: i64,
    account_id: i64,
    attempt: AttemptRow,
    _now: DateTime<Utc>,
    read: R,
    book: &mut Option<Result<BookObservation, String>>,
) -> Result<OrchestrateOutcome, OrchestrateError>
where
    E: CopyExecution,
    R: std::future::Future<Output = Option<Result<BookObservation, String>>>,
{
    if attempt.envelope.order_type == "GTD" {
        if let Err(error) = ensure_gtd_order_id_before_submit(pool, intent_id, &attempt).await {
            open_reconciliation_case(
                pool,
                intent_id,
                Some(attempt.id),
                "blocked_recovery",
                &format!("GTD prepared order ID could not be verified before submission: {error}"),
            )
            .await?;
            return Ok(OrchestrateOutcome::NeedsReconcile(
                "GTD prepared order ID is not verified",
            ));
        }
    }
    // Preparation may have consumed the entire decision window. All marker
    // types share this last pre-boundary check with a freshly sampled clock.
    let now = Utc::now();
    if !attempt_eligibility::deadline_open(
        &mut *pool
            .acquire()
            .await
            .map_err(|e| ExecuteError::Database(e.to_string()))?,
        intent_id,
        now,
    )
    .await
    .map_err(ExecuteError::Database)?
    {
        cancel_expired_intent(pool, intent_id).await?;
        release_pre_boundary_failure(
            pool,
            attempt.id,
            "decision deadline expired before submission",
        )
        .await?;
        return Ok(OrchestrateOutcome::Expired);
    }
    if let Err(error) = marker
        .mark_submitting(pool, intent_id, attempt.id, now)
        .await
    {
        let reason = match &error {
            OrchestrateError::Persistent(
                crate::copytrading::persistent::PersistentError::Database(s),
            )
            | OrchestrateError::Reconcile(ReconcileError::Database(s)) => s.as_str(),
            _ => "",
        };
        if reason == crate::copytrading::execution_dependencies::WAIT {
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        if reason == attempt_eligibility::CONTINUATION_CONFLICT {
            open_reconciliation_case(
                pool,
                intent_id,
                Some(attempt.id),
                "unknown_submission",
                attempt_eligibility::CONTINUATION_CONFLICT,
            )
            .await?;
            return Ok(OrchestrateOutcome::NeedsReconcile(
                attempt_eligibility::CONTINUATION_CONFLICT,
            ));
        }
        // The supervisor or the cash cache closed admission while this
        // intent was in flight -- most often because the realtime link dropped,
        // the circuit breaker opened, the health lease expired, or another
        // lane's reconciliation closed the gate while this order was waiting
        // on a lock or a balance read. It is a refusal to act *now*, not a
        // failed attempt: keep the prepared attempt and its durable decision
        // so a later round can submit it, and release only the non-funding
        // pre-boundary reservation. Rejecting the attempt here stranded the
        // in_progress intent: the recovery scheduler drops rejected attempts,
        // planning is skipped while admission is closed, no expiry sweeper
        // existed, and the in_progress row kept the ledger non-quiescent, so
        // reconciliation could never reopen the gate.
        if matches!(
            error,
            OrchestrateError::Persistent(
                crate::copytrading::persistent::PersistentError::AdmissionClosed
            )
        ) {
            crate::copytrading::venue_cash_cache::request_refresh(account_id);
            release_pre_boundary_failure(pool, attempt.id, "submission admission is closed")
                .await?;
            return Ok(OrchestrateOutcome::NotAdmitted);
        }
        if matches!(
            error,
            OrchestrateError::Persistent(
                crate::copytrading::persistent::PersistentError::DecisionExpired
            )
        ) {
            cancel_expired_intent(pool, intent_id).await?;
            release_pre_boundary_failure(
                pool,
                attempt.id,
                "decision deadline expired before submission",
            )
            .await?;
            return Ok(OrchestrateOutcome::Expired);
        }
        // Three budget refusals mean the limit is working, not a fault: a
        // per-order ceiling (`OrderNotionalExceeded`, mapped by the marker
        // from the legacy BudgetExceeded branch), a per-Leader rolling
        // window (`LeaderBudgetExhausted`), and the account rolling window
        // (`AccountBudgetExhausted`). Every other error here is a reason to
        // stop; these are reasons to skip a signal. Without this arm they
        // reach the runner as EXIT_BUDGET_STATE, which systemd is told not
        // to restart, so the busiest Leader (or one full window) silently
        // halts copying for all the others -- precisely the coupling
        // per-Leader and account budgets exist to remove. It did: "leader
        // 2 rolling budget exhausted: used=9.36 requested=9.3590 cap=10"
        // stopped the engine for eight hours, and at the planned leader 2
        // ratio bump the account ceiling would do the same for everyone.
        // Nothing crossed the venue boundary, and no reservation was taken,
        // so the attempt and its intent close out exactly like any other
        // pre-submit rejection.
        if matches!(
            error,
            OrchestrateError::Persistent(
                crate::copytrading::persistent::PersistentError::LeaderBudgetExhausted { .. }
                    | crate::copytrading::persistent::PersistentError::OrderNotionalExceeded { .. }
                    | crate::copytrading::persistent::PersistentError::AccountBudgetExhausted { .. }
            )
        ) {
            // A budget exhaustion is that limit working, not a fault: nothing
            // crossed the venue boundary, no reservation was taken, and the
            // other signals are unaffected. The runner reads the persisted
            // `rejection_reason` afterwards to log a "rejected: <reason>"
            // line that satisfies the ops panel's important-only filter
            // (which keys on the token "rejected").
            let reason = error.to_string();
            if !mark_attempt_rejected(pool, intent_id, attempt.id, &reason).await? {
                return Ok(OrchestrateOutcome::NeedsReconcile(
                    "rejection conflicts with execution evidence",
                ));
            }
            reject_pre_submit_intent(pool, intent_id, &reason).await?;
            return Ok(OrchestrateOutcome::Rejected);
        }
        return Err(error);
    }
    crate::copytrading::timing::submit_started();
    let submit_span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::Submit);
    let submit = async {
        let reply = execution.submit_feedback(&attempt.envelope).await;
        drop(submit_span);
        crate::copytrading::timing::submit_replied();
        reply
    };
    // Poll submission first, after the durable boundary marker. The book is
    // advisory and bounded; it cannot turn an uncertain write into a retry.
    let read = async {
        tokio::time::timeout(std::time::Duration::from_millis(500), read)
            .await
            .unwrap_or_else(|_| Some(Err("fallback book read timed out".into())))
    };
    tokio::pin!(submit, read);
    let reply = tokio::select! {
        biased;
        reply = &mut submit => {
            // Filled/partial/uncertain orders never need a fallback book and
            // must not wait for this optional read.
            if matches!(&reply, Err(SubmitError::Rejected(detail)) if detail.contains("no orders found to match with FAK order")) {
                let _span = crate::copytrading::timing::span(crate::copytrading::timing::Stage::FallbackBookWait);
                *book = read.await;
            }
            reply
        }
        observation = &mut read => {
            *book = observation;
            submit.await
        }
    };
    // The venue reply changes balance/allowance visibility; wake the cash
    // cache so the next admission sees it without waiting for a poll.
    crate::copytrading::venue_cash_cache::request_refresh(account_id);
    use crate::copytrading::feedback::{ExecutionState, Feedback};
    use crate::venue::execution_contract::SubmissionFeedback;
    match reply {
        Ok(SubmissionFeedback::Matched(receipt)) => {
            accept_feedback(
                pool,
                intent_id,
                attempt.id,
                Feedback {
                    execution: ExecutionState::Matched,
                    matched_qty: Some(receipt.filled_qty()),
                    confirmed_qty: None,
                    principal: receipt.executed_principal(),
                },
            )
            .await?;
            Ok(OrchestrateOutcome::Resting)
        }
        Ok(SubmissionFeedback::Accepted) => {
            mark_attempt_accepted(pool, intent_id, attempt.id).await?;
            Ok(OrchestrateOutcome::Resting)
        }
        Ok(SubmissionFeedback::Settled(receipt)) => {
            if attempt.envelope.order_type == "GTD" {
                mark_attempt_accepted(pool, intent_id, attempt.id).await?;
                return Ok(OrchestrateOutcome::Resting);
            }
            // A confirmed receipt and accepted/finalized state commit together.
            match finalize_receipt(pool, intent_id, attempt.id, &receipt).await {
                Err(ExecuteError::SettlementPending) => return Ok(OrchestrateOutcome::Resting),
                result => result?,
            }
            Ok(OrchestrateOutcome::Filled {
                filled_qty: receipt.filled_qty(),
            })
        }
        Err(SubmitError::Delayed(_)) if attempt.envelope.order_type == "FAK" => {
            accept_feedback(
                pool,
                intent_id,
                attempt.id,
                Feedback::state(ExecutionState::Delayed),
            )
            .await?;
            Ok(OrchestrateOutcome::Resting)
        }
        Err(SubmitError::Delayed(detail) | SubmitError::Transport(detail)) => {
            mark_attempt_uncertain_after_submission_error(pool, intent_id, attempt.id, &detail)
                .await?;
            crate::venue::telemetry::checkpoint("uncertain_commit");
            Ok(OrchestrateOutcome::Uncertain)
        }
        Err(SubmitError::Rejected(detail)) => {
            if !mark_attempt_rejected(pool, intent_id, attempt.id, &detail).await? {
                return Ok(OrchestrateOutcome::NeedsReconcile(
                    "rejection conflicts with execution evidence",
                ));
            }
            release_pre_boundary_failure(pool, attempt.id, "venue definitively rejected order")
                .await?;
            crate::venue::telemetry::checkpoint("rejection_commit");
            // A precision/amount rejection of a post-only GTD is not a
            // moving-book condition. Retrying the same invalid quantity with
            // another signature can exhaust the account-wide retry budget.
            // The venue definitively refused this attempt; close its intent
            // before a runner tick can prepare another one.
            if attempt.envelope.order_type == "GTD" && is_gtd_amount_rejection(&detail) {
                reject_pre_submit_intent(pool, intent_id, &detail).await?;
            }
            // An explicit no-FAK response is a definitive zero-fill result.
            // The caller may perform exactly one fresh-book retry with a new
            // envelope; all other definitive rejections remain ordinary
            // rejected attempts. Transport errors stay query-first above.
            Ok(OrchestrateOutcome::Rejected)
        }
        Err(SubmitError::Local(detail)) => {
            // AGENTS.md distinguishes three classes of submit error.
            // `Local` is the *most* definitively pre-boundary: the
            // request never left the process (reconstruction / signing /
            // serialization failed before the HTTP boundary). Unlike
            // `Rejected` (venue definitively refused before creating
            // an order -- it *was* sent), `Local` cannot have crossed
            // the boundary by definition, so the rolling-budget
            // reservation is unconditionally releaseable here, and the
            // reconciliation case must be opened so the operator
            // dashboard can read the audit trail.
            //
            // The release + case-open MUST happen atomically. P0-3 step 5
            // (regression-audit high finding) collapsed the two
            // transactions into a single helper so a crash between the
            // release and the case-open can no longer free the rolling-
            // budget USDC without leaving an audit case behind.
            crate::copytrading::reconcile::open_local_submission_failure_case(
                pool, intent_id, attempt.id, &detail,
            )
            .await?;
            Ok(OrchestrateOutcome::NeedsReconcile(
                "local submission failure",
            ))
        }
    }
}

/// A historical prepared GTD may have committed its immutable envelope just
/// before the process died, leaving the separate order-ID write undone. It is
/// safe to complete that write only while the row is still prepared and only
/// with the ID already recorded in that same envelope. This commits before
/// the submission marker, which in turn commits before venue I/O.
pub(super) async fn ensure_gtd_order_id_before_submit(
    pool: &SqlitePool,
    intent_id: i64,
    attempt: &AttemptRow,
) -> Result<(), OrchestrateError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    let row: Option<(String, Option<String>, String)> = sqlx::query_as(
        "SELECT status, venue_order_id, envelope_json FROM order_attempts WHERE id = ? AND intent_id = ?",
    )
    .bind(attempt.id)
    .bind(intent_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))?;
    let Some((status, stored_id, raw_envelope)) = row else {
        return Err(OrchestrateError::Reconcile(ReconcileError::AttemptNotFound));
    };
    let stored_envelope: PreparedOrderEnvelope = serde_json::from_str(&raw_envelope)
        .map_err(|_| OrchestrateError::Reconcile(ReconcileError::InvalidEnvelope))?;
    let expected_id = attempt.envelope.expected_taker_order_id.as_str();
    if status != "prepared"
        || stored_envelope != attempt.envelope
        || stored_envelope.order_type != "GTD"
        || expected_id.trim().is_empty()
        || expected_id.trim() != expected_id
    {
        return Err(OrchestrateError::Reconcile(ReconcileError::InvalidEnvelope));
    }
    match stored_id.as_deref() {
        Some(id) if id == expected_id => {}
        Some(_) => {
            return Err(OrchestrateError::Reconcile(
                ReconcileError::ConflictingRecoveredOrderId,
            ));
        }
        None => {
            let updated = sqlx::query(
                "UPDATE order_attempts SET venue_order_id = ? \
                 WHERE id = ? AND intent_id = ? AND status = 'prepared' AND venue_order_id IS NULL",
            )
            .bind(expected_id)
            .bind(attempt.id)
            .bind(intent_id)
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                OrchestrateError::Execute(ExecuteError::Database(error.to_string()))
            })?;
            if updated.rows_affected() != 1 {
                return Err(OrchestrateError::Reconcile(
                    ReconcileError::InvalidAttemptTransition,
                ));
            }
        }
    }
    tx.commit()
        .await
        .map_err(|error| OrchestrateError::Execute(ExecuteError::Database(error.to_string())))
}

pub(super) fn is_gtd_amount_rejection(detail: &str) -> bool {
    let message = detail.to_ascii_lowercase();
    (message.contains("amount") || message.contains("size"))
        && (message.contains("precision")
            || message.contains("decimal")
            || message.contains("minimum")
            || message.contains("invalid"))
}
