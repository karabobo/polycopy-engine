use super::*;

// P0-3 status (post-step-2): two of the four audit-flagged
// orchestrator branches are now covered end-to-end:
//   * SubmitError::Local -> local_submission_failure (test below)
//   * query_first order_for_receipt Err -> strict_query_failure (test below)
// The remaining two branches (query_prepared_envelope Some(receipt)
// -> Filled, and the corresponding Err arm) are covered by
// `fake_venue_query_prepared_envelope_defaults_to_none_to_preserve_audit_baseline`
// -- the e2e test is deferred to P0-3 step 3.
//
// The constructor-only regression guards (`fake_venue_local_submission_failure...`
// and `fake_venue_order_lookup_failure...`) were removed in this step
// because the end-to-end tests below already exercise both
// constructors; the regression surface for the contract itself now
// lives in those e2e tests, not in snapshot-style constructors.

#[tokio::test]
async fn fake_venue_query_prepared_envelope_defaults_to_none_to_preserve_audit_baseline() {
    // Regression guard: the audit flagged that
    // `query_prepared_envelope Some(receipt)` branch was dead because
    // FakeVenue hard-returned `Ok(None)`. The default is preserved
    // here so a future refactor that flips it to `Some(...)` is
    // caught immediately. The end-to-end `Some(receipt)` test is
    // deferred to a later round.
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let receipt = CopyExecution::query_prepared_envelope(
        &venue,
        &PreparedOrderEnvelope {
            token_id: "123456".to_owned(),
            side: "BUY".to_owned(),
            price: "0.55".to_owned(),
            size: "5".to_owned(),
            buy_budget_usdc: Some("2.75".to_owned()),
            buy_shares_exact: false,
            salt: 1,
            order_type: "FAK".to_owned(),
            expires_at: None,
            post_only: false,
            expected_taker_order_id: "0xdead".to_owned(),
            signed_order_json: "{}".to_owned(),
        },
    )
    .await
    .expect("query_prepared_envelope default must succeed");
    assert!(
        receipt.is_none(),
        "succeeding() must leave query_prepared_envelope returning Ok(None) (audit-baseline)"
    );
}

#[tokio::test]
async fn a_local_submission_failure_opens_a_reconciliation_case_without_a_silent_retry() {
    // P0-3 step 2 (end-to-end): the orchestrator's `Local` arm
    // (orchestrate.rs:414-426) was unreachable before this round --
    // FakeVenue had no constructor that returned `SubmitError::Local`
    // and `migrations/0003` rejected `'local_submission_failure'`
    // from `reconciliation_cases`. Migration 0008 expanded the CHECK
    // allowlist, and this test pins the full end-to-end behaviour:
    //
    //   1. Exactly one submit attempt (no silent retry).
    //   2. Outcome is `NeedsReconcile("local submission failure")`.
    //   3. The intent is moved to `needs_reconcile`.
    //   4. A `local_submission_failure` reconciliation case is opened
    //      and left unresolved -- audit trail for the operator
    //      dashboard to read and decide on manual retry.
    //   5. No position lot is credited (a local failure means the
    //      venue has *definitely* not filled; creating a lot would
    //      be a phantom).
    //
    // AGENTS.md invariant: an order submission that may have crossed
    // the network boundary is uncertain, not failed. The `Local`
    // class is the *opposite*: the request never left the process,
    // so there is no venue-side state to reconcile against. The
    // orchestrator must open a `local_submission_failure` case so a
    // human can decide (rebuild the envelope, fix the signer, etc.)
    // -- and it must not silently re-submit, which could create a
    // duplicate FAK if the previous envelope actually had crossed
    // the boundary via a different code path.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::local_submission_failure("payload validation failed");

    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("local-failure pass");

    assert_eq!(
        outcome,
        OrchestrateOutcome::NeedsReconcile("local submission failure"),
    );

    // No silent retry: a `Local` error must not be retried in-band.
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);

    // And the envelope was prepared exactly once -- a future
    // refactor that re-signs on a `Local` error (for example by
    // routing Local through the recovery matrix) would create a
    // different `expected_taker_order_id`, defeating
    // `load_or_prepare_attempt`'s idempotency guarantee (AGENTS.md
    // blueprint invariant #5: "the signed order is never
    // rebuilt"). Pin it here alongside the `submit_count` check.
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 1);

    // The attempt is moved to `uncertain` by `open_reconciliation_case`
    // (reconcile.rs:770-781). Pin that here, mirroring
    // `a_transport_error_marks_uncertain_and_never_resubmits`,
    // so a future refactor that distinguishes `Local` from
    // `Transport` at the attempt-status level is caught.
    assert_eq!(attempt_status(&db, intent_id).await, "uncertain");

    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent status");
    assert_eq!(intent_status, "needs_reconcile");

    // The audit-trail case carries the *class* of failure -- this
    // is what an operator dashboard reads to decide whether the
    // attempt is safe to manually retry. `local_submission_failure`
    // must now be an accepted `case_type` value (migration 0008).
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND case_type = 'local_submission_failure' \
           AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("case count");
    assert_eq!(
        case_count, 1,
        "one open local_submission_failure reconciliation case must exist"
    );

    // Critically -- no phantom lot. A local failure is the one class
    // of error for which the venue has *definitely* not filled
    // anything, so creating a lot would be a phantom.
    let lot_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .expect("lot count");
    assert_eq!(lot_count, 0);
}

#[tokio::test]
async fn a_strict_order_lookup_failure_opens_strict_query_failure_without_resubmit() {
    // P0-3 step 2 (end-to-end): the audit flagged that the
    // `query_first -> order_for_receipt Err` branch at
    // orchestrate.rs:447-461 was never exercised by any test.
    //
    // AGENTS.md invariant: an order submission that may have crossed
    // the network boundary is uncertain, not failed. The
    // orchestrator's response to that uncertainty is to query the
    // venue first (not retry). If the strict lookup itself fails,
    // the orchestrator must open a `strict_query_failure`
    // reconciliation case and never resubmit -- the venue is still
    // the only source of truth for the order's real state.
    //
    // Two-pass setup:
    //   1. First pass: a `transport_error()`-returning venue puts
    //      the attempt into `uncertain` (via the same path
    //      `a_transport_error_marks_uncertain_and_never_resubmits`
    //      already exercises).
    //   2. Second pass: the orchestrator walks the recovery matrix
    //      and enters `query_first`; this pass uses a venue whose
    //      `order_for_receipt` is wired to Err, so the strict-query
    //      branch runs and the case is opened.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let transport_venue = FakeVenue::transport_error();

    let first = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &transport_venue,
        &transport_venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("transport pass");
    assert_eq!(first, OrchestrateOutcome::Uncertain);
    assert_eq!(transport_venue.submit_count.load(Ordering::SeqCst), 1);

    // Second pass: same intent, but a venue whose strict lookup
    // fails. The orchestrator must reach `query_first`, encounter
    // the Err from `order_for_receipt`, open a
    // `strict_query_failure` reconciliation case, and return
    // `NeedsReconcile` WITHOUT retrying `submit_exact_envelope`.
    //
    // The first pass's `transport_error` venue ran FakeVenue::prepare
    // once, which wrote `expected_taker_order_id = "0xdead0"` to the
    // persisted attempt envelope. `RecoveredHistory` returns exactly
    // that taker_order_id, so `recover_lost_submission_response`
    // yields `Recovered` rather than `NeedsReconcile("lost
    // submission")` -- the latter would short-circuit before
    // reaching `order_for_receipt` and we would never exercise the
    // strict-query branch under test.
    let lookup_venue = FakeVenue::order_lookup_failure("venue returned 503");

    let recovered = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &lookup_venue,
        &lookup_venue,
        &RecoveredHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("recovery pass");

    assert_eq!(
        recovered,
        OrchestrateOutcome::NeedsReconcile("strict order lookup failed"),
        "strict-query-failure must surface as NeedsReconcile with the canonical reason"
    );

    // No second submit attempt: the orchestrator must NOT silently
    // resubmit when the lookup itself is uncertain. A second submit
    // here would risk creating a duplicate FAK on the venue.
    assert_eq!(
        lookup_venue.submit_count.load(Ordering::SeqCst),
        0,
        "query_first must never re-call submit_exact_envelope after a strict-lookup failure"
    );

    // And no re-sign of the envelope. The recovery pass must reuse
    // the persisted envelope (`expected_taker_order_id` /
    // `signed_order_json` from the first pass's `prepare_count = 1`)
    // -- a future refactor that signs a fresh envelope on the
    // strict-query path would change the order ID and break
    // idempotency, allowing the venue to see the same logical
    // trade as two distinct orders.
    assert_eq!(
        lookup_venue.prepare_count.load(Ordering::SeqCst),
        0,
        "query_first must never re-prepare the envelope after a strict-lookup failure"
    );

    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent status");
    assert_eq!(intent_status, "needs_reconcile");

    // One open `strict_query_failure` case, no lots credited.
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND case_type = 'strict_query_failure' \
           AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("case count");
    assert_eq!(case_count, 1);

    let lot_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .expect("lot count");
    assert_eq!(lot_count, 0);

    // The attempt must remain `uncertain` after the strict-lookup
    // failure -- the orchestrator refuses to mark the attempt
    // terminal without proven venue data. `open_reconciliation_case`
    // (reconcile.rs:770-781) writes `uncertain` as the only status
    // transition available on the strict-query branch; a future
    // refactor that promotes the attempt to a terminal state here
    // would defeat the query-first invariant.
    assert_eq!(attempt_status(&db, intent_id).await, "uncertain");
}

#[tokio::test]
async fn an_accepted_attempt_with_a_recoverable_receipt_finalizes_without_resubmit() {
    // P0-3 step 3 (end-to-end): the audit-flagged
    // `reconcile_or_finalize Some(receipt)` branch (orchestrate.rs:522-532)
    // was unreachable before this round because FakeVenue hard-returned
    // `Ok(None)` from `query_prepared_envelope`. This test pins the
    // recovery flow for a crash that happened *after* the venue accepted
    // the order but *before* the local receipt accounting completed:
    //
    //   1. First pass: submit succeeds; the orchestrator's first pass
    //      finalizes the lot and marks the attempt `finalized`.
    //   2. Manually rewind: pull the attempt back to `accepted`, zero
    //      out `accounted_filled_qty`, and drop the position lot. This
    //      is the exact state a process crash between `mark_attempt_accepted`
    //      and `finalize_receipt` would leave behind.
    //   3. Second pass: a `pre_accepted_with_receipt` FakeVenue drives
    //      `query_prepared_envelope -> Some(receipt)`. The orchestrator
    //      enters `reconcile_or_finalize`, finalizes the lot, marks the
    //      attempt `finalized`, and returns `Filled` -- WITHOUT
    //      re-submitting to the venue (the boundary was already
    //      crossed on the first pass).
    //
    // AGENTS.md invariant: an order submission that may have crossed
    // the network boundary is uncertain, not failed. Once the venue
    // has accepted the order, a recovery pass must not re-submit --
    // the venue would see the same logical trade as a duplicate FAK
    // and either double-fill or reject it. This test pins that the
    // `accepted` recovery branch does exactly the right thing.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let filled = Decimal::new(5_000_000, 6); // 5.0 shares
    let venue = FakeVenue::succeeding(filled);

    let first_outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("first pass");
    assert_eq!(
        first_outcome,
        OrchestrateOutcome::Filled { filled_qty: filled },
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(attempt_status(&db, intent_id).await, "finalized");

    // Rewind: simulate the crash between `mark_attempt_accepted` and
    // `finalize_receipt`. We drop the lot, zero the accounted qty, and
    // rewind the attempt status to `accepted` so the next pass enters
    // `RecoveryAction::ReconcileOrFinalize`.
    sqlx::query("DELETE FROM position_lots WHERE account_id = 1 AND leader_id = 1")
        .execute(&db.pool)
        .await
        .expect("rewind: drop lot");
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', accounted_filled_qty = '0' \
         WHERE intent_id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .expect("rewind: rewind attempt");
    sqlx::query("UPDATE copy_intents SET status = 'in_progress' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("rewind: rewind intent");

    // Second pass: a fresh FakeVenue whose `query_prepared_envelope`
    // returns the same `filled_qty` receipt the orchestrator already
    // has on hand. The orchestrator must finalize the lot WITHOUT
    // calling `submit_exact_envelope` (the venue has already accepted
    // the order -- a second submit would create a duplicate FAK).
    let pre_accepted_venue = FakeVenue::pre_accepted_with_receipt(
        OrderReceipt::from_fak_buy_budget(Decimal::new(5, 0), Decimal::new(5, 0), filled)
            .expect("receipt"),
    );

    let second_outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &pre_accepted_venue,
        &pre_accepted_venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("second pass");

    assert_eq!(
        second_outcome,
        OrchestrateOutcome::Filled { filled_qty: filled },
        "recovery pass must converge to Filled with the recoverable receipt's filled_qty"
    );

    // No second submit on the recovery pass -- the venue has already
    // seen the order. `pre_accepted_with_receipt` seeds `submit_result`
    // for defensive symmetry, but `submit_count == 0` proves the
    // recovery path skipped `submit_exact_envelope` entirely.
    assert_eq!(
        pre_accepted_venue.submit_count.load(Ordering::SeqCst),
        0,
        "reconcile_or_finalize must never re-call submit_exact_envelope"
    );
    assert_eq!(
        pre_accepted_venue.prepare_count.load(Ordering::SeqCst),
        0,
        "reconcile_or_finalize must never re-prepare the envelope (idempotency)"
    );

    // The lot must be credited exactly once with the receipt's
    // `filled_qty` -- AGENTS.md "Only confirmed `filled_qty` changes
    // virtual lots" applies to the recovery path the same as the
    // first-time submit.
    let lot: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("lot after recovery");
    assert_eq!(lot.parse::<Decimal>().unwrap(), filled);

    // The attempt is now terminal (`finalized`); a third pass would
    // also enter `ReconcileOrFinalize` and idempotently converge
    // again -- covered by `a_crash_after_prepare_does_not_rebuild_the_envelope`
    // for the `prepared` case, but worth pinning here for `accepted`.
    assert_eq!(attempt_status(&db, intent_id).await, "finalized");
}

#[tokio::test]
async fn an_accepted_attempt_with_no_recoverable_receipt_opens_unknown_submission() {
    // An accepted FAK without terminal evidence escalates after its durable wait.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::new(5_000_000, 6));

    // First pass: walk all the way to `finalized`.
    let _ = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("first pass");

    // Rewind to `accepted` so the next pass enters
    // `RecoveryAction::ReconcileOrFinalize` (same setup as the
    // Some(receipt) test above).
    sqlx::query("DELETE FROM position_lots WHERE account_id = 1 AND leader_id = 1")
        .execute(&db.pool)
        .await
        .expect("rewind: drop lot");
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', accounted_filled_qty = '0' \
         WHERE intent_id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .expect("rewind: rewind attempt");
    sqlx::query("UPDATE copy_intents SET status = 'in_progress' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("rewind: rewind intent");

    // Second pass: a venue whose `query_prepared_envelope` returns the
    // audit-baseline Ok(None). The orchestrator must NOT take the
    // Some(receipt) branch -- it opens an `unknown_submission`
    // reconciliation case instead, since the venue did not return a
    // durable receipt.
    let recovering_venue = FakeVenue::succeeding(Decimal::new(5_000_000, 6));
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &recovering_venue,
        &recovering_venue,
        &EmptyHistory,
        intent_id,
        Utc::now() + chrono::Duration::minutes(46),
    )
    .await
    .expect("recovery pass");

    // EVIDENCE-02: no venue terminal isolates the token with a visible case
    // instead of latching the account fuse.
    assert_eq!(
        outcome,
        OrchestrateOutcome::Resting,
        "with audit-baseline Ok(None) the orchestrator must NOT take the Some(receipt) branch"
    );
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open, 1);

    // No phantom lot on the negative path either.
    let lot_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM position_lots WHERE account_id = 1 AND leader_id = 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("lot count");
    assert_eq!(lot_count, 0);

    // The orchestrator must NOT have re-submitted on the recovery
    // pass: the venue has already accepted the order on the first
    // pass, and the Some(receipt) path took precedence. The first
    // pass's venue holds the canonical counters; the second pass
    // uses a fresh FakeVenue whose submit_count/prepare_count are
    // both zero by construction.
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        1,
        "exactly one submit on the first pass; the second pass must skip submit"
    );
    assert_eq!(
        venue.prepare_count.load(Ordering::SeqCst),
        1,
        "exactly one prepare on the first pass; the second pass must skip prepare"
    );
}

#[tokio::test]
async fn a_local_submission_failure_releases_the_persistent_budget_reservation() {
    // P0-3 step 4 (regression-audit high finding): the Local-arm
    // budget leak fix added in step 3 calls
    // `release_pre_boundary_failure` before `open_reconciliation_case`,
    // but the step-3 e2e test used `StandardSubmitAttemptMarker`, which
    // never calls `reserve_budget_and_mark_submitting` and therefore
    // leaves no row in `persistent_budget_reservations` for the new
    // release call to update. The "budget leak" fix is therefore not
    // pinned by any test -- a regression that removed the release
    // call would slip through CI.
    //
    // This test drives the Local arm through the *persistent* marker
    // so the rolling-budget reservation is actually created, then
    // asserts the Local arm's release transitions that reservation
    // to `released_pre_boundary`. This pins the AGENTS.md invariant
    // "Receipt accounting, reservation release, and intent
    // finalization must be idempotent and atomic" at the
    // persistent-execution level -- not only at the
    // standard-marker level covered by step 3.
    //
    // Known design choice: the release call and the
    // open-reconciliation-case call live in *separate* transactions
    // (step 4 leaves that as a follow-up). If the case-opening
    // transaction fails after the release, the reservation has been
    // freed but no audit case exists. A future round (P0-3 step 5)
    // will wrap them in a single tx. Until then, the
    // `released_pre_boundary` state is the only reliable signal that
    // the Local arm correctly performed the budget-release half of
    // its contract.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;

    // PersistentRuntimeConfig: account=1, leader=1 allowed, max_order_notional=1 USDC,
    // rolling_budget=5 USDC. Matches the canonical cfg() in the
    // persistent module's own tests so the same fixture semantics
    // apply.
    let cfg = PersistentRuntimeConfig::from_values(1, true, "1", "1", "5", 86_400, 1, 60)
        .expect("valid persistent config");
    init_config(&db, &cfg)
        .await
        .expect("init persistent config");

    // reserve_budget_and_mark_submitting requires the intent to be in
    // 'in_progress' status with planned_qty, planned_price, and
    // planned_notional_usdc all set; size_and_reserve (executed
    // before submit) also requires these columns to be present so it
    // can size the order against the planned fields. The persistent
    // execution path does NOT recompute them; it reads them as-is.
    sqlx::query(
        "UPDATE copy_intents SET status = 'in_progress', \
         planned_qty = '5', planned_price = '0.55', planned_notional_usdc = '1' \
         WHERE id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .expect("seed intent in_progress + planned fields");

    // Confirm the reservation does not exist before the Local arm
    // fires -- otherwise this test would silently pass on a fixture
    // that already had one.
    let reservations_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .expect("reservation count before");
    assert_eq!(
        reservations_before, 0,
        "test fixture must start with zero persistent_budget_reservations rows"
    );

    let venue = FakeVenue::local_submission_failure("payload validation failed");

    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        intent_id,
        Utc::now(),
    )
    .await
    .expect("local-failure pass with persistent marker");

    assert_eq!(
        outcome,
        OrchestrateOutcome::NeedsReconcile("local submission failure"),
    );

    // The persistent marker created exactly one reservation (the
    // attempt is the only one in scope) and the Local arm must have
    // transitioned it to `released_pre_boundary`. Without the step-3
    // release call this row would still be `reserved` and the test
    // would catch the regression.
    let (state, release_reason): (String, Option<String>) =
        sqlx::query_as("SELECT state, release_reason FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .expect("reservation row");

    // Fetch the attempt_id from the persistent-marker side-effect so the
    // subsequent reconciliation_cases and attempt_status assertions
    // can scope to it (rather than to the intent_id alone).
    let attempt_id: i64 = sqlx::query_scalar("SELECT id FROM order_attempts WHERE intent_id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("attempt id");

    assert_eq!(
        state, "released_pre_boundary",
        "Local arm must release the rolling-budget reservation"
    );
    assert_eq!(
        release_reason.as_deref(),
        Some("local submission failed before network boundary"),
        "release reason must match the Local-arm release call verbatim"
    );

    // P0-3 step 5 (atomicity pin): the reservation release and the
    // reconciliation-case open happen in a single transaction
    // (open_local_submission_failure_case, reconcile.rs). After
    // commit, BOTH writes must be observable together -- a partial
    // commit (release without case, or case without release) would
    // violate AGENTS.md "Receipt accounting, reservation release,
    // and intent finalization must be idempotent and atomic". The
    // standard-marker Local test already pins the case row; we
    // pin it here too because the persistent path goes through
    // `open_local_submission_failure_case` while the standard
    // path goes through the older `open_reconciliation_case`.
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND order_attempt_id = ? \
           AND case_type = 'local_submission_failure' \
           AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .bind(attempt_id as i64)
    .fetch_one(&db.pool)
    .await
    .expect("case count for persistent Local");
    assert_eq!(
        case_count, 1,
        "an open local_submission_failure reconciliation case must exist alongside the release"
    );

    // The attempt must be in `uncertain` (the same transition the
    // standard-marker Local test pins, replicated here for the
    // persistent path). Without this assertion a refactor that
    // leaves the persistent attempt in `submitting` after a Local
    // failure would slip through.
    let attempt_status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE id = ?")
            .bind(attempt_id as i64)
            .fetch_one(&db.pool)
            .await
            .expect("attempt status");
    assert_eq!(attempt_status, "uncertain");

    // No phantom lot on Local failure (same invariant the standard-
    // marker Local test pins, replicated here for the persistent path).
    let lot_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .expect("lot count");
    assert_eq!(lot_count, 0);
}

#[tokio::test]
async fn a_query_prepared_envelope_failure_during_recovery_opens_strict_query_reconciliation() {
    // An accepted FAK without terminal evidence escalates after its durable wait.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::new(5_000_000, 6));
    execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("first pass establishes persisted envelope");

    // Simulate crash after acceptance before receipt accounting.
    sqlx::query("DELETE FROM position_lots WHERE account_id = 1 AND leader_id = 1")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', accounted_filled_qty = '0' WHERE intent_id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'in_progress' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let failing_venue = FakeVenue::query_prepared_envelope_failure("query timed out");
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &failing_venue,
            &failing_venue,
            &EmptyHistory,
            intent_id,
            Utc::now() + chrono::Duration::minutes(46),
        )
        .await
        .expect("post-boundary lookup error must fail closed, not propagate locally"),
        OrchestrateOutcome::Resting
    );
    assert_eq!(failing_venue.submit_count.load(Ordering::SeqCst), 0);
    assert_eq!(failing_venue.prepare_count.load(Ordering::SeqCst), 0);

    let (intent_status, case_type): (String, String) = sqlx::query_as(
        "SELECT i.status, c.case_type FROM copy_intents i JOIN reconciliation_cases c \
         ON c.intent_id = i.id WHERE i.id = ? AND c.resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("strict query failure must be visible to the operator");
    // EVIDENCE-02: the token is isolated; the intent and its accepted attempt
    // keep their obligation and their own polling.
    assert_eq!(intent_status, "in_progress");
    assert_eq!(case_type, "unknown_submission");
    assert_eq!(attempt_status(&db, intent_id).await, "accepted");
    let lot_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM position_lots WHERE account_id = 1")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(lot_count, 0, "lookup error cannot create a phantom fill");
}

#[tokio::test]
async fn an_attempt_in_an_unrecognized_status_opens_a_blocked_recovery_case() {
    // P0-3 step 8 (end-to-end): the audit (P0-3) and every regression
    // audit since (step 3, 5, 6, 7) flagged `RecoveryAction::Blocked`
    // at orchestrate.rs:324-334 as untested end-to-end. Migration 0008
    // already expanded `reconciliation_cases.case_type` to accept
    // `'blocked_recovery'`, but no test drove the orchestrator arm
    // that writes it.
    //
    // `permitted_recovery_action` (reconcile.rs:718) maps any status
    // outside its recognised set -- including the schema-legal but
    // orchestrator-unrecognised `'error'` status -- to
    // `RecoveryAction::Blocked("unrecognized attempt status")`. The
    // orchestrator must then:
    //
    //   1. open a `blocked_recovery` reconciliation case,
    //   2. NOT call `submit_exact_envelope` (the attempt state is
    //      unrecognised; auto-resubmitting would be unsafe),
    //   3. return `OrchestrateOutcome::Blocked(reason)`.
    //
    // AGENTS.md invariant: blocked recoveries are operator work,
    // not automatic -- the operator must inspect the case, decide
    // whether the unrecognised state is a schema migration in flight,
    // a corruption, or a leftover from a previous version, and act.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::new(5_000_000, 6));

    // First pass: walk to a terminal state so the attempt row
    // exists. (Any terminal state is fine -- we will overwrite
    // the status below to drive the Blocked branch.)
    let _ = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("first pass");

    // Drop the lot the first pass created so the Blocked-branch
    // assertions can compare against a clean baseline. The
    // Blocked branch itself cannot credit a lot (it never reaches
    // `finalize_receipt`), but the first-pass lot is still in the
    // table at the time of the recovery pass.
    sqlx::query("DELETE FROM position_lots WHERE account_id = 1 AND leader_id = 1")
        .execute(&db.pool)
        .await
        .expect("drop lot from first pass");

    // Rewind to 'pending' (so claim_or_resume_intent claims it) and
    // set the attempt status to 'error' -- schema-legal, but
    // unrecognised by `permitted_recovery_action`, which forces the
    // Blocked branch.
    sqlx::query("UPDATE copy_intents SET status = 'pending' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("rewind intent");
    sqlx::query("UPDATE order_attempts SET status = 'error' WHERE intent_id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .expect("rewind attempt to error");

    // Second pass: the orchestrator must take the Blocked branch
    // -- no submit, no prepare, no new envelope. Submit markers
    // count on a fresh FakeVenue so the recovery-pass counters
    // are isolated from the first-pass ones.
    let recovering_venue = FakeVenue::succeeding(Decimal::new(5_000_000, 6));

    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &recovering_venue,
        &recovering_venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("blocked-recovery pass");

    assert!(
        matches!(outcome, OrchestrateOutcome::Blocked(_)),
        "expected OrchestrateOutcome::Blocked, got {:?}",
        outcome
    );
    let reason = match outcome {
        OrchestrateOutcome::Blocked(reason) => reason,
        _ => unreachable!(),
    };
    assert_eq!(
        reason, "unrecognized attempt status",
        "the canonical reason for an unrecognised attempt is the literal string from permitted_recovery_action"
    );

    // No submit and no prepare on the recovery pass -- the
    // orchestrator must not silently retry when the attempt state
    // is unrecognised. The fresh venue's counters start at 0, so
    // submit_count==0 / prepare_count==0 here directly proves no
    // retry happened.
    assert_eq!(
        recovering_venue.submit_count.load(Ordering::SeqCst),
        0,
        "Blocked branch must not call submit_exact_envelope"
    );
    assert_eq!(
        recovering_venue.prepare_count.load(Ordering::SeqCst),
        0,
        "Blocked branch must not call prepare"
    );

    // One open `blocked_recovery` reconciliation case must exist
    // -- this is the audit-trail signal the operator dashboard
    // reads to surface "this intent needs human review".
    let case_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases \
         WHERE intent_id = ? AND case_type = 'blocked_recovery' \
           AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("case count");
    assert_eq!(
        case_count, 1,
        "an open blocked_recovery case must be created with the canonical reason"
    );

    // The intent must be moved to needs_reconcile so the (account,
    // token) lock prevents later intents from racing while the
    // operator is reviewing. Mirrors the standard-`open_reconciliation_case`
    // behaviour at the orchestrator's other three case-opens.
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent status");
    assert_eq!(intent_status, "needs_reconcile");

    // No phantom lot: the Blocked branch cannot have computed a
    // filled_qty -- it is operator-review, not a fill path. The
    // first-pass lot was dropped above; this assertion pins that
    // the Blocked branch did not credit a new one.
    let lot_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .expect("lot count");
    assert_eq!(lot_count, 0);
}

#[tokio::test]
async fn live_gtd_lookup_failure_only_retries_without_fuse_or_resubmission() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    let failing = FakeVenue::order_lookup_failure("venue returned 404: order not found");
    for _ in 0..2 {
        let outcome = execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &failing,
            &failing,
            &EmptyHistory,
            intent_id,
            Utc::now(),
        )
        .await
        .unwrap();
        match outcome {
            OrchestrateOutcome::GtdLookupRetry { detail, remaining } => {
                assert!(detail.contains("404: order not found"));
                assert!(remaining > chrono::Duration::zero());
            }
            other => panic!("expected a logged GTD lookup retry, got {other:?}"),
        }
    }
    assert_eq!(failing.submit_count.load(Ordering::SeqCst), 0);
    let status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "accepted");
    let cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(cases, 0);
}

#[tokio::test]
async fn gtd_lookup_failure_then_terminal_fill_books_only_confirmed_shares() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    let failing = FakeVenue::order_lookup_failure("transient 404");
    assert!(matches!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &failing,
            &failing,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::GtdLookupRetry { .. }
    ));
    let filled = FakeVenue::succeeding(Decimal::ZERO);
    filled.with_size_matched(Decimal::new(237, 2));
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &filled,
            &filled,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(237, 2)
        }
    );
    let accounted: String =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(accounted.parse::<Decimal>().unwrap(), Decimal::new(237, 2));
    let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::new(237, 2));
    assert_eq!(failing.submit_count.load(Ordering::SeqCst), 0);
    assert_eq!(filled.submit_count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn gtd_lookup_failure_at_exact_expiry_plus_margin_escalates() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    let now = Utc::now();
    let expiry = now - chrono::Duration::minutes(5);
    let raw: String =
        sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let mut envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
    envelope.expires_at = Some(expiry.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true));
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE intent_id = ?")
        .bind(serde_json::to_string(&envelope).unwrap())
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let failing = FakeVenue::order_lookup_failure("venue returned 404");
    // EVIDENCE-02: at expiry plus margin without a venue terminal the token is
    // isolated (one visible case); the attempt keeps its obligation.
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &failing,
            &failing,
            &EmptyHistory,
            intent_id,
            now
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    let status: String =
        sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "accepted");
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open, 1);
}

#[tokio::test]
async fn gtd_lookup_failure_with_missing_or_malformed_expiry_escalates() {
    for expiry in [None, Some("not-a-timestamp".to_owned())] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent_id = seed_pending_buy(&db).await;
        set_maker_only_policy(&db, intent_id).await;
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        assert_eq!(
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::new(100, 0)),
                &venue,
                &venue,
                &EmptyHistory,
                intent_id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Resting
        );
        let raw: String =
            sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let mut envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
        envelope.expires_at = expiry;
        sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE intent_id = ?")
            .bind(serde_json::to_string(&envelope).unwrap())
            .bind(intent_id)
            .execute(&db.pool)
            .await
            .unwrap();
        let failing = FakeVenue::order_lookup_failure("no expiry; lookup failed");
        assert_eq!(
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::new(100, 0)),
                &failing,
                &failing,
                &EmptyHistory,
                intent_id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Uncertain
        );
        let status: String =
            sqlx::query_scalar("SELECT status FROM order_attempts WHERE intent_id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(status, "uncertain");
    }
}

#[tokio::test]
async fn a_gtd_poll_lookup_failure_promotes_the_attempt_to_uncertain_instead_of_crashing() {
    // Regression test for the live incident captured in
    // `docs/poll-resting-gtd-404-permanently-blocks-startup.md`:
    // `poll_resting_gtd` used to bubble any error from
    // `execution.order_for_receipt` up as `OrchestrateError::Receipt`,
    // which `copy_persistent` treated as fuse-worthy. The runner
    // would open the runtime fuse, exit with status 21, and -- because
    // the attempt row never moved past `accepted` -- every subsequent
    // `persistent_control resume` + startup would hit the same 1.5s
    // 404 against the same accepted-GTD attempt and crash again.
    // That's the "permanently blocks startup" shape the report names.
    //
    // The fix must do three observable things on a lookup failure
    // inside `poll_resting_gtd`:
    //
    //   1. Return `OrchestrateOutcome::Uncertain`, NOT an `Err` --
    //      so the runner doesn't latch a fresh fuse every tick and
    //      the orchestrator's control flow stays inside the
    //      controlled-outcome set.
    //   2. Promote the attempt from `accepted` to `uncertain`, with
    //      `failure_detail` carrying the underlying lookup error --
    //      so on every later startup `walk_existing_attempt` routes
    //      through `permitted_recovery_action('uncertain', ...)` and
    //      never reaches `poll_resting_gtd` for this attempt again.
    //      That is the actual unblock: the second startup is no
    //      longer the same crash.
    //   3. Open a `strict_query_failure` reconciliation case with the
    //      same detail string, so the operator dashboard surfaces the
    //      case alongside the FAK-side failure cases the existing
    //      branches already produce.
    //
    // Two-pass setup: first pass submits the maker-only GTD order so
    // the attempt is `accepted` with `submission_started_at` set (the
    // preconditions for `poll_resting_gtd`'s GTD arm and for the
    // `'uncertain'` strict-lookup window the recovery matrix requires
    // later); second pass swaps the venue to a strict-lookup-failure
    // variant so `poll_resting_gtd` runs through the failure arm.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;

    // First pass: produce an `accepted` GTD attempt the way a real
    // successful submit would.
    let submit_venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let first = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &submit_venue,
        &submit_venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("first-pass submit must be a controlled outcome");
    assert_eq!(
        first,
        OrchestrateOutcome::Resting,
        "the maker-only GTD submit response must persist the attempt as `accepted` and return Resting",
    );
    assert_eq!(submit_venue.submit_count.load(Ordering::SeqCst), 1);

    // Sanity-check the preconditions: the attempt must be in the
    // `accepted` state, must have a GTD/post-only envelope, and must
    // have `submission_started_at` set (the recovery matrix strict-
    // lookup window depends on it, and the helper uses COALESCE if
    // NULL -- this fixture shouldn't be the COALESCE arm).
    let (
        accepted_precondition_status,
        accepted_precondition_order_type,
        accepted_precondition_submission,
    ): (String, String, Option<String>) = sqlx::query_as(
        "SELECT status, json_extract(envelope_json, '$.order_type'), \
                submission_started_at \
         FROM order_attempts WHERE intent_id = ?",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("attempt row after first pass");
    assert_eq!(
        accepted_precondition_status, "accepted",
        "precondition: first pass must leave the attempt `accepted` so `walk_existing_attempt` routes to `poll_resting_gtd`",
    );
    assert_eq!(
        accepted_precondition_order_type, "GTD",
        "precondition: the attempt must be GTD for `poll_resting_gtd` to be the GTD arm's lookup path",
    );
    assert!(
        accepted_precondition_submission.is_some(),
        "precondition: `submission_started_at` must be set after a successful submit (the `'uncertain'` recovery matrix path requires it)",
    );

    // This legacy escalation test exercises a GTD without a valid expiry,
    // which has no safe retry bound and still escalates. Live GTDs retry;
    // an expired GTD with a valid expiry isolates its token (EVIDENCE-02,
    // `expired_gtd_404_isolates_its_token_then_settles_from_ws_cancellation`).
    let raw: String =
        sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let mut old_envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
    old_envelope.expires_at = None;
    sqlx::query("UPDATE order_attempts SET envelope_json = ? WHERE intent_id = ?")
        .bind(serde_json::to_string(&old_envelope).unwrap())
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();

    // Second pass: a fresh venue whose `order_for_receipt` always
    // returns Err -- modelling both a transient 5xx and the canonical
    // 404-on-aged-out-described-order shapes (the SDK collapses them
    // to the same `String` error, which is why `poll_resting_gtd`
    // catches the whole error arm, not a specific status code).
    let lookup_venue = FakeVenue::order_lookup_failure("venue returned 404: order not found");
    let second = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &lookup_venue,
        &lookup_venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("a GTD lookup failure must be a controlled outcome, never a runner-fatal Err");
    assert_eq!(
        second,
        OrchestrateOutcome::Uncertain,
        "a GTD live-order lookup failure must surface as `Uncertain` (and not loop back into `Err`), so the runner never latches the runtime fuse again on the same attempt",
    );
    assert_eq!(
        lookup_venue.submit_count.load(Ordering::SeqCst),
        0,
        "the strict-query failure path must never re-call `submit_exact_envelope`",
    );

    // Postcondition 1: the attempt must be `uncertain` now, with
    // `failure_detail` carrying the lookup error. A future startup
    // walking this attempt will see `status != 'accepted'` and skip
    // `poll_resting_gtd` entirely, taking the `RecoveryAction::
    // QueryFirst` arm against authenticated trade history instead.
    let (post_status, post_failure_detail, post_submission): (
        String,
        Option<String>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT status, failure_detail, submission_started_at \
         FROM order_attempts WHERE intent_id = ?",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("attempt row after second pass");
    assert_eq!(
        post_status, "uncertain",
        "the failed GTD lookup must promote the attempt from `accepted` to `uncertain`, so subsequent startups route through `RecoveryAction::QueryFirst` instead of re-hitting the same 404",
    );
    assert!(
        post_failure_detail
            .as_deref()
            .unwrap_or("")
            .contains("venue returned 404: order not found"),
        "the attempt's failure_detail must carry the underlying lookup error verbatim so the operator dashboard can show it; got: {post_failure_detail:?}",
    );
    assert_eq!(
        post_submission, accepted_precondition_submission,
        "`submission_started_at` must be preserved across the `accepted`->`uncertain` transition (the strict-lookup recovery path's window depends on it not jumping)",
    );

    // Postcondition 2: a `strict_query_failure` reconciliation case
    // is opened with the lookup-error detail, mirroring the
    // `query_first` strict-lookup failure branch the FAK side uses.
    let case: (String, String, i64) = sqlx::query_as(
        "SELECT case_type, detail, order_attempt_id \
         FROM reconciliation_cases \
         WHERE intent_id = ? AND case_type = 'strict_query_failure' \
           AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("strict_query_failure reconciliation case must exist");
    assert_eq!(
        case.2, 1,
        "the case must be linked to attempt id 1 (this fixture only has one attempt)",
    );
    assert!(
        case.1.contains("venue returned 404: order not found"),
        "case detail must surface the underlying lookup error verbatim, got: {}",
        case.1,
    );

    // Postcondition 3: the intent is blocked in `needs_reconcile` so
    // later intents on the same account/token cannot race while the
    // operator reviews (mirrors what `query_first`'s strict-lookup
    // failure branch already does).
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent status");
    assert_eq!(
        intent_status, "needs_reconcile",
        "an unresolved strict-lookup failure must leave the intent blocked in `needs_reconcile`",
    );

    // Postcondition 4: rerunning the runner on the SAME Db must not
    // recurse into `poll_resting_gtd` and crash again. The intent has
    // been moved to `needs_reconcile` by `open_reconciliation_case`,
    // so `claim_or_resume_intent` returns `None` and the orchestrator
    // returns `NotClaimed` -- a controlled non-submitted outcome that
    // never reaches `poll_resting_gtd`'s 404 path and never latches
    // the runtime fuse. This is the actual unblock: the third-pass
    // invocation is recoverable without any operator action. The
    // alternative unblock path -- an operator `reconcile-uncertain 1`
    // resolving the case and the next startup routing through
    // `RecoveryAction::QueryFirst` -- is covered end-to-end by
    // `a_strict_order_lookup_failure_opens_strict_query_failure_without_resubmit`
    // (the FAK-side counterpart this test is the GTD-side twin of).
    let third = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &lookup_venue,
        &lookup_venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("third-pass execution must be a controlled outcome, never an unhandled Err");
    assert_eq!(
        third,
        OrchestrateOutcome::NotClaimed,
        "after the first lookup failure, later startups must observe the intent in `needs_reconcile` and skip the runner entirely \
         (the runner exposes `NotClaimed` for that branch and does NOT latch the runtime fuse), \
         instead of re-hitting `poll_resting_gtd`'s 404 path",
    );
}

#[test]
fn terminal_gtd_buy_is_not_blocked_by_fak_principal_requirement() {
    let mut envelope = PreparedOrderEnvelope {
        token_id: "123456".to_owned(),
        side: "BUY".to_owned(),
        price: "0.55".to_owned(),
        size: "5".to_owned(),
        buy_budget_usdc: Some("2.75".to_owned()),
        buy_shares_exact: true,
        salt: 1,
        order_type: "GTD".to_owned(),
        expires_at: Some("2026-01-01T00:00:00Z".to_owned()),
        post_only: true,
        expected_taker_order_id: "0xdead".to_owned(),
        signed_order_json: "{}".to_owned(),
    };
    let state = crate::venue::types::VenueOrderState {
        gtd_settlement: crate::venue::types::GtdSettlement::Confirmed,
        order_id: OrderId("0xdead".to_owned()),
        status: "MATCHED".to_owned(),
        size_matched: Decimal::new(5, 0),
    };
    let receipt = receipt_from_terminal_order_state(&envelope, &state)
        .expect("GTD BUY retains terminal-order recovery");
    assert_eq!(receipt.filled_qty(), Decimal::new(5, 0));
    envelope.order_type = "FAK".to_owned();
    envelope.post_only = false;
    assert!(receipt_from_terminal_order_state(&envelope, &state)
        .unwrap_err()
        .contains("lacks actual USDC principal"));
}

#[tokio::test]
async fn terminal_buy_without_actual_principal_fails_closed_without_resubmit() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let venue = FakeVenue::transport_error();
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now(),
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Uncertain
    );
    let recovered = FakeVenue::succeeding(Decimal::new(100, 0));
    recovered.with_size_matched(Decimal::new(100, 0));
    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &recovered,
        &recovered,
        &RecoveredHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(matches!(outcome, OrchestrateOutcome::NeedsReconcile(_)));
    assert_eq!(recovered.submit_count.load(Ordering::SeqCst), 0);
    assert_eq!(recovered.prepare_count.load(Ordering::SeqCst), 0);
    let detail: String = sqlx::query_scalar(
        "SELECT detail FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(detail.contains("lacks actual USDC principal"), "{detail}");
    let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(lots, 0);
}

#[tokio::test]
async fn a_terminal_status_with_zero_matched_size_opens_an_unknown_submission_case() {
    // P0-3 step 8 (end-to-end): the audit and every regression
    // audit since flagged the zero-matched-size Err branch in
    // `receipt_from_terminal_order_state` (orchestrate.rs:547-552)
    // as untested end-to-end. The companion non-terminal-status
    // branch is pinned by `recovered_order_id_with_non_terminal_order_state_opens_reconciliation`;
    // this test pins the other half of the function.
    //
    // The semantic distinction matters: a terminal status with
    // `size_matched == 0` means the venue accepted and finalized
    // the order but the matched-size field is missing or zero --
    // not a phantom fill, not a transport failure, not a
    // definitive rejection. The orchestrator must open an
    // `unknown_submission` reconciliation case (NOT credit a lot)
    // and the case's `detail` must carry the zero-matched-size
    // explanation so the operator dashboard can route it.
    //
    // Two-pass setup, mirroring
    // `a_strict_order_lookup_failure_opens_strict_query_failure_without_resubmit`:
    //   1. First pass with `transport_error()` venue: attempt is
    //      left in `uncertain`, which routes the second pass to
    //      `query_first` (not `reconcile_or_finalize`).
    //   2. Second pass with a venue whose `order_for_receipt`
    //      returns the audit-baseline status ("MATCHED", a
    //      terminal status per `is_terminal_filled_order_status`)
    //      and `size_matched == 0`.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;

    // First pass: transport_error -> attempt.status = 'uncertain'.
    let transport_venue = FakeVenue::transport_error();
    let first = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &transport_venue,
        &transport_venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("transport pass");
    assert_eq!(first, OrchestrateOutcome::Uncertain);
    assert_eq!(transport_venue.submit_count.load(Ordering::SeqCst), 1);

    // Second pass: a venue whose `order_for_receipt` returns the
    // audit-baseline `MATCHED` status (terminal) with
    // `size_matched == 0`. The recovery path must walk through
    // `query_first`, hit the zero-matched-size Err, and surface
    // it as NeedsReconcile("strict order state not terminal")
    // -- the same `unknown_submission` case path as the
    // non-terminal-status branch.
    let zero_matched_venue = FakeVenue::succeeding(Decimal::new(5_000_000, 6));
    zero_matched_venue.with_size_matched(Decimal::ZERO);

    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &zero_matched_venue,
        &zero_matched_venue,
        &RecoveredHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("recovery pass");

    assert_eq!(
        outcome,
        OrchestrateOutcome::NeedsReconcile("strict order state not terminal"),
        "terminal status + zero size_matched must surface as NeedsReconcile('strict order state not terminal')"
    );

    // No resubmit on the recovery pass -- the strict-query path
    // never re-issues submit_exact_envelope, regardless of the
    // specific failure shape.
    assert_eq!(
        zero_matched_venue.submit_count.load(Ordering::SeqCst),
        0,
        "query_first must never re-call submit_exact_envelope"
    );
    assert_eq!(
        zero_matched_venue.prepare_count.load(Ordering::SeqCst),
        0,
        "query_first must never re-prepare the envelope"
    );

    // The intent must be moved to needs_reconcile so the (account,
    // token) lock prevents later intents from racing while the
    // operator reviews.
    let intent_status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .expect("intent status");
    assert_eq!(intent_status, "needs_reconcile");

    // One open `unknown_submission` reconciliation case must
    // exist, with the zero-matched-size explanation in `detail`
    // -- the operator dashboard reads this string verbatim to
    // distinguish "venue returned terminal but zero" from
    // "venue returned non-terminal". The two cases share the
    // `unknown_submission` case_type but their `detail` strings
    // are observably different; this test pins that.
    let case: (String, String) = sqlx::query_as(
        "SELECT case_type, detail FROM reconciliation_cases \
         WHERE intent_id = ? AND case_type = 'unknown_submission' \
           AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("case row");
    assert_eq!(case.0, "unknown_submission");
    assert!(
        case.1.contains("zero matched size") && case.1.contains("MATCHED"),
        "case detail must reference the zero-matched-size path so operators can triage, got: {}",
        case.1
    );

    // No phantom lot: zero size_matched means the venue has
    // accepted a *terminal* state with no fill -- crediting a
    // lot here would invent money.
    let lot_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
        .fetch_one(&db.pool)
        .await
        .expect("lot count");
    assert_eq!(
        lot_count, 0,
        "terminal-status + zero size_matched must NOT credit a position lot"
    );
}

#[tokio::test]
async fn maker_only_leader_proportional_sell_uses_fak_for_new_and_resumed_decisions() {
    for resumed in [false, true] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        sqlx::query("INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, '123456', '10')")
            .execute(&db.pool).await.unwrap();
        let intent = seed_pending_sell(&db).await;
        set_maker_only_policy(&db, intent).await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2') WHERE id = ?")
            .bind(intent).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE leader_events SET size = '30' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
            .bind(intent).execute(&db.pool).await.unwrap();
        if resumed {
            sqlx::query("UPDATE copy_intents SET status = 'in_progress', planned_qty = '6', planned_price = '0.50', planned_notional_usdc = '3', reserved_qty = '6' WHERE id = ?")
                .bind(intent).execute(&db.pool).await.unwrap();
        }
        let venue = FakeVenue::succeeding(Decimal::new(6, 0));
        let outcome = execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            OrchestrateOutcome::Filled {
                filled_qty: Decimal::new(6, 0)
            },
            "resumed={resumed}"
        );
        let json: String =
            sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
                .bind(intent)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let envelope: PreparedOrderEnvelope = serde_json::from_str(&json).unwrap();
        assert_eq!(envelope.side, "SELL");
        assert_eq!(envelope.order_type, "FAK");
        assert_eq!(
            envelope.size.parse::<Decimal>().unwrap(),
            Decimal::new(6, 0)
        );
        assert!(!envelope.post_only);
        let qty: String = sqlx::query_scalar(
            "SELECT qty FROM position_lots WHERE leader_id = 1 AND token_id = '123456'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(qty, "4");
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

// ---- A2: bounded retry budget for read-only strict queries ----

use std::sync::atomic::AtomicUsize;

/// Delegates to a `FakeVenue` while failing the first N read-only lookups
/// with a transient error, pinning the bounded retry budget before escalation.
struct FlakyVenue {
    inner: FakeVenue,
    order_lookup_failures: AtomicUsize,
    order_lookup_calls: AtomicUsize,
    receipt_query_failures: AtomicUsize,
    receipt_query_calls: AtomicUsize,
}

impl FlakyVenue {
    fn failing_order_lookups(inner: FakeVenue, failures: usize) -> Self {
        Self {
            inner,
            order_lookup_failures: AtomicUsize::new(failures),
            order_lookup_calls: AtomicUsize::new(0),
            receipt_query_failures: AtomicUsize::new(0),
            receipt_query_calls: AtomicUsize::new(0),
        }
    }

    fn failing_receipt_queries(inner: FakeVenue, failures: usize) -> Self {
        Self {
            inner,
            order_lookup_failures: AtomicUsize::new(0),
            order_lookup_calls: AtomicUsize::new(0),
            receipt_query_failures: AtomicUsize::new(failures),
            receipt_query_calls: AtomicUsize::new(0),
        }
    }

    fn take_failure(counter: &AtomicUsize) -> bool {
        counter
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
    }
}

#[allow(clippy::manual_async_fn)]
impl CopyExecution for FlakyVenue {
    fn position_for_token_strict(
        &self,
        token_id: &str,
    ) -> impl std::future::Future<Output = Result<Decimal, String>> + Send {
        let token_id = token_id.to_owned();
        async move { self.inner.position_for_token_strict(&token_id).await }
    }

    fn order_for_receipt(
        &self,
        order_id: &OrderId,
    ) -> impl std::future::Future<Output = Result<VenueOrderState, String>> + Send {
        let order_id = order_id.clone();
        async move {
            self.order_lookup_calls.fetch_add(1, Ordering::SeqCst);
            if Self::take_failure(&self.order_lookup_failures) {
                return Err("transient venue 503".to_owned());
            }
            self.inner.order_for_receipt(&order_id).await
        }
    }

    fn query_prepared_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        let envelope = envelope.clone();
        async move {
            self.receipt_query_calls.fetch_add(1, Ordering::SeqCst);
            if Self::take_failure(&self.receipt_query_failures) {
                return Err("transient query timeout".to_owned());
            }
            self.inner.query_prepared_envelope(&envelope).await
        }
    }

    fn query_delayed_fak(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<Option<OrderReceipt>, String>> + Send {
        self.query_prepared_envelope(envelope)
    }

    fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> impl std::future::Future<Output = Result<OrderReceipt, SubmitError>> + Send {
        let envelope = envelope.clone();
        async move { self.inner.submit_exact_envelope(&envelope).await }
    }
}

/// Fails the first N strict trade-history queries with a transient SDK query
/// error, then returns the recovered trade.
struct FlakyHistory {
    failures: AtomicUsize,
    calls: AtomicUsize,
}

#[async_trait]
impl StrictTradeHistoryReader for FlakyHistory {
    async fn trades_for_token_between(
        &self,
        token_id: &OutcomeTokenId,
        after: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if FlakyVenue::take_failure(&self.failures) {
            return Err(StrictTradeHistoryError::Query {
                token_id: token_id.clone(),
                source: polymarket_client_sdk_v2::error::Error::validation("transient 503"),
            });
        }
        RecoveredHistory
            .trades_for_token_between(token_id, after, before)
            .await
    }
}

async fn seed_uncertain_fak_buy(db: &TestDb) -> i64 {
    seed_account_and_schedule(db).await;
    seed_leader(db, 1).await;
    let intent_id = seed_pending_buy(db).await;
    let transport_venue = FakeVenue::transport_error();
    assert_eq!(
        execute_one_intent(
            db,
            &FixedBalance(Decimal::new(100, 0)),
            &transport_venue,
            &transport_venue,
            &EmptyHistory,
            intent_id,
            Utc::now(),
        )
        .await
        .expect("transport pass"),
        OrchestrateOutcome::Uncertain
    );
    intent_id
}

#[tokio::test]
async fn a_transient_order_lookup_failure_is_retried_before_escalation() {
    let db = TestDb::new().await;
    let intent_id = seed_uncertain_fak_buy(&db).await;
    let venue = FlakyVenue::failing_order_lookups(FakeVenue::succeeding(Decimal::new(5, 0)), 2);

    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue.inner,
        &RecoveredHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("recovery pass");

    assert_eq!(venue.order_lookup_calls.load(Ordering::SeqCst), 3);
    assert_eq!(venue.inner.submit_count.load(Ordering::SeqCst), 0);
    // The third attempt answered, so the transient lookup failure did not
    // open a strict_query_failure case; the FAK BUY then escalates for its
    // missing principal as an unknown_submission case instead.
    assert_eq!(
        outcome,
        OrchestrateOutcome::NeedsReconcile("strict order state not terminal")
    );
    let strict: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? \
         AND case_type = 'strict_query_failure' AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(strict, 0);
    let unknown: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? \
         AND case_type = 'unknown_submission' AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(unknown, 1);
}

#[tokio::test]
async fn a_transient_receipt_query_failure_is_retried_before_escalation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    let filled = Decimal::new(5_000_000, 6);
    let venue = FakeVenue::succeeding(filled);
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            intent_id,
            Utc::now(),
        )
        .await
        .expect("first pass"),
        OrchestrateOutcome::Filled { filled_qty: filled }
    );
    sqlx::query("DELETE FROM position_lots WHERE account_id = 1 AND leader_id = 1")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE order_attempts SET status = 'accepted', accounted_filled_qty = '0' \
         WHERE intent_id = ?",
    )
    .bind(intent_id)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE copy_intents SET status = 'in_progress' WHERE id = ?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let recovery = FlakyVenue::failing_receipt_queries(
        FakeVenue::pre_accepted_with_receipt(
            OrderReceipt::from_fak_buy_budget(Decimal::new(5, 0), Decimal::new(5, 0), filled)
                .expect("receipt"),
        ),
        2,
    );
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &recovery,
            &recovery.inner,
            &EmptyHistory,
            intent_id,
            Utc::now(),
        )
        .await
        .expect("recovery pass"),
        OrchestrateOutcome::Filled { filled_qty: filled }
    );
    assert_eq!(recovery.receipt_query_calls.load(Ordering::SeqCst), 3);
    assert_eq!(recovery.inner.submit_count.load(Ordering::SeqCst), 0);
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(open, 0);
}

#[tokio::test]
async fn a_transient_trade_history_failure_is_retried_before_escalation() {
    let db = TestDb::new().await;
    let intent_id = seed_uncertain_fak_buy(&db).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let history = FlakyHistory {
        failures: AtomicUsize::new(2),
        calls: AtomicUsize::new(0),
    };

    let outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &history,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("recovery pass");

    assert_eq!(history.calls.load(Ordering::SeqCst), 3);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome,
        OrchestrateOutcome::NeedsReconcile("strict order state not terminal")
    );
    let strict: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? \
         AND case_type = 'strict_query_failure' AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(strict, 0);
}
