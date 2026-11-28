use super::*;

// --- maker-only execution tests (Part 3 of the leader-2 redesign handoff) ---
//
// The maker-only branch in `execute_one_intent_with_marker` and
// `prepare_new_attempt` routes a sized decision through
// `prepare_maker_only_envelope`, which fetches a real-time best ask and
// uses `min(decision.limit_price, best_ask)` as the post-only GTD BUY
// price. These four tests pin the contract: skip FAK on both the fresh
// and resume paths, the best-ask selection logic across the
// `best_ask < / > / == limit_price` cases, and the fail-closed path
// when the best-ask fetch errors.

#[tokio::test]
async fn ratio_maker_only_keeps_two_decimal_shares_and_never_exceeds_reservation() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
    policy.size_ratio = Some("0.2".to_owned());
    policy.max_order_shares = None;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&policy).unwrap())
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE leader_events SET size = '38.547059', price = '0.53' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
        .bind(intent_id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(60, 2)));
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
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Resting);
    let (planned, reserved): (String, String) =
        sqlx::query_as("SELECT planned_qty, planned_notional_usdc FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(planned, "7.70");
    assert_eq!(reserved, "4.09"); // ceil(7.70 * 0.53) to cents
    let envelope: String =
        sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let envelope: PreparedOrderEnvelope = serde_json::from_str(&envelope).unwrap();
    let qty: Decimal = envelope.size.parse().unwrap();
    let price: Decimal = envelope.price.parse().unwrap();
    let budget: Decimal = envelope.buy_budget_usdc.unwrap().parse().unwrap();
    assert!(qty.normalize().scale() <= 2);
    assert_eq!(qty, Decimal::new(770, 2));
    assert_eq!(
        price,
        Decimal::new(53, 2),
        "maker price must not be lowered for cent alignment"
    );
    assert_eq!(budget, qty * price);
    assert!(budget <= reserved.parse().unwrap());
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn maker_only_fractional_shares_keep_min_limit_or_ask_minus_tick_grid() {
    for (shares, limit, ask) in [
        ("6.37", "0.27", "0.95"),
        ("7.70", "0.53", "0.60"),
        ("6.32", "0.64", "0.61"),
        ("6.63", "0.61", "0.62"),
        ("5.01", "0.42", "0.40"),
    ] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent_id = seed_pending_buy(&db).await;
        set_maker_only_policy(&db, intent_id).await;
        let raw: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
        policy.max_order_shares = Some(shares.to_owned());
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&policy).unwrap())
            .bind(intent_id)
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE leader_events SET price = ? WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
            .bind(limit).bind(intent_id).execute(&db.pool).await.unwrap();
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(ask.parse().unwrap()));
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
        .unwrap();
        assert_eq!(outcome, OrchestrateOutcome::Resting);
        let raw: String =
            sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
        let expected = std::cmp::min(
            limit.parse::<Decimal>().unwrap(),
            ask.parse::<Decimal>().unwrap() - Decimal::new(1, 2),
        );
        assert_eq!(
            envelope.price.parse::<Decimal>().unwrap(),
            expected,
            "{shares} @ {limit}, ask {ask}"
        );
        assert_eq!(
            envelope.size.parse::<Decimal>().unwrap(),
            shares.parse::<Decimal>().unwrap()
        );
        assert!(envelope.post_only);
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
        let reserved: String =
            sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert!(
            envelope
                .buy_budget_usdc
                .unwrap()
                .parse::<Decimal>()
                .unwrap()
                <= reserved.parse().unwrap()
        );
    }
}

#[tokio::test]
async fn maker_only_seven_point_seven_shares_at_53_cents_respects_ask_tick() {
    for (ask, expected) in [("0.54", "0.53"), ("0.53", "0.52")] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent_id = seed_pending_buy(&db).await;
        set_maker_only_policy(&db, intent_id).await;
        let raw: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
        policy.max_order_shares = Some("7.70".to_owned());
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&policy).unwrap())
            .bind(intent_id)
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE leader_events SET price = '0.53' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
            .bind(intent_id).execute(&db.pool).await.unwrap();
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(ask.parse().unwrap()));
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
        let envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            envelope.size.parse::<Decimal>().unwrap(),
            Decimal::new(770, 2)
        );
        assert_eq!(
            envelope.price.parse::<Decimal>().unwrap(),
            expected.parse::<Decimal>().unwrap()
        );
        assert!(envelope.post_only);
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn definitive_gtd_amount_rejection_does_not_retry_or_open_fuse() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Rejected(
        "invalid maker amount decimal precision".to_owned(),
    ));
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
        OrchestrateOutcome::Rejected
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let status: String = sqlx::query_scalar("SELECT status FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "rejected");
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
        OrchestrateOutcome::NotClaimed
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn maker_only_rejects_below_market_minimum_without_attempt() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
    policy.max_order_shares = Some("4.99".to_owned());
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&policy).unwrap())
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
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
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Rejected);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let reason: String =
        sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(reason.contains("4.99") && reason.contains("5"), "{reason}");
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(attempts, 0);
}

#[tokio::test]
async fn maker_only_rejects_a_legacy_decision_whose_budget_cannot_cover_signed_cost() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;
    // A previously persisted decision may have an insufficient cent budget.
    sqlx::query("UPDATE copy_intents SET status = 'in_progress', planned_qty = '7.70', planned_price = '0.53', planned_notional_usdc = '1.00', reserved_qty = '7.70' WHERE id = ?")
        .bind(intent_id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(60, 2)));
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
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Rejected);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(attempts, 0);
}

#[tokio::test]
async fn maker_snapshot_records_decision_fields_and_failure_is_nonblocking() {
    for fail_write in [false, true] {
        let db = TestDb::new().await;
        seed_account_and_schedule(&db).await;
        seed_leader(&db, 1).await;
        let intent_id = seed_pending_buy(&db).await;
        set_maker_only_policy(&db, intent_id).await;
        if fail_write {
            sqlx::query("CREATE TRIGGER snapshot_failure BEFORE INSERT ON intent_book_snapshots BEGIN SELECT RAISE(FAIL, 'injected snapshot failure'); END")
                .execute(&db.pool).await.unwrap();
        }
        let venue = FakeVenue::succeeding(Decimal::new(5, 0));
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
        .unwrap();
        assert_eq!(outcome, OrchestrateOutcome::Resting);
        let (intent_status, attempt_status, price): (String, String, String) = sqlx::query_as(
            "SELECT ci.status, oa.status, json_extract(oa.envelope_json, '$.price') \
             FROM copy_intents ci JOIN order_attempts oa ON oa.intent_id = ci.id WHERE ci.id = ?",
        )
        .bind(intent_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            (
                intent_status.as_str(),
                attempt_status.as_str(),
                price.as_str()
            ),
            ("in_progress", "accepted", "0.39")
        );
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
        let cases: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(cases, 0);
        let rows: Vec<(String, String, String, String, String, String, String)> = sqlx::query_as(
            "SELECT best_ask, ask_size_at_best, ask_size_leader_0, \
             leader_price, limit_price, maker_price, fetched_at \
             FROM intent_book_snapshots WHERE intent_id = ?",
        )
        .bind(intent_id)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(rows.len(), usize::from(!fail_write));
        if let Some((ask, size, depth_0, leader, limit, maker, time)) = rows.first() {
            assert_eq!(ask, "0.40");
            assert_eq!(size, "1");
            assert_eq!(depth_0, "1");
            let remaining_depths: (String, String, String, String) = sqlx::query_as(
                "SELECT ask_size_leader_2, ask_size_leader_4, ask_size_leader_6, ask_size_leader_10 \
                 FROM intent_book_snapshots WHERE intent_id = ?")
                .bind(intent_id).fetch_one(&db.pool).await.unwrap();
            for depth in [
                remaining_depths.0,
                remaining_depths.1,
                remaining_depths.2,
                remaining_depths.3,
            ] {
                assert_eq!(depth, "1");
            }
            assert_eq!(leader, "0.55");
            assert_eq!(limit, "0.55");
            assert_eq!(maker, "0.39");
            assert!(DateTime::parse_from_rfc3339(time).is_ok());
        }
    }
}

#[tokio::test]
async fn maker_floor_enforce_rejects_before_signing() {
    let (db, id, cfg) = ratio_fak_fixture("38.46").await;
    set_maker_only_policy(&db, id).await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.maker_floor_below_leader', '0.015', '$.maker_floor_mode', 'enforce') WHERE id = ?")
        .bind(id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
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
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Rejected);
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 0);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let state: (String, String) =
        sqlx::query_as("SELECT status, reserved_qty FROM copy_intents WHERE id = ?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(state, ("rejected".to_owned(), "0".to_owned()));
    let verdict: String =
        sqlx::query_scalar("SELECT floor_verdict FROM intent_book_snapshots WHERE intent_id = ?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(verdict, "skipped");
}

async fn set_floor(db: &TestDb, id: i64, max: Option<&str>, mode: &str) {
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.maker_floor_below_leader', ?, '$.maker_floor_mode', ?) WHERE id = ?")
        .bind(max).bind(mode).bind(id).execute(&db.pool).await.unwrap();
}

#[tokio::test]
async fn maker_floor_exact_boundaries_and_shadow_preserve_envelope() {
    let mut shadow_envelope = None;
    for (leader, ask, max, mode, verdict) in [
        ("0.5472", "0.55", Some("0.015"), "enforce", Some("pass")),
        ("0.5472", "0.54", Some("0.015"), "enforce", Some("skipped")),
        ("0.545", "0.54", Some("0.015"), "enforce", Some("pass")),
        (
            "0.5472",
            "0.54",
            Some("0.015"),
            "shadow",
            Some("would_skip"),
        ),
        ("0.5472", "0.54", None, "enforce", None),
    ] {
        let (db, id, cfg) = ratio_fak_fixture("38.46").await;
        set_maker_only_policy(&db, id).await;
        set_floor(&db, id, max, mode).await;
        sqlx::query("UPDATE leader_events SET price = ? WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
            .bind(leader).bind(id).execute(&db.pool).await.unwrap();
        let venue = FakeVenue::succeeding(Decimal::new(5, 0));
        *venue.best_ask_override.lock().unwrap() = Some(Ok(ask.parse().unwrap()));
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
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        let skipped = verdict == Some("skipped");
        assert_eq!(
            outcome,
            if skipped {
                OrchestrateOutcome::Rejected
            } else {
                OrchestrateOutcome::Resting
            }
        );
        assert_eq!(
            venue.prepare_count.load(Ordering::SeqCst),
            u64::from(!skipped)
        );
        assert_eq!(
            venue.submit_count.load(Ordering::SeqCst),
            u64::from(!skipped)
        );
        let row: (Option<String>, Option<String>, String) = sqlx::query_as("SELECT floor_max, floor_verdict, maker_price FROM intent_book_snapshots WHERE intent_id = ?")
            .bind(id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(row.0.as_deref(), max);
        assert_eq!(row.1.as_deref(), verdict);
        assert_eq!(
            row.2.parse::<Decimal>().unwrap(),
            ask.parse::<Decimal>().unwrap() - Decimal::new(1, 2)
        );
        if skipped {
            let reason: String =
                sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert!(reason.starts_with("maker-only price floor:"));
        } else {
            let envelope: String =
                sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            let envelope: PreparedOrderEnvelope = serde_json::from_str(&envelope).unwrap();
            assert_eq!(
                envelope.price.parse::<Decimal>().unwrap(),
                row.2.parse::<Decimal>().unwrap()
            );
            assert_eq!(envelope.size, "5");
            assert_eq!(envelope.order_type, "GTD");
            assert!(envelope.post_only);
            // The fake uses wall-clock expiry; exclude only that volatile field.
            let mut comparable = serde_json::to_value(&envelope).unwrap();
            comparable.as_object_mut().unwrap().remove("expires_at");
            if mode == "shadow" {
                shadow_envelope = Some(comparable);
            } else if max.is_none() {
                assert_eq!(
                    Some(comparable),
                    shadow_envelope,
                    "shadow changes no envelope field"
                );
            }
        }
    }
}

#[tokio::test]
async fn maker_floor_diagnostic_failure_cannot_change_rejection() {
    let (db, id, cfg) = ratio_fak_fixture("38.46").await;
    set_maker_only_policy(&db, id).await;
    set_floor(&db, id, Some("0.015"), "enforce").await;
    sqlx::raw_sql("CREATE TRIGGER fail_floor_snapshot BEFORE INSERT ON intent_book_snapshots BEGIN SELECT RAISE(FAIL, 'injected'); END;")
        .execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    let result = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(result, OrchestrateOutcome::Rejected);
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 0);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn maker_floor_crossing_retry_rereads_book_and_terminates_if_fallen() {
    for retry_ask in ["0.54", "0.56"] {
        let (db, id, cfg) = ratio_fak_fixture_with_price("38.46", "0.55").await;
        set_maker_only_policy(&db, id).await;
        set_floor(&db, id, Some("0.015"), "enforce").await;
        let venue = FakeVenue::succeeding(Decimal::new(5, 0));
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(56, 2)));
        *venue.submit_result.lock().unwrap() = Err(SubmitError::Rejected(
            "invalid post-only order: order crosses book".to_owned(),
        ));
        let first = execute_one_intent_with_marker(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            &PersistentSubmitMarker {
                config: &cfg,
                gate: None,
            },
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(first, OrchestrateOutcome::Rejected);
        assert!(immediate_crossing_retry(&db, id).await.unwrap());
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(retry_ask.parse().unwrap()));
        *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_shares(
            Decimal::new(5, 0),
            Decimal::new(5, 0),
            Decimal::new(5, 0),
        )
        .unwrap());
        let result = execute_one_intent_with_marker(
            &db,
            &FixedBalance(Decimal::new(100, 0)),
            &venue,
            &venue,
            &EmptyHistory,
            &PersistentSubmitMarker {
                config: &cfg,
                gate: None,
            },
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        let skipped = retry_ask == "0.54";
        assert_eq!(
            result,
            if skipped {
                OrchestrateOutcome::Rejected
            } else {
                OrchestrateOutcome::Resting
            }
        );
        assert_eq!(
            venue.prepare_count.load(Ordering::SeqCst),
            if skipped { 1 } else { 2 }
        );
        assert_eq!(
            venue.submit_count.load(Ordering::SeqCst),
            if skipped { 1 } else { 2 }
        );
        let verdicts: Vec<String> = sqlx::query_scalar("SELECT floor_verdict FROM intent_book_snapshots WHERE intent_id = ? ORDER BY fetched_at")
            .bind(id).fetch_all(&db.pool).await.unwrap();
        assert_eq!(
            verdicts,
            vec!["pass", if skipped { "skipped" } else { "pass" }]
        );
        if skipped {
            let state: (String, String) = sqlx::query_as(
                "SELECT reserved_qty, rejection_reason FROM copy_intents WHERE id = ?",
            )
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(state.0, "0");
            assert!(state.1.starts_with("maker-only price floor:"));
            assert!(!immediate_crossing_retry(&db, id).await.unwrap());
            let next = execute_one_intent_with_marker(
                &db,
                &FixedBalance(Decimal::new(100, 0)),
                &venue,
                &venue,
                &EmptyHistory,
                &PersistentSubmitMarker {
                    config: &cfg,
                    gate: None,
                },
                id,
                Utc::now(),
            )
            .await
            .unwrap();
            assert_eq!(next, OrchestrateOutcome::NotClaimed);
            assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn successful_maker_submit_survives_diagnostic_write_failure() {
    let (db, id, cfg) = ratio_fak_fixture("38.46").await;
    set_maker_only_policy(&db, id).await;
    // Record that diagnostics ran after acceptance, then fail the insert.
    // RAISE(FAIL) preserves earlier trigger statements, unlike RAISE(ABORT).
    sqlx::raw_sql(
        "CREATE TABLE diagnostic_probe (accepted INTEGER);
        CREATE TRIGGER fail_book_diagnostic BEFORE INSERT ON intent_book_snapshots
        BEGIN
          INSERT INTO diagnostic_probe SELECT COUNT(*) FROM order_attempts
            WHERE intent_id = NEW.intent_id AND status = 'accepted';
          SELECT RAISE(FAIL, 'injected diagnostic failure');
        END;",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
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
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Resting);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let accepted: i64 = sqlx::query_scalar("SELECT accepted FROM diagnostic_probe")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        accepted, 1,
        "diagnostic must run only after successful submit"
    );
    let state: (String, String) = sqlx::query_as(
        "SELECT a.status, i.status FROM order_attempts a JOIN copy_intents i ON i.id = a.intent_id WHERE i.id = ?"
    ).bind(id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(state, ("accepted".to_owned(), "in_progress".to_owned()));
    for table in [
        "reconciliation_cases",
        "persistent_execution_fuse",
        "intent_book_snapshots",
    ] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
    assert!(!gtd_poll_requires_fuse(&outcome));
}

#[tokio::test]
async fn a_maker_only_buy_skips_the_fak_path_on_the_fresh_intent_path() {
    // With maker_only=true in the persisted snapshot, the fresh path
    // branches into `prepare_maker_only_envelope`, NOT `envelopes.prepare`.
    // Concretely: `prepare_post_only_gtd_buy` is called, `envelopes.prepare`
    // is NOT, and the persisted envelope has order_type="GTD" with
    // post_only=true.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;

    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    // Default best_ask_override is None -> 0.40 (more favorable than
    // any leader-derived ceiling >= 0.40 in the fixed-share path).

    let _outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("maker-only execution must reach a terminal outcome");

    // Exactly one GTD envelope was persisted (post_only GTD retry path),
    // and the FAK `prepare` path was NOT exercised.
    let (order_type, post_only, count): (String, bool, i64) = sqlx::query_as(
        "SELECT json_extract(envelope_json, '$.order_type'), \
                json_extract(envelope_json, '$.post_only'), \
                COUNT(*) OVER () \
         FROM order_attempts WHERE intent_id = ?",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("attempt");
    assert_eq!(order_type, "GTD", "maker_only must take the GTD path");
    assert!(post_only, "GTD attempt must be marked post_only");
    assert_eq!(count, 1, "exactly one attempt persisted");
    assert_eq!(
        venue.fak_prepare_count.load(Ordering::SeqCst),
        0,
        "FakeVenue.prepare (the FAK path) must NOT have been called -- the maker-only branch uses prepare_post_only_gtd_buy, not prepare",
    );
    assert!(
        venue.prepare_count.load(Ordering::SeqCst) >= 1,
        "the maker-only branch DID call prepare_post_only_gtd_buy; this counter is for any envelope factory entry",
    );
}

#[tokio::test]
async fn a_maker_only_buy_uses_min_of_leader_price_and_real_time_best_ask() {
    // Pin the selection logic in three branches of
    // `min(decision.limit_price, best_ask - tick_size)`:
    //   * best_ask < limit_price  -> GTD at best_ask - tick_size (strictly below ask)
    //   * best_ask > limit_price  -> GTD at limit_price (leader ceiling, unchanged)
    //   * best_ask == limit_price -> GTD at best_ask - tick_size (the old else-branch
    //                                  gap; closed by the subtraction, which is the whole
    //                                  point of the fix in
    //                                  docs/maker-only-post-only-crosses-book-bug.md)
    //
    // Each branch uses a separately seeded best_ask_override and
    // asserts the persisted envelope.price matches the expected
    // selection. The leader event_price is `0.55`
    // (`seed_pending_buy_with_event_key`); with price_tolerance_bps=0 the
    // decision.limit_price equals `round_price(0.55, 0.01, BUY) = 0.55`.
    // The boundary tests below pin precise numeric values without
    // depending on apply_tolerance internals.
    //
    // The formula is intentionally `best_ask - tick_size` rather than the
    // pre-fix `best_ask`: venue evidence (5/5 attempts for intent 721)
    // confirmed that a post-only BUY priced exactly at best_ask is rejected
    // as "crosses book" unconditionally. The subtraction guarantees strict
    // sub-ask pricing in all three branches simultaneously.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;

    // "best_ask > limit_price" branch: the leader ceiling wins unchanged.
    {
        let intent_id =
            seed_pending_buy_with_event_key(&db, "activity:maker-only:best_ask-above-limit").await;
        set_maker_only_policy(&db, intent_id).await;
        let venue = FakeVenue::succeeding(Decimal::new(5, 0));
        // 0.60 is strictly above the leader's limit_price of 0.55, so
        // min(0.55, 0.60 - 0.01) = 0.55 (limit_price wins).
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(60, 2)));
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
        .expect("execution must succeed");
        // Structural GTD + post_only check covers this branch.
    }

    // "best_ask == limit_price" branch: the subtraction closes the gap that
    // the pre-fix `else` branch left open. With event_price=0.55 and
    // tolerance=0, limit_price=0.55 exactly. Set best_ask to the same value
    // and verify the result is 0.54 (best_ask - tick_size), not 0.55.
    {
        let intent_id =
            seed_pending_buy_with_event_key(&db, "activity:maker-only:best_ask-equals-limit").await;
        set_maker_only_policy(&db, intent_id).await;
        let venue = FakeVenue::succeeding(Decimal::new(5, 0));
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(55, 2)));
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
        .expect("execution must succeed");
        let envelope_json: String =
            sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
                .bind(intent_id)
                .fetch_one(&db.pool)
                .await
                .expect("envelope json");
        let envelope: serde_json::Value =
            serde_json::from_str(&envelope_json).expect("envelope must be JSON");
        let price: String = envelope
            .get("price")
            .and_then(|v| v.as_str())
            .expect("envelope.price")
            .to_owned();
        assert_eq!(
            price, "0.54",
            "best_ask == limit_price must price at best_ask - tick_size (0.54), not 0.55",
        );
    }

    // "best_ask < limit_price" branch: best_ask - tick_size wins.
    // Assert the GTD envelope's price equals best_ask - tick_size (0.09).
    // best_ask=0.10 is well below any plausible limit_price (0.55), and
    // tick_size=0.01 is deterministic in the fixture, so the expected
    // result is exactly 0.09.
    let intent_id = seed_pending_buy_with_event_key(&db, "activity:maker-only:below").await;
    set_maker_only_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(10, 2)));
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
    .expect("execution must succeed");

    let envelope_json: String =
        sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("envelope json");
    let envelope: serde_json::Value =
        serde_json::from_str(&envelope_json).expect("envelope must be JSON");
    // PreparedOrderEnvelope serializes price/order_type/post_only at the
    // top level (see src/venue/execution_contract.rs).
    let price: String = envelope
        .get("price")
        .and_then(|v| v.as_str())
        .expect("envelope.price")
        .to_owned();
    let order_type: String = envelope
        .get("order_type")
        .and_then(|v| v.as_str())
        .expect("envelope.order_type")
        .to_owned();
    let post_only: bool = envelope
        .get("post_only")
        .and_then(|v| v.as_bool())
        .expect("envelope.post_only");
    assert_eq!(
        order_type, "GTD",
        "maker_only must take the GTD path on best_ask-below-leader-price",
    );
    assert!(
        post_only,
        "maker_only must persist post_only=true (post-only is the price-protection contract)",
    );
    assert_eq!(
        price, "0.09",
        "best_ask strictly below limit_price must yield best_ask - tick_size",
    );
    assert!(
        envelope.get("expires_at").is_some(),
        "the maker-only GTD envelope must carry expires_at; the venue needs it",
    );
}

#[tokio::test]
async fn a_maker_only_buy_fails_closed_when_the_best_ask_fetch_errors() {
    // A real-time order-book read failure must NOT fall back to the
    // stale leader-derived price; the intent is reserved but no
    // request has crossed the venue boundary, so the correct action is
    // a durable pre-submit rejection with the maker-only error
    // message (no marker is added because the request never reached
    // the venue -- the intent is rejected without producing an
    // order_attempts row).
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;

    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    *venue.best_ask_override.lock().unwrap() = Some(Err("503 service unavailable".to_owned()));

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
    .expect("fail-closed is a controlled outcome, not a runner error");
    assert_eq!(
        outcome,
        OrchestrateOutcome::Rejected,
        "best-ask fetch failure must produce Rejected, not propagate as a runner error",
    );

    let (status, reason): (String, Option<String>) =
        sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("intent");
    assert_eq!(status, "rejected");
    let reason = reason.unwrap_or_default();
    assert!(
        reason.contains("best-ask lookup failed"),
        "rejection_reason must name the maker-only failure mode, got: {reason:?}",
    );
    assert!(
        reason.contains("503"),
        "rejection_reason must carry the underlying fetch error: {reason:?}",
    );

    // No order_attempts row was created -- nothing reached the venue.
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("attempts count");
    assert_eq!(
        attempts, 0,
        "no attempt must be persisted when best-ask fetch fails"
    );
}

#[tokio::test]
async fn best_ask_price_pure_function_returns_the_lowest_displayed_level() {
    // The maker-only branch's price selection depends on
    // `best_ask_price(asks)`. This test pins the
    // helper's contract independently of the rest of the orchestrator
    // -- four cases: multi-level (sorted ascending), empty book,
    // invalid level (zero price), invalid level (zero size).
    use crate::copytrading::orchestrate::best_ask_price;

    // Multi-level, ascending order is enforced by the helper.
    let price = best_ask_price([
        (Decimal::new(45, 2), Decimal::new(5, 0)),
        (Decimal::new(40, 2), Decimal::new(3, 0)),
        (Decimal::new(50, 2), Decimal::new(7, 0)),
    ])
    .expect("valid ask book must parse");
    assert_eq!(price, Some(Decimal::new(40, 2)));

    // Single level still works.
    let single = best_ask_price([(Decimal::new(33, 2), Decimal::new(1, 0))])
        .expect("single-level book must parse");
    assert_eq!(single, Some(Decimal::new(33, 2)));

    // Empty book: caller (orchestrate) treats None as a fail-closed
    // trigger via its own "order book has no asks" error.
    assert_eq!(
        best_ask_price(std::iter::empty::<(Decimal, Decimal)>()).ok(),
        Some(None)
    );

    // Invalid level: zero price is the only structural error that
    // matters for the maker-only path; the helper refuses rather
    // than picking it as the "best" ask.
    let err = best_ask_price([(Decimal::ZERO, Decimal::new(1, 0))])
        .expect_err("zero price must be rejected");
    assert!(err.contains("invalid best ask"), "error: {err}");

    // Invalid level: zero size is the other structural error.
    let err = best_ask_price([(Decimal::new(40, 2), Decimal::ZERO)])
        .expect_err("zero size must be rejected");
    assert!(err.contains("invalid best ask"), "error: {err}");
}

#[tokio::test]
async fn a_maker_only_buy_on_the_retry_path_also_skips_the_fak_path() {
    // The retry path (`prepare_new_attempt`, reached via
    // `RecoveryAction::MayPrepareNewAttempt` after a definitive venue
    // rejection of attempt 1) must take the same maker-only branch as
    // the fresh path. Concretely: a maker_only leader whose first
    // attempt was definitively rejected must NOT re-prepare a FAK on
    // the retry. The first attempt's rejection proves the venue got
    // attempt 1 and rejected it; the retry runs prepare_new_attempt.
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_maker_only_policy(&db, intent_id).await;

    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    // First pass: trigger a definitive venue rejection so the
    // attempt is persisted in `rejected` status. This proves the
    // engine saw a real venue response (no phantom uncertainty) and
    // makes the next call a `prepare_new_attempt` invocation.
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Rejected("price moved".to_owned()));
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
        OrchestrateOutcome::Rejected
    );
    assert_eq!(attempt_status(&db, intent_id).await, "rejected");
    // prepare_count was 0 for the maker_only fresh path (covered by
    // the earlier fresh-path test); the rejection of attempt 1 was a
    // submit-side rejection, not a FAK-prepare failure. Capture the
    // pre-retry value so we can confirm the retry does NOT add a FAK
    // prepare.
    let prepare_count_before_retry = venue.fak_prepare_count.load(Ordering::SeqCst);
    let submit_count_before_retry = venue.submit_count.load(Ordering::SeqCst);

    // Second pass: this is the retry. make the second attempt
    // succeed so we observe a clean Filled outcome, but the
    // assertion we care about is structural: the retry's attempt 2
    // envelope must be GTD + post_only (maker-only), and prepare_count
    // must not have moved (no FAK prepare on the maker-only path).
    *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_budget(
        Decimal::new(5, 0),
        Decimal::new(5, 0),
        Decimal::new(5, 0),
    )
    .unwrap());
    let _retry_outcome = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await
    .expect("retry must reach a terminal outcome");

    assert_eq!(
        venue.fak_prepare_count.load(Ordering::SeqCst),
        prepare_count_before_retry,
        "the maker-only retry must NOT call envelopes.prepare (FAK path). \
         fak_prepare_count is exactly what it was before the retry ran.",
    );
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        submit_count_before_retry + 1,
        "the retry submits attempt 2 (it goes through GTD + post_only), \
         so submit_count grows by exactly 1.",
    );
    // Both attempt 1 and attempt 2 must exist; the second one's
    // envelope must be GTD + post_only.
    let attempt_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .expect("attempt count");
    assert_eq!(attempt_count, 2);
    let (order_type, post_only): (String, bool) = sqlx::query_as(
        "SELECT json_extract(envelope_json, '$.order_type'), \
                json_extract(envelope_json, '$.post_only') \
         FROM order_attempts WHERE intent_id = ? \
         ORDER BY attempt_number DESC LIMIT 1",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .expect("retry attempt");
    assert_eq!(
        order_type, "GTD",
        "the maker-only retry must prepare a GTD envelope, not FAK",
    );
    assert!(
        post_only,
        "the maker-only retry envelope must persist post_only=true",
    );
}
