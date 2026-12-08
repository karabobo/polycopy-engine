use super::*;

#[tokio::test]
async fn an_explicit_initial_fak_no_match_goes_directly_to_post_only_gtd() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_fixed_share_policy(&db, intent_id).await;
    let venue = FakeVenue::succeeding(Decimal::new(5, 0));
    *venue.submit_results.lock().unwrap() = VecDeque::from([
        Err(SubmitError::Rejected(
            "400 no orders found to match with FAK order".to_owned(),
        )),
        Ok(OrderReceipt::new(
            Decimal::new(5, 0),
            Decimal::new(5, 0),
            Decimal::ZERO,
            Decimal::new(5, 0),
        )
        .unwrap()),
    ]);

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
    let intent: (String, String) =
        sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(intent.0, "in_progress");
    assert!(intent.1.is_empty(), "{}", intent.1);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    let gtd_json: String = sqlx::query_scalar(
        "SELECT envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number DESC LIMIT 1",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let gtd: PreparedOrderEnvelope = serde_json::from_str(&gtd_json).unwrap();
    assert_eq!(gtd.order_type, "GTD");
    assert!(gtd.post_only);
    assert!(gtd.expires_at.is_some());
    venue.set_order_status("LIVE");
    venue.with_size_matched(Decimal::ZERO);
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
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        2,
        "must not resubmit a resting GTD"
    );
    venue.set_order_status("MATCHED");
    venue.with_size_matched(Decimal::new(3, 0));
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
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(3, 0)
        }
    );
    let lot: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(lot, "3");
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
async fn an_explicit_fak_no_match_does_not_submit_a_best_ask_retry() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_fixed_share_policy_with_max_price(&db, intent_id, "0.55").await;
    let venue = FakeVenue::no_fak_then_fill(Decimal::new(5, 0));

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
    assert_eq!(outcome, OrchestrateOutcome::Resting, "{outcome:?}");
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
    let attempts: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT status, requested_qty, envelope_json FROM order_attempts \
         WHERE intent_id = ? ORDER BY attempt_number",
    )
    .bind(intent_id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].0, "rejected");
    assert_eq!(attempts[1].0, "accepted");
    let retry: PreparedOrderEnvelope = serde_json::from_str(&attempts[1].2).unwrap();
    assert_eq!(retry.order_type, "GTD");
    assert!(retry.post_only);
    assert_eq!(
        retry.price, "0.39",
        "GTD follows the book without a second FAK"
    );
    assert_eq!(retry.size, "5");
    assert!(retry.buy_shares_exact);
}

async fn assert_ratio_fak_fallback(db: &TestDb, intent_id: i64) {
    // Fractional target: 38.46 * 0.2 -> 7.69 shares, budget 4.07.
    sqlx::query("UPDATE leader_events SET size = '38.46', price = '0.53' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
        .bind(intent_id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    let outcome = execute_one_intent(
        db,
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
    let planned_qty: String =
        sqlx::query_scalar("SELECT planned_qty FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        planned_qty.parse::<Decimal>().unwrap(),
        Decimal::new(769, 2)
    );
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT status, envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number",
    ).bind(intent_id).fetch_all(&db.pool).await.unwrap();
    assert_eq!(
        rows.len(),
        2,
        "one rejected FAK followed by one resting GTD"
    );
    assert_eq!(rows[0].0, "rejected");
    let fak: PreparedOrderEnvelope = serde_json::from_str(&rows[0].1).unwrap();
    assert_eq!(fak.size.parse::<Decimal>().unwrap(), Decimal::new(769, 2));
    assert_eq!(
        fak.buy_budget_usdc.unwrap().parse::<Decimal>().unwrap(),
        Decimal::new(407, 2)
    );
    let gtd: PreparedOrderEnvelope = serde_json::from_str(&rows[1].1).unwrap();
    assert_eq!(gtd.order_type, "GTD");
    assert_eq!(
        gtd.size, "7.69",
        "fallback must retain the persisted share decision"
    );
    assert!(gtd.buy_shares_exact);
}

#[tokio::test]
async fn fak_fallback_live_book_regression_1283() {
    let (db, id, cfg) = ratio_fak_fixture_with_price("47.98", "0.5290").await;
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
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
    let attempts: Vec<(String, String)> = sqlx::query_as(
        "SELECT json_extract(envelope_json, '$.order_type'), json_extract(envelope_json, '$.price') FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number"
    ).bind(id).fetch_all(&db.pool).await.unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].0, "FAK");
    assert_eq!(attempts[1], ("GTD".into(), "0.51".into()));
    assert_eq!(venue.fak_prepare_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fak_fallback_crossing_retry_never_prepares_second_fak() {
    for immediate in [true, false] {
        let (db, id, cfg) = ratio_fak_fixture_with_price("47.98", "0.5290").await;
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(52, 2)));
        venue.submit_results.lock().unwrap()[1] = Err(SubmitError::Rejected(
            "invalid post-only order: order crosses book".into(),
        ));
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
        if immediate {
            assert!(immediate_crossing_retry(&db, id).await.unwrap());
        }
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(50, 2)));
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
        assert_eq!(result, OrchestrateOutcome::Resting);
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number",
        )
        .bind(id)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        let orders: Vec<PreparedOrderEnvelope> = rows
            .iter()
            .map(|r| serde_json::from_str(r).unwrap())
            .collect();
        assert_eq!(
            orders
                .iter()
                .map(|o| o.order_type.as_str())
                .collect::<Vec<_>>(),
            ["FAK", "GTD", "GTD"]
        );
        assert_eq!(orders[1].price, "0.51");
        assert_eq!(orders[2].price, "0.49");
        assert_eq!(orders[0].size, orders[2].size);
        let qty: Decimal = orders[2].size.parse().unwrap();
        let cost = qty * Decimal::new(49, 2);
        assert_eq!(
            orders[2]
                .buy_budget_usdc
                .as_ref()
                .unwrap()
                .parse::<Decimal>()
                .unwrap(),
            cost
        );
        let reserved: String =
            sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id = ?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(reserved.parse::<Decimal>().unwrap(), cost);
        assert_eq!(venue.fak_prepare_count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn fak_fallback_prices_from_fresh_best_ask_and_rejects_without_one() {
    // EXEC-26 (owner, 2026-11-25): the fallback GTD is priced from a fresh
    // best ask (one tick under it, capped by the original FAK limit 0.52);
    // an unreadable book no longer falls back to resting at the old limit.
    for (ask, expected) in [
        (Err("book unavailable".to_owned()), None),
        (Ok(Decimal::new(1, 2)), None),
        (Ok(Decimal::new(51, 2)), Some("0.5")),
        (Ok(Decimal::new(60, 2)), Some("0.52")),
    ] {
        let (db, id, cfg) = ratio_fak_fixture_with_price("47.98", "0.5290").await;
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        let unreadable = ask.is_err();
        *venue.best_ask_override.lock().unwrap() = Some(ask);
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
        let Some(expected) = expected else {
            assert_eq!(result, OrchestrateOutcome::Rejected);
            assert_eq!(
                venue.submit_count.load(Ordering::SeqCst),
                1,
                "no GTD without a usable ask"
            );
            if unreadable {
                let reason: String =
                    sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
                        .bind(id)
                        .fetch_one(&db.pool)
                        .await
                        .unwrap();
                assert_eq!(reason, FALLBACK_NEEDS_FRESH_ASK);
            }
            continue;
        };
        assert_eq!(result, OrchestrateOutcome::Resting);
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 2);
        let price: String = sqlx::query_scalar("SELECT json_extract(envelope_json, '$.price') FROM order_attempts WHERE intent_id = ? AND attempt_number = 2")
            .bind(id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(
            price.parse::<Decimal>().unwrap(),
            expected.parse::<Decimal>().unwrap()
        );
    }
}

#[tokio::test]
async fn fak_fallback_crossings_respect_attempt_and_deadline_bounds() {
    for expired in [false, true] {
        let (db, id, cfg) = ratio_fak_fixture_with_price("47.98", "0.5290").await;
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        let crossing = Err(SubmitError::Rejected(
            "invalid post-only order: order crosses book".into(),
        ));
        venue.submit_results.lock().unwrap()[1] = crossing.clone();
        *venue.submit_result.lock().unwrap() = crossing;
        execute_one_intent_with_marker(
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
        if expired {
            sqlx::query(
                "UPDATE copy_intents SET gtd_expires_at = '2000-01-01T00:00:00Z' WHERE id = ?",
            )
            .bind(id)
            .execute(&db.pool)
            .await
            .unwrap();
        }
        for _ in 0..8 {
            execute_one_intent_with_marker(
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
        }
        assert_eq!(
            venue.submit_count.load(Ordering::SeqCst),
            if expired { 2 } else { 5 }
        );
        assert_eq!(venue.fak_prepare_count.load(Ordering::SeqCst), 1);
        assert!(!immediate_crossing_retry(&db, id).await.unwrap());
        let reason: Option<String> =
            sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert!(!reason
            .unwrap_or_default()
            .contains("unexpected repeated no-FAK"));
    }
}

struct FallbackBookFactory {
    venue: FakeVenue,
    empty: bool,
    started: std::sync::Arc<AtomicU64>,
    submitted: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl EnvelopeFactory for FallbackBookFactory {
    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        self.venue.prepare(decision).await
    }
    fn market_spec_for_gtd<'a>(
        &'a self,
        condition: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        self.venue.market_spec_for_gtd(condition)
    }
    fn prepare_post_only_gtd_buy<'a>(
        &'a self,
        decision: &'a SizedDecision,
        expires: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        self.venue.prepare_post_only_gtd_buy(decision, expires)
    }
    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        _: &'a str,
        leader: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
        Box::pin(async move {
            assert!(
                self.submitted.load(Ordering::SeqCst),
                "book read precedes FAK submission"
            );
            self.started.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            if self.empty {
                observe_book([], [], leader, Utc::now())
            } else {
                observe_book(
                    [],
                    [(Decimal::new(52, 2), Decimal::ONE)],
                    leader,
                    Utc::now(),
                )
            }
        })
    }
}

struct DelayedFakExecution {
    venue: FakeVenue,
    started: std::sync::Arc<AtomicU64>,
    submitted: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl CopyExecution for DelayedFakExecution {
    async fn position_for_token_strict(&self, token: &str) -> Result<Decimal, String> {
        self.venue.position_for_token_strict(token).await
    }
    async fn order_for_receipt(
        &self,
        id: &OrderId,
    ) -> Result<crate::copytrading::reconcile::VenueOrderState, String> {
        self.venue.order_for_receipt(id).await
    }
    async fn query_prepared_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        self.venue.query_prepared_envelope(envelope).await
    }
    async fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        if envelope.order_type == "FAK" {
            self.submitted.store(true, Ordering::SeqCst);
            self.started.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        self.venue.submit_exact_envelope(envelope).await
    }
}

#[tokio::test]
async fn fak_fallback_book_overlaps_submit_and_empty_book_rejects() {
    for empty in [false, true] {
        let (db, id, _) = ratio_fak_fixture_with_price("47.98", "0.5290").await;
        let started = std::sync::Arc::new(AtomicU64::new(0));
        let submitted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let execution = DelayedFakExecution {
            venue: FakeVenue::no_fak_then_fill(Decimal::ZERO),
            started: started.clone(),
            submitted: submitted.clone(),
        };
        let factory = FallbackBookFactory {
            venue: FakeVenue::succeeding(Decimal::ZERO),
            empty,
            started: started.clone(),
            submitted,
        };
        tokio::time::pause();
        let balance = FixedBalance(Decimal::new(100, 0));
        let work = execute_one_intent(
            &db,
            &balance,
            &execution,
            &factory,
            &EmptyHistory,
            id,
            Utc::now(),
        );
        tokio::pin!(work);
        let start = tokio::time::Instant::now();
        let watchdog = std::time::Instant::now();
        let mut advanced = false;
        loop {
            assert!(
                watchdog.elapsed() < std::time::Duration::from_secs(10),
                "FAK and book must overlap"
            );
            tokio::select! {
                biased;
                // EXEC-26: an empty ask side is no best ask, so no GTD rests.
                result = &mut work => { assert_eq!(result.unwrap(), if empty { OrchestrateOutcome::Rejected } else { OrchestrateOutcome::Resting }); break; }
                _ = tokio::task::yield_now() => {
                    if !advanced && started.load(Ordering::SeqCst) == 2 {
                        tokio::time::advance(std::time::Duration::from_millis(201)).await;
                        advanced = true;
                    }
                }
            }
        }
        assert!(advanced);
        assert_eq!(start.elapsed(), std::time::Duration::from_millis(201));
        tokio::time::resume();
        let price: Option<String> = sqlx::query_scalar("SELECT json_extract(envelope_json, '$.price') FROM order_attempts WHERE intent_id = ? AND attempt_number = 2")
            .bind(id).fetch_optional(&db.pool).await.unwrap();
        assert_eq!(price.as_deref(), if empty { None } else { Some("0.51") });
    }
}

#[tokio::test]
async fn ratio_fak_too_small_rejects_with_detail_before_any_attempt() {
    for (size, target, rounded) in [("4", "0.8", "0.8"), ("9", "1.8", "1.8")] {
        let (db, id, cfg) = ratio_fak_fixture(size).await;
        let venue = FakeVenue::succeeding(Decimal::ZERO);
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
        let (status, reason): (String, String) =
            sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(status, "rejected");
        assert!(reason.contains(&format!("target {target}")), "{reason}");
        assert!(
            reason.contains(&format!("rounds to {rounded} sh")),
            "{reason}"
        );
        assert!(reason.contains("0.53"), "{reason}");
        for table in [
            "order_attempts",
            "persistent_budget_reservations",
            "persistent_execution_fuse",
        ] {
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
                .fetch_one(&db.pool)
                .await
                .unwrap();
            assert_eq!(count, 0, "{table}");
        }
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn ratio_fak_market_minimum_only_gates_maker_fallback() {
    for (size, q, expected_attempts) in [("24", 48, 1), ("29", 58, 2)] {
        let (db, id, cfg) = ratio_fak_fixture(size).await;
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        venue.with_minimum_order_size(Decimal::new(5, 0));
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
        let envelopes: Vec<String> = sqlx::query_scalar(
            "SELECT envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number",
        )
        .bind(id)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(envelopes.len(), expected_attempts);
        assert_eq!(
            venue.submit_count.load(Ordering::SeqCst),
            expected_attempts as u64
        );
        let first: PreparedOrderEnvelope = serde_json::from_str(&envelopes[0]).unwrap();
        assert_eq!(first.order_type, "FAK");
        assert_eq!(first.size.parse::<Decimal>().unwrap(), Decimal::new(q, 1));
        if q == 48 {
            assert_eq!(outcome, OrchestrateOutcome::Rejected);
            let row: (String, String) =
                sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(row.0, "rejected");
            assert!(
                row.1.contains("size 4") && row.1.contains("minimum 5"),
                "{}",
                row.1
            );
        } else {
            assert_eq!(outcome, OrchestrateOutcome::Resting);
            let gtd: PreparedOrderEnvelope = serde_json::from_str(&envelopes[1]).unwrap();
            assert_eq!(gtd.order_type, "GTD");
            assert_eq!(gtd.size.parse::<Decimal>().unwrap(), Decimal::new(58, 1));
        }
    }
}

#[test]
fn floor_to_valid_maker_price_does_not_push_below_tick_floor() {
    // 7.65 shares at 0.55 or 0.50 have a fractional-cent cost. The legacy
    // loop would walk the price down to 0.40. The new behavior must keep
    // it at the leader-derived tick floor and let the CLOB's tick + 2-decimal
    // maker amount absorb the non-cent-aligned cost.
    for (leader_price, tick, qty) in [
        ("0.55", "0.01", "7.65"),
        ("0.55", "0.001", "7.65"),
        ("0.50", "0.01", "7.65"),
        ("0.50", "0.001", "7.65"),
    ] {
        let expected =
            (leader_price.parse::<Decimal>().unwrap() / tick.parse::<Decimal>().unwrap()).floor()
                * tick.parse::<Decimal>().unwrap();
        let result = floor_to_valid_maker_price(
            leader_price.parse().unwrap(),
            tick.parse().unwrap(),
            qty.parse().unwrap(),
        )
        .unwrap();
        assert_eq!(
            result, expected,
            "leader={leader_price} tick={tick} qty={qty}"
        );
    }
}

#[tokio::test]
async fn ratio_fak_even_cent_price_fallback_keeps_tick_aligned_price() {
    // Zero-tolerance compatibility case: FAK and GTD use the same price.
    // The separate tolerance regression covers fractional-cent GTD costs.
    for tick_str in ["0.01", "0.001"] {
        let tick: Decimal = tick_str.parse().unwrap();
        let (db, id, cfg) = ratio_fak_fixture_with_price("38.2", "0.50").await;
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(60, 2)));
        venue.with_minimum_order_size(Decimal::new(5, 0));
        venue.with_minimum_tick_size(tick);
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
        let envelopes: Vec<(String, String)> = sqlx::query_as("SELECT status, envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number")
            .bind(id).fetch_all(&db.pool).await.unwrap();
        assert_eq!(envelopes.len(), 2);
        let gtd: PreparedOrderEnvelope = serde_json::from_str(&envelopes[1].1).unwrap();
        assert_eq!(gtd.order_type, "GTD");
        let expected_qty = Decimal::new(764, 2);
        let expected_price = (Decimal::new(50, 2) / tick).floor() * tick;
        assert_eq!(
            gtd.size.parse::<Decimal>().unwrap(),
            expected_qty,
            "tick={tick}"
        );
        assert_eq!(
            gtd.price.parse::<Decimal>().unwrap(),
            expected_price,
            "tick={tick}"
        );
        assert!(gtd.post_only);
        let cost: Decimal = (expected_qty * expected_price).normalize();
        assert_eq!(
            gtd.buy_budget_usdc
                .as_ref()
                .unwrap()
                .parse::<Decimal>()
                .unwrap(),
            cost
        );
        assert!(
            cost <= Decimal::new(382, 2),
            "cost must stay at or below the original FAK reservation (7.64 * 0.50 = 3.82)"
        );
    }
}

#[tokio::test]
async fn ratio_fak_tolerance_fallback_preserves_exact_gtd_cost() {
    // Shrink only enough to fit the original cent-rounded FAK budget.
    for (leader, tolerance, fak_price, qty, fak_budget, gtd_qty, gtd_budget) in [
        ("0.48", "0.02", "0.50", "7.64", "3.66", "7.32", "3.66"),
        ("0.15", "0.05", "0.20", "7.64", "1.14", "5.70", "1.14"),
    ] {
        for tick in ["0.01", "0.001"] {
            let (db, id, cfg) = ratio_fak_fixture_with_price("38.2", leader).await;
            let raw: String =
                sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
            policy.price_tolerance_abs = Some(tolerance.to_owned());
            sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
                .bind(serde_json::to_string(&policy).unwrap())
                .bind(id)
                .execute(&db.pool)
                .await
                .unwrap();
            let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
            *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(60, 2)));
            venue.with_minimum_tick_size(tick.parse().unwrap());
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
            assert_eq!(
                result,
                OrchestrateOutcome::Resting,
                "leader={leader} tick={tick}"
            );
            let rows: Vec<String> = sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number")
                .bind(id).fetch_all(&db.pool).await.unwrap();
            assert_eq!(rows.len(), 2);
            let fak: PreparedOrderEnvelope = serde_json::from_str(&rows[0]).unwrap();
            let gtd: PreparedOrderEnvelope = serde_json::from_str(&rows[1]).unwrap();
            let decimal = |s: &str| s.parse::<Decimal>().unwrap();
            assert_eq!(fak.order_type, "FAK");
            assert_eq!(decimal(&fak.price), decimal(fak_price));
            assert_eq!(decimal(&fak.size), decimal(qty));
            let original = decimal(fak.buy_budget_usdc.as_ref().unwrap());
            assert_eq!(original, decimal(fak_budget));
            assert_eq!(decimal(&gtd.size), decimal(gtd_qty));
            assert_eq!(decimal(&gtd.price), decimal(fak_price));
            assert_eq!(
                decimal(gtd.buy_budget_usdc.as_ref().unwrap()),
                decimal(gtd_budget)
            );
            assert!(decimal(gtd_budget) <= original);
            assert!((decimal(gtd_qty) + Decimal::new(1, 2)) * decimal(fak_price) > original);
            let persisted: String =
                sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id = ?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(decimal(&persisted), decimal(gtd_budget));
        }
    }
}

#[tokio::test]
async fn ratio_fak_capped_fallback_and_crossing_retry_shrink_within_original_budget() {
    let (db, id, cfg) = ratio_fak_fixture_with_price("84", "0.63").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.max_order_notional', '10') WHERE id = ?")
        .bind(id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(70, 2)));
    venue.submit_results.lock().unwrap()[1] = Err(SubmitError::Rejected(
        "invalid post-only order: order crosses book".into(),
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
    assert_eq!(result, OrchestrateOutcome::Resting);
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number",
    )
    .bind(id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let orders: Vec<PreparedOrderEnvelope> = rows
        .iter()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(orders.len(), 3);
    assert_eq!(
        orders[0].size.parse::<Decimal>().unwrap(),
        Decimal::new(1588, 2)
    );
    assert_eq!(orders[0].buy_budget_usdc.as_deref(), Some("10"));
    for order in &orders[1..] {
        assert_eq!(order.order_type, "GTD");
        assert_eq!(
            order.size.parse::<Decimal>().unwrap(),
            Decimal::new(1587, 2)
        );
        assert_eq!(order.price.parse::<Decimal>().unwrap(), Decimal::new(63, 2));
        assert_eq!(
            order
                .buy_budget_usdc
                .as_ref()
                .unwrap()
                .parse::<Decimal>()
                .unwrap(),
            Decimal::new(99981, 4)
        );
    }
    assert_eq!(venue.fak_prepare_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn ratio_gtd_crossing_retry_uses_original_fak_ceiling_not_previous_gtd_cost() {
    let (db, id, cfg) = ratio_fak_fixture_with_price("84", "0.63").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.max_order_notional', '10') WHERE id = ?")
        .bind(id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(63, 2)));
    venue.submit_results.lock().unwrap()[1] = Err(SubmitError::Rejected(
        "invalid post-only order: order crosses book".into(),
    ));
    execute_one_intent_with_marker(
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
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(70, 2)));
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
    assert_eq!(result, OrchestrateOutcome::Resting);
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number",
    )
    .bind(id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let orders: Vec<PreparedOrderEnvelope> = rows
        .iter()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(orders.len(), 3);
    assert_eq!(
        orders[1].size.parse::<Decimal>().unwrap(),
        Decimal::new(1588, 2)
    );
    assert_eq!(
        orders[1].price.parse::<Decimal>().unwrap(),
        Decimal::new(62, 2)
    );
    assert_eq!(
        orders[2].size.parse::<Decimal>().unwrap(),
        Decimal::new(1587, 2)
    );
    assert_eq!(
        orders[2].price.parse::<Decimal>().unwrap(),
        Decimal::new(63, 2)
    );
}

struct MissingTickBalance;

#[async_trait]
impl StrictTokenBalanceReader for MissingTickBalance {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        panic!("no balance I/O without tick")
    }
}

#[async_trait]
impl StrictAccountBalanceReader for MissingTickBalance {
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        panic!("no balance I/O without tick")
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        panic!("no balance I/O without tick")
    }
}

#[tokio::test]
async fn ratio_fak_missing_market_tick_rejects_without_signing() {
    let (db, id, _) = ratio_fak_fixture("38.46").await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let result = execute_one_intent(
        &db,
        &MissingTickBalance,
        &venue,
        &venue,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(result, OrchestrateOutcome::Rejected);
    assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 0);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    let reason: String =
        sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(reason, "size_ratio FAK market tick metadata unavailable");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

struct MetadataFeeBalance(bool);

#[async_trait]
impl StrictTokenBalanceReader for MetadataFeeBalance {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait]
impl StrictAccountBalanceReader for MetadataFeeBalance {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        Some(Decimal::new(1, 2))
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(Decimal::new(100, 0))
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(Decimal::new(100, 0))
    }
    async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
        if self.0 {
            Err("metadata lookup failed".into())
        } else {
            Ok(crate::venue::fees::TakerFees {
                rate: Decimal::ZERO,
                exponent: 0,
            })
        }
    }
}

#[tokio::test]
async fn ratio_fak_with_seven_percent_fee_sizes_below_caps_and_reserves_principal_plus_fee_max() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_buy(&db).await;
    sqlx::query("UPDATE leader_events SET size = '84', price = '0.63' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)").bind(intent).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', ?, '$.max_order_notional', ?) WHERE id = ?")
        .bind("0.2").bind("10").bind(intent).execute(&db.pool).await.unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let outcome = size_and_reserve(&db, &FeeBalance, &claimed).await.unwrap();
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("{outcome:?}")
    };
    assert!(
        decision.qty >= Decimal::new(15, 0) && decision.qty <= Decimal::new(16, 0),
        "qty={}",
        decision.qty
    );
    assert!(
        decision.buy_budget.unwrap() <= Decimal::new(10, 0),
        "budget={}",
        decision.buy_budget.unwrap()
    );
    let reserved: (String, String, String, String, Option<String>, Option<i64>) = sqlx::query_as(
        "SELECT planned_qty, planned_price, planned_notional_usdc, planned_fee_usdc, taker_fee_rate, taker_fee_exponent FROM copy_intents WHERE id = ?"
    ).bind(intent).fetch_one(&db.pool).await.unwrap();
    let planned_qty: Decimal = reserved.0.parse().unwrap();
    assert!(
        planned_qty >= Decimal::new(15, 0) && planned_qty <= Decimal::new(16, 0),
        "qty={planned_qty}"
    );
    let planned_notional: Decimal = reserved.2.parse().unwrap();
    assert!(
        planned_notional <= Decimal::new(10, 0),
        "notional={planned_notional}"
    );
    assert_eq!(reserved.4.as_deref(), Some("0.07"));
    assert_eq!(reserved.5, Some(1));
    let fee: Decimal = reserved.3.parse().unwrap();
    assert!(fee > Decimal::ZERO, "fee={fee}");
}

#[tokio::test]
async fn ratio_fak_with_seven_percent_fee_at_exact_cap_is_not_rejected() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_buy(&db).await;
    sqlx::query("UPDATE leader_events SET size = '1500', price = '0.01' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)").bind(intent).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', ?, '$.max_order_notional', ?) WHERE id = ?")
        .bind("0.2").bind("3").bind(intent).execute(&db.pool).await.unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    let outcome = size_and_reserve(&db, &FeeBalance, &claimed).await.unwrap();
    let SizingOutcome::Decision(decision) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(decision.buy_budget, Some(Decimal::new(3, 0)));
}

#[tokio::test]
async fn ratio_fak_with_seven_percent_fee_rejects_leader_budget_short_of_fee_max() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query("INSERT INTO leader_policy (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, rolling_budget_usdc, budget_window_seconds) VALUES (1, 30, 20, 0, '0.01', '0.01', '0.99', '100', '0', '3', 600)")
        .execute(&db.pool).await.unwrap();
    let intent = seed_pending_buy(&db).await;
    sqlx::query("UPDATE leader_events SET size = '1500', price = '0.01' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)").bind(intent).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.max_order_notional', '100', '$.rolling_budget_usdc', '3', '$.budget_window_seconds', 600) WHERE id = ?").bind(intent).execute(&db.pool).await.unwrap();
    let cfg =
        PersistentRuntimeConfig::from_values(1, true, "1", "10", "100", 86400, 1, 60).unwrap();
    init_config(&db, &cfg).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let outcome = execute_one_intent_with_marker(
        &db,
        &FeeBalance,
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        intent,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(outcome, OrchestrateOutcome::Rejected);
    let reason: String =
        sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(
        reason.contains("leader 1 rolling budget exhausted"),
        "reason={reason}"
    );
}

#[tokio::test]
async fn ratio_fak_with_seven_percent_fee_collateral_rejects_when_fee_uncovered() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_buy(&db).await;
    sqlx::query("UPDATE leader_events SET size = '1500', price = '0.01' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)").bind(intent).execute(&db.pool).await.unwrap();
    let claimed = claim_or_resume_intent(&db, intent).await.unwrap().unwrap();
    struct ThinBalance;
    #[async_trait]
    impl StrictTokenBalanceReader for ThinBalance {
        async fn position_for_token_strict(
            &self,
            _: &OutcomeTokenId,
        ) -> Result<Decimal, StrictPositionError> {
            Ok(Decimal::ZERO)
        }
    }
    #[async_trait]
    impl StrictAccountBalanceReader for ThinBalance {
        async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Ok(Decimal::new(3, 0))
        }
        async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
            Ok(Decimal::new(3, 0))
        }
        async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
            Ok(crate::venue::fees::TakerFees {
                rate: Decimal::new(7, 2),
                exponent: 1,
            })
        }
    }
    let outcome = size_and_reserve(&db, &ThinBalance, &claimed).await.unwrap();
    let SizingOutcome::Rejected(reason) = outcome else {
        panic!("{outcome:?}")
    };
    assert!(reason.contains("exceeds available collateral"));
}

#[tokio::test]
async fn ratio_fak_with_seven_percent_fee_fills_at_cap_finalises_principal_plus_actual_fee() {
    let (db, id, cfg) = ratio_fak_fixture_with_price("1500", "0.01").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.max_order_notional', '3') WHERE id = ?")
        .bind(id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_budget(
        Decimal::new(3, 0),
        Decimal::new(3, 0),
        Decimal::new(300, 0),
    )
    .unwrap()
    .with_executed_principal(Decimal::new(3, 0))
    .unwrap());
    let result = execute_one_intent_with_marker(
        &db,
        &FeeBalance,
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
    assert_eq!(
        result,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(300, 0)
        }
    );
    let amount: String =
        sqlx::query_scalar("SELECT amount_usdc FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    // 3.00 principal + 300 * 0.07 * 0.01 * 0.99 = 3.2079
    assert_eq!(amount.parse::<Decimal>().unwrap(), Decimal::new(32079, 4));
}

#[tokio::test]
async fn fee_metadata_failure_rejects_before_signing_but_fee_free_market_proceeds() {
    for failed in [true, false] {
        let (db, id, cfg) = ratio_fak_fixture_with_price("1500", "0.01").await;
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_budget(
            Decimal::new(3, 0),
            Decimal::new(3, 0),
            Decimal::new(300, 0),
        )
        .unwrap()
        .with_executed_principal(Decimal::new(3, 0))
        .unwrap());
        let outcome = execute_one_intent_with_marker(
            &db,
            &MetadataFeeBalance(failed),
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
        if failed {
            assert_eq!(outcome, OrchestrateOutcome::Rejected);
            assert_eq!(venue.prepare_count.load(Ordering::SeqCst), 0);
            assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
            let reason: String =
                sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert!(reason.contains("taker fee parameters unavailable"));
        } else {
            assert_eq!(
                outcome,
                OrchestrateOutcome::Filled {
                    filled_qty: Decimal::new(300, 0)
                }
            );
            assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
            let amount: String =
                sqlx::query_scalar("SELECT amount_usdc FROM persistent_budget_reservations")
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(amount.parse::<Decimal>().unwrap(), Decimal::new(3, 0));
        }
    }
}

#[tokio::test]
async fn ratio_fak_with_seven_percent_fee_submits_at_account_cap_with_fee_on_top() {
    // Repro: leader 84 @ 0.63, ratio 0.2 -> 15.86 sh @ 0.63 = 9.9918 principal
    // Account cap 10, leader cap 10, fee 7% at tick 0.01
    // Principal 9.45 passes per-order cap; fee_max reserved on top
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query("INSERT INTO leader_policy (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, rolling_budget_usdc, budget_window_seconds) VALUES (1, 30, 20, 0, '0.01', '0.01', '0.99', '10', '0', '100', 600)")
        .execute(&db.pool).await.unwrap();
    let intent = seed_pending_buy(&db).await;
    sqlx::query("UPDATE leader_events SET size = '84', price = '0.63' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)").bind(intent).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.max_order_notional', '10', '$.rolling_budget_usdc', '100', '$.budget_window_seconds', 600) WHERE id = ?").bind(intent).execute(&db.pool).await.unwrap();
    let cfg =
        PersistentRuntimeConfig::from_values(1, true, "1", "10", "100", 86400, 1, 60).unwrap();
    init_config(&db, &cfg).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_budget(
        Decimal::new(945, 2),
        Decimal::new(945, 2),
        Decimal::new(1586, 2),
    )
    .unwrap()
    .with_executed_principal(Decimal::new(945, 2))
    .unwrap());
    let outcome = execute_one_intent_with_marker(
        &db,
        &FeeBalance,
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        intent,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(1586, 2)
        }
    );
    // After fill, reservation finalises to actual principal + actual fee
    // Principal 9.45 (15 sh * 0.63), fee at effective fill price ~0.267
    let amount: String =
        sqlx::query_scalar("SELECT amount_usdc FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let reserved: Decimal = amount.parse().unwrap();
    // 9.45 + fee (≈0.267) ≈ 9.717
    assert!(
        reserved > Decimal::new(971, 2) && reserved < Decimal::new(973, 2),
        "reserved={reserved}"
    );
}

#[tokio::test]
async fn ratio_fak_with_seven_percent_fee_at_exact_principal_cap_with_fee() {
    // Principal exactly at cap (10.00) with fee on top
    // Event size 1587.3 -> 317.46 -> 317.46 * 0.2 = 317.46 (round down)
    // Let's use: leader 500 @ 0.50, ratio 0.2 -> 100 sh, but cap at 10 USDC
    // 100 * 0.50 = 50.00 over cap. Let's use smaller event.
    // Leader 200 @ 0.50, ratio 0.2 -> 40 sh, principal 20.00 at 0.50. Cap 10 -> 20 sh at 0.50 = 10.00
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    sqlx::query("INSERT INTO leader_policy (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, tick_size, min_price, max_price, max_order_notional, min_leader_trade_size, rolling_budget_usdc, budget_window_seconds) VALUES (1, 30, 20, 0, '0.01', '0.01', '0.99', '10', '0', '100', 600)")
        .execute(&db.pool).await.unwrap();
    let intent = seed_pending_buy(&db).await;
    sqlx::query("UPDATE leader_events SET size = '200', price = '0.50' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)").bind(intent).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.max_order_notional', '10', '$.rolling_budget_usdc', '100', '$.budget_window_seconds', 600) WHERE id = ?").bind(intent).execute(&db.pool).await.unwrap();
    let cfg =
        PersistentRuntimeConfig::from_values(1, true, "1", "10", "100", 86400, 1, 60).unwrap();
    init_config(&db, &cfg).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_budget(
        Decimal::new(10, 0),
        Decimal::new(10, 0),
        Decimal::new(20, 0),
    )
    .unwrap()
    .with_executed_principal(Decimal::new(10, 0))
    .unwrap());
    let outcome = execute_one_intent_with_marker(
        &db,
        &FeeBalance,
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        intent,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(20, 0)
        }
    );
    // Principal 10.00 passes per-order cap; reservation includes fee
    let amount: String =
        sqlx::query_scalar("SELECT amount_usdc FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let reserved: Decimal = amount.parse().unwrap();
    assert!(
        reserved > Decimal::new(10, 0) && reserved < Decimal::new(1050, 2),
        "reserved={reserved}"
    );
    // Leader rolling budget consumed = principal + fee
    let leader_used: String = sqlx::query_scalar(
        "SELECT amount_usdc FROM persistent_budget_reservations WHERE leader_id = 1",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let lused: Decimal = leader_used.parse().unwrap();
    assert!(
        lused > Decimal::new(10, 0),
        "leader budget should include fee: {lused}"
    );
}

#[tokio::test]
async fn ratio_fak_at_caps_of_one_hundred_submits_sixty_usdc_principal_plus_fee_max() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent = seed_pending_buy(&db).await;
    sqlx::query("UPDATE leader_events SET size = '30000', price = '0.01' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
        .bind(intent).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.size_ratio', '0.2', '$.max_order_notional', '100') WHERE id = ?")
        .bind(intent).execute(&db.pool).await.unwrap();
    let cfg = PersistentRuntimeConfig::from_values(1, true, "1", "100", "1000", 86400, 1, 60)
        .expect("100 USDC caps inside a 1000 USDC account rolling budget must be valid");
    init_config(&db, &cfg).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_budget(
        Decimal::new(60, 0),
        Decimal::new(60, 0),
        Decimal::new(6000, 0),
    )
    .unwrap()
    .with_executed_principal(Decimal::new(60, 0))
    .unwrap());
    let outcome = execute_one_intent_with_marker(
        &db,
        &FeeBalance,
        &venue,
        &venue,
        &EmptyHistory,
        &PersistentSubmitMarker {
            config: &cfg,
            gate: None,
        },
        intent,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(6000, 0)
        }
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let (planned_notional, planned_fee): (String, String) = sqlx::query_as(
        "SELECT planned_notional_usdc, planned_fee_usdc FROM copy_intents WHERE id = ?",
    )
    .bind(intent)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        planned_notional.parse::<Decimal>().unwrap(),
        Decimal::new(60, 0)
    );
    assert_eq!(
        planned_fee.parse::<Decimal>().unwrap(),
        Decimal::new(4158, 3)
    );
    let reserved: String =
        sqlx::query_scalar("SELECT amount_usdc FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(reserved.parse::<Decimal>().unwrap(), Decimal::new(64158, 3));
    let reason: Option<String> =
        sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(reason, None);
}

struct FeeBalance;

#[async_trait]
impl StrictTokenBalanceReader for FeeBalance {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        Ok(Decimal::ZERO)
    }
}

#[async_trait]
impl StrictAccountBalanceReader for FeeBalance {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        Some(Decimal::new(1, 2))
    }
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(Decimal::new(100, 0))
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(Decimal::new(100, 0))
    }
    async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
        Ok(crate::venue::fees::TakerFees {
            rate: Decimal::new(7, 2),
            exponent: 1,
        })
    }
}

#[tokio::test]
async fn ratio_fak_usdc_receipt_credits_venue_shares_and_retains_actual_fee() {
    for (shares, actual_cost) in [(300, "3.2079"), (150, "3.2058"), (600, "3.20895")] {
        let (db, id, cfg) = ratio_fak_fixture_with_price("1500", "0.01").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json = json_set(config_snapshot_json, '$.price_tolerance_abs', '0.01') WHERE id = ?")
            .bind(id).execute(&db.pool).await.unwrap();
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_budget(
            Decimal::new(3, 0),
            Decimal::new(3, 0),
            Decimal::from(shares),
        )
        .unwrap()
        .with_executed_principal(Decimal::new(3, 0))
        .unwrap());
        let result = execute_one_intent_with_marker(
            &db,
            &FeeBalance,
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
        assert_eq!(
            result,
            OrchestrateOutcome::Filled {
                filled_qty: Decimal::from(shares)
            }
        );
        let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::from(shares));
        let raw: String =
            sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id = ?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
        assert!(!envelope.buy_shares_exact);
        assert_eq!(envelope.buy_budget_usdc.as_deref(), Some("3"));
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
        let reserved: String = sqlx::query_scalar("SELECT amount_usdc FROM persistent_budget_reservations WHERE order_attempt_id = (SELECT id FROM order_attempts WHERE intent_id = ?)")
            .bind(id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(
            reserved.parse::<Decimal>().unwrap(),
            actual_cost.parse::<Decimal>().unwrap()
        );
    }
}

#[tokio::test]
async fn ratio_fak_fallback_gtd_can_cost_less_than_one_usdc() {
    let (db, id, cfg) = ratio_fak_fixture_with_price("100", "0.10").await;
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(5, 2)));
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
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT envelope_json FROM order_attempts WHERE intent_id = ? ORDER BY attempt_number",
    )
    .bind(id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let fak: PreparedOrderEnvelope = serde_json::from_str(&rows[0]).unwrap();
    let gtd: PreparedOrderEnvelope = serde_json::from_str(&rows[1]).unwrap();
    assert_eq!(fak.buy_budget_usdc.as_deref(), Some("2"));
    assert_eq!(gtd.order_type, "GTD");
    assert_eq!(gtd.size, fak.size);
    assert_eq!(gtd.buy_budget_usdc.as_deref(), Some("0.8"));
    assert!(gtd.post_only);
}

#[tokio::test]
async fn gtd_repricing_cannot_exceed_original_fak_reservation() {
    let (db, id, _) = ratio_fak_fixture_with_price("38.2", "0.50").await;
    let raw: String =
        sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id = ?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
    policy.size_ratio = None;
    policy.max_order_shares = Some("7.64".to_owned());
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&policy).unwrap())
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    let mut claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    claimed.existing_decision = Some((
        Decimal::new(764, 2),
        Decimal::new(50, 2),
        Decimal::new(382, 2),
    ));
    let result = reprice_fixed_share_buy_after_no_fak(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &claimed,
        Decimal::new(75, 2),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        SizingOutcome::Rejected("GTD maker cost exceeds original FAK reservation")
    ));
}

#[tokio::test]
async fn ratio_fak_partial_fill_finalizes_only_filled_shares_without_gtd() {
    let (db, id, cfg) = ratio_fak_fixture("38.46").await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.submit_result.lock().unwrap() = Ok(OrderReceipt::from_fak_buy_shares(
        Decimal::new(7, 0),
        Decimal::new(7, 0),
        Decimal::new(3, 0),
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
    assert_eq!(
        result,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(3, 0)
        }
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT status, accounted_filled_qty FROM order_attempts WHERE intent_id = ?",
    )
    .bind(id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "finalized");
    assert_eq!(rows[0].1.parse::<Decimal>().unwrap(), Decimal::new(3, 0));
    let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE account_id = 1 AND leader_id = 1 AND token_id = '123456'")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(lot.parse::<Decimal>().unwrap(), Decimal::new(3, 0));
}

#[tokio::test]
async fn ratio_only_buy_keeps_persisted_shares_after_fak_no_match() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_ratio_retry_policy(&db, intent_id, None).await;
    assert_ratio_fak_fallback(&db, intent_id).await;
}

#[tokio::test]
async fn ratio_wins_over_different_flat_target_after_fak_no_match() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_ratio_retry_policy(&db, intent_id, Some("5")).await;
    assert_ratio_fak_fallback(&db, intent_id).await;
}

/// A maker-only ratio BUY whose leader cap drops the persisted share
/// quantity below the market's own `minimum_order_size` is the seam the
/// executor deliberately leaves to the prepare path: the cap math is the
/// executor's, the share-floor rule belongs to the venue. The intent must
/// reject without preparing an attempt and without opening the fuse, with a
/// rejection reason that names both the prepared cap and the market floor so
/// the operator can see why nothing crossed the boundary.
#[tokio::test]
async fn a_capped_ratio_buy_below_market_minimum_is_rejected_in_prepare() {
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
    // Force a cap smaller than the default 100000 USDC ceiling so 300 shares
    // * 0.53 * 0.2 = 31.80 USDC of proportional intent collapses to a
    // 3.77-share maker-only decision below the venue's 5-share floor.
    policy.max_order_notional = "2".to_owned();
    sqlx::query("UPDATE copy_intents SET config_snapshot_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&policy).unwrap())
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE leader_events SET size = '300', price = '0.53' WHERE id = (SELECT event_id FROM copy_intents WHERE id = ?)")
        .bind(intent_id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    venue.with_minimum_order_size(Decimal::new(5, 0));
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
    assert_eq!(
        outcome,
        OrchestrateOutcome::Rejected,
        "below-market-minimum maker-only ratio caps must reject at prepare time",
    );
    let planned_qty: String =
        sqlx::query_scalar("SELECT planned_qty FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        planned_qty, "3.77",
        "executor must persist the capped share decision"
    );
    let reserved: String =
        sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(reserved, "2");
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts WHERE intent_id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        attempts, 0,
        "no attempt row may exist before the venue boundary"
    );
    let (status, reason): (String, Option<String>) =
        sqlx::query_as("SELECT status, rejection_reason FROM copy_intents WHERE id = ?")
            .bind(intent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "rejected");
    let reason = reason.unwrap_or_default();
    assert!(
        reason.contains("3.77"),
        "reason must name the capped qty: {reason}"
    );
    assert!(
        reason.contains("5"),
        "reason must name the market minimum: {reason}"
    );
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM persistent_budget_reservations")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(reservations, 0);
    let fuse_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM persistent_execution_fuse")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(fuse_rows, 0);
}

#[tokio::test]
async fn strict_buy_tolerance_bounds_both_fak_and_gtd_envelopes() {
    for (leader, tolerance) in [
        ("0.060000000376", "0.01"),
        ("0.3081591421244852", "0.01"),
        ("0.659999999", "0.01"),
        ("0.060000000376", "0.02"),
    ] {
        let (db, id) = fallback_pricing_fixture(leader, tolerance, "0.99").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.max_order_notional','100','$.max_order_shares','20') WHERE id=?")
            .bind(id).execute(&db.pool).await.unwrap();
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(90, 2)));
        let outcome = execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &EmptyHistory,
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(outcome, OrchestrateOutcome::Resting);
        let orders = fallback_pricing_orders(&db, id).await;
        assert_eq!(orders.len(), 2);
        let cap = leader.parse::<Decimal>().unwrap() + tolerance.parse::<Decimal>().unwrap();
        for order in &orders {
            let price = order.price.parse::<Decimal>().unwrap();
            assert!(
                price <= cap,
                "{} price {price} exceeds cap {cap}",
                order.order_type
            );
        }
        assert!(orders[1].post_only);
        assert_eq!(orders[0].size, orders[1].size);
    }
}

#[tokio::test]
async fn fallback_pricing_uses_original_limit_without_reflooring_leader_price() {
    for (leader, tolerance, max, ask, tick, expected) in [
        ("0.50", "0.02", "0.99", "0.60", "0.01", "0.52"),
        ("0.659999999", "0.02", "0.99", "0.70", "0.01", "0.67"),
        ("0.50", "0.02", "0.51", "0.60", "0.01", "0.51"),
        ("0.50", "0.02", "0.99", "0.515", "0.001", "0.514"),
    ] {
        let (db, id) = fallback_pricing_fixture(leader, tolerance, max).await;
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(ask.parse().unwrap()));
        venue.with_minimum_tick_size(tick.parse().unwrap());
        let outcome = execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &EmptyHistory,
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(outcome, OrchestrateOutcome::Resting);
        let orders = fallback_pricing_orders(&db, id).await;
        assert_eq!(orders.len(), 2);
        let (fak, gtd) = (&orders[0], &orders[1]);
        assert_eq!(
            gtd.price.parse::<Decimal>().unwrap(),
            expected.parse::<Decimal>().unwrap(),
            "leader={leader}"
        );
        assert_eq!(gtd.size.parse::<Decimal>().unwrap(), Decimal::from(5));
        assert_eq!(
            gtd.size, fak.size,
            "fixed shares cannot be sacrificed for a higher price"
        );
        assert!(gtd.post_only);
        assert!(gtd.price.parse::<Decimal>().unwrap() <= fak.price.parse::<Decimal>().unwrap());
        assert!(
            gtd.buy_budget_usdc
                .as_ref()
                .unwrap()
                .parse::<Decimal>()
                .unwrap()
                <= fak
                    .buy_budget_usdc
                    .as_ref()
                    .unwrap()
                    .parse::<Decimal>()
                    .unwrap()
        );
        venue.set_order_status("LIVE");
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(90, 2)));
        assert_eq!(
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::from(100)),
                &venue,
                &venue,
                &EmptyHistory,
                id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Resting
        );
        assert_eq!(
            venue.submit_count.load(Ordering::SeqCst),
            2,
            "accepted GTD is never chased or resubmitted"
        );
    }
}

#[tokio::test]
async fn fallback_pricing_crossing_retry_keeps_original_budget_and_fixed_shares() {
    for enrolled in [false, true] {
        let (db, id) = fallback_pricing_fixture("0.50", "0.02", "0.99").await;
        if enrolled {
            fallback_pricing_enroll(&db, "100").await;
        }
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(49, 2)));
        venue.submit_results.lock().unwrap()[1] = Err(SubmitError::Rejected(
            "invalid post-only order: order crosses book".into(),
        ));
        assert_eq!(
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::from(100)),
                &venue,
                &venue,
                &EmptyHistory,
                id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Rejected
        );
        let orders = fallback_pricing_orders(&db, id).await;
        assert_eq!(
            orders[1].price.parse::<Decimal>().unwrap(),
            Decimal::new(48, 2)
        );
        // Resume from durable attempts with a fresh adapter and changed policy:
        // neither the last maker cost nor a looser live policy is the authority.
        sqlx::query("UPDATE leader_policy SET price_tolerance_abs='0.20' WHERE leader_id=1")
            .execute(&db.pool)
            .await
            .unwrap();
        let resumed = FakeVenue::succeeding(Decimal::ZERO);
        *resumed.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(70, 2)));
        assert_eq!(
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::from(100)),
                &resumed,
                &resumed,
                &EmptyHistory,
                id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Resting
        );
        let orders = fallback_pricing_orders(&db, id).await;
        assert_eq!(orders.len(), 3);
        assert_eq!(
            orders[2].price.parse::<Decimal>().unwrap(),
            Decimal::new(52, 2)
        );
        assert_eq!(orders[2].size.parse::<Decimal>().unwrap(), Decimal::from(5));
        assert_eq!(
            orders[2]
                .buy_budget_usdc
                .as_ref()
                .unwrap()
                .parse::<Decimal>()
                .unwrap(),
            Decimal::new(260, 2)
        );
        assert_eq!(resumed.fak_prepare_count.load(Ordering::SeqCst), 0);
        if enrolled {
            let hold: String =
                sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(hold.parse::<Decimal>().unwrap(), Decimal::new(260, 2));
        }
    }
}

#[tokio::test]
async fn fallback_pricing_never_reduces_fixed_shares_to_bypass_funds_or_closed_admission() {
    for mode in [
        "venue-funds",
        "venue-allowance",
        "ledger-funds",
        "maintenance",
        "stale-health",
    ] {
        let (db, id) = fallback_pricing_fixture("0.50", "0.02", "0.99").await;
        let enrolled = mode != "venue-funds" && mode != "venue-allowance";
        if enrolled {
            fallback_pricing_enroll(&db, "100").await;
        }
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(49, 2)));
        venue.submit_results.lock().unwrap()[1] = Err(SubmitError::Rejected(
            "invalid post-only order: order crosses book".into(),
        ));
        assert_eq!(
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::from(100)),
                &venue,
                &venue,
                &EmptyHistory,
                id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Rejected
        );
        match mode {
            "ledger-funds" => {
                // A reduced authoritative baseline leaves less than the cost
                // of all five shares at the new price. Never round down shares.
                sqlx::query(
                    "UPDATE shared_funding_accounts SET baseline='2.59' WHERE account_id=1",
                )
                .execute(&db.pool)
                .await
                .unwrap();
            }
            "maintenance" => crate::copytrading::shared_funding::begin_maintenance(&db.pool, 1)
                .await
                .unwrap(),
            "stale-health" => {
                sqlx::query(
                    "UPDATE shared_funding_accounts SET health_until_ms=0 WHERE account_id=1",
                )
                .execute(&db.pool)
                .await
                .unwrap();
            }
            _ => {}
        }
        let resumed = FakeVenue::succeeding(Decimal::ZERO);
        *resumed.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(70, 2)));
        let reader = FallbackCash {
            balance: if mode == "venue-funds" {
                Decimal::new(259, 2)
            } else {
                Decimal::from(100)
            },
            allowance: if mode == "venue-allowance" {
                Decimal::new(259, 2)
            } else {
                Decimal::from(100)
            },
        };
        let outcome = execute_one_intent(
            &db,
            &reader,
            &resumed,
            &resumed,
            &EmptyHistory,
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            if mode == "maintenance" || mode == "stale-health" {
                OrchestrateOutcome::NotAdmitted
            } else {
                OrchestrateOutcome::Rejected
            },
            "{mode}"
        );
        assert_eq!(resumed.prepare_count.load(Ordering::SeqCst), 0, "{mode}");
        assert_eq!(resumed.submit_count.load(Ordering::SeqCst), 0, "{mode}");
        assert_eq!(fallback_pricing_orders(&db, id).await.len(), 2);
        let qty: String = sqlx::query_scalar("SELECT planned_qty FROM copy_intents WHERE id=?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::from(5));
    }
}

struct FallbackCash {
    balance: Decimal,
    allowance: Decimal,
}

#[async_trait]
impl StrictTokenBalanceReader for FallbackCash {
    async fn position_for_token_strict(
        &self,
        _: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        panic!("BUY fallback must not query positions")
    }
}

#[async_trait]
impl StrictAccountBalanceReader for FallbackCash {
    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(self.balance)
    }
    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(self.allowance)
    }
}

#[tokio::test]
async fn direct_post_only_terminal_observation_must_match_the_requested_order() {
    let (db, id) = fallback_pricing_fixture("0.50", "0.02", "0.99").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','post_only_gtd_v1') WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(50, 2)));
    assert_eq!(
        execute_one_intent(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &venue,
            &EmptyHistory,
            id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Resting
    );
    *venue.order_lookup_result.lock().unwrap() = Some(Ok(VenueOrderState {
        gtd_settlement: crate::venue::types::GtdSettlement::Confirmed,
        order_id: OrderId("different-synthetic-order".into()),
        status: "CANCELED".into(),
        size_matched: Decimal::from(2),
    }));
    let outcome = poll_accepted_gtd_intent(&db, &venue, id, Utc::now())
        .await
        .unwrap();
    assert!(
        matches!(outcome, OrchestrateOutcome::NeedsReconcile(_)),
        "{outcome:?}"
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots WHERE account_id=1")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "a different order cannot authorize accounting or replacement"
    );
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(reserved.parse::<Decimal>().unwrap(), Decimal::from(5));
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn direct_post_only_initial_price_keeps_original_ceiling_shares_and_budget() {
    for (leader, tolerance, max, ask, tick, expected) in [
        ("0.50", "0.02", "0.99", "0.60", "0.01", "0.52"),
        ("0.659999999", "0.02", "0.99", "0.70", "0.01", "0.67"),
        ("0.50", "0.02", "0.51", "0.60", "0.01", "0.51"),
        ("0.50", "0.02", "0.99", "0.515", "0.001", "0.514"),
    ] {
        let (db, id) = fallback_pricing_fixture(leader, tolerance, max).await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','post_only_gtd_v1') WHERE id=?")
            .bind(id).execute(&db.pool).await.unwrap();
        fallback_pricing_enroll(&db, "100").await;
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        *venue.best_ask_override.lock().unwrap() = Some(Ok(ask.parse().unwrap()));
        venue.with_minimum_tick_size(tick.parse().unwrap());
        assert_eq!(
            execute_one_intent(
                &db,
                &FixedBalance(Decimal::from(100)),
                &venue,
                &venue,
                &EmptyHistory,
                id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Resting
        );
        let orders = fallback_pricing_orders(&db, id).await;
        assert_eq!(orders.len(), 1);
        let order = &orders[0];
        let price = order.price.parse::<Decimal>().unwrap();
        let cost = order
            .buy_budget_usdc
            .as_ref()
            .unwrap()
            .parse::<Decimal>()
            .unwrap();
        assert_eq!(price, expected.parse::<Decimal>().unwrap());
        assert_eq!(order.size.parse::<Decimal>().unwrap(), Decimal::from(5));
        assert!(order.post_only);
        assert_eq!(venue.fak_prepare_count.load(Ordering::SeqCst), 0);
        let (ceiling, budget): (String, String) = sqlx::query_as(
            "SELECT planned_price,planned_notional_usdc FROM copy_intents WHERE id=?",
        )
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(price <= ceiling.parse::<Decimal>().unwrap());
        assert!(price < ask.parse::<Decimal>().unwrap());
        assert!(cost <= budget.parse::<Decimal>().unwrap());
        let hold: String =
            sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(hold.parse::<Decimal>().unwrap(), cost);
    }
}

#[tokio::test]
async fn fak_only_buy_no_match_rejects_without_resting_a_gtd() {
    let db = TestDb::new().await;
    seed_account_and_schedule(&db).await;
    seed_leader(&db, 1).await;
    let intent_id = seed_pending_buy(&db).await;
    set_fixed_share_policy(&db, intent_id).await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','fak_only_v1') WHERE id=?")
        .bind(intent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let venue = FakeVenue::no_fak_then_fill(Decimal::new(5, 0));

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
    assert_eq!(outcome, OrchestrateOutcome::Rejected, "{outcome:?}");
    assert_eq!(
        venue.submit_count.load(Ordering::SeqCst),
        1,
        "only the FAK reaches the venue"
    );
    let attempts: Vec<(String, String)> = sqlx::query_as(
        "SELECT status, json_extract(envelope_json, '$.order_type') FROM order_attempts \
         WHERE intent_id = ? ORDER BY attempt_number",
    )
    .bind(intent_id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(attempts, vec![("rejected".to_owned(), "FAK".to_owned())]);
    let intent: (String, String, String) = sqlx::query_as(
        "SELECT status, rejection_reason, reserved_qty FROM copy_intents WHERE id = ?",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(intent.0, "rejected");
    assert_eq!(intent.1, super::fallback::FAK_ONLY_NO_MATCH);
    assert_eq!(intent.2, "0", "the reservation is released");
    let cases: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reconciliation_cases WHERE intent_id = ? AND resolved_at IS NULL",
    )
    .bind(intent_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(cases, 0);

    // A later round finds a terminal intent and submits nothing more.
    let _ = execute_one_intent(
        &db,
        &FixedBalance(Decimal::new(100, 0)),
        &venue,
        &venue,
        &EmptyHistory,
        intent_id,
        Utc::now(),
    )
    .await;
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}
