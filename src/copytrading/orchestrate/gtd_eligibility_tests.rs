use super::*;

struct CachedMinimumFactory<'a> {
    venue: &'a FakeVenue,
    cached_minimum: Option<Decimal>,
    market_reads: AtomicU64,
    book_reads: AtomicU64,
}

impl EnvelopeFactory for CachedMinimumFactory<'_> {
    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        self.venue.prepare(decision).await
    }

    fn cached_gtd_minimum_order_size(&self, condition: &str) -> Option<Decimal> {
        assert_eq!(condition, "0xcond");
        self.cached_minimum
    }

    fn market_spec_for_gtd<'a>(
        &'a self,
        condition: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        self.market_reads.fetch_add(1, Ordering::SeqCst);
        self.venue.market_spec_for_gtd(condition)
    }

    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        token: &'a str,
        price: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
        self.book_reads.fetch_add(1, Ordering::SeqCst);
        self.venue.fetch_best_ask_for_maker_only(token, price)
    }

    fn prepare_post_only_gtd_buy<'a>(
        &'a self,
        decision: &'a SizedDecision,
        expires: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        self.venue.prepare_post_only_gtd_buy(decision, expires)
    }
}

#[tokio::test]
async fn gtd_eligibility_known_small_ratio_is_fak_only_without_gtd_or_book_reads() {
    let (db, id, cfg) = ratio_fak_fixture("11.5").await;
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    let factory = CachedMinimumFactory {
        venue: &venue,
        cached_minimum: Some(Decimal::from(5)),
        market_reads: AtomicU64::new(0),
        book_reads: AtomicU64::new(0),
    };
    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &factory,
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
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        factory.market_reads.load(Ordering::SeqCst),
        0,
        "known impossible GTD must not fetch metadata"
    );
    assert_eq!(
        factory.book_reads.load(Ordering::SeqCst),
        0,
        "known impossible GTD needs no advisory book"
    );
    let envelopes: Vec<String> =
        sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id=?")
            .bind(id)
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(envelopes.len(), 1);
    let envelope: PreparedOrderEnvelope = serde_json::from_str(&envelopes[0]).unwrap();
    assert_eq!(
        envelope.size.parse::<Decimal>().unwrap(),
        Decimal::new(23, 1)
    );
    assert_eq!(envelope.order_type, "FAK");
    let row: (String, String, String) = sqlx::query_as(
        "SELECT status, rejection_reason, reserved_qty FROM copy_intents WHERE id=?",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(row.0, "rejected");
    assert!(
        row.1.contains("FAK-only") && row.1.contains("2.3") && row.1.contains("minimum 5"),
        "{}",
        row.1
    );
    assert_eq!(row.2, "0");
}

#[tokio::test]
async fn gtd_eligibility_unknown_cache_uses_strict_fallback_validation() {
    for cached_minimum in [None, Some(Decimal::ZERO)] {
        let (db, id, cfg) = ratio_fak_fixture("11.5").await;
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        let factory = CachedMinimumFactory {
            venue: &venue,
            cached_minimum,
            market_reads: AtomicU64::new(0),
            book_reads: AtomicU64::new(0),
        };
        let outcome = execute_one_intent_with_marker(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &factory,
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
        assert_eq!(factory.market_reads.load(Ordering::SeqCst), 1);
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn gtd_eligibility_cache_never_replaces_actual_minimum_validation() {
    let (db, id, cfg) = ratio_fak_fixture("29").await;
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    venue.with_minimum_order_size(Decimal::from(8));
    let factory = CachedMinimumFactory {
        venue: &venue,
        cached_minimum: Some(Decimal::from(5)),
        market_reads: AtomicU64::new(0),
        book_reads: AtomicU64::new(0),
    };
    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &factory,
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
    assert_eq!(factory.market_reads.load(Ordering::SeqCst), 1);
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn gtd_eligibility_restart_rechecks_cache_and_original_fak_quantity() {
    let (db, id, _) = ratio_fak_fixture("11.5").await;
    let balance = FixedBalance(Decimal::from(100));
    let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    let SizingOutcome::Decision(decision) =
        size_and_reserve(&db, &balance, &claimed).await.unwrap()
    else {
        panic!("decision");
    };
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    let envelope = venue.prepare(&decision).await.unwrap();
    load_or_prepare_attempt(&db, id, 1, &envelope)
        .await
        .unwrap();
    // Recovery must use original FAK size, even if an intervening GTD repricing
    // has changed the mutable persisted decision to a smaller quantity.
    sqlx::query("UPDATE copy_intents SET planned_qty='1' WHERE id=?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    let mut factory = CachedMinimumFactory {
        venue: &venue,
        cached_minimum: Some(Decimal::from(5)),
        market_reads: AtomicU64::new(0),
        book_reads: AtomicU64::new(0),
    };
    let outcome = prepare_fallback_gtd(&db, &balance, &factory, &claimed, Utc::now(), None)
        .await
        .unwrap();
    assert_eq!(outcome, Some(OrchestrateOutcome::Rejected));
    assert_eq!(factory.market_reads.load(Ordering::SeqCst), 0);
    let reason: String = sqlx::query_scalar("SELECT rejection_reason FROM copy_intents WHERE id=?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(reason.contains("size 2.3"), "{}", reason);
    // No durable unavailable bit: a cold cache after restart is checked through
    // the ordinary authoritative metadata path.
    sqlx::query("UPDATE copy_intents SET status='in_progress', planned_qty='2.3' WHERE id=?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    factory.cached_minimum = None;
    let _ = prepare_fallback_gtd(&db, &balance, &factory, &claimed, Utc::now(), None)
        .await
        .unwrap();
    assert_eq!(factory.market_reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn gtd_eligibility_fixed_amount_and_fixed_shares_are_not_increased_to_minimum() {
    for fixed_amount in [false, true] {
        let (db, id, cfg) = ratio_fak_fixture("11.5").await;
        let raw: String =
            sqlx::query_scalar("SELECT config_snapshot_json FROM copy_intents WHERE id=?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let mut policy: PolicySnapshot = serde_json::from_str(&raw).unwrap();
        policy.size_ratio = None;
        policy.max_order_shares = Some("2.3".into());
        if fixed_amount {
            policy.selected_buy_tier = Some(crate::copytrading::notional_tiers::SelectedBuyTier {
                tier_index: Some(0),
                leader_notional_usdc: "6.095".into(),
                sizing: crate::copytrading::notional_tiers::TierSizing::FixedUsdc {
                    amount_usdc: "1.22".into(),
                },
            });
        }
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=? WHERE id=?")
            .bind(serde_json::to_string(&policy).unwrap())
            .bind(id)
            .execute(&db.pool)
            .await
            .unwrap();
        let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
        let factory = CachedMinimumFactory {
            venue: &venue,
            cached_minimum: Some(Decimal::from(5)),
            market_reads: AtomicU64::new(0),
            book_reads: AtomicU64::new(0),
        };
        let outcome = execute_one_intent_with_marker(
            &db,
            &FixedBalance(Decimal::from(100)),
            &venue,
            &factory,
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
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
        assert_eq!(factory.market_reads.load(Ordering::SeqCst), 0);
        let raw: String =
            sqlx::query_scalar("SELECT envelope_json FROM order_attempts WHERE intent_id=?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let fak: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
        assert_eq!(fak.order_type, "FAK");
        assert!(fak.size.parse::<Decimal>().unwrap() < Decimal::from(5));
        if fixed_amount {
            assert_eq!(
                fak.buy_budget_usdc.unwrap().parse::<Decimal>().unwrap(),
                Decimal::new(122, 2)
            );
        } else {
            assert!(fak.size.parse::<Decimal>().unwrap() <= Decimal::new(23, 1));
        }
    }
}

#[tokio::test]
async fn gtd_eligibility_small_fak_fill_is_still_settled() {
    let (db, id, cfg) = ratio_fak_fixture("11.5").await;
    let venue = FakeVenue::succeeding(Decimal::new(23, 1));
    let factory = CachedMinimumFactory {
        venue: &venue,
        cached_minimum: Some(Decimal::from(5)),
        market_reads: AtomicU64::new(0),
        book_reads: AtomicU64::new(0),
    };
    let outcome = execute_one_intent_with_marker(
        &db,
        &FixedBalance(Decimal::from(100)),
        &venue,
        &factory,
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
        outcome,
        OrchestrateOutcome::Filled {
            filled_qty: Decimal::new(23, 1)
        }
    );
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(factory.market_reads.load(Ordering::SeqCst), 0);
    let qty: String = sqlx::query_scalar(
        "SELECT qty FROM position_lots WHERE account_id=1 AND leader_id=1 AND token_id='123456'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(qty.parse::<Decimal>().unwrap(), Decimal::new(23, 1));
}

#[test]
fn gtd_eligibility_minimum_is_metadata_not_a_hardcoded_share_count() {
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    let factory = CachedMinimumFactory {
        venue: &venue,
        cached_minimum: Some(Decimal::from(2)),
        market_reads: AtomicU64::new(0),
        book_reads: AtomicU64::new(0),
    };
    use crate::copytrading::orchestrate::gtd_eligibility::{cached_eligibility, GtdEligibility};
    assert_eq!(
        cached_eligibility(&factory, "0xcond", Some(Decimal::from(2))),
        GtdEligibility::MeetsCachedMinimum
    );
    assert_eq!(
        cached_eligibility(&factory, "0xcond", Some(Decimal::new(199, 2))),
        GtdEligibility::FakOnly {
            quantity_upper_bound: Decimal::new(199, 2),
            minimum_order_size: Decimal::from(2)
        }
    );
}
