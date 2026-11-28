use super::*;

#[tokio::test]
async fn configured_gtd_duration_is_frozen_and_includes_exchange_offset() {
    let (db, id) = fallback_pricing_fixture("0.50", "0", "0.99").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.gtd_duration_seconds',3600) WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO leader_policy (leader_id,max_signal_age_seconds,decision_window_seconds,price_tolerance_bps,tick_size,min_price,max_price,max_order_notional,min_leader_trade_size,gtd_duration_seconds) VALUES (1,5,5,0,'0.01','0.01','0.99','5','0',180)")
        .execute(&db.pool).await.unwrap();
    let live: i64 =
        sqlx::query_scalar("SELECT gtd_duration_seconds FROM leader_policy WHERE leader_id=1")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(live, 180);
    let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let before = Utc::now();
    let spec = market_spec_for_intent(&db, &venue, &claimed, "0xcond")
        .await
        .unwrap();
    assert!(spec.expires_at >= before + chrono::Duration::seconds(3660));
    assert!(spec.expires_at <= Utc::now() + chrono::Duration::seconds(3660));
}

#[tokio::test]
async fn fixed_budget_and_two_cent_tolerance_survive_one_hour_fallback() {
    for fallback in [false, true] {
        let (db, id) = fallback_pricing_fixture("0.29", "0.02", "0.99").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.price_tolerance_bps',0,'$.max_order_shares',NULL,'$.max_order_notional','5','$.gtd_duration_seconds',3600,'$.selected_buy_tier',json(?)) WHERE id=?")
            .bind(r#"{"tier_index":0,"leader_notional_usdc":"10","sizing":{"mode":"fixed_usdc","amount_usdc":"5"}}"#).bind(id).execute(&db.pool).await.unwrap();
        fallback_pricing_enroll(&db, "100").await;
        let venue = if fallback {
            FakeVenue::no_fak_then_fill(Decimal::ZERO)
        } else {
            FakeVenue::succeeding(Decimal::from(5))
        };
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(33, 2)));
        execute_one_intent(
            &db,
            &NoHotPathCollateral,
            &venue,
            &venue,
            &EmptyHistory,
            id,
            Utc::now(),
        )
        .await
        .unwrap();
        let orders = fallback_pricing_orders(&db, id).await;
        assert_eq!(orders.len(), if fallback { 2 } else { 1 });
        for order in orders {
            let price: Decimal = order.price.parse().unwrap();
            assert!(price <= Decimal::new(31, 2), "two-cent ceiling: {price}");
            assert_eq!(price % Decimal::new(1, 2), Decimal::ZERO);
            assert!(order.buy_budget_usdc.unwrap().parse::<Decimal>().unwrap() <= Decimal::from(5));
            if order.order_type == "GTD" {
                let expiry: chrono::DateTime<Utc> = order.expires_at.unwrap().parse().unwrap();
                assert!(expiry > Utc::now() + chrono::Duration::seconds(3650));
            }
        }
    }
}

#[tokio::test]
async fn malformed_duration_snapshot_never_selects_an_expiration() {
    for (mode, seconds) in [(None, 139), (None, i64::MAX), (Some("market_close"), 3600)] {
        let (db, id) = fallback_pricing_fixture("0.50", "0", "0.99").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.gtd_duration_seconds',?,'$.gtd_expiry_mode',?) WHERE id=?")
            .bind(seconds).bind(mode).bind(id).execute(&db.pool).await.unwrap();
        let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
        let venue = FakeVenue::succeeding(Decimal::ZERO);
        assert!(market_spec_for_intent(&db, &venue, &claimed, "0xcond")
            .await
            .is_err());
        assert_eq!(venue.submit_count.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn explicit_fak_strategy_ignores_legacy_maker_flag_and_keeps_140s_budgeted_fallback() {
    for fallback in [false, true] {
        let (db, id) = fallback_pricing_fixture("0.50", "0.005", "0.99").await;
        sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.execution_strategy','fak_first_v1','$.maker_only',json('true'),'$.price_tolerance_bps',0,'$.max_order_shares',NULL,'$.max_order_notional','5','$.gtd_duration_seconds',140,'$.selected_buy_tier',json(?)) WHERE id=?")
            .bind(r#"{"tier_index":0,"leader_notional_usdc":"10","sizing":{"mode":"fixed_usdc","amount_usdc":"5"}}"#).bind(id).execute(&db.pool).await.unwrap();
        fallback_pricing_enroll(&db, "100").await;
        let venue = if fallback {
            FakeVenue::no_fak_then_fill(Decimal::ZERO)
        } else {
            FakeVenue::succeeding(Decimal::from(5))
        };
        *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(51, 2)));
        let before = Utc::now();
        execute_one_intent(
            &db,
            &NoHotPathCollateral,
            &venue,
            &venue,
            &EmptyHistory,
            id,
            before,
        )
        .await
        .unwrap();
        let orders = fallback_pricing_orders(&db, id).await;
        assert_eq!(orders.len(), if fallback { 2 } else { 1 });
        assert_eq!(orders[0].order_type, "FAK");
        assert!(!orders[0].post_only);
        assert_eq!(
            orders[0]
                .buy_budget_usdc
                .as_deref()
                .unwrap()
                .parse::<Decimal>()
                .unwrap(),
            Decimal::from(5)
        );
        for order in &orders {
            assert!(order.price.parse::<Decimal>().unwrap() <= Decimal::new(505, 3));
            assert!(
                order
                    .buy_budget_usdc
                    .as_deref()
                    .unwrap()
                    .parse::<Decimal>()
                    .unwrap()
                    <= Decimal::from(5)
            );
        }
        if fallback {
            assert_eq!(orders[1].order_type, "GTD");
            assert!(orders[1].post_only);
            let expires: DateTime<Utc> = orders[1].expires_at.as_ref().unwrap().parse().unwrap();
            assert!(expires >= before + chrono::Duration::seconds(200));
            assert!(expires <= Utc::now() + chrono::Duration::seconds(200));
        }
    }
}

struct KickoffFactory<'a> {
    venue: &'a FakeVenue,
    kickoff: DateTime<Utc>,
}

impl EnvelopeFactory for KickoffFactory<'_> {
    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        self.venue.prepare(decision).await
    }

    fn market_spec_for_gtd<'a>(
        &'a self,
        condition: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async move {
            let mut spec = self.venue.market_spec_for_gtd(condition).await?;
            spec.game_start_time = Some(self.kickoff);
            Ok(spec)
        })
    }

    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        token: &'a str,
        price: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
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

#[test]
fn pre_game_gtd_expiry_stops_before_kickoff() {
    let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let spec = |expires_in: i64, kickoff_in: Option<i64>| GtdMarketSpec {
        expires_at: now + chrono::Duration::seconds(expires_in),
        tick_size: Decimal::new(1, 2),
        minimum_order_size: Decimal::from(5),
        game_start_time: kickoff_in.map(|s| now + chrono::Duration::seconds(s)),
    };
    // Venue expiry (signed - 60s) lands GAME_START_MARGIN before kickoff.
    let capped = cap_before_game_start(spec(1860, Some(300)), now).unwrap();
    assert_eq!(capped.expires_at, now + chrono::Duration::seconds(330));
    assert_eq!(
        capped.expires_at - chrono::Duration::seconds(60),
        now + chrono::Duration::seconds(300) - GAME_START_MARGIN
    );
    // Already before kickoff, non-game markets and in-game orders keep the policy expiry.
    for (expires, kickoff) in [
        (300, Some(3600)),
        (1860, None),
        (1860, Some(0)),
        (1860, Some(-600)),
    ] {
        let original = spec(expires, kickoff);
        assert_eq!(cap_before_game_start(original, now).unwrap(), original);
    }
    // Kickoff too close to leave the venue's minimum GTD lifetime.
    assert!(cap_before_game_start(spec(1860, Some(169)), now).is_err());
    assert!(cap_before_game_start(spec(1860, Some(170)), now).is_ok());
}

#[tokio::test]
async fn configured_gtd_duration_is_capped_before_kickoff_and_too_close_rejects() {
    let (db, id) = fallback_pricing_fixture("0.50", "0", "0.99").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.gtd_duration_seconds',1800) WHERE id=?")
        .bind(id).execute(&db.pool).await.unwrap();
    let claimed = claim_or_resume_intent(&db, id).await.unwrap().unwrap();
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let kickoff = Utc::now() + chrono::Duration::seconds(600);
    let factory = KickoffFactory {
        venue: &venue,
        kickoff,
    };
    let spec = market_spec_for_intent(&db, &factory, &claimed, "0xcond")
        .await
        .unwrap();
    assert_eq!(
        spec.expires_at,
        kickoff - GAME_START_MARGIN + chrono::Duration::seconds(60)
    );

    let soon = KickoffFactory {
        venue: &venue,
        kickoff: Utc::now() + chrono::Duration::seconds(60),
    };
    let error = market_spec_for_intent(&db, &soon, &claimed, "0xcond")
        .await
        .unwrap_err();
    assert!(error.contains("game starts too soon"), "{error}");
}

#[tokio::test]
async fn pre_game_post_only_order_is_signed_to_expire_before_kickoff() {
    let (db, id) = fallback_pricing_fixture("0.29", "0.02", "0.99").await;
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=json_set(config_snapshot_json,'$.price_tolerance_bps',0,'$.max_order_shares',NULL,'$.max_order_notional','5','$.gtd_duration_seconds',1800,'$.selected_buy_tier',json(?)) WHERE id=?")
        .bind(r#"{"tier_index":0,"leader_notional_usdc":"10","sizing":{"mode":"fixed_usdc","amount_usdc":"5"}}"#).bind(id).execute(&db.pool).await.unwrap();
    fallback_pricing_enroll(&db, "100").await;
    let venue = FakeVenue::no_fak_then_fill(Decimal::ZERO);
    *venue.best_ask_override.lock().unwrap() = Some(Ok(Decimal::new(33, 2)));
    let kickoff = Utc::now() + chrono::Duration::seconds(600);
    let factory = KickoffFactory {
        venue: &venue,
        kickoff,
    };
    execute_one_intent(
        &db,
        &NoHotPathCollateral,
        &venue,
        &factory,
        &EmptyHistory,
        id,
        Utc::now(),
    )
    .await
    .unwrap();
    let gtd: Vec<_> = fallback_pricing_orders(&db, id)
        .await
        .into_iter()
        .filter(|order| order.order_type == "GTD")
        .collect();
    assert_eq!(gtd.len(), 1);
    let signed: DateTime<Utc> = gtd[0].expires_at.clone().unwrap().parse().unwrap();
    assert!(
        signed - chrono::Duration::seconds(60) <= kickoff - GAME_START_MARGIN,
        "{signed} vs {kickoff}"
    );
}
