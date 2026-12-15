use super::*;
use polycopy_engine::{
    copytrading::{
        execute::{claim_or_resume_intent, size_and_reserve, SizingOutcome},
        orchestrate::EnvelopeFactory,
    },
    venue::execution_contract::{PreparedOrderEnvelope, SizedDecision},
};

/// Pause the funded order after reservation but before the submit boundary.
struct HeldEnvelope {
    venue: Arc<FakeVenue>,
    release: Arc<tokio::sync::Semaphore>,
}

impl EnvelopeFactory for HeldEnvelope {
    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        let permit = self.release.acquire().await.expect("envelope gate");
        permit.forget();
        self.venue.prepare(decision).await
    }
}

#[tokio::test]
async fn exhausted_cash_does_not_stop_an_already_funded_order() {
    let pool = common::open_temp_db("test02-exhausted").await;
    seed_account_and_schedule(&pool, 1).await;
    common::enable_venue_cash_cache(&pool, 1, "5").await;
    let first = seed_intent_in_condition(
        &pool,
        "900001",
        Side::Buy,
        "10",
        "0.50",
        "test02-a",
        "0xcond-a",
    )
    .await;
    let second = seed_intent_in_condition(
        &pool,
        "900002",
        Side::Buy,
        "10",
        "0.50",
        "test02-b",
        "0xcond-b",
    )
    .await;
    let (venue, log) = FakeVenue::new(VenueScript::new("1000"));

    // Pin the interleaving: A reserves the account's cash before B reads it.
    // Use production sizing/reservation, not a hand-written funding row.
    let claimed = claim_or_resume_intent(&pool, first).await.unwrap().unwrap();
    let SizingOutcome::Decision(decision) = size_and_reserve(&pool, venue.as_ref(), &claimed)
        .await
        .unwrap()
    else {
        panic!("first order must be funded")
    };
    let admission = polycopy_engine::copytrading::venue_cash_cache::admission_with_conn(
        &mut pool.acquire().await.unwrap(),
        1,
        Some(second),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap()
    .unwrap();
    let polycopy_engine::copytrading::venue_cash_cache::CacheAdmission::Ready(funds) = admission
    else {
        panic!("cache must be ready")
    };
    assert_eq!(funds.snapshot_min, dec("5"));
    assert_eq!(funds.held, dec("5"));
    assert_eq!(funds.available, dec("0"));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let factory = Arc::new(HeldEnvelope {
        venue: venue.clone(),
        release: release.clone(),
    });
    let runner = Runner::new_standard(
        pool.clone(),
        settings().with_max_inflight_orders(2),
        venue.clone(),
        venue.clone(),
        factory,
        venue.clone(),
    );
    let task = tokio::spawn(async move { runner.run_round().await });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            // A correct local refusal terminates only B; a faulty fuse may
            // return the round while A is still waiting at its envelope.
            if task.is_finished() || common::intent_row(&pool, second).await.status == "rejected" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the unfunded order must resolve");
    release.add_permits(1);
    let report = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        log.submit_count(),
        1,
        "funded order must submit: {:?}",
        report.events
    );
    assert_eq!(log.submit_tokens(), vec!["900001"]);
    assert_eq!(common::intent_row(&pool, first).await.status, "completed");
    assert_eq!(common::intent_row(&pool, second).await.status, "rejected");
    assert!(
        report.stop.is_none(),
        "local cash refusal must not stop the runner: {report:?}"
    );
    let cases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cases, 0);
    let spends: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM venue_cash_pending_spends WHERE account_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(spends, 1);
    let debit: String = sqlx::query_scalar(
        "SELECT principal_usdc FROM venue_cash_pending_spends WHERE account_id = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(dec(&debit), decision.qty * decision.limit_price);
    assert!(dec(&debit) > dec("0") && dec(&debit) <= dec("5"));
    let loser_spends: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM venue_cash_pending_spends WHERE intent_id=?")
            .bind(second)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(loser_spends, 0);
    // The funded intent's reservation still accounts for its one decision.
    let reserved: String =
        sqlx::query_scalar("SELECT planned_notional_usdc FROM copy_intents WHERE id=?")
            .bind(first)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(dec(&reserved), dec("5"));
    let fuses: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM persistent_execution_fuse WHERE paused_at IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(fuses, 0);
    assert_eq!(log.strict_balance_reads.load(Ordering::SeqCst), 0);
}

async fn assert_small_cash_is_a_local_refusal(shared: bool) {
    for amount in ["0", "0.009"] {
        let pool = common::open_temp_db("test02-small-cash").await;
        seed_account_and_schedule(&pool, 1).await;
        if shared {
            common::enable_venue_cash_cache(&pool, 1, amount).await;
        }
        let intent = seed_intent_in_condition(
            &pool,
            "900003",
            Side::Buy,
            "10",
            "0.50",
            "test02-small",
            "0xcond-small",
        )
        .await;
        let (venue, log) = FakeVenue::new(VenueScript::new(amount));
        let runner = Runner::new_standard(
            pool.clone(),
            settings().with_max_inflight_orders(2),
            venue.clone(),
            venue.clone(),
            venue.clone(),
            venue.clone(),
        );
        let report = runner.run_round().await.unwrap();
        assert_eq!(
            common::intent_row(&pool, intent).await.status,
            "rejected",
            "{report:?}"
        );
        assert!(report.stop.is_none(), "{report:?}");
        assert_eq!(log.submit_count(), 0);
        let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts")
            .fetch_one(&pool)
            .await
            .unwrap();
        let cases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reconciliation_cases")
            .fetch_one(&pool)
            .await
            .unwrap();
        let fuses: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM persistent_execution_fuse WHERE paused_at IS NOT NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((attempts, cases, fuses), (0, 0, 0));
    }
}

#[tokio::test]
async fn zero_or_subcent_cached_cash_is_rejected_without_reconciliation() {
    assert_small_cash_is_a_local_refusal(true).await;
}

#[tokio::test]
async fn zero_or_subcent_venue_cash_is_rejected_without_reconciliation() {
    assert_small_cash_is_a_local_refusal(false).await;
}
