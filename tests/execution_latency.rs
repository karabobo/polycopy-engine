//! Offline wall-clock benchmark: real runner + WAL/FULL SQLite, synthetic venue.
//! Run the ignored matrix with --nocapture --test-threads=1; no external sockets.
#![cfg(all(feature = "copy_run", feature = "execute"))]
mod common;
use common::{dec, FakeVenue, VenueScript};
use polycopy_engine::{
    copytrading::{
        execute::SizedDecision,
        orchestrate::{EnvelopeFactory, GtdMarketSpec},
        runner::{Runner, RunnerSettings},
        user_feedback, venue_cash_cache, CopyExecution, OrderId, PreparedOrderEnvelope,
        SubmitError, VenueOrderState,
    },
    venue::{execution_contract::SubmissionFeedback, telemetry},
    OrderReceipt,
};
use serde::Serialize;
use std::{
    collections::HashSet,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

#[derive(Clone, Serialize)]
struct Case {
    count: usize,
    capacity: u32,
    network_ms: u64,
    same_token: bool,
    cold: bool,
    path: &'static str,
    realtime_feedback: bool,
    settlement_ms: Option<u64>,
}
impl Case {
    fn base(count: usize, capacity: u32, network_ms: u64) -> Self {
        Self {
            count,
            capacity,
            network_ms,
            same_token: false,
            cold: false,
            path: "matched",
            realtime_feedback: false,
            settlement_ms: None,
        }
    }
}
struct Venue {
    inner: Arc<FakeVenue>,
    case: Case,
    sequence: AtomicU64,
    warmed: Mutex<HashSet<String>>,
    started: Instant,
    sent: Mutex<HashSet<String>>,
}
impl Venue {
    async fn warm(&self, token: &str) {
        let cold = self.case.cold && !self.warmed.lock().unwrap().contains(token);
        if cold {
            telemetry::measure(
                "bench_metadata",
                tokio::time::sleep(Duration::from_millis(250)),
            )
            .await;
            self.warmed.lock().unwrap().insert(token.to_owned());
        }
    }
    fn receipt(&self, envelope: &PreparedOrderEnvelope, zero: bool) -> OrderReceipt {
        let qty = if zero { dec("0") } else { dec(&envelope.size) };
        OrderReceipt::from_fak_buy_shares(dec(&envelope.size), dec(&envelope.size), qty)
            .unwrap()
            .with_executed_principal(qty * dec(&envelope.price))
            .unwrap()
    }
}
impl CopyExecution for Venue {
    async fn position_for_token_strict(&self, _: &str) -> Result<rust_decimal::Decimal, String> {
        Ok(dec("0"))
    }
    async fn order_for_receipt(&self, id: &OrderId) -> Result<VenueOrderState, String> {
        Ok(VenueOrderState {
            order_id: id.clone(),
            gtd_settlement: polycopy_engine::venue::types::GtdSettlement::Pending,
            status: "LIVE".into(),
            size_matched: dec("0"),
        })
    }
    async fn query_prepared_envelope(
        &self,
        e: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        self.query_delayed_fak(e).await
    }
    async fn query_delayed_fak(
        &self,
        e: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        if self.case.path == "fak_gtd" && e.order_type == "FAK" {
            return Ok(Some(self.receipt(e, true)));
        }
        Ok(self
            .case
            .settlement_ms
            .filter(|ms| self.started.elapsed() >= Duration::from_millis(*ms))
            .map(|_| self.receipt(e, false)))
    }
    async fn submit_exact_envelope(
        &self,
        _: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        panic!("benchmark must exercise split feedback")
    }
    async fn submit_feedback(
        &self,
        e: &PreparedOrderEnvelope,
    ) -> Result<SubmissionFeedback, SubmitError> {
        assert!(
            self.sent
                .lock()
                .unwrap()
                .insert(e.expected_taker_order_id.clone()),
            "duplicate signed order submission"
        );
        telemetry::checkpoint("http_transport_start"); // synthetic transport boundary
        telemetry::measure(
            "bench_network",
            tokio::time::sleep(Duration::from_millis(self.case.network_ms)),
        )
        .await;
        if self.case.path == "unknown" || (self.case.path == "fak_gtd" && e.order_type == "FAK") {
            return Err(SubmitError::Delayed("synthetic pending acceptance".into()));
        }
        let receipt = self.receipt(e, false);
        Ok(if self.case.settlement_ms == Some(0) {
            SubmissionFeedback::Settled(receipt)
        } else {
            SubmissionFeedback::Matched(receipt)
        })
    }
}
impl EnvelopeFactory for Venue {
    fn warm_metadata<'a>(
        &'a self,
        token: &'a str,
        _condition: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            self.warm(token).await;
            Ok(())
        })
    }
    async fn prepare(&self, d: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        self.warm(&d.token_id).await;
        let mut e = self.inner.prepare(d).await?;
        e.salt = self.sequence.fetch_add(1, Ordering::SeqCst);
        e.expected_taker_order_id = format!("synthetic-{}-{}", d.intent_id, e.salt);
        Ok(e)
    }
    fn market_spec_for_gtd<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async {
            Ok(GtdMarketSpec {
                expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
                tick_size: dec("0.01"),
                minimum_order_size: dec("5"),
                game_start_time: None,
            })
        })
    }
    fn prepare_post_only_gtd_buy<'a>(
        &'a self,
        d: &'a SizedDecision,
        expiry: chrono::DateTime<chrono::Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        Box::pin(async move {
            let mut e = self.prepare(d).await?;
            e.order_type = "GTD".into();
            e.expires_at = Some(expiry.to_rfc3339());
            e.post_only = true;
            Ok(e)
        })
    }
}

async fn deliver_feedback(
    pool: &sqlx::SqlitePool,
    registry: &Arc<polycopy_engine::copytrading::registry::ExecutionRegistry>,
    venue: &Venue,
    delivered: &mut HashSet<i64>,
) {
    use polycopy_engine::venue::user_stream::{EventKind, UserEvent};
    let rows:Vec<(i64,i64,String,String)>=sqlx::query_as("SELECT a.id,a.intent_id,a.envelope_json,e.condition_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id JOIN leader_events e ON e.id=i.event_id WHERE a.status='accepted' AND json_extract(a.envelope_json,'$.order_type')='FAK'").fetch_all(pool).await.unwrap();
    for (attempt, intent, raw, condition) in rows {
        // This scenario models a normalized event delivered after HTTP commits;
        // before-HTTP permutations belong to the separate protocol regressions.
        if registry.owns_intent(intent) || !delivered.insert(attempt) {
            continue;
        }
        let envelope: PreparedOrderEnvelope = serde_json::from_str(&raw).unwrap();
        let event = UserEvent {
            order_id: envelope.expected_taker_order_id,
            market: condition,
            token: envelope.token_id,
            side: envelope.side,
            price: dec(&envelope.price),
            event: EventKind::Order {
                state: "cancellation".into(),
                matched: Some(dec("0")),
                original: Some(dec(&envelope.size)),
            },
        };
        user_feedback::enqueue(pool, 1, &[event]).await.unwrap();
    }
    user_feedback::apply_pending(pool, 1).await.unwrap();
    while user_feedback::repair_one(pool, 1, registry, venue)
        .await
        .unwrap()
    {}
}

async fn run(case: Case, label: usize) {
    let pool = common::open_temp_db("latency-matrix").await;
    common::seed_account_and_schedule(&pool, 1).await;
    sqlx::query("UPDATE leader_policy SET allow_repeated_market_direction=1,max_order_shares='10',max_signal_age_seconds=5,decision_window_seconds=5").execute(&pool).await.unwrap();
    sqlx::query("UPDATE accounts SET venue_cash_cache_enabled=1,venue_cash_cache_max_age_ms=120000 WHERE id=1").execute(&pool).await.unwrap();
    let request = venue_cash_cache::issue_snapshot_request(&pool, 1)
        .await
        .unwrap();
    venue_cash_cache::adopt_snapshot(
        &pool,
        1,
        &request,
        dec("100000"),
        dec("100000"),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    let (inner, _) = FakeVenue::new(VenueScript::new("100000"));
    let venue = Arc::new(Venue {
        inner: inner.clone(),
        case: case.clone(),
        sequence: AtomicU64::new(1),
        warmed: Mutex::new(HashSet::new()),
        started: Instant::now(),
        sent: Mutex::new(HashSet::new()),
    });
    let runner = Runner::new_standard(
        pool.clone(),
        RunnerSettings::single_lane(1, dec("100"))
            .with_allowed_leaders(common::allowed_leaders())
            .with_max_inflight_orders(case.capacity),
        inner.clone(),
        venue.clone(),
        venue.clone(),
        inner,
    );
    let gate = runner.gate();
    let registry = runner.registry();
    eprintln!(
        "execution_bench_begin: {}",
        serde_json::json!({"case":label,"config":case})
    );
    let begin = Instant::now();
    let now = chrono::Utc::now().to_rfc3339();
    let mut tx = pool.begin().await.unwrap();
    for i in 0..case.count {
        let token = if case.same_token { 900001 } else { 900001 + i };
        sqlx::query("INSERT INTO leader_events(leader_id,canonical_event_key,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) VALUES(1,?,?,?,0,'BUY','10','0.5',?,?)")
            .bind(format!("event-{i}")).bind(format!("market-{token}")).bind(token.to_string()).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
    let (_, marks) = telemetry::capture(async {
        telemetry::checkpoint("bench_burst_committed");
    })
    .await;
    eprintln!(
        "execution_bench_burst: process_epoch_ns={} monotonic_ns={}",
        marks[0].process_epoch_ns,
        marks[0].monotonic_ns.unwrap()
    );
    let task = tokio::spawn(async move { runner.run_with_observer(|_| {}).await });
    let mut delivered = HashSet::new();
    let completed=tokio::time::timeout(Duration::from_secs(12),async {
        loop {
            if case.realtime_feedback {deliver_feedback(&pool,&registry,&venue,&mut delivered).await;}
            let outstanding:i64=sqlx::query_scalar("SELECT count(*) FROM copy_intents i WHERE status='pending' OR (status='in_progress' AND NOT EXISTS(SELECT 1 FROM order_attempts a WHERE a.intent_id=i.id AND a.status='accepted' AND (?!='fak_gtd' OR json_extract(a.envelope_json,'$.order_type')='GTD'))) ")
                .bind(case.path).fetch_one(&pool).await.unwrap();
            let intents:i64=sqlx::query_scalar("SELECT count(*) FROM copy_intents").fetch_one(&pool).await.unwrap();
            if intents==case.count as i64 && outstanding==0 {break;}
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.is_ok();
    gate.request_stop();
    registry.notify_committed();
    task.await.unwrap().unwrap();
    assert!(completed, "benchmark exceeded its decision/drain deadline");
    let admission_ms = begin.elapsed().as_secs_f64() * 1000.;
    let before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM copy_intents WHERE status='completed'")
            .fetch_one(&pool)
            .await
            .unwrap();
    if let Some(ms) = case.settlement_ms.filter(|ms| *ms > 0) {
        tokio::time::sleep(Duration::from_millis(ms).saturating_sub(venue.started.elapsed())).await;
        user_feedback::schedule_repair(&pool, 1).await.unwrap();
        while user_feedback::repair_one(&pool, 1, &registry, venue.as_ref())
            .await
            .unwrap()
        {}
    }
    let statuses: Vec<(String, i64)> =
        sqlx::query_as("SELECT status,count(*) FROM copy_intents GROUP BY status")
            .fetch_all(&pool)
            .await
            .unwrap();
    let attempts: i64 = sqlx::query_scalar("SELECT count(*) FROM order_attempts")
        .fetch_one(&pool)
        .await
        .unwrap();
    let holds: Vec<String> = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents")
        .fetch_all(&pool)
        .await
        .unwrap();
    let lots: Vec<String> = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_all(&pool)
        .await
        .unwrap();
    let holds = holds.iter().map(|v| dec(v)).sum::<rust_decimal::Decimal>();
    let lots = lots.iter().map(|v| dec(v)).sum::<rust_decimal::Decimal>();
    let completed_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM copy_intents WHERE status='completed'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let pending_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM copy_intents WHERE status='in_progress'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        holds,
        dec("10") * rust_decimal::Decimal::from(pending_count)
    );
    assert_eq!(
        lots,
        dec("10") * rust_decimal::Decimal::from(completed_count)
    );
    let mut conn = pool.acquire().await.unwrap();
    let cash = venue_cash_cache::admission_with_conn(
        &mut conn,
        1,
        None,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    drop(conn);
    let Some(venue_cash_cache::CacheAdmission::Ready(cash)) = cash else {
        panic!("benchmark cash not ready")
    };
    assert_eq!(cash.available, dec("100000") - (holds + lots) * dec("0.5"));
    if case.settlement_ms.is_none() {
        assert_eq!(lots, dec("0"));
    }
    let submitted = venue.sent.lock().unwrap().len();
    assert!(submitted <= case.count * if case.path == "fak_gtd" { 2 } else { 1 });
    let sync: i64 = sqlx::query_scalar("PRAGMA synchronous")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(sync, 2, "FULL durability must remain enabled");
    eprintln!(
        "execution_bench_end: {}",
        serde_json::json!({"case":label,"config":case,"admission_ms":admission_ms,"completed_before_settlement_wait":before,"submitted":submitted,"attempts":attempts,"statuses":statuses,"held_shares":holds.to_string(),"confirmed_shares":lots.to_string(),"available_cash":cash.available.to_string(),"synchronous":"FULL"})
    );
    let paths: Vec<(i64, String, String)> = sqlx::query_as("PRAGMA database_list")
        .fetch_all(&pool)
        .await
        .unwrap();
    pool.close().await;
    for (_, name, path) in paths {
        if name == "main" {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[tokio::test]
async fn offline_measurement_smoke() {
    run(Case::base(2, 2, 5), 0).await;
    run(
        Case {
            path: "fak_gtd",
            ..Case::base(2, 1, 5)
        },
        1,
    )
    .await;
}

#[tokio::test]
async fn offline_realtime_feedback_smoke() {
    run(
        Case {
            path: "fak_gtd",
            realtime_feedback: true,
            ..Case::base(2, 4, 5)
        },
        0,
    )
    .await;
}

#[tokio::test]
#[ignore = "wall-clock benchmark, run explicitly with --nocapture --test-threads=1"]
async fn offline_matrix() {
    let mut cases = Vec::new();
    for count in [2, 10, 100] {
        for capacity in [1, 2, 4, 8] {
            for network in [50, 250, 1000] {
                cases.push(Case::base(count, capacity, network));
            }
        }
    }
    for same in [true, false] {
        for cold in [true, false] {
            for network in [50, 250, 1000] {
                cases.push(Case {
                    same_token: same,
                    cold,
                    ..Case::base(2, 4, network)
                });
            }
        }
    }
    for count in [2, 10] {
        for cold in [false, true] {
            cases.push(Case {
                path: "fak_gtd",
                cold,
                ..Case::base(count, 4, 50)
            });
        }
    }
    for cold in [false, true] {
        cases.push(Case {
            path: "fak_gtd",
            cold,
            realtime_feedback: true,
            ..Case::base(2, 4, 50)
        });
    }
    cases.push(Case {
        same_token: true,
        path: "unknown",
        ..Case::base(10, 4, 50)
    });
    cases.push(Case {
        settlement_ms: Some(0),
        ..Case::base(10, 4, 50)
    });
    cases.push(Case {
        same_token: true,
        settlement_ms: Some(30000),
        ..Case::base(2, 4, 50)
    });
    for (id, case) in cases.into_iter().enumerate() {
        run(case, id).await;
    }
}
