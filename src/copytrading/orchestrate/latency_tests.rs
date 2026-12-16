use super::*;

struct BookFactory {
    venue: FakeVenue,
    started: std::sync::Arc<AtomicU64>,
    reads: AtomicU64,
    delay: bool,
}
impl EnvelopeFactory for BookFactory {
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
            let call = self.reads.fetch_add(1, Ordering::SeqCst);
            self.started.fetch_add(1, Ordering::SeqCst);
            if self.delay {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            observe_book(
                [],
                [(Decimal::new(40 - call as i64, 2), Decimal::ONE)],
                leader,
                Utc::now(),
            )
        })
    }
}

#[tokio::test]
async fn maker_book_and_collateral_overlap() {
    let (db, id, _) = ratio_fak_fixture("38.46").await;
    set_maker_only_policy(&db, id).await;
    let started = std::sync::Arc::new(AtomicU64::new(0));
    let balance = DelayedCollateral(started.clone());
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let factory = BookFactory {
        venue: FakeVenue::succeeding(Decimal::ZERO),
        started: started.clone(),
        reads: AtomicU64::new(0),
        delay: true,
    };
    tokio::time::pause();
    let work = execute_one_intent(
        &db,
        &balance,
        &venue,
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
            "book and collateral must overlap"
        );
        tokio::select! {
            biased;
            result = &mut work => { assert_eq!(result.unwrap(), OrchestrateOutcome::Resting); break; }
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
    assert_eq!(factory.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn crossing_retries_refresh_book_and_stop_at_five_uncertain_never_retries() {
    let (db, id, _) = ratio_fak_fixture("38.46").await;
    set_maker_only_policy(&db, id).await;
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    *venue.submit_result.lock().unwrap() = Err(SubmitError::Rejected(
        "invalid post-only order: order crosses book".to_owned(),
    ));
    let factory = BookFactory {
        venue: FakeVenue::succeeding(Decimal::ZERO),
        started: Default::default(),
        reads: AtomicU64::new(0),
        delay: false,
    };
    let balance = FixedBalance(Decimal::new(100, 0));
    tokio::time::pause();
    let guard = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let start = tokio::time::Instant::now();
    for attempt in 1..=5 {
        assert_eq!(
            execute_one_intent(
                &db,
                &balance,
                &venue,
                &factory,
                &EmptyHistory,
                id,
                Utc::now()
            )
            .await
            .unwrap(),
            OrchestrateOutcome::Rejected
        );
        let immediate = immediate_crossing_retry(&db, id).await.unwrap();
        assert_eq!(immediate, attempt < 5);
        if attempt < 5 {
            crate::copytrading::runner_batch::wait_unless_retry(immediate, async {
                panic!("runner must not wait for its tick")
            })
            .await;
        }
    }
    assert_eq!(venue.submit_count.load(Ordering::SeqCst), 5);
    assert_eq!(factory.reads.load(Ordering::SeqCst), 5);
    let prices: Vec<String> = sqlx::query_scalar("SELECT json_extract(envelope_json, '$.price') FROM order_attempts WHERE intent_id = ? ORDER BY id")
        .bind(id).fetch_all(&db.pool).await.unwrap();
    assert_eq!(prices, ["0.39", "0.38", "0.37", "0.36", "0.35"]);
    assert_eq!(
        start.elapsed(),
        std::time::Duration::ZERO,
        "no tick sleep between retries"
    );
    guard.abort();
    tokio::time::resume();

    let (db, id, _) = ratio_fak_fixture("38.46").await;
    set_maker_only_policy(&db, id).await;
    let venue = FakeVenue::transport_error();
    assert_eq!(
        execute_one_intent(
            &db,
            &balance,
            &venue,
            &factory,
            &EmptyHistory,
            id,
            Utc::now()
        )
        .await
        .unwrap(),
        OrchestrateOutcome::Uncertain
    );
    let immediate = immediate_crossing_retry(&db, id).await.unwrap();
    assert!(!immediate);
    let waited = std::sync::atomic::AtomicBool::new(false);
    crate::copytrading::runner_batch::wait_unless_retry(immediate, async {
        waited.store(true, Ordering::SeqCst);
    })
    .await;
    assert!(waited.load(Ordering::SeqCst));
}

/// A cold market costs 200 ms; `warm_gtd_market` pays it once and later spec
/// reads hit the cache, like the real adapter's market cache.
struct WarmMarketFactory {
    books: BookFactory,
    warmed: std::sync::atomic::AtomicBool,
    cold_specs: AtomicU64,
}
impl EnvelopeFactory for WarmMarketFactory {
    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        self.books.prepare(decision).await
    }
    fn warm_gtd_market<'a>(&'a self, _: &'a str) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            self.books.started.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            self.warmed.store(true, Ordering::SeqCst);
        })
    }
    fn market_spec_for_gtd<'a>(
        &'a self,
        condition: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async move {
            if !self.warmed.load(Ordering::SeqCst) {
                self.cold_specs.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            self.books.market_spec_for_gtd(condition).await
        })
    }
    fn prepare_post_only_gtd_buy<'a>(
        &'a self,
        decision: &'a SizedDecision,
        expires: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        self.books.prepare_post_only_gtd_buy(decision, expires)
    }
    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        token: &'a str,
        leader: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
        self.books.fetch_best_ask_for_maker_only(token, leader)
    }
}

/// PERF-12: the maker-only GTD market lookup overlaps the book and collateral
/// reads instead of starting after them (production: ~200 ms + ~200 ms).
#[tokio::test]
async fn maker_market_lookup_overlaps_book_and_collateral() {
    let (db, id, _) = ratio_fak_fixture("38.46").await;
    set_maker_only_policy(&db, id).await;
    let started = std::sync::Arc::new(AtomicU64::new(0));
    let balance = DelayedCollateral(started.clone());
    let venue = FakeVenue::succeeding(Decimal::ZERO);
    let factory = WarmMarketFactory {
        books: BookFactory {
            venue: FakeVenue::succeeding(Decimal::ZERO),
            started: started.clone(),
            reads: AtomicU64::new(0),
            delay: true,
        },
        warmed: Default::default(),
        cold_specs: AtomicU64::new(0),
    };
    tokio::time::pause();
    let work = execute_one_intent(
        &db,
        &balance,
        &venue,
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
            "market, book and collateral must overlap"
        );
        tokio::select! {
            biased;
            result = &mut work => { assert_eq!(result.unwrap(), OrchestrateOutcome::Resting); break; }
            _ = tokio::task::yield_now() => {
                if !advanced && started.load(Ordering::SeqCst) == 3 {
                    tokio::time::advance(std::time::Duration::from_millis(201)).await;
                    advanced = true;
                }
            }
        }
    }
    assert!(advanced);
    assert_eq!(start.elapsed(), std::time::Duration::from_millis(201));
    assert_eq!(
        factory.cold_specs.load(Ordering::SeqCst),
        0,
        "spec read must hit the warmed cache"
    );
}
