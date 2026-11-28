//! Persistent live copy-execution runner.
//!
//! It enforces an account-level fuse and a durable rolling budget before each submit.
//!
//! The scheduling loop itself lives in
//! [`polycopy_engine::copytrading::runner`], not here. What stays in this
//! binary is the process-level lifecycle: take the single-engine lock, verify
//! configuration and the persisted lane schedule, recover crash-left work,
//! start the supervised ingest and metadata warmers, then hand control to the
//! runner and render what it reports. Keeping the loop in the library is what
//! makes it testable; `tests/concurrent_execution.rs` drives this same code.

mod live {
    use std::{collections::BTreeSet, env, future::Future, pin::Pin, sync::Arc, time::Duration};

    use polycopy_engine::{
        copytrading::{
            gate::SupervisorGate,
            ingest::{spawn_supervised_ingest_with_prefetch, AddressResolver, IngestSupervisor},
            runner::{
                RoundReport, Runner, RunnerError, RunnerEvent, RunnerSettings, RunnerStopHandle,
                RunnerWakeup,
            },
            verify_schedule_compatible_with_pending_work, OwnedPersistentSubmitMarker,
            PersistentError, PersistentRuntimeConfig,
        },
        venue::intl_clob_exec::IntlClobCopyAdapter,
        EngineLock, EngineLockError,
    };
    use sqlx::SqlitePool;

    const DB_PATH_ENV: &str = "POLYCOPY_DB_PATH";

    struct WarmerGuard(tokio::task::JoinHandle<()>, tokio::task::JoinHandle<()>);
    impl Drop for WarmerGuard {
        fn drop(&mut self) {
            self.0.abort();
            self.1.abort();
        }
    }

    /// Funding evidence endpoints. The same two hash-pinned providers serve
    /// the startup activation bridge and the health-renewal loop.
    fn funding_rpc_from_env(
    ) -> Result<Option<Arc<polycopy_engine::venue::gtd_chain_evidence::Rpc>>, RunnerError> {
        let Ok(raw) = env::var("POLYCOPY_FUNDING_RPC_URLS") else {
            return Ok(None);
        };
        let endpoints: Vec<String> = raw
            .split(',')
            .map(str::trim)
            .filter(|endpoint| !endpoint.is_empty())
            .map(str::to_owned)
            .collect();
        let rpc = polycopy_engine::venue::gtd_chain_evidence::Rpc::new(endpoints)
            .map_err(|error| RunnerError::Other(format!("funding RPC setup failed: {error}")))?;
        Ok(Some(Arc::new(rpc)))
    }

    /// Adapts the supervised ingest handle to the runner's wakeup seam.
    struct IngestWakeup(Arc<IngestSupervisor>);

    impl RunnerWakeup for IngestWakeup {
        fn execution_available(&self) -> bool {
            self.0.execution_available()
        }

        fn ingestion_finished(&self) -> bool {
            self.0.ingestion_finished()
        }

        fn wait_for_work(&self, tick: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async move { self.0.wait_for_work(tick).await })
        }
    }

    /// Set once the runner is about to take over. Before that no order work
    /// has been admitted, so a signal simply abandons startup.
    #[derive(Clone, Default)]
    struct StopSlot(Arc<std::sync::OnceLock<RunnerStopHandle>>);

    /// Process entry point: [`run`] raced against SIGTERM/SIGINT.
    ///
    /// `systemctl stop` sends SIGTERM. Without a handler the process died at
    /// once, so every deploy left in-flight submissions for crash recovery.
    /// Now the first signal closes admission and the runner drains in-flight
    /// work within its finalization deadline (a parked submit stays
    /// `submitting` and is recovered by querying the venue on the next
    /// start); later signals are only logged. `TimeoutStopSec` in the unit
    /// stays above that deadline.
    pub async fn run_until_signal() -> Result<(), RunnerError> {
        use tokio::signal::unix::{signal, SignalKind};
        let listen = |kind| {
            signal(kind).map_err(|error| {
                RunnerError::Other(format!("cannot install signal handler: {error}"))
            })
        };
        let mut terminate = listen(SignalKind::terminate())?;
        let mut interrupt = listen(SignalKind::interrupt())?;
        let slot = StopSlot::default();
        let run = run(slot.clone());
        tokio::pin!(run);
        let name = tokio::select! {
            result = &mut run => return result,
            _ = terminate.recv() => "SIGTERM",
            _ = interrupt.recv() => "SIGINT",
        };
        let Some(handle) = slot.0.get() else {
            // Dropping the startup future rolls back any open transaction
            // and releases the engine lock; nothing was submitted.
            eprintln!("received {name} during startup; no order work was admitted, exiting");
            return Ok(());
        };
        eprintln!(
            "received {name}: admission closed; finishing in-flight work within the \
             finalization deadline before exit"
        );
        handle.request_stop();
        loop {
            let name = tokio::select! {
                result = &mut run => return result,
                _ = terminate.recv() => "SIGTERM",
                _ = interrupt.recv() => "SIGINT",
            };
            eprintln!("received {name} again; graceful stop already in progress");
        }
    }

    async fn run(stop_slot: StopSlot) -> Result<(), RunnerError> {
        eprintln!(
            "copy_persistent build commit {}",
            polycopy_engine::BUILD_GIT_COMMIT
        );
        let db_path = env::var(DB_PATH_ENV).map_err(|_| {
            RunnerError::Persistent(PersistentError::Config(
                "missing POLYCOPY_DB_PATH".to_owned(),
            ))
        })?;
        let config = PersistentRuntimeConfig::from_env().map_err(RunnerError::Persistent)?;

        let _lock = match EngineLock::acquire_for_database(&db_path) {
            Ok(lock) => lock,
            Err(EngineLockError::AlreadyHeld { .. }) => return Err(RunnerError::LockCollision),
            Err(error) => return Err(RunnerError::Other(error.to_string())),
        };
        let pool = polycopy_engine::copytrading::open_and_migrate(&db_path)
            .await
            .map_err(|error| RunnerError::Other(error.to_string()))?;
        polycopy_engine::copytrading::shared_funding::recover_after_restart(&pool)
            .await
            .map_err(RunnerError::Other)?;

        polycopy_engine::copytrading::persistent::verify_config(&pool, &config)
            .await
            .map_err(RunnerError::Persistent)?;
        verify_schedule_compatible_with_pending_work(&pool)
            .await
            .map_err(|error| RunnerError::Other(error.to_string()))?;
        verify_single_allowed_leader_scope(&pool, &config.allowed_leader_ids)
            .await
            .map_err(RunnerError::Persistent)?;
        polycopy_engine::copytrading::persistent::cash_startup::check(&pool, config.account_id)
            .await
            .map_err(RunnerError::Persistent)?;

        // Persisted lanes define shard ownership. The independent opt-in hot
        // capacity below changes simultaneous work, never the shard mapping.
        let lane_count = read_persisted_lane_count(&pool).await?;
        // The hot-operation capacity is account-level runtime policy read from
        // the account row the config apply writes. It is not a second source
        // of truth for the lane schedule and it is not an environment
        // variable: an absent value keeps the legacy lane scheduling.
        let max_inflight_orders =
            read_persisted_max_inflight_orders(&pool, config.account_id).await?;
        let settings = RunnerSettings {
            account_id: config.account_id,
            allowed_leader_ids: config.allowed_leader_ids.clone(),
            max_order_notional: config.max_order_notional,
            tick: config.tick,
            lane_count,
            max_gtd_queries: 2,
            max_inflight_orders,
            finalization_deadline: Duration::from_secs(30),
        };

        // A venue outage here (OPS-04: an OS upgrade restarted the engine
        // while the network was unavailable) exits with a retryable code; no
        // order work has been admitted yet, so restarting is safe.
        let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
            if error.is_transient() {
                RunnerError::TransientStartup(error.to_string())
            } else {
                RunnerError::Other(error.to_string())
            }
        })?;
        adapter
            .verify_account_identity(&pool, config.account_id)
            .await
            .map_err(RunnerError::Persistent)?;
        let funding_rpc = funding_rpc_from_env()?;
        // The restart check above deliberately cleared the process session,
        // the health lease and the ready gate. The trading process must prove
        // a fresh quiescent baseline itself before admission may reopen; this
        // runs the same verifier and atomic apply as the operator rebase, but
        // under the engine's own session. It is not a bypass: any failure
        // leaves admission closed and fails startup with the reason.
        if polycopy_engine::copytrading::shared_funding::is_enrolled(&pool, config.account_id)
            .await
            .map_err(RunnerError::Other)?
        {
            let Some(rpc) = funding_rpc.as_ref() else {
                return Err(RunnerError::Persistent(PersistentError::Config(
                    "shared funding is enrolled for this account but POLYCOPY_FUNDING_RPC_URLS                      is not configured; admission remains closed"
                        .to_owned(),
                )));
            };
            let prover =
                polycopy_engine::copytrading::funding_activation::RpcReconciliationProver {
                    rpc: rpc.as_ref(),
                    venue: &adapter,
                    pool: &pool,
                };
            let mut activation_retry: Option<tokio::task::JoinHandle<()>> = None;
            match polycopy_engine::copytrading::funding_activation::activate_after_restart_with(
                &pool,
                config.account_id,
                &prover,
            )
            .await
            {
                Ok(
                    polycopy_engine::copytrading::funding_activation::ActivationOutcome::Activated {
                        epoch,
                        anchor_block,
                        baseline,
                    },
                ) => eprintln!(
                    "shared funding startup activation: verified epoch {epoch} anchor block \
                     {anchor_block} baseline {baseline}"
                ),
                Ok(
                    polycopy_engine::copytrading::funding_activation::ActivationOutcome::NotEnrolled,
                )
                | Ok(
                    polycopy_engine::copytrading::funding_activation::ActivationOutcome::AlreadyOpen,
                ) => {}
                // A restart often leaves an accepted GTD, an expired prepared
                // attempt or an open case behind. Reconciliation needs
                // quiescence, and only the runner can recover that work, so
                // refusing startup here would deadlock recovery. Start with
                // new-order admission closed (the restart check already
                // closed it), let the runner poll/recover/sweep, and retry
                // this proof until the ledger is quiescent.
                Ok(
                    polycopy_engine::copytrading::funding_activation::ActivationOutcome::Deferred {
                        reason,
                    },
                ) => {
                    eprintln!(
                        "shared funding admission stays closed while existing work is \
                         recovered: {reason}"
                    );
                    let rpc = Arc::clone(rpc);
                    let retry_pool = pool.clone();
                    let retry_adapter = Arc::new(adapter.clone());
                    let account_id = config.account_id;
                    activation_retry = Some(tokio::spawn(async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(5));
                        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        loop {
                            ticker.tick().await;
                            let prover =
                                polycopy_engine::copytrading::funding_activation::RpcReconciliationProver {
                                    rpc: rpc.as_ref(),
                                    venue: retry_adapter.as_ref(),
                                    pool: &retry_pool,
                                };
                            match polycopy_engine::copytrading::funding_activation::activate_after_restart_with(
                                &retry_pool, account_id, &prover,
                            ).await {
                                Ok(
                                    polycopy_engine::copytrading::funding_activation::ActivationOutcome::Activated {
                                        epoch, anchor_block, baseline,
                                    },
                                ) => {
                                    eprintln!(
                                        "shared funding admission opened after existing work \
                                         recovered: epoch {epoch} anchor {anchor_block} baseline {baseline}"
                                    );
                                    break;
                                }
                                Ok(
                                    polycopy_engine::copytrading::funding_activation::ActivationOutcome::AlreadyOpen,
                                )
                                | Ok(
                                    polycopy_engine::copytrading::funding_activation::ActivationOutcome::NotEnrolled,
                                ) => break,
                                Ok(
                                    polycopy_engine::copytrading::funding_activation::ActivationOutcome::Deferred {
                                        reason,
                                    },
                                ) => eprintln!(
                                    "shared funding activation still deferred: {reason}"
                                ),
                                Err(error) => {
                                    // Only an explicit operator decision stops
                                    // the retry. A transient capture error (for
                                    // example SQLITE_BUSY while the runner
                                    // recovers) must not leave admission closed
                                    // forever without a retry.
                                    if error.contains("operator maintenance") {
                                        eprintln!(
                                            "shared funding activation refused by operator \
                                             maintenance; admission stays closed: {error}"
                                        );
                                        break;
                                    }
                                    eprintln!(
                                        "shared funding activation retry failed (will retry): {error}"
                                    );
                                }
                            }
                        }
                    }));
                }
                Err(error) => {
                    return Err(RunnerError::Other(format!(
                        "shared funding startup activation failed; admission remains closed: {error}"
                    )))
                }
            }
            let _activation_retry = activation_retry;
        }
        // FUND-10: the opt-in venue-authoritative cash cache.
        //
        // The mode is off unless the unified trading configuration enabled
        // it for this account, and it is mutually exclusive with shared
        // (chain-funded) authority. A restart invalidates the previous
        // process's cached observation -- every pending amount and every
        // watermark survives -- and the background worker takes a fresh
        // snapshot off the hot path before anything may be admitted.
        let _venue_cash_worker = polycopy_engine::copytrading::persistent::cash_startup::start(
            &pool,
            config.account_id,
            Arc::new(adapter.read_adapter().clone()),
        )
        .await
        .map_err(RunnerError::Other)?;
        let resolver = Arc::new(AddressResolver::new());
        resolver
            .reload_from_db(&pool)
            .await
            .map_err(|error| RunnerError::Other(error.to_string()))?;
        let (prefetch, ingest_warmer) =
            polycopy_engine::copytrading::metadata_warmer::spawn_ingest_warmer(adapter.clone());
        let window_warmer = polycopy_engine::copytrading::metadata_warmer::spawn_window_warmer(
            pool.clone(),
            adapter.clone(),
        );
        let _warmer_guard = WarmerGuard(ingest_warmer, window_warmer);
        // Shared-funding health renewal runs off the signal-to-submit path and
        // only when an operator configured the two evidence RPC providers. It
        // renews the 30 s admission lease; it can never raise the baseline or
        // reopen a closed gate. Without the configuration the module is inert
        // (and an enrolled account fails startup above rather than trading on
        // an unverifiable lease).
        let _health_renewal = match funding_rpc {
            Some(rpc) => {
                let seconds = env::var("POLYCOPY_FUNDING_HEALTH_SECONDS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(
                        polycopy_engine::copytrading::funding_health::DEFAULT_HEALTH_RENEWAL_SECONDS,
                    );
                // The lease is 30 s; renewing at or beyond it would flap
                // admission, so the effective interval stays well inside it.
                let interval = Duration::from_secs(seconds.clamp(1, 20));
                let pool = pool.clone();
                let account_id = config.account_id;
                let adapter = Arc::new(adapter.clone());
                Some(tokio::spawn(async move {
                    let mut ticker = tokio::time::interval(interval);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    loop {
                        ticker.tick().await;
                        let cash_prover = polycopy_engine::copytrading::funding_activation::RpcReconciliationProver {
                            rpc: rpc.as_ref(), venue: adapter.as_ref(), pool: &pool,
                        };
                        if let Err(error) = polycopy_engine::copytrading::funding_activation::refresh_cash_once_with(
                            &pool, account_id, &cash_prover,
                        ).await {
                            eprintln!("shared funding cash refresh deferred for account {account_id}: {error}");
                        }
                        let prover =
                            polycopy_engine::copytrading::funding_health::RpcHealthProver {
                                rpc: rpc.as_ref(),
                                reader: adapter.read_adapter(),
                            };
                        if let Err(error) =
                            polycopy_engine::copytrading::funding_health::renew_once_with(
                                &pool, account_id, &prover,
                            )
                            .await
                        {
                            eprintln!(
                                "shared funding health renewal failed for account \
                                 {account_id}: {error}"
                            );
                        }
                    }
                }))
            }
            None => None,
        };
        let ingest = Arc::new(
            spawn_supervised_ingest_with_prefetch(
                pool.clone(),
                resolver,
                config.backfill_every,
                Some(prefetch),
            )
            .map_err(|error| RunnerError::Other(error.to_string()))?,
        );
        // One gate, shared by the supervisor and the submit marker. The
        // marker is built first because it has to hold the very same handle:
        // a second gate would let the scheduler close admission while a
        // submission the marker cannot see kept going to the venue.
        let gate = Arc::new(SupervisorGate::new());
        let marker = OwnedPersistentSubmitMarker {
            config: config.clone(),
            gate: Some(Arc::clone(&gate)),
        };

        // The runner owns shared handles so a lane task can hold one for the
        // length of its intent. The read-only half is a distinct type: it is
        // the only one that implements the strict balance and trade-history
        // readers, and the executor must never be handed a signing surface
        // where a strict read is expected.
        let reads = Arc::new(adapter.read_adapter().clone());
        let runner = Runner::with_wakeup_and_gate(
            pool.clone(),
            settings,
            reads.clone(),
            Arc::new(adapter.clone()),
            Arc::new(adapter.clone()),
            reads,
            Arc::new(marker),
            Arc::new(IngestWakeup(ingest)),
            gate,
        );

        let _user_feedback = polycopy_engine::copytrading::user_feedback::start(
            pool.clone(),
            config.account_id,
            runner.registry(),
            adapter.clone(),
            runner.settings().max_gtd_queries,
        );
        let _ = stop_slot.0.set(runner.stop_handle());
        runner.run_with_observer(render).await
    }

    fn render(report: &RoundReport) {
        for event in &report.events {
            match event {
                RunnerEvent::Filled {
                    intent_id,
                    filled_qty,
                } => eprintln!("intent {intent_id}: filled_qty={filled_qty}"),
                RunnerEvent::Resting { intent_id } => {
                    eprintln!("intent {intent_id}: accepted order awaits terminal receipt")
                }
                RunnerEvent::GtdLookupRetry {
                    intent_id,
                    detail,
                    remaining_seconds,
                } => eprintln!(
                    "intent {intent_id}: GTD order lookup failed: {detail}; retrying read, \
                     expiry plus settlement margin in {remaining_seconds} seconds; no resubmission"
                ),
                RunnerEvent::Rejected { intent_id, reason } => {
                    if reason.is_empty() {
                        eprintln!("intent {intent_id}: rejected");
                    } else {
                        eprintln!("intent {intent_id}: rejected: {reason}");
                    }
                }
                RunnerEvent::NonSubmitted { intent_id } => {
                    eprintln!("intent {intent_id}: non-submitted outcome")
                }
                RunnerEvent::Blocked { intent_id, reason } => {
                    eprintln!("intent {intent_id}: execution blocked: {reason}")
                }
                RunnerEvent::FuseLatched { intent_id, reason } => match intent_id {
                    Some(intent_id) => {
                        eprintln!("intent {intent_id}: fuse latched: {reason}")
                    }
                    None => eprintln!("fuse latched: {reason}"),
                },
                RunnerEvent::Busy { operation, detail } => {
                    eprintln!("DB_BUSY: component=runner operation={operation} action=pause detail={detail}")
                }
            }
        }
    }

    async fn read_persisted_lane_count(pool: &SqlitePool) -> Result<u32, RunnerError> {
        let (lane_count,): (i64,) =
            sqlx::query_as("SELECT lane_count FROM execution_schedule WHERE id = 1")
                .fetch_one(pool)
                .await
                .map_err(|error| RunnerError::Other(error.to_string()))?;
        if lane_count < 1 {
            return Err(RunnerError::Other(
                "execution_schedule.lane_count must be at least 1".to_owned(),
            ));
        }
        Ok(lane_count as u32)
    }

    async fn read_persisted_max_inflight_orders(
        pool: &SqlitePool,
        account_id: i64,
    ) -> Result<Option<u32>, RunnerError> {
        // Read the column as a nullable integer on purpose: this driver
        // decodes a NULL column into a plain `i64` as 0, which would turn
        // "the operator never set a capacity" into "capacity zero".
        let stored: Option<i64> = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT max_inflight_orders FROM accounts WHERE id = ?",
        )
        .bind(account_id)
        .fetch_one(pool)
        .await
        .map_err(|error| RunnerError::Other(error.to_string()))?;
        // The stored value is written by the config apply, which refuses
        // zero. A row that somehow holds zero is refused here rather than
        // silently treated as "no capacity": the operator asked for
        // something impossible and deserves to be told.
        match stored {
            None => Ok(None),
            Some(value) if value < 1 => Err(RunnerError::Other(
                "accounts.max_inflight_orders must be at least 1".to_owned(),
            )),
            Some(value) => u32::try_from(value).map(Some).map_err(|_| {
                RunnerError::Other("accounts.max_inflight_orders exceeds u32 range".to_owned())
            }),
        }
    }

    async fn verify_single_allowed_leader_scope(
        pool: &SqlitePool,
        allowed_leader_ids: &BTreeSet<i64>,
    ) -> Result<(), PersistentError> {
        let enabled: Vec<i64> =
            sqlx::query_scalar("SELECT id FROM leader_config WHERE enabled = 1 ORDER BY id")
                .fetch_all(pool)
                .await
                .map_err(|error| PersistentError::Database(error.to_string()))?;
        let enabled_set: BTreeSet<i64> = enabled.into_iter().collect();
        if enabled_set != *allowed_leader_ids {
            return Err(PersistentError::ConfigMismatch);
        }
        Ok(())
    }
    #[cfg(test)]
    mod capacity_tests {
        use super::*;
        #[tokio::test]
        async fn startup_capacity_load_checks_full_integer_range() {
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .unwrap();
            sqlx::query(
                "CREATE TABLE accounts(id INTEGER PRIMARY KEY, max_inflight_orders INTEGER)",
            )
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query("INSERT INTO accounts VALUES(1,NULL)")
                .execute(&pool)
                .await
                .unwrap();
            assert_eq!(
                read_persisted_max_inflight_orders(&pool, 1).await.unwrap(),
                None
            );
            for value in [1i64, 3, u32::MAX as i64] {
                sqlx::query("UPDATE accounts SET max_inflight_orders=?")
                    .bind(value)
                    .execute(&pool)
                    .await
                    .unwrap();
                assert_eq!(
                    read_persisted_max_inflight_orders(&pool, 1).await.unwrap(),
                    Some(value as u32)
                );
            }
            for value in [-1i64, 0, 4294967296, i64::MAX] {
                sqlx::query("UPDATE accounts SET max_inflight_orders=?")
                    .bind(value)
                    .execute(&pool)
                    .await
                    .unwrap();
                assert!(
                    read_persisted_max_inflight_orders(&pool, 1).await.is_err(),
                    "invalid stored capacity {value}"
                );
            }
        }
    }
}

#[tokio::main]
async fn main() {
    if let Err(error) = live::run_until_signal().await {
        eprintln!("{error}");
        std::process::exit(error.exit_code());
    }
}
