//! Operator control for persistent copy execution.
//!
//! This tool writes only local persistent configuration/fuse state.  Its
//! `reconcile-uncertain <attempt-id>` also accepts crash-left `submitting`
//! attempts: under EngineLock it marks them uncertain, opens unknown_submission,
//! and queries exact history without resubmitting. NotFound is not no-fill proof.
//! `reconcile-uncertain` and `reconcile-gtd-chain-no-fill` perform strict
//! read-only evidence lookups; neither has an order-submission path.

#[path = "persistent_control/gtd_chain_scan.rs"]
mod gtd_chain_scan;

#[path = "persistent_control/gtd_chain_no_fill.rs"]
mod gtd_chain_no_fill;

#[path = "persistent_control/dump_trades.rs"]
mod dump_trades;

#[path = "persistent_control/venue_probe.rs"]
mod venue_probe;

#[path = "persistent_control/external_exit.rs"]
mod external_exit;

#[path = "persistent_control/reconcile_uncertain.rs"]
mod reconcile_uncertain;

#[path = "persistent_control/reconcile_fill.rs"]
mod reconcile_fill;

#[path = "persistent_control/reconcile_preflight.rs"]
mod reconcile_preflight;

const USAGE: &str = "usage: persistent_control init-config|reconfigure|status|pause|resume [reason]|dump-trades <attempt-id>|resolve-isolated-fak <attempt-id> [--apply]|reconcile-uncertain <attempt-id> [--confirm-no-fill <reason>]|reconcile-gtd-chain-no-fill <attempt-id>|reconcile-fill <attempt-id>|reconcile-preflight|resolve-external-exit-sell <intent-id> [--apply]|clear-external-exit-lot <token-id> [--apply]|venue-probe <token-id>...";


#[tokio::main(flavor = "current_thread")]
async fn main() {
    use std::process;

    use polycopy_engine::copytrading::{
        init_persistent_config, open_and_migrate, pause_persistent_fuse, persistent_fuse_status,
        reconfigure_persistent_config, resolve_isolated_fak, resume_persistent_fuse,
        PersistentRuntimeConfig,

    };
    use polycopy_engine::{engine_lock::EngineLock, venue::intl_clob_exec::IntlClobCopyAdapter};

    let result: Result<(), polycopy_engine::copytrading::PersistentError> = async {
        let db_path = std::env::var("POLYCOPY_DB_PATH").map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config(
                "missing POLYCOPY_DB_PATH".to_owned(),
            )
        })?;
        let command = std::env::args().nth(1).ok_or_else(|| {
            polycopy_engine::copytrading::PersistentError::Config(
                USAGE.to_owned(),
            )
        })?;
        if command != "init-config" && !std::path::Path::new(&db_path).is_file() {
            return Err(polycopy_engine::copytrading::PersistentError::Config(
                "database file does not exist; only init-config may create it".into()));
        }
        // Keep this guard alive through the complete command. Migration is
        // itself a write and must never precede the engine ownership check.
        let _command_lock = if matches!(command.as_str(), "status" | "dump-trades" | "venue-probe" | "pause" | "resume") {
            None
        } else {
            Some(EngineLock::acquire_for_database(&db_path).map_err(|error|
                polycopy_engine::copytrading::PersistentError::Config(format!("cannot acquire engine lock: {error}")))?)
        };
        let pool = if matches!(command.as_str(), "status" | "dump-trades" | "venue-probe") {
            polycopy_engine::copytrading::open_read_only(&db_path).await
        } else if matches!(command.as_str(), "pause" | "resume") {
            // Emergency fuse controls must work without loading migrations.
            polycopy_engine::copytrading::db::open_existing_for_fuse(&db_path).await
        } else {
            open_and_migrate(&db_path).await
        }
            .map_err(|error| {
                polycopy_engine::copytrading::PersistentError::Database(error.to_string())
            })?;
        match command.as_str() {
            "dump-trades" => dump_trades::run(&pool).await?,
            "venue-probe" => venue_probe::run().await?,
            "init-config" => {
                let config = PersistentRuntimeConfig::from_env()?;
                init_persistent_config(&pool, &config).await?;
                println!(
                    "persistent config initialized: account_id={} allowed_leaders={} max_order={} account_24h_turnover_circuit_breaker={}",
                    config.account_id,
                    config.allowed_leaders_text(),
                    config.max_order_notional,
                    config.rolling_budget
                );
            }
            "reconfigure" => {
                let config = PersistentRuntimeConfig::from_env()?;
                reconfigure_persistent_config(&pool, &config).await?;
                println!(
                    "persistent config reconfigured: account_id={} allowed_leaders={} max_order={} account_24h_turnover_circuit_breaker={}",
                    config.account_id,
                    config.allowed_leaders_text(),
                    config.max_order_notional,
                    config.rolling_budget
                );
            }
            "status" => {
                let account_id = account_id_from_env()?;
                match persistent_fuse_status(&pool, account_id).await? {
                    Some((paused_at, reason, actor)) => {
                        println!(
                            "persistent status: paused account_id={account_id} paused_at={paused_at} actor={actor} reason={reason}"
                        );
                    }
                    None => println!("persistent status: running-allowed account_id={account_id}"),
                }
                let admission = polycopy_engine::copytrading::admission_status::load(
                    &pool, account_id,
                )
                .await
                .map_err(polycopy_engine::copytrading::PersistentError::Database)?;
                println!("{}", admission.summary_line());
                if admission.auto_recoverable_cases > 0 {
                    println!(
                        "auto-recoverable open cases: {} (the running engine resolves them; they do not block startup)",
                        admission.auto_recoverable_cases
                    );
                }
            }
            "pause" => {
                let account_id = account_id_from_env()?;
                let reason = required_reason()?;
                pause_persistent_fuse(&pool, account_id, &reason, "persistent_control").await?;
                println!("persistent fuse paused: account_id={account_id} reason={reason}");
            }
            "resume" => {
                let account_id = account_id_from_env()?;
                let reason = required_reason()?;
                resume_persistent_fuse(&pool, account_id, &reason).await?;
                println!("persistent fuse resumed: account_id={account_id} reason={reason}");
            }
            "resolve-external-exit-sell" => {
                external_exit::resolve_sell(&pool, account_id_from_env()?).await?
            }
            "clear-external-exit-lot" => {
                external_exit::clear_lot(&pool, account_id_from_env()?).await?
            }
            "resolve-isolated-fak" => {
                let account_id = account_id_from_env()?;
                let args = std::env::args().skip(2).collect::<Vec<_>>();
                let (attempt_id, apply) = match args.as_slice() {
                    [id] => (id, false),
                    [id, flag] if flag == "--apply" => (id, true),
                    _ => return Err(polycopy_engine::copytrading::PersistentError::Config(
                        "usage: persistent_control resolve-isolated-fak <attempt-id> [--apply]".to_owned())),
                };
                let attempt_id = attempt_id.parse::<i64>().map_err(|_| {
                    polycopy_engine::copytrading::PersistentError::Config("invalid attempt id".to_owned())
                })?;
                let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
                    polycopy_engine::copytrading::PersistentError::Config(format!(
                        "strict trade-history lookup could not authenticate: {error}"
                    ))
                })?;
                adapter.verify_account_identity(&pool, account_id).await?;
                let result = resolve_isolated_fak(
                    &pool,
                    adapter.read_adapter(),
                    account_id,
                    attempt_id,
                    chrono::Utc::now(),
                    apply,
                )
                .await
                .map_err(|error| polycopy_engine::copytrading::PersistentError::Config(format!(
                    "isolated FAK remains open: {error}"
                )))?;
                match result.outcome {
                    None => println!(
                        "dry run: attempt_id={attempt_id} intent_id={} history_trades={} filled_qty={}; authenticated confirmed history equals the durable WS members. Re-run with --apply to close it.",
                        result.intent_id, result.history_trades, result.filled_qty
                    ),
                    Some(outcome) => println!(
                        "isolated FAK closed: attempt_id={attempt_id} intent_id={} history_trades={} filled_qty={} outcome={outcome:?}; the token isolation case is resolved. Review status and use persistent_control resume <reason> separately.",
                        result.intent_id, result.history_trades, result.filled_qty
                    ),
                }
            }
            "reconcile-gtd-chain-no-fill" => {
                let account_id=account_id_from_env()?;
                let args=std::env::args().skip(2).collect::<Vec<_>>();
                if args.len()!=1 {return Err(polycopy_engine::copytrading::PersistentError::Config(
                    "usage: persistent_control reconcile-gtd-chain-no-fill <attempt-id>".to_owned()));}
                let attempt_id=args[0].parse::<i64>().map_err(|_|polycopy_engine::copytrading::PersistentError::Config(
                    "invalid attempt id".to_owned()))?;
                gtd_chain_no_fill::run(&pool,account_id,attempt_id).await?;
            }
            "reconcile-uncertain" => reconcile_uncertain::run(&pool).await?,
            "reconcile-fill" => reconcile_fill::run(&pool).await?,
            "reconcile-preflight" => reconcile_preflight::run(&pool).await?,
            _ => {
                return Err(polycopy_engine::copytrading::PersistentError::Config(
                    USAGE.to_owned(),
                ));
            }
        }
        Ok(())
    }
    .await;

    if let Err(error) = result {
        eprintln!("{error}");
        process::exit(error.exit_code());
    }
}

fn account_id_from_env() -> Result<i64, polycopy_engine::copytrading::PersistentError> {
    std::env::var("POLYCOPY_PERSISTENT_ACCOUNT_ID")
        .map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config(
                "missing POLYCOPY_PERSISTENT_ACCOUNT_ID".to_owned(),
            )
        })?
        .parse()
        .map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config(
                "invalid POLYCOPY_PERSISTENT_ACCOUNT_ID".to_owned(),
            )
        })
}

fn required_reason() -> Result<String, polycopy_engine::copytrading::PersistentError> {
    let reason = std::env::args().skip(2).collect::<Vec<_>>().join(" ");
    if reason.trim().is_empty() {
        Err(polycopy_engine::copytrading::PersistentError::Config(
            "pause/resume requires an explicit reason".to_owned(),
        ))
    } else {
        Ok(reason)
    }
}

fn reconcile_uncertain_arguments(
) -> Result<(i64, Option<String>), polycopy_engine::copytrading::PersistentError> {
    let args = std::env::args().skip(2).collect::<Vec<_>>();
    let attempt_id = args
        .first()
        .ok_or_else(|| {
            polycopy_engine::copytrading::PersistentError::Config(
                "reconcile-uncertain requires an attempt id (uncertain or crash-left submitting; query-only unless explicitly confirmed)".to_owned(),
            )
        })?
        .parse()
        .map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config("invalid attempt id".to_owned())
        })?;
    match args.get(1).map(String::as_str) {
        None => Ok((attempt_id, None)),
        Some("--confirm-no-fill") => {
            let reason = args[2..].join(" ");
            if reason.trim().is_empty() {
                return Err(polycopy_engine::copytrading::PersistentError::Config(
                    "--confirm-no-fill requires an explicit operator reason".to_owned(),
                ));
            }
            Ok((attempt_id, Some(reason)))
        }
        Some(_) => Err(polycopy_engine::copytrading::PersistentError::Config(
            "reconcile-uncertain accepts only --confirm-no-fill <reason> after the attempt id"
                .to_owned(),
        )),
    }
}
