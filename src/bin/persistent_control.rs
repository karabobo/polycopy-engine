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

#[path = "persistent_control/gtd_chain_historical_fill.rs"]
mod gtd_chain_historical_fill;

#[path = "persistent_control/dump_trades.rs"]
mod dump_trades;

#[path = "persistent_control/venue_probe.rs"]
mod venue_probe;

#[path = "persistent_control/external_exit.rs"]
mod external_exit;

#[path = "persistent_control/restore_stranded_gtd.rs"]
mod restore_stranded_gtd;

#[path = "persistent_control/reconcile_uncertain.rs"]
mod reconcile_uncertain;

#[path = "persistent_control/reconcile_fill.rs"]
mod reconcile_fill;

#[path = "persistent_control/reconcile_preflight.rs"]
mod reconcile_preflight;

#[path = "persistent_control/mark_attempt_gtd_uncertain.rs"]
mod mark_attempt_gtd_uncertain;

const USAGE: &str = "usage: persistent_control init-config|reconfigure|status|pause|resume [reason]|cancel-overdue-pre-submit <intent-id>|release-definitive-rejection <attempt-id>|resolve-exhausted-fak-no-match <intent-id>|resolve-exhausted-maker-only-crossing <intent-id>|resolve-exhausted-signature-rejection <intent-id>|resolve-no-virtual-lot-sell <intent-id>|resolve-dust-lot-sell <intent-id>|resolve-reserved-sell <intent-id>|resolve-external-exit-sell <intent-id> [--apply]|clear-external-exit-lot <token-id> [--apply]|resolve-expired-sizing-race <intent-id>|requeue-gtd-ws-terminal <attempt-id>|resolve-isolated-fak <attempt-id> [--apply]|reconcile-uncertain <attempt-id> [--confirm-no-fill <reason>]|reconcile-gtd-chain-no-fill <attempt-id>|reconcile-gtd-chain-historical-fill <attempt-id> --reason <text> [--apply]|reconcile-fill <attempt-id>|reconcile-preflight|mark-attempt-gtd-uncertain <attempt-id>|restore-stranded-gtd [<intent-id> --reason <text> [--apply]]|venue-probe <token-id>...";

#[tokio::main(flavor = "current_thread")]
async fn main() {
    use std::process;

    use polycopy_engine::copytrading::{
        cancel_overdue_pre_submit_intent, init_persistent_config, open_and_migrate,
        pause_persistent_fuse, persistent_fuse_status, reconfigure_persistent_config,
        release_definitive_rejection, requeue_gtd_ws_terminal, resolve_dust_lot_sell_case,
        resolve_exhausted_fak_no_match, resolve_exhausted_maker_only_crossing,
        resolve_exhausted_signature_rejection, resolve_expired_sizing_race_case,
        resolve_isolated_fak, resolve_no_virtual_lot_sell_case, resume_persistent_fuse,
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
            "cancel-overdue-pre-submit" => {
                let account_id = account_id_from_env()?;
                let intent_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "cancel-overdue-pre-submit requires an intent id".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "invalid intent id".to_owned(),
                        )
                    })?;
                cancel_overdue_pre_submit_intent(&pool, account_id, intent_id)
                    .await
                    .map_err(|error| {
                        polycopy_engine::copytrading::PersistentError::Config(format!(
                            "refusing overdue pre-submit cancellation: {error}"
                        ))
                    })?;
                println!(
                    "overdue pre-submit intent cancelled locally: account_id={account_id} intent_id={intent_id}"
                );
            }
            "release-definitive-rejection" => {
                let account_id = account_id_from_env()?;
                let attempt_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "release-definitive-rejection requires an attempt id".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "invalid attempt id".to_owned(),
                        )
                    })?;
                release_definitive_rejection(&pool, account_id, attempt_id).await?;
                println!(
                    "definitive rejection reservation released: account_id={account_id} attempt_id={attempt_id}"
                );
            }
            "resolve-exhausted-fak-no-match" => {
                let account_id = account_id_from_env()?;
                let intent_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| polycopy_engine::copytrading::PersistentError::Config(
                        "resolve-exhausted-fak-no-match requires an intent id".to_owned(),
                    ))?
                    .parse()
                    .map_err(|_| polycopy_engine::copytrading::PersistentError::Config(
                        "invalid intent id".to_owned(),
                    ))?;
                let case_id = resolve_exhausted_fak_no_match(&pool, account_id, intent_id).await?;
                println!(
                    "exhausted FAK no-match retries resolved: account_id={account_id} intent_id={intent_id} case_id={case_id}; no order was submitted or replayed. Review status and use persistent_control resume <reason> separately."
                );
            }
            "resolve-exhausted-maker-only-crossing" => {
                let account_id = account_id_from_env()?;
                let intent_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| polycopy_engine::copytrading::PersistentError::Config(
                        "resolve-exhausted-maker-only-crossing requires an intent id".to_owned(),
                    ))?
                    .parse()
                    .map_err(|_| polycopy_engine::copytrading::PersistentError::Config(
                        "invalid intent id".to_owned(),
                    ))?;
                let case_id = resolve_exhausted_maker_only_crossing(&pool, account_id, intent_id).await?;
                println!(
                    "exhausted maker-only crossing retries resolved: account_id={account_id} intent_id={intent_id} case_id={case_id}; no order was submitted or replayed. Review status and use persistent_control resume <reason> separately."
                );
            }
            "resolve-exhausted-signature-rejection" => {
                let account_id = account_id_from_env()?;
                let intent_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| polycopy_engine::copytrading::PersistentError::Config(
                        "resolve-exhausted-signature-rejection requires an intent id".to_owned(),
                    ))?
                    .parse()
                    .map_err(|_| polycopy_engine::copytrading::PersistentError::Config(
                        "invalid intent id".to_owned(),
                    ))?;
                let case_id = resolve_exhausted_signature_rejection(&pool, account_id, intent_id).await?;
                println!(
                    "exhausted 400 signature-rejection retries resolved: account_id={account_id} intent_id={intent_id} case_id={case_id}; no order was submitted or replayed. Review status and use persistent_control resume <reason> separately."
                );
            }
            "resolve-no-virtual-lot-sell" => {
                let account_id = account_id_from_env()?;
                let intent_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "resolve-no-virtual-lot-sell requires an intent id".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "invalid intent id".to_owned(),
                        )
                    })?;
                let case_id = resolve_no_virtual_lot_sell_case(&pool, account_id, intent_id).await?;
                println!(
                    "no-virtual-lot sell case resolved locally: account_id={account_id} intent_id={intent_id} case_id={case_id}"
                );
            }
            "resolve-dust-lot-sell" => {
                let account_id = account_id_from_env()?;
                let intent_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "resolve-dust-lot-sell requires an intent id".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "invalid intent id".to_owned(),
                        )
                    })?;
                let case_id = resolve_dust_lot_sell_case(&pool, account_id, intent_id).await?;
                println!(
                    "dust-lot sell case resolved locally: account_id={account_id} intent_id={intent_id} case_id={case_id}; the lot is unchanged and no order was submitted or replayed. Review status and use persistent_control resume <reason> separately."
                );
            }
            "resolve-reserved-sell" => {
                let account_id=account_id_from_env()?;
                let intent_id=std::env::args().nth(2).ok_or_else(||polycopy_engine::copytrading::PersistentError::Config("resolve-reserved-sell requires an intent id".into()))?
                    .parse().map_err(|_|polycopy_engine::copytrading::PersistentError::Config("invalid intent id".into()))?;
                let case_id=polycopy_engine::copytrading::persistent::resolve_reserved_sell_case(&pool,account_id,intent_id).await?;
                println!("reserved SELL repeat resolved: intent_id={intent_id} case_id={case_id}; prior order and lot unchanged, signal not replayed");
            }
            "resolve-external-exit-sell" => {
                external_exit::resolve_sell(&pool, account_id_from_env()?).await?
            }
            "clear-external-exit-lot" => {
                external_exit::clear_lot(&pool, account_id_from_env()?).await?
            }
            "resolve-expired-sizing-race" => {
                let account_id = account_id_from_env()?;
                let intent_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "resolve-expired-sizing-race requires an intent id".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "invalid intent id".to_owned(),
                        )
                    })?;
                let case_id = resolve_expired_sizing_race_case(&pool, account_id, intent_id).await?;
                println!(
                    "expired sizing-race case resolved locally: account_id={account_id} intent_id={intent_id} case_id={case_id}; the intent is cancelled as expired and no order was submitted or replayed. Review status and use persistent_control resume <reason> separately."
                );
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
            "requeue-gtd-ws-terminal" => {
                let account_id = account_id_from_env()?;
                let attempt_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "requeue-gtd-ws-terminal requires an attempt id".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "invalid attempt id".to_owned(),
                        )
                    })?;
                let case_id = requeue_gtd_ws_terminal(&pool, account_id, attempt_id).await?;
                println!(
                    "GTD returned to its terminal path: account_id={account_id} attempt_id={attempt_id} case_id={case_id}; the next poll finalizes from the authenticated user-channel terminal. Nothing was submitted or replayed. Review status and use persistent_control resume <reason> separately."
                );
            }
            "restore-stranded-gtd" => restore_stranded_gtd::run(&pool).await?,
            "reconcile-gtd-chain-no-fill" => {
                let account_id=account_id_from_env()?;
                let args=std::env::args().skip(2).collect::<Vec<_>>();
                if args.len()!=1 {return Err(polycopy_engine::copytrading::PersistentError::Config(
                    "usage: persistent_control reconcile-gtd-chain-no-fill <attempt-id>".to_owned()));}
                let attempt_id=args[0].parse::<i64>().map_err(|_|polycopy_engine::copytrading::PersistentError::Config(
                    "invalid attempt id".to_owned()))?;
                gtd_chain_no_fill::run(&pool,account_id,attempt_id).await?;
            }
            "reconcile-gtd-chain-historical-fill" => {
                let account_id=account_id_from_env()?;
                let (attempt_id,reason,apply)=historical_fill_arguments()?;
                gtd_chain_historical_fill::run(&pool,account_id,attempt_id,&reason,apply).await?;
            }
            "reconcile-uncertain" => reconcile_uncertain::run(&pool).await?,
            "reconcile-fill" => reconcile_fill::run(&pool).await?,
            "reconcile-preflight" => reconcile_preflight::run(&pool).await?,
            "mark-attempt-gtd-uncertain" => mark_attempt_gtd_uncertain::run(&pool).await?,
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

/// `reconcile-gtd-chain-historical-fill <attempt-id> --reason <text> [--apply]`.
/// `--reason` is mandatory: an unattributed ledger correction is not auditable.
/// Without `--apply` the command only prints what it would change.
fn historical_fill_arguments(
) -> Result<(i64, String, bool), polycopy_engine::copytrading::PersistentError> {
    let args = std::env::args().skip(2).collect::<Vec<_>>();
    let attempt_id = args
        .first()
        .ok_or_else(|| {
            polycopy_engine::copytrading::PersistentError::Config(
                "reconcile-gtd-chain-historical-fill requires an attempt id".to_owned(),
            )
        })?
        .parse()
        .map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config("invalid attempt id".to_owned())
        })?;
    let mut reason_parts: Vec<String> = Vec::new();
    let mut apply = false;
    let mut index = 1;
    while index < args.len() {
        match args[index].as_str() {
            "--apply" => {
                apply = true;
                index += 1;
            }
            "--reason" => {
                index += 1;
                while index < args.len() && args[index] != "--apply" {
                    reason_parts.push(args[index].clone());
                    index += 1;
                }
            }
            _ => {
                return Err(polycopy_engine::copytrading::PersistentError::Config(
                    "reconcile-gtd-chain-historical-fill accepts only --reason <text> and --apply"
                        .to_owned(),
                ))
            }
        }
    }
    let reason = reason_parts.join(" ");
    if reason.trim().is_empty() {
        return Err(polycopy_engine::copytrading::PersistentError::Config(
            "--reason <text> is required so the correction is attributed".to_owned(),
        ));
    }
    Ok((attempt_id, reason, apply))
}
