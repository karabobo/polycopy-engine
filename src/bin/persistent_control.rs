//! Operator control for persistent copy execution.
//!
//! This tool writes only local persistent configuration/fuse state.  Its
//! `reconcile-uncertain <attempt-id>` also accepts crash-left `submitting`
//! attempts: under EngineLock it marks them uncertain, opens unknown_submission,
//! and queries exact history without resubmitting. NotFound is not no-fill proof.
//! `reconcile-uncertain` and `reconcile-gtd-chain-no-fill` perform strict
//! read-only evidence lookups; neither has an order-submission path.

#[cfg(feature = "execute")]
#[path = "persistent_control/gtd_chain_no_fill.rs"]
mod gtd_chain_no_fill;

#[cfg(feature = "execute")]
#[path = "persistent_control/gtd_chain_historical_fill.rs"]
mod gtd_chain_historical_fill;

#[cfg(feature = "execute")]
#[path = "persistent_control/fak_diagnostics.rs"]
mod fak_diagnostics;

#[cfg(feature = "execute")]
#[tokio::main(flavor = "current_thread")]
async fn main() {
    use std::process;

    use polycopy_engine::copytrading::{
        cancel_overdue_pre_submit_intent, init_persistent_config,
        inspect_uncertain_attempt_for_operator, mark_attempt_gtd_lookup_failed, open_and_migrate,
        open_reconciliation_case, pause_persistent_fuse, persistent_fuse_status,
        reconfigure_persistent_config, release_definitive_rejection,
        require_recovered_fill_expiry_settled, resolve_dust_lot_sell_case,
        resolve_exhausted_fak_no_match, resolve_exhausted_maker_only_crossing,
        requeue_gtd_ws_terminal, resolve_expired_sizing_race_case, resolve_isolated_fak, resolve_no_virtual_lot_sell_case,
        resolve_operator_confirmed_no_fill, resolve_pre_submit_balance_case,
        resume_persistent_fuse, OperatorUncertainLookup, PersistentRuntimeConfig,
    };
    use polycopy_engine::{
        engine_lock::EngineLock, venue::intl_clob::StrictAccountBalanceReader,
        venue::intl_clob_exec::IntlClobCopyAdapter,
    };

    let result: Result<(), polycopy_engine::copytrading::PersistentError> = async {
        let db_path = std::env::var("POLYCOPY_DB_PATH").map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config(
                "missing POLYCOPY_DB_PATH".to_owned(),
            )
        })?;
        let command = std::env::args().nth(1).ok_or_else(|| {
            polycopy_engine::copytrading::PersistentError::Config(
                "usage: persistent_control init-config|reconfigure|status|pause|resume [reason]|cancel-overdue-pre-submit <intent-id>|release-definitive-rejection <attempt-id>|resolve-exhausted-fak-no-match <intent-id>|resolve-exhausted-maker-only-crossing <intent-id>|resolve-no-virtual-lot-sell <intent-id>|resolve-dust-lot-sell <intent-id>|resolve-expired-sizing-race <intent-id>|requeue-gtd-ws-terminal <attempt-id>|resolve-isolated-fak <attempt-id> [--apply]|reconcile-uncertain <attempt-id> [--confirm-no-fill <reason>]|reconcile-gtd-chain-no-fill <attempt-id>|reconcile-gtd-chain-historical-fill <attempt-id> --reason <text> [--apply]|reconcile-fill <attempt-id>|reconcile-preflight|mark-attempt-gtd-uncertain <attempt-id>|restore-stranded-gtd [<intent-id> --reason <text> [--apply]]"
                    .to_owned(),
            )
        })?;
        if command != "init-config" && !std::path::Path::new(&db_path).is_file() {
            return Err(polycopy_engine::copytrading::PersistentError::Config(
                "database file does not exist; only init-config may create it".into()));
        }
        // Keep this guard alive through the complete command. Migration is
        // itself a write and must never precede the engine ownership check.
        let _command_lock = if matches!(command.as_str(), "status" | "dump-trades" | "pause" | "resume") {
            None
        } else {
            Some(EngineLock::acquire_for_database(&db_path).map_err(|error|
                polycopy_engine::copytrading::PersistentError::Config(format!("cannot acquire engine lock: {error}")))?)
        };
        let pool = if matches!(command.as_str(), "status" | "dump-trades") {
            polycopy_engine::copytrading::open_read_only(&db_path).await
        } else if matches!(command.as_str(), "pause" | "resume") {
            // Emergency fuse controls must work without loading migrations.
            let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&db_path)
                .create_if_missing(false).foreign_keys(true)
                .synchronous(sqlx::sqlite::SqliteSynchronous::Full)
                .busy_timeout(std::time::Duration::from_secs(5));
            sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect_with(options).await
                .map_err(polycopy_engine::copytrading::db::DbError::Connect)
        } else {
            open_and_migrate(&db_path).await
        }
            .map_err(|error| {
                polycopy_engine::copytrading::PersistentError::Database(error.to_string())
            })?;
        match command.as_str() {
            "dump-trades" => {
                use std::str::FromStr;
                use polycopy_engine::venue::intl_clob::OutcomeTokenId;
                // This command must not acquire an execution lock or migrate the
                // database: it is a strict read-only incident diagnostic.
                let account_id = account_id_from_env()?;
                let attempt_id: i64 = std::env::args().nth(2)
                    .ok_or_else(|| polycopy_engine::copytrading::PersistentError::Config(
                        "dump-trades requires an attempt id".to_owned(),
                    ))?
                    .parse()
                    .map_err(|_| polycopy_engine::copytrading::PersistentError::Config(
                        "invalid attempt id".to_owned(),
                    ))?;
                let row: Option<(String, String, String, String)> = sqlx::query_as(
                    "SELECT ci.token_id, oa.envelope_json, COALESCE(oa.venue_order_id, json_extract(oa.envelope_json, '$.expected_taker_order_id')), oa.submission_started_at \
                     FROM order_attempts oa JOIN copy_intents ci ON ci.id = oa.intent_id \
                     WHERE oa.id = ? AND ci.account_id = ? AND oa.submission_started_at IS NOT NULL",
                )
                .bind(attempt_id)
                .bind(account_id)
                .fetch_optional(&pool)
                .await
                .map_err(|error| polycopy_engine::copytrading::PersistentError::Database(error.to_string()))?;
                let (token_raw, envelope_raw, order_id, started_at) = row.ok_or(
                    polycopy_engine::copytrading::PersistentError::UnresolvedRecovery,
                )?;
                let envelope: polycopy_engine::copytrading::PreparedOrderEnvelope =
                    serde_json::from_str(&envelope_raw).map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::UnresolvedRecovery
                    })?;
                if !matches!(envelope.order_type.as_str(), "GTD" | "FAK") || envelope.token_id != token_raw
                    || order_id != envelope.expected_taker_order_id || order_id.is_empty() {
                    return Err(polycopy_engine::copytrading::PersistentError::UnresolvedRecovery);
                }
                let token = OutcomeTokenId::from_str(&token_raw).map_err(|_| {
                    polycopy_engine::copytrading::PersistentError::UnresolvedRecovery
                })?;
                let after = chrono::DateTime::parse_from_rfc3339(&started_at)
                    .map_err(|_| polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?
                    .with_timezone(&chrono::Utc) - chrono::Duration::seconds(1);
                let before = chrono::DateTime::parse_from_rfc3339(&started_at)
                    .map_err(|_| polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?
                    .with_timezone(&chrono::Utc) + chrono::Duration::minutes(30) + chrono::Duration::seconds(1);
                let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
                    polycopy_engine::copytrading::PersistentError::Config(format!(
                        "authenticated trade-history setup failed: {error}"
                    ))
                })?;
                adapter.verify_account_identity(&pool, account_id_from_env()?).await?;
                let mut order_conflicts = false;
                if envelope.order_type == "FAK" {
                    use polycopy_engine::copytrading::CopyExecution;
                    use polycopy_engine::venue::types::OrderId;
                    match adapter.order_for_receipt(&OrderId(order_id.clone())).await {
                        Ok(order) => {
                            order_conflicts = fak_diagnostics::order_conflicts_with_absence(&order, &order_id);
                            println!("exact-order lookup: status={} size_matched={}", order.status, order.size_matched);
                        }
                        Err(_) => println!("exact-order lookup unavailable; not proof of no fill"),
                    }
                    match adapter.query_delayed_fak(&envelope).await {
                        Ok(Some(receipt)) => println!(
                            "strict FAK receipt: confirmed filled={}", receipt.filled_qty()
                        ),
                        Ok(None) => println!("strict FAK receipt: pending"),
                        Err(error) => println!("strict FAK receipt unavailable: {error}"),
                    }
                }
                if envelope.order_type == "GTD" {
                    match adapter.gtd_settlement_diagnostic(&order_id).await {
                        Ok(lines) => lines.iter().for_each(|line| println!("{line}")),
                        Err(error) => println!("exact GTD settlement diagnostic unavailable: {error}"),
                    }
                }
                let mut exact_history_matches = 0;
                for (label, trades) in [
                    ("asset-filtered", adapter.read_adapter().trades_for_token_between(&token, after, before).await),
                    ("unfiltered", adapter.read_adapter().trades_between_unfiltered(&token, after, before).await),
                ] {
                    let trades = trades.map_err(|error| polycopy_engine::copytrading::PersistentError::Config(
                        format!("{label} strict trade-history query failed: {error}"),
                    ))?;
                    let total = trades.len();
                    let relevant: Vec<_> = trades.iter().filter(|trade|
                        trade.taker_order_id == order_id || trade.maker_orders.iter().any(|fill| fill.order_id == order_id)
                    ).collect();
                    exact_history_matches += relevant.len();
                    println!("{label}: trades={total} exact_order_id_trades={} (empty is not proof of no fill)", relevant.len());
                    for trade in relevant {
                        println!("exact-order trade side={:?} role={:?} status={:?} match_time={}",
                            trade.side, trade.role, trade.status, trade.match_time);
                        if trade.taker_order_id == order_id {
                            println!("  taker price={} size={}", trade.price, trade.size);
                        }
                        for fill in trade.maker_orders.iter().filter(|fill| fill.order_id == order_id) {
                            println!("  maker side={:?} price={} matched_amount={}",
                                fill.side, fill.price, fill.matched_amount);
                        }
                    }
                }
                if envelope.order_type == "FAK" {
                    if let Ok(urls) = std::env::var("POLYCOPY_GTD_CHAIN_RPCS") {
                        if exact_history_matches != 0 || order_conflicts {
                            return Err(polycopy_engine::copytrading::PersistentError::UnresolvedRecovery);
                        }
                        use polycopy_engine::venue::gtd_chain_evidence::{Rpc, ScanRequest};
                        let fail = |_: String| polycopy_engine::copytrading::PersistentError::Config("FAK chain absence scan incomplete or conflicting; no no-fill conclusion".into());
                        let rpc = Rpc::new(urls.split(',').map(|s| s.trim().to_owned()).collect()).map_err(fail)?;
                        let submitted = after + chrono::Duration::seconds(1);
                        let settled = submitted + chrono::Duration::minutes(30);
                        let first = rpc.first_block_at(after.timestamp().try_into().map_err(|_| polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?).await.map_err(fail)?;
                        let last = rpc.first_block_at(fak_diagnostics::end_timestamp(settled).map_err(|_| polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?).await.map_err(fail)?;
                        let funder: String = sqlx::query_scalar("SELECT funder_address FROM accounts WHERE id=?")
                            .bind(account_id).fetch_one(&pool).await
                            .map_err(|error| polycopy_engine::copytrading::PersistentError::Database(error.to_string()))?;
                        rpc.prove_zero(ScanRequest { order_hash: &order_id, maker: &funder,
                            token: &token_raw, start: first, end: last, submitted, settled })
                            .await.map_err(fail)?;
                        println!("FAK exact-hash absence: independent RPC scan passed, blocks={first}..{last}; ledger unchanged");
                    }
                }
            }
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
                        "dry run: attempt_id={attempt_id} intent_id={} history_trades={} filled_qty={}; authenticated history equals the confirmed WS members. Re-run with --apply to close it.",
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
            "restore-stranded-gtd" => {
                use polycopy_engine::copytrading::persistent::{
                    find_stranded_gtd_intents, restore_stranded_gtd_intent,
                };
                let account_id = account_id_from_env()?;
                let args = std::env::args().skip(2).collect::<Vec<_>>();
                if args.is_empty() {
                    let found = find_stranded_gtd_intents(&pool, account_id).await?;
                    if found.is_empty() {
                        println!("no stranded GTD intents for account_id={account_id}");
                    }
                    for s in found {
                        println!(
                            "stranded: intent_id={} gtd_attempt_id={} superseded_fak_attempts={:?} open_cases={:?}",
                            s.intent_id, s.gtd_attempt_id, s.superseded_attempt_ids, s.case_ids
                        );
                    }
                } else {
                    let usage = || polycopy_engine::copytrading::PersistentError::Config(
                        "usage: persistent_control restore-stranded-gtd [<intent-id> --reason <text> [--apply]]".to_owned());
                    let intent_id = args[0].parse::<i64>().map_err(|_| usage())?;
                    let mut reason = Vec::new();
                    let mut apply = false;
                    let mut index = 1;
                    while index < args.len() {
                        match args[index].as_str() {
                            "--apply" => apply = true,
                            "--reason" => {}
                            other if index > 1 && args[1] == "--reason" => reason.push(other.to_owned()),
                            _ => return Err(usage()),
                        }
                        index += 1;
                    }
                    let reason = reason.join(" ");
                    if reason.trim().is_empty() {
                        return Err(usage());
                    }
                    let found = find_stranded_gtd_intents(&pool, account_id).await?;
                    let Some(s) = found.into_iter().find(|s| s.intent_id == intent_id) else {
                        return Err(polycopy_engine::copytrading::PersistentError::Config(format!(
                            "intent {intent_id} does not have the stranded GTD shape; nothing changed")));
                    };
                    if !apply {
                        println!(
                            "dry run: would set intent_id={} back to in_progress so GTD attempt {} resumes polling; superseded FAK case(s) {:?} stay open. Re-run with --apply.",
                            s.intent_id, s.gtd_attempt_id, s.case_ids
                        );
                    } else {
                        let s = restore_stranded_gtd_intent(&pool, account_id, intent_id, &reason).await?;
                        println!(
                            "restored: intent_id={} is in_progress; GTD attempt {} will be polled; case(s) {:?} remain open for review. No order was signed, submitted or cancelled.",
                            s.intent_id, s.gtd_attempt_id, s.case_ids
                        );
                    }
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
            "reconcile-gtd-chain-historical-fill" => {
                let account_id=account_id_from_env()?;
                let (attempt_id,reason,apply)=historical_fill_arguments()?;
                gtd_chain_historical_fill::run(&pool,account_id,attempt_id,&reason,apply).await?;
            }
            "reconcile-uncertain" => {
                let account_id = account_id_from_env()?;
                let (attempt_id, confirmation) = reconcile_uncertain_arguments()?;
                if confirmation.is_some() {
                    let order_type: Option<String> = sqlx::query_scalar(
                        "SELECT json_extract(oa.envelope_json, '$.order_type') FROM order_attempts oa \
                         JOIN copy_intents ci ON ci.id = oa.intent_id \
                         WHERE oa.id = ? AND ci.account_id = ? AND oa.status = 'uncertain'",
                    )
                    .bind(attempt_id)
                    .bind(account_id)
                    .fetch_optional(&pool)
                    .await
                    .map_err(|error| polycopy_engine::copytrading::PersistentError::Database(error.to_string()))?;
                    if order_type.as_deref() == Some("GTD") {
                        return Err(polycopy_engine::copytrading::PersistentError::Config(
                            "GTD 不支持人工确认无成交,请使用链上证据命令".to_owned(),
                        ));
                    }
                }
                let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
                    polycopy_engine::copytrading::PersistentError::Config(format!(
                        "strict trade-history lookup could not authenticate: {error}"
                    ))
                })?;
                adapter.verify_account_identity(&pool, account_id).await?;
                let lookup = inspect_uncertain_attempt_for_operator(
                    &pool,
                    adapter.read_adapter(),
                    account_id,
                    attempt_id,
                    chrono::Utc::now(),
                )
                .await
                .map_err(|error| {
                    polycopy_engine::copytrading::PersistentError::Config(format!(
                        "uncertain attempt remains unresolved; strict lookup did not prove no-fill: {error}"
                    ))
                })?;
                match (lookup, confirmation) {
                    (OperatorUncertainLookup::NotFound, confirmation) => {
                        let intent_id: i64 = sqlx::query_scalar(
                            "SELECT oa.intent_id FROM order_attempts oa \
                             JOIN copy_intents ci ON ci.id = oa.intent_id \
                             WHERE oa.id = ? AND ci.account_id = ? AND oa.status = 'uncertain'",
                        )
                        .bind(attempt_id)
                        .bind(account_id)
                        .fetch_optional(&pool)
                        .await
                        .map_err(|error| polycopy_engine::copytrading::PersistentError::Database(error.to_string()))?
                        .ok_or(polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?;
                        open_reconciliation_case(
                            &pool,
                            intent_id,
                            Some(attempt_id),
                            "unknown_submission",
                            "operator strict trade-history lookup contained no exact prepared-order identifier",
                        )
                        .await
                        .map_err(|error| polycopy_engine::copytrading::PersistentError::Config(format!(
                            "could not record no-match reconciliation state: {error}"
                        )))?;
                        if let Some(reason) = confirmation {
                        let case_id = resolve_operator_confirmed_no_fill(
                            &pool,
                            account_id,
                            attempt_id,
                            &reason,
                        )
                        .await?;
                        println!(
                            "uncertain attempt resolved as operator-confirmed no-fill: account_id={account_id} attempt_id={attempt_id} case_id={case_id}; the reservation was released with an auditable operator-no-fill state. Run persistent_control resume <reason> separately after reviewing all remaining recovery state."
                        );
                        } else {
                            println!(
                                "uncertain attempt inspected: account_id={account_id} attempt_id={attempt_id} no exact order-hash match in the complete unfiltered authenticated trade-history window; this is NOT proof of no fill for a GTD maker order. An unknown-submission case was opened and the intent remains blocked. Review independent order-hash evidence before any human no-fill confirmation; do not resume on this result."
                            );
                        }
                    }
                    (
                        OperatorUncertainLookup::Recovered {
                            order_id,
                            filled_qty,
                            ..
                        },
                        _,
                    ) => {
                        return Err(polycopy_engine::copytrading::PersistentError::Config(format!(
                            "strict history recovered venue order id {} filled_qty={filled_qty}; refusing no-fill resolution; run persistent_control reconcile-fill {attempt_id}",
                            order_id.0
                        )));
                    }
                }
            }
            "reconcile-fill" => {
                let account_id = account_id_from_env()?;
                let attempt_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "reconcile-fill requires an attempt id".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "invalid attempt id".to_owned(),
                        )
                    })?;
                // Refuse before any authenticated lookup: a GTD can still fill
                // until its signed expiry, so history read before the
                // settlement margin cannot be treated as final.
                require_recovered_fill_expiry_settled(&pool, account_id, attempt_id)
                    .await
                    .map_err(|error| {
                        polycopy_engine::copytrading::PersistentError::Config(format!(
                            "refusing to finalize this attempt from recovered history: {error}"
                        ))
                    })?;
                let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
                    polycopy_engine::copytrading::PersistentError::Config(format!(
                        "strict trade-history lookup could not authenticate: {error}"
                    ))
                })?;
                adapter.verify_account_identity(&pool, account_id).await?;
                let lookup = inspect_uncertain_attempt_for_operator(
                    &pool,
                    adapter.read_adapter(),
                    account_id,
                    attempt_id,
                    chrono::Utc::now(),
                )
                .await
                .map_err(|error| {
                    polycopy_engine::copytrading::PersistentError::Config(format!(
                        "uncertain attempt remains unresolved; strict lookup did not recover a fill: {error}"
                    ))
                })?;
                match lookup {
                    OperatorUncertainLookup::NotFound => {
                        return Err(polycopy_engine::copytrading::PersistentError::Config(
                            "strict history did not recover this envelope; do not invent a fill"
                                .to_owned(),
                        ));
                    }
                    OperatorUncertainLookup::Recovered {
                        order_id,
                        filled_qty,
                        maker_notional_usdc,
                        trade_members,
                    } => {
                        eprintln!(
                            "strict recovered fill: attempt_id={attempt_id} venue_order_id={} filled_qty={filled_qty} maker_notional_usdc={maker_notional_usdc}; accounting atomically",
                            order_id.0
                        );
                        let case_id = polycopy_engine::copytrading::persistent::restore_reservation_and_finalize_recovered_fill_with_members(
                            &pool,
                            account_id,
                            attempt_id,
                            filled_qty,
                            maker_notional_usdc,
                            trade_members.as_deref(),
                        )
                        .await?;
                        println!(
                            "recovered fill accounted: account_id={account_id} attempt_id={attempt_id} venue_order_id={} filled_qty={filled_qty} maker_notional_usdc={maker_notional_usdc} case_id={case_id}; run persistent_control resume <reason> after reviewing remaining recovery state",
                            order_id.0
                        );
                    }
                }
            }
            "reconcile-preflight" => {
                let config = PersistentRuntimeConfig::from_env()?;
                polycopy_engine::copytrading::persistent::verify_config(&pool, &config).await?;
                let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
                    polycopy_engine::copytrading::PersistentError::Config(format!(
                        "strict collateral preflight could not authenticate: {error}"
                    ))
                })?;
                adapter.verify_account_identity(&pool, config.account_id).await?;
                let balance = adapter
                    .read_adapter()
                    .collateral_balance_strict()
                    .await
                    .map_err(|error| {
                        polycopy_engine::copytrading::PersistentError::Config(format!(
                            "strict collateral balance preflight failed: {error}"
                        ))
                    })?;
                let allowance = adapter
                    .read_adapter()
                    .collateral_allowance_strict()
                    .await
                    .map_err(|error| {
                        polycopy_engine::copytrading::PersistentError::Config(format!(
                            "strict collateral allowance preflight failed: {error}"
                        ))
                    })?;
                let usable = balance.min(allowance);
                if usable < config.max_order_notional {
                    return Err(polycopy_engine::copytrading::PersistentError::Config(format!(
                        "strict preflight usable collateral {usable} is below the configured per-order cap {}",
                        config.max_order_notional
                    )));
                }
                let case_id = resolve_pre_submit_balance_case(&pool, config.account_id).await?;
                println!(
                    "pre-submit reconciliation resolved: case_id={case_id} usable_collateral={usable}"
                );
            }
            // Operator command for `docs/poll-resting-gtd-404-permanently-blocks-startup.md`
            // Part 2: transitions one stuck `'accepted'` GTD attempt (the
            // canonical example is intent 723's attempt 537, which
            // `poll_resting_gtd` rejected via unhandled `Err` on every
            // startup before the orchestrator-side fix could run) to
            // `'uncertain'` so `walk_existing_attempt` no longer routes
            // it through `poll_resting_gtd`. Once here, `reconcile-uncertain`
            // is the next step -- it now routes a GTD envelope to the
            // maker-side trade-history matcher
            // (`inspect_uncertain_attempt_for_operator` branches on
            // `envelope.order_type`; see "the load-bearing gap" in the doc
            // above, now closed).
            //
            // Strictly narrower than the orchestrator helper:
            //   * require `account_id` match (the existing convention
            //     for every account-scoped command above; refusing
            //     cross-account writes is a defense-in-depth check
            //     against the operator working on the wrong database
            //     row);
            //   * require the attempt's envelope be GTD (a non-GTD
            //     `'accepted'` attempt was already covered by the
            //     strict-lookup machinery before this fix; if
            //     `mark_attempt_gtd_lookup_failed` somehow fires on a
            //     FAK, refuse);
            //   * require `status = 'accepted'` (the only startup-
            //     deadlocking state this command exists to resolve; on
            //     any other status the orchestrator machinery already
            //     owns the next step).
            //
            // This command only blocks replay and records the unresolved
            // attempt. It does not itself prove a fill or no-fill; run
            // `reconcile-uncertain <attempt-id>` next to determine that.
            "mark-attempt-gtd-uncertain" => {
                let account_id = account_id_from_env()?;
                let attempt_id = std::env::args()
                    .nth(2)
                    .ok_or_else(|| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "mark-attempt-gtd-uncertain requires an attempt id".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        polycopy_engine::copytrading::PersistentError::Config(
                            "invalid attempt id".to_owned(),
                        )
                    })?;
                // Account-bound lookup: refuse if the attempt either
                // does not exist or belongs to a different account.
                // The same predicate is used by `inspect_uncertain_
                // attempt_for_operator` (the FAK-side counterpart);
                // staying symmetrical keeps the audit on the operator
                // command surface bounded by what the orchestrator
                // itself enforces.
                let lookup: Option<(i64, String, String)> = sqlx::query_as(
                    "SELECT oa.intent_id, oa.status, \
                            json_extract(oa.envelope_json, '$.order_type') \
                     FROM order_attempts oa \
                     JOIN copy_intents ci ON ci.id = oa.intent_id \
                     WHERE oa.id = ? AND ci.account_id = ?",
                )
                .bind(attempt_id)
                .bind(account_id)
                .fetch_optional(&pool)
                .await
                .map_err(|error| {
                    polycopy_engine::copytrading::PersistentError::Database(error.to_string())
                })?;
                let (intent_id, attempt_status, order_type) = lookup.ok_or_else(|| {
                    polycopy_engine::copytrading::PersistentError::Config(format!(
                        "attempt {attempt_id} not found for account {account_id} \
                         (wrong account or unknown attempt)"
                    ))
                })?;
                if order_type != "GTD" {
                    return Err(polycopy_engine::copytrading::PersistentError::Config(format!(
                        "mark-attempt-gtd-uncertain only applies to GTD attempts; \
                         attempt {attempt_id} has order_type={order_type:?} \
                         (the orchestrator already has recovery machinery for non-GTD `'accepted'` attempts)"
                    )));
                }
                if attempt_status != "accepted" {
                    return Err(polycopy_engine::copytrading::PersistentError::Config(format!(
                        "mark-attempt-gtd-uncertain only applies to `'accepted'` GTD attempts; \
                         attempt {attempt_id} has status={attempt_status:?} \
                         (re-routing through the recovery matrix is the orchestrator's job, not this command's)"
                    )));
                }
                let detail = "operator manually marked GTD attempt uncertain after \
                     poll_resting_gtd's live-order lookup went cold \
                     (see docs/poll-resting-gtd-404-permanently-blocks-startup.md)"
                    .to_owned();
                let transitioned =
                    mark_attempt_gtd_lookup_failed(&pool, intent_id, attempt_id, &detail)
                        .await
                        .map_err(|error| {
                            polycopy_engine::copytrading::PersistentError::Database(
                                error.to_string(),
                            )
                        })?;
                if !transitioned {
                    return Err(polycopy_engine::copytrading::PersistentError::Config(
                        "mark-attempt-gtd-uncertain: attempt row was no longer in \
                         `'accepted'` state when the update ran; another runner tick \
                         or operator command already moved it. Re-run reconcile-uncertain \
                         to inspect the current status."
                            .to_owned(),
                    ));
                }
                println!(
                    "GTD attempt marked uncertain: account_id={account_id} \
                     attempt_id={attempt_id} intent_id={intent_id}; \
                     strict_query_failure case opened atomically. \
                     Run `persistent_control reconcile-uncertain {attempt_id}` next \
                     to determine its true fill status before resuming the service."
                );
            }
            _ => {
                return Err(polycopy_engine::copytrading::PersistentError::Config(
                    "usage: persistent_control init-config|reconfigure|status|pause|resume [reason]|cancel-overdue-pre-submit <intent-id>|release-definitive-rejection <attempt-id>|resolve-exhausted-fak-no-match <intent-id>|resolve-exhausted-maker-only-crossing <intent-id>|resolve-no-virtual-lot-sell <intent-id>|resolve-dust-lot-sell <intent-id>|resolve-expired-sizing-race <intent-id>|requeue-gtd-ws-terminal <attempt-id>|reconcile-uncertain <attempt-id> [--confirm-no-fill <reason>]|reconcile-gtd-chain-no-fill <attempt-id>|reconcile-gtd-chain-historical-fill <attempt-id> --reason <text> [--apply]|reconcile-fill <attempt-id>|reconcile-preflight|mark-attempt-gtd-uncertain <attempt-id>|restore-stranded-gtd [<intent-id> --reason <text> [--apply]]"
                        .to_owned(),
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

#[cfg(feature = "execute")]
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

#[cfg(feature = "execute")]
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

#[cfg(feature = "execute")]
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

#[cfg(not(feature = "execute"))]
fn main() {
    eprintln!("persistent_control requires the execute feature");
    std::process::exit(2);
}
