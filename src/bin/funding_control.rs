//! Operator control for the opt-in shared-funding ledger.
//!
//! `status` and the dry-run form of `rebase`/`health` open the database
//! read-only: no engine lock, no migration, no write transaction, and no
//! engine stop is required. `enroll`, `maintenance`, and the `--apply` form of
//! `rebase`/`health`, plus `rebase --collect`, take the single-engine lock (stop the engine first) and
//! open with migrations. `rebase` and `health` still perform read-only network
//! evidence calls; they need the authenticated venue adapter plus at least two
//! distinct HTTPS RPC endpoints in `POLYCOPY_FUNDING_RPC_URLS`.
//!
//! Usage:
//!   funding_control status
//!   funding_control enroll <account-id> --collateral <0x…> --history-start-block <n>
//!   funding_control maintenance <account-id>
//!   funding_control rebase <account-id> [--collect | --apply]
//!   funding_control health <account-id> [--apply]
//!
//! `POLYCOPY_DB_PATH` is required. The writing commands require the engine to
//! be stopped, because they take its lock and migrate.

use std::{process, sync::Arc};

use polycopy_engine::{
    copytrading::{
        open_and_migrate, open_read_only,
        shared_funding::{
            apply_health, apply_reconciliation_evidence, begin_maintenance, capture_health,
            capture_health_read_only, capture_reconciliation, capture_reconciliation_read_only,
            enroll,
        },
    },
    venue::{
        funding_evidence::FundingBinding, gtd_chain_evidence::Rpc,
        intl_clob_exec::IntlClobCopyAdapter,
    },
    EngineLock,
};
use rust_decimal::Decimal;
use sqlx::{Row, SqlitePool};

fn usage() -> &'static str {
    "usage: funding_control status | cash-audit <account-id> | retained-plan <account-id> --observed-balance <amount> | enroll <account-id> --collateral <0x…> --history-start-block <n> | maintenance <account-id> | cash-cutover <account-id> [--apply] | rebase <account-id> [--apply] | health <account-id> [--apply]"
}

fn arg_value(args: &[String], flag: &str) -> Result<String, String> {
    let index = args
        .iter()
        .position(|value| value == flag)
        .ok_or_else(|| format!("missing {flag}"))?;
    args.get(index + 1)
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn account_arg(args: &[String]) -> Result<i64, String> {
    args.get(2)
        .ok_or_else(|| "missing account id".to_owned())?
        .parse()
        .map_err(|_| "invalid account id".to_owned())
}

fn apply_requested(args: &[String]) -> bool {
    args.iter().any(|value| value == "--apply")
}

fn rpc_from_env() -> Result<Arc<Rpc>, String> {
    let raw = std::env::var("POLYCOPY_FUNDING_RPC_URLS")
        .map_err(|_| "missing POLYCOPY_FUNDING_RPC_URLS".to_owned())?;
    let endpoints: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|endpoint| !endpoint.is_empty())
        .map(str::to_owned)
        .collect();
    Ok(Arc::new(Rpc::new(endpoints)?))
}

async fn adapter() -> Result<IntlClobCopyAdapter, String> {
    IntlClobCopyAdapter::from_env()
        .await
        .map_err(|error| format!("authenticated venue setup failed: {error}"))
}

fn decimal(value: &str) -> Result<Decimal, String> {
    value
        .parse()
        .map_err(|_| format!("invalid decimal {value}"))
}

fn sum_decimal(values: Vec<String>) -> Result<Decimal, String> {
    let mut total = Decimal::ZERO;
    for value in values {
        total = total
            .checked_add(decimal(&value)?)
            .ok_or_else(|| "funding sum overflow".to_owned())?;
    }
    Ok(total)
}

async fn cash_audit_command(args: &[String]) -> Result<(), String> {
    if args.len() != 3 {
        return Err(
            "cash-audit is read-only: expected cash-audit <account-id>; no --apply or --collect"
                .into(),
        );
    }
    let account = account_arg(args)?;
    let (pool, _lock) = open_for_command(false).await?;
    let request = capture_reconciliation_read_only(&pool, account).await?;
    let report = rpc_from_env()?.audit_cash_history(request).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
    );
    Ok(())
}

async fn status() -> Result<(), String> {
    let db_path =
        std::env::var("POLYCOPY_DB_PATH").map_err(|_| "missing POLYCOPY_DB_PATH".to_owned())?;
    let pool = open_read_only(&db_path)
        .await
        .map_err(|error| error.to_string())?;
    let rows = sqlx::query(
        "SELECT account_id,gate,reason,epoch,revision,baseline,health_until_ms,process_session,operator_maintenance,cash_cutover FROM shared_funding_accounts ORDER BY account_id",
    )
    .fetch_all(&pool)
    .await
    .map_err(|error| error.to_string())?;
    if rows.is_empty() {
        println!("no shared-funding accounts enrolled (module inert)");
        return Ok(());
    }
    let now = chrono::Utc::now().timestamp_millis();
    for row in rows {
        let account: i64 = row.get("account_id");
        let baseline = decimal(&row.get::<String, _>("baseline"))?;
        let debit_rows: Vec<String> = sqlx::query_scalar(
            "SELECT debit FROM shared_funding_receipts WHERE account_id=? AND retired=0",
        )
        .bind(account)
        .fetch_all(&pool)
        .await
        .map_err(|error| error.to_string())?;
        let debit = sum_decimal(debit_rows)?;
        let held_rows: Vec<String> = sqlx::query_scalar(
            "SELECT amount FROM shared_funding_holds WHERE account_id=? AND phase NOT IN ('released','retired')
             UNION ALL SELECT amount FROM post_only_cancel_holds WHERE account_id=? AND retired=0
             UNION ALL SELECT retained FROM funding_cash_members WHERE account_id=? AND attempt_id=owner_attempt_id",
        )
        .bind(account)
        .bind(account)
        .bind(account)
        .fetch_all(&pool)
        .await
        .map_err(|error| error.to_string())?;
        let held = sum_decimal(held_rows)?;
        let active_holds: i64 = sqlx::query_scalar(
            "SELECT (SELECT COUNT(*) FROM shared_funding_holds WHERE account_id=? AND phase NOT IN ('released','retired'))
              + (SELECT COUNT(*) FROM post_only_cancel_holds WHERE account_id=? AND retired=0)
              + (SELECT COUNT(*) FROM funding_cash_members WHERE account_id=? AND attempt_id=owner_attempt_id AND included=0)",
        )
        .bind(account)
        .bind(account)
        .bind(account)
        .fetch_one(&pool)
        .await
        .map_err(|error| error.to_string())?;
        let unretired: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM shared_funding_receipts WHERE account_id=? AND retired=0",
        )
        .bind(account)
        .fetch_one(&pool)
        .await
        .map_err(|error| error.to_string())?;
        let epoch: i64 = row.get("epoch");
        let anchor: Option<(i64, String)> = if epoch > 0 {
            sqlx::query_scalar::<_, String>(
                "SELECT proof_json FROM shared_funding_epochs WHERE account_id=? AND epoch=?",
            )
            .bind(account)
            .bind(epoch)
            .fetch_optional(&pool)
            .await
            .map_err(|error| error.to_string())?
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
            .map(|proof| {
                (
                    proof["anchor"]["number"].as_u64().unwrap_or_default() as i64,
                    proof["anchor"]["hash"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned(),
                )
            })
        } else {
            None
        };
        let health_remaining = row.get::<i64, _>("health_until_ms") - now;
        println!(
            "account {account}: gate={} epoch={epoch} revision={} operator_maintenance={} cash_cutover={} reason={}",
            row.get::<String, _>("gate"),
            row.get::<i64, _>("revision"),
            row.get::<i64, _>("operator_maintenance"),
            row.get::<i64, _>("cash_cutover"),
            row.get::<String, _>("reason"),
        );
        println!(
            "  baseline={baseline} debit={debit} held={held} available={}",
            (baseline - debit - held).max(Decimal::ZERO)
        );
        println!(
            "  health_remaining_ms={health_remaining} (positive only while last lease is fresh)"
        );
        println!("  active_holds={active_holds} unretired_receipts={unretired}");
        match anchor {
            Some((number, hash)) => println!("  last_anchor=block {number} hash {hash}"),
            None => println!("  last_anchor=none (never rebased)"),
        }
    }
    Ok(())
}

async fn write_pool() -> Result<(SqlitePool, EngineLock), String> {
    let db_path =
        std::env::var("POLYCOPY_DB_PATH").map_err(|_| "missing POLYCOPY_DB_PATH".to_owned())?;
    let lock = EngineLock::acquire_for_database(&db_path)
        .map_err(|error| format!("cannot acquire engine lock (stop the engine first): {error}"))?;
    let pool = open_and_migrate(&db_path)
        .await
        .map_err(|error| error.to_string())?;
    Ok((pool, lock))
}

async fn enroll_command(args: &[String]) -> Result<(), String> {
    let account = account_arg(args)?;
    let collateral = arg_value(args, "--collateral")?;
    let history_start_block: u64 = arg_value(args, "--history-start-block")?
        .parse()
        .map_err(|_| "invalid --history-start-block".to_owned())?;
    let (pool, _lock) = write_pool().await?;
    let (signer, funder, signature_type): (String, Option<String>, String) = sqlx::query_as(
        "SELECT signing_address,funder_address,signature_type FROM accounts WHERE id=?",
    )
    .bind(account)
    .fetch_one(&pool)
    .await
    .map_err(|error| format!("account {account} not found: {error}"))?;
    let holder = funder.unwrap_or_else(|| signer.clone());
    let binding = FundingBinding {
        chain_id: 137,
        signer,
        holder,
        signature_type,
        collateral,
        history_start_block,
    };
    enroll(&pool, account, &binding).await?;
    println!(
        "account {account} enrolled in maintenance; run `funding_control rebase {account} --apply` with the engine stopped to establish the baseline"
    );
    Ok(())
}

async fn maintenance_command(args: &[String]) -> Result<(), String> {
    let account = account_arg(args)?;
    let (pool, _lock) = write_pool().await?;
    begin_maintenance(&pool, account).await?;
    println!(
        "account {account} admission closed for maintenance (persisted even on a reconcile gate); only a verified `funding_control rebase {account} --apply` with the engine stopped releases it"
    );
    Ok(())
}

/// Opens the database for one command. A dry run is strictly read-only: no
/// engine lock, no migrator, and only deferred reads, so it cannot change the
/// ledger or install a migration merely because a check was requested.
async fn open_for_command(apply: bool) -> Result<(SqlitePool, Option<EngineLock>), String> {
    if apply {
        let (pool, lock) = write_pool().await?;
        return Ok((pool, Some(lock)));
    }
    let db_path =
        std::env::var("POLYCOPY_DB_PATH").map_err(|_| "missing POLYCOPY_DB_PATH".to_owned())?;
    let pool = open_read_only(&db_path)
        .await
        .map_err(|error| format!("read-only open failed (a dry run never migrates): {error}"))?;
    Ok((pool, None))
}

async fn retained_plan_command(args: &[String]) -> Result<(), String> {
    if args.len() != 5 || args.get(3).map(String::as_str) != Some("--observed-balance") {
        return Err(
            "usage: retained-plan <account-id> --observed-balance <amount>; read-only, no apply"
                .into(),
        );
    }
    let account = account_arg(args)?;
    let balance = args[4]
        .parse::<Decimal>()
        .map_err(|_| "invalid observed balance")?;
    let (pool, _) = open_for_command(false).await?;
    let plan =
        polycopy_engine::copytrading::funding_retention_plan::capture(&pool, account, balance)
            .await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&plan).map_err(|_| "cannot encode retention plan")?
    );
    Ok(())
}

async fn rebase_command(args: &[String]) -> Result<(), String> {
    let account = account_arg(args)?;
    let apply = apply_requested(args);
    let collect = args.iter().any(|arg| arg == "--collect");
    if apply && collect {
        return Err("--collect and --apply are mutually exclusive".into());
    }
    let cash_cutover = args.get(1).is_some_and(|command| command == "cash-cutover");
    if cash_cutover && collect {
        return Err("cash-cutover does not use history checkpoints".into());
    }
    let writable = apply || collect;
    let (pool, _lock) = open_for_command(writable).await?;
    let request = if cash_cutover {
        polycopy_engine::copytrading::shared_funding::capture_cash_cutover(&pool, account).await
    } else if writable {
        capture_reconciliation(&pool, account).await
    } else {
        capture_reconciliation_read_only(&pool, account).await
    }
    .map_err(|error| format!("capture rejected: {error}"))?;
    println!(
        "capture ({}): account={account} epoch={} revision={} obligations={} tracked_positions={} previous_anchor={}",
        if writable { "locked audit" } else { "read-only dry run" },
        request.epoch,
        request.revision,
        request.obligations.len(),
        request.tracked_positions.len(),
        request
            .previous_anchor
            .as_ref()
            .map_or("none".to_owned(), |anchor| format!(
                "block {} {}",
                anchor.number, anchor.hash
            )),
    );
    let rpc = rpc_from_env()?;
    let adapter = adapter().await?;
    let progress = polycopy_engine::copytrading::funding_history::SqliteFundingProgress::new(
        pool.clone(),
        writable,
    );
    let proof = if request.cash_cutover {
        rpc.prove_cash_cutover(request, &adapter).await?
    } else {
        rpc.prove_funding_with_progress(request, &adapter, &progress)
            .await?
    };
    println!(
        "proof: anchor=block {} hash {} balance={} settlements={} zero_fill_attempts={}",
        proof.anchor().number,
        proof.anchor().hash,
        proof.balance().map_err(|error| error.to_string())?,
        proof.settlements().len(),
        proof.zero_fill_attempts().len(),
    );
    if let Some(members) = proof.cash_members() {
        let retained = sum_decimal(
            members
                .iter()
                .filter(|m| m.attempt_id == m.owner_attempt_id)
                .map(|m| m.retained.clone())
                .collect(),
        )?;
        println!(
            "cash classification: members={} included={} retained_cash={retained}",
            members.len(),
            members.iter().filter(|m| m.included).count()
        );
    }
    if apply {
        apply_reconciliation_evidence(&pool, &proof).await?;
        println!("applied: new baseline committed; covered obligations retired and unresolved cash retained; gate is ready");
    } else if collect {
        println!("collected: verified history checkpoints persisted; baseline, cash obligations and admission unchanged");
    } else {
        println!(
            "dry run: database opened read-only (no lock, no migration, no writes); re-run with --apply to commit the verified baseline"
        );
    }
    Ok(())
}

async fn health_command(args: &[String]) -> Result<(), String> {
    let account = account_arg(args)?;
    let apply = apply_requested(args);
    let (pool, _lock) = open_for_command(apply).await?;
    let request = if apply {
        capture_health(&pool, account).await?
    } else {
        capture_health_read_only(&pool, account).await?
    };
    let Some(request) = request else {
        println!("account {account}: no ready enrolled ledger; nothing to renew");
        return Ok(());
    };
    let rpc = rpc_from_env()?;
    let adapter = adapter().await?;
    let proof = rpc
        .prove_funding_health(request, adapter.read_adapter())
        .await?;
    println!(
        "proof: anchor=block {} verified_at_ms={} minimum_balance={} required_allowance={}",
        proof.request().anchor.number,
        proof.verified_at_ms(),
        proof.request().minimum_balance,
        proof.request().required_allowance,
    );
    if apply {
        let renewed = apply_health(&pool, &proof).await?;
        println!(
            "{}",
            if renewed {
                "applied: admission lease extended (baseline unchanged)"
            } else {
                "not applied: the ledger advanced under the proof; retry after new maintenance evidence"
            }
        );
    } else {
        println!(
            "dry run: diagnostic evidence only (no lock, no migration, no writes); trading session, admission and lease are unchanged"
        );
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let result = match args.get(1).map(String::as_str) {
        Some("status") => status().await,
        Some("cash-audit") => cash_audit_command(&args).await,
        Some("retained-plan") => retained_plan_command(&args).await,
        Some("enroll") => enroll_command(&args).await,
        Some("maintenance") => maintenance_command(&args).await,
        Some("rebase" | "cash-cutover") => rebase_command(&args).await,
        Some("health") => health_command(&args).await,
        Some("--help") | Some("-h") | None => {
            println!("{}", usage());
            return;
        }
        Some(other) => Err(format!("unknown command {other}\n{}", usage())),
    };
    if let Err(error) = result {
        eprintln!("funding_control: {error}");
        process::exit(1);
    }
}
