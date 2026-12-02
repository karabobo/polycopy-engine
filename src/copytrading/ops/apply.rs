//! The one configuration apply / rollback procedure shared by the terminal
//! panel and `ops_apply` (the privileged one-shot command the web panel
//! calls through sudo, OPS-11 W2).
//!
//! Steps and their order are exactly the terminal panel's original ones:
//! archive the previous files, back up the database, stop the trading
//! service when the change needs it, write `trading-config.json`, run
//! `copy_config_apply`, regenerate `persistent-public.env`, run
//! `persistent_control reconfigure`, verify the three places agree. The
//! trading service is never started here; starting is a separate, explicit
//! operator action.
//!
//! The database is only read in-process (dry run on a copy, snapshot,
//! verification); every write goes through the reviewed operator tools as
//! child processes, the same way an operator runs them by hand.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

use chrono::Local;
use sqlx::SqlitePool;

use super::{
    checks::{consistency_checks, Check, Level},
    edit::{
        dry_run, env_values_differ, generate_env, parse_unified, snapshot_database,
        write_atomically, DryRun,
    },
    env_file::EnvFile,
    live_config::{display_names_from_json, export_unified_json, load_live_config, LiveConfig},
    services::{describe, run_with_env_files, systemctl_action, systemctl_show, Action, UNITS},
};
use crate::copytrading::ChangeKind;

/// The trading service unit.
pub const TRADING_UNIT: &str = UNITS[0].unit;

/// The archived pre-change configuration inside an archive directory: the
/// export of the database before the change, which is what a rollback
/// restores (the file on disk may have been stale).
pub const ARCHIVE_BEFORE_FILE: &str = "trading-config.before.json";
const ARCHIVE_ENV_FILE: &str = "persistent-public.env";

/// Everything the procedure reads or writes on the host.
#[derive(Debug, Clone)]
pub struct ApplyPaths {
    pub public_env: PathBuf,
    pub secrets: PathBuf,
    pub trading_config: PathBuf,
    pub archive_root: PathBuf,
    pub backup_root: PathBuf,
    pub bin_dir: PathBuf,
}

impl ApplyPaths {
    /// The production defaults, each overridable by the same environment
    /// variables the terminal panel has always honored. `backup_root` sits
    /// next to the database named in the public env file.
    pub fn from_env() -> Result<Self, String> {
        let public_env = path_from_env(
            "POLYCOPY_OPS_PUBLIC_ENV",
            "/etc/polycopy-engine/persistent-public.env",
        );
        let env = read_env(&public_env).ok_or_else(|| {
            format!(
                "读不到 {}(需要 root 权限,或用 POLYCOPY_OPS_PUBLIC_ENV 指定路径)",
                public_env.display()
            )
        })?;
        let db_path = env
            .get("POLYCOPY_DB_PATH")
            .map(PathBuf::from)
            .ok_or_else(|| format!("{} 里没有 POLYCOPY_DB_PATH", public_env.display()))?;
        let trading_config = path_from_env(
            "POLYCOPY_OPS_TRADING_CONFIG",
            "/etc/polycopy-engine/trading-config.json",
        );
        let config_dir = trading_config
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("/etc/polycopy-engine"));
        Ok(Self {
            secrets: path_from_env(
                "POLYCOPY_OPS_SECRETS_FILE",
                "/etc/polycopy-engine/credentials/copy-secrets.env",
            ),
            archive_root: config_dir.join("archive"),
            backup_root: db_path
                .parent()
                .map(|dir| dir.join("backups"))
                .unwrap_or_else(|| PathBuf::from("/var/lib/polycopy-engine/backups")),
            bin_dir: std::env::current_exe()
                .ok()
                .and_then(|exe| exe.parent().map(Path::to_path_buf))
                .unwrap_or_else(|| PathBuf::from("/opt/polycopy-engine/current/target/release")),
            public_env,
            trading_config,
        })
    }

    /// The database the public env file names.
    pub fn db_path(&self) -> Result<PathBuf, String> {
        read_env(&self.public_env)
            .and_then(|env| env.get("POLYCOPY_DB_PATH").map(PathBuf::from))
            .ok_or_else(|| format!("{} 里没有 POLYCOPY_DB_PATH", self.public_env.display()))
    }
}

pub fn path_from_env(key: &str, default: &str) -> PathBuf {
    PathBuf::from(
        std::env::var(key)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| default.to_owned()),
    )
}

pub fn read_env(path: &Path) -> Option<EnvFile> {
    std::fs::read_to_string(path)
        .ok()
        .map(|text| EnvFile::parse(&text))
}

/// Display names from the current `trading-config.json` (cosmetic; none
/// when unreadable).
pub fn current_names(paths: &ApplyPaths) -> BTreeMap<String, String> {
    std::fs::read_to_string(&paths.trading_config)
        .map(|text| display_names_from_json(&text))
        .unwrap_or_default()
}

/// The unified configuration exported from the database's actual state,
/// i.e. the starting point of an edit and what a rollback restores.
pub async fn base_export(
    pool: &SqlitePool,
    names: &BTreeMap<String, String>,
) -> Result<(LiveConfig, String), String> {
    let live = load_live_config(pool)
        .await
        .map_err(|error| format!("读取数据库配置失败:{error}"))?;
    let text = export_unified_json(&live, names)?;
    Ok((live, text))
}

/// A dry-run-validated edit, ready to apply.
pub struct Prepared {
    pub edited_text: String,
    pub dry: DryRun,
    pub generated_env: String,
    pub env_changed: bool,
    pub db_config_changed: bool,
}

impl Prepared {
    /// Applying stops the trading service (anything it reads changes).
    pub fn stops_service(&self) -> bool {
        self.dry.needs_service_stop || self.env_changed
    }
}

/// Parses `edited_text` and runs the real apply + reconfigure against a
/// copy of the database in `scratch_dir`; `current_env` is the public env
/// file as it is now. Nothing live is changed.
pub async fn prepare(
    pool: &SqlitePool,
    edited_text: String,
    old_names: &BTreeMap<String, String>,
    current_env: &EnvFile,
    scratch_dir: &Path,
) -> Result<Prepared, String> {
    let unified = parse_unified(&edited_text)
        .map_err(|error| format!("文件有问题,没有做任何改动:{error}"))?;
    let dry = dry_run(pool, &unified, old_names, scratch_dir)
        .await
        .map_err(|error| format!("试运行失败,没有做任何改动:{error}"))?;
    let stamp = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let account = dry
        .after
        .account()
        .cloned()
        .ok_or("无法确定账户,没有做任何改动")?;
    let generated_env = generate_env(current_env, &dry.runtime, &account, &stamp);
    let env_changed = env_values_differ(current_env, &generated_env);
    let db_config_changed = dry.summary.account_change != ChangeKind::Unchanged
        || dry
            .summary
            .leaders
            .iter()
            .any(|leader| leader.change != ChangeKind::Unchanged);
    Ok(Prepared {
        edited_text,
        dry,
        generated_env,
        env_changed,
        db_config_changed,
    })
}

/// The preview lines (changes, env sync, service impact) for a prepared edit.
pub fn preview_lines(prepared: &Prepared) -> Vec<(Level, String)> {
    let mut lines = vec![(Level::Ok, "试运行通过。改动如下:".to_owned())];
    for change in &prepared.dry.changes {
        lines.push((change.level, format!("  • {}", change.text)));
    }
    if prepared.env_changed {
        lines.push((
            Level::Warn,
            "  • 公开配置文件 persistent-public.env 会同步更新".to_owned(),
        ));
    }
    lines.push((Level::Ok, String::new()));
    if prepared.stops_service() {
        lines.push((
            Level::Warn,
            "应用时会先备份,再停止交易服务(大约 10–20 秒,期间的信号会错过),改完后等你确认再启动。"
                .to_owned(),
        ));
    } else {
        lines.push((Level::Ok, "只改了显示名,不需要停止交易服务。".to_owned()));
    }
    lines
}

/// Progress sink: one human line at a time.
pub type Progress<'a> = &'a mut dyn FnMut(Level, String);

/// A successful apply.
#[derive(Debug, Clone)]
pub struct Applied {
    pub archive_dir: PathBuf,
    /// The trading service was stopped and is still stopped.
    pub stopped: bool,
}

/// Why an apply did not finish.
#[derive(Debug, Clone)]
pub enum ApplyError {
    /// Failed before anything live changed; the service was not interrupted.
    NothingChanged(String),
    /// Failed after the service was stopped: it stays stopped, and
    /// [`rollback`] from `archive_dir` restores the previous configuration.
    AfterStop {
        message: String,
        archive_dir: PathBuf,
    },
}

impl ApplyError {
    pub fn message(&self) -> &str {
        match self {
            ApplyError::NothingChanged(message) | ApplyError::AfterStop { message, .. } => message,
        }
    }
}

fn archive(
    paths: &ApplyPaths,
    before_export: &str,
    prepared: &Prepared,
) -> Result<PathBuf, String> {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = paths
        .archive_root
        .join(Local::now().format("%Y%m%d-%H%M%S").to_string());
    std::fs::create_dir_all(&dir).map_err(|error| format!("无法创建备份目录:{error}"))?;
    let _ = std::fs::set_permissions(&paths.archive_root, std::fs::Permissions::from_mode(0o700));
    let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
    write_atomically(&dir.join(ARCHIVE_BEFORE_FILE), before_export, 0o600)?;
    if let Ok(text) = std::fs::read_to_string(&paths.trading_config) {
        write_atomically(&dir.join("trading-config.previous-file.json"), &text, 0o600)?;
    }
    if let Ok(text) = std::fs::read_to_string(&paths.public_env) {
        write_atomically(&dir.join(ARCHIVE_ENV_FILE), &text, 0o600)?;
    }
    let changes = prepared
        .dry
        .changes
        .iter()
        .map(|change| format!("- {}", change.text))
        .collect::<Vec<_>>()
        .join("\n");
    write_atomically(&dir.join("CHANGES.txt"), &format!("{changes}\n"), 0o600)?;
    Ok(dir)
}

pub async fn wait_for_state(unit: &str, wanted: &[&str], seconds: u64) -> bool {
    for _ in 0..seconds {
        if let Ok(status) = systemctl_show(unit) {
            if wanted.contains(&status.active_state.as_str()) {
                return true;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    false
}

fn config_apply(paths: &ApplyPaths, config_text: &str) -> Result<String, String> {
    let ceiling = parse_unified(config_text)
        .and_then(|unified| unified.account_cap())
        .map(|cap| cap.normalize().to_string())?;
    run_with_env_files(
        &paths.public_env,
        Some(&paths.secrets),
        &[
            (
                "POLYCOPY_SETUP_CONFIG",
                paths.trading_config.to_string_lossy().to_string(),
            ),
            ("POLYCOPY_CONFIG_MAX_NOTIONAL_CEILING", ceiling),
        ],
        &paths.bin_dir.join("copy_config_apply"),
        &[],
    )
}

fn reconfigure(paths: &ApplyPaths) -> Result<String, String> {
    run_with_env_files(
        &paths.public_env,
        None,
        &[],
        &paths.bin_dir.join("persistent_control"),
        &["reconfigure"],
    )
}

/// Back up, stop (when needed), apply, sync, verify. Never starts the
/// trading service.
pub async fn apply(
    pool: &SqlitePool,
    paths: &ApplyPaths,
    before_export: &str,
    prepared: &Prepared,
    progress: Progress<'_>,
) -> Result<Applied, ApplyError> {
    let nothing = ApplyError::NothingChanged;
    progress(Level::Ok, "开始应用改动:".to_owned());
    let archive_dir = archive(paths, before_export, prepared).map_err(nothing)?;
    progress(
        Level::Ok,
        format!("✓ 修改前的配置已备份到 {}", archive_dir.display()),
    );
    let after_stop = |message: String| ApplyError::AfterStop {
        message,
        archive_dir: archive_dir.clone(),
    };

    std::fs::create_dir_all(&paths.backup_root)
        .map_err(|error| nothing(format!("无法创建数据库备份目录:{error}")))?;
    let backup = paths.backup_root.join(format!(
        "polycopy-{}.sqlite",
        Local::now().format("%Y%m%d-%H%M%S")
    ));
    snapshot_database(pool, &backup).await.map_err(nothing)?;
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&backup, std::fs::Permissions::from_mode(0o600));
    }
    progress(Level::Ok, format!("✓ 数据库已备份到 {}", backup.display()));

    let stops = prepared.stops_service();
    if stops {
        progress(Level::Warn, "… 正在停止交易服务".to_owned());
        systemctl_action(Action::Stop, TRADING_UNIT)
            .map_err(|error| nothing(format!("停止交易服务失败:{error}")))?;
        if !wait_for_state(TRADING_UNIT, &["inactive", "failed"], 30).await {
            return Err(after_stop("交易服务 30 秒内没有停下来".to_owned()));
        }
        progress(Level::Ok, "✓ 交易服务已停止".to_owned());
    }

    write_atomically(&paths.trading_config, &prepared.edited_text, 0o640).map_err(after_stop)?;
    progress(
        Level::Ok,
        format!("✓ 已写入 {}", paths.trading_config.display()),
    );

    if prepared.db_config_changed {
        progress(
            Level::Warn,
            "… 正在把配置写入数据库(copy_config_apply)".to_owned(),
        );
        let output = config_apply(paths, &prepared.edited_text)
            .map_err(|error| after_stop(format!("copy_config_apply 失败:{error}")))?;
        progress(Level::Ok, "✓ 数据库配置已更新".to_owned());
        for line in output
            .lines()
            .filter(|l| !l.starts_with("CONFIG_APPLIED"))
            .take(8)
        {
            progress(Level::Ok, format!("    {line}"));
        }
    }

    if prepared.env_changed {
        write_atomically(&paths.public_env, &prepared.generated_env, 0o644).map_err(after_stop)?;
        progress(Level::Ok, "✓ 公开配置文件已同步".to_owned());
    }

    if prepared.env_changed || prepared.dry.before.runtime != prepared.dry.after.runtime {
        progress(
            Level::Warn,
            "… 正在同步运行参数(persistent_control reconfigure)".to_owned(),
        );
        reconfigure(paths).map_err(|error| after_stop(format!("reconfigure 失败:{error}")))?;
        progress(Level::Ok, "✓ 运行参数已同步".to_owned());
    }

    let problems = verify(pool, paths).await.1;
    if !problems.is_empty() {
        for problem in problems {
            progress(Level::Error, format!("✗ {problem}"));
        }
        return Err(after_stop("复查发现不一致".to_owned()));
    }
    progress(
        Level::Ok,
        "✓ 复查通过:数据库、公开配置文件、运行参数三处一致".to_owned(),
    );
    if stops {
        progress(
            Level::Warn,
            "配置已生效。交易服务目前是停止状态。".to_owned(),
        );
    } else {
        progress(Level::Ok, "配置已生效,交易服务没有被打断。".to_owned());
    }
    Ok(Applied {
        archive_dir,
        stopped: stops,
    })
}

/// Restores the configuration archived in `archive_dir` (the database's
/// state before that change) and the previous env file. Returns whether
/// every step succeeded; the service is left as it is (stopped).
pub async fn rollback(
    pool: &SqlitePool,
    paths: &ApplyPaths,
    archive_dir: &Path,
    progress: Progress<'_>,
) -> bool {
    let before_export = match std::fs::read_to_string(archive_dir.join(ARCHIVE_BEFORE_FILE)) {
        Ok(text) => text,
        Err(error) => {
            progress(
                Level::Error,
                format!("✗ 读不到备份 {}:{error}", archive_dir.display()),
            );
            return false;
        }
    };
    let mut ok = true;
    if let Ok(text) = std::fs::read_to_string(archive_dir.join(ARCHIVE_ENV_FILE)) {
        match write_atomically(&paths.public_env, &text, 0o644) {
            Ok(()) => progress(Level::Ok, "✓ 公开配置文件已恢复".to_owned()),
            Err(error) => {
                progress(Level::Error, format!("✗ {error}"));
                ok = false;
            }
        }
    }
    if let Err(error) = write_atomically(&paths.trading_config, &before_export, 0o640) {
        progress(Level::Error, format!("✗ {error}"));
        ok = false;
    }
    match config_apply(paths, &before_export) {
        Ok(_) => progress(Level::Ok, "✓ 数据库配置已恢复".to_owned()),
        Err(error) => {
            progress(Level::Error, format!("✗ 恢复数据库配置失败:{error}"));
            ok = false;
        }
    }
    match reconfigure(paths) {
        Ok(_) => progress(Level::Ok, "✓ 运行参数已恢复".to_owned()),
        Err(error) => {
            progress(Level::Error, format!("✗ 恢复运行参数失败:{error}"));
            ok = false;
        }
    }
    let problems = verify(pool, paths).await.1;
    if problems.is_empty() {
        progress(Level::Ok, "✓ 复查通过".to_owned());
    } else {
        ok = false;
        for problem in problems {
            progress(Level::Error, format!("✗ {problem}"));
        }
    }
    if ok {
        progress(
            Level::Warn,
            "已回滚到修改前的配置。交易服务目前是停止状态。".to_owned(),
        );
    } else {
        progress(
            Level::Error,
            format!(
                "回滚没有完全成功,请不要启动交易服务,把以上信息发给维护人员。备份在 {}",
                archive_dir.display()
            ),
        );
    }
    ok
}

/// Consistency checks after a change, and the error-level problems among
/// them (empty = the database, env file and runtime row agree).
pub async fn verify(pool: &SqlitePool, paths: &ApplyPaths) -> (Vec<Check>, Vec<String>) {
    let live = match load_live_config(pool).await {
        Ok(live) => live,
        Err(error) => return (Vec::new(), vec![error.to_string()]),
    };
    let env = read_env(&paths.public_env);
    let names = current_names(paths);
    let secrets = std::fs::metadata(&paths.secrets).map(|_| true).ok();
    let checks = consistency_checks(&live, env.as_ref(), secrets, &names);
    let problems = checks
        .iter()
        .filter(|check| check.level == Level::Error)
        .map(|check| format!("{}:{}", check.title, check.detail))
        .collect();
    (checks, problems)
}

/// Starts the trading service and reports the state a few seconds later.
pub async fn start_trading() -> (Level, String) {
    if let Err(error) = systemctl_action(Action::Start, TRADING_UNIT) {
        return (Level::Error, format!("✗ 启动命令失败:{error}"));
    }
    start_trading_status().await
}

/// The trading service's state a few seconds after a start/restart command.
pub async fn start_trading_status() -> (Level, String) {
    tokio::time::sleep(Duration::from_secs(6)).await;
    match systemctl_show(TRADING_UNIT) {
        Ok(status) => {
            let (level, text) = describe(&status);
            (level, format!("交易服务:{text}"))
        }
        Err(_) => (Level::Warn, "已发送启动命令,但读不到状态".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::Value;

    use super::*;
    use crate::copytrading::ops::edit::tests::seeded;

    #[tokio::test]
    async fn exported_config_prepares_as_no_change_without_touching_the_db() {
        let (db, _) = seeded().await;
        let (live, export) = base_export(&db.pool, &BTreeMap::new()).await.unwrap();
        let env = EnvFile::default();
        let prepared = prepare(
            &db.pool,
            export,
            &BTreeMap::new(),
            &env,
            &std::env::temp_dir(),
        )
        .await
        .unwrap();
        assert!(!prepared.db_config_changed);
        assert!(!prepared.dry.needs_service_stop);
        let lines = preview_lines(&prepared);
        assert_eq!(lines[0].1, "试运行通过。改动如下:");
        assert_eq!(load_live_config(&db.pool).await.unwrap(), live);
    }

    #[tokio::test]
    async fn policy_change_prepares_with_a_service_stop() {
        let (db, _) = seeded().await;
        let (_, export) = base_export(&db.pool, &BTreeMap::new()).await.unwrap();
        let mut value: Value = serde_json::from_str(&export).unwrap();
        value["leaders"][1]["policy"]["size_ratio"] = Value::from("0.3");
        value["leaders"][1]["policy"]
            .as_object_mut()
            .unwrap()
            .remove("max_order_shares");
        let env = EnvFile::default();
        let prepared = prepare(
            &db.pool,
            value.to_string(),
            &BTreeMap::new(),
            &env,
            &std::env::temp_dir(),
        )
        .await
        .unwrap();
        assert!(prepared.db_config_changed);
        assert!(prepared.stops_service());
        assert!(preview_lines(&prepared)
            .iter()
            .any(|(_, text)| text.contains("停止交易服务")));
    }

    #[tokio::test]
    async fn malformed_drafts_are_refused_before_anything() {
        let (db, _) = seeded().await;
        let env = EnvFile::default();
        let error = prepare(
            &db.pool,
            "{ not json".to_owned(),
            &BTreeMap::new(),
            &env,
            &std::env::temp_dir(),
        )
        .await
        .err()
        .unwrap();
        assert!(error.contains("没有做任何改动"), "{error}");
    }
}
