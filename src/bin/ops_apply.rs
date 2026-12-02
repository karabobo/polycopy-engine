//! `ops_apply`: the privileged one-shot command behind the web panel's
//! configuration changes (OPS-11 W2). systemd socket activation
//! (`polycopy-engine-ops-apply.socket`, connectable only by the service
//! user) starts one root instance per connection with `--stdin`; the web
//! panel writes one of these fixed command lines and reads the progress
//! back. root can also run them directly:
//!
//! ```text
//! ops_apply apply-staged       apply the staged draft (re-validated here)
//! ops_apply rollback           restore the configuration before the last apply
//! ops_apply show-config        print the public env file and trading-config.json
//! ops_apply service start      start the trading service
//! ops_apply service stop       stop the trading service
//! ops_apply service restart    restart the trading service
//! ```
//!
//! No command takes a path, a value or a free argument. The draft comes from
//! the web panel's staging directory and is trusted for nothing: it is read
//! without following links, size-limited, compared against the database's
//! current configuration it was made from, and dry-run again here before the
//! shared apply procedure (`copytrading::ops::apply`, the same one the
//! terminal panel uses) runs. One run at a time (file lock). The trading
//! service is never started as part of an apply.
//!
//! Output: one `level<TAB>text` line per step (`ok`, `warn`, `error`) on
//! stdout, so the caller can show progress; with `--stdin` a final
//! `exit<TAB><code>` line follows. Exit codes: 0 done, 2 usage or
//! environment, 3 refused/failed before anything changed, 4 failed after the
//! trading service was stopped (run `rollback`), 5 rollback incomplete.
//!
//! ```text
//! Overrides (same defaults as the terminal panel):
//!   POLYCOPY_OPS_PUBLIC_ENV, POLYCOPY_OPS_SECRETS_FILE, POLYCOPY_OPS_TRADING_CONFIG
//!   POLYCOPY_OPS_STAGING_DIR  default /var/lib/polycopy-engine-web/staged
//!   POLYCOPY_OPS_STATE_DIR    default /var/lib/polycopy-engine-ops
//! ```

use std::{
    io::{BufRead as _, Read as _, Write as _},
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

use fs2::FileExt as _;
use polycopy_engine::copytrading::{
    open_read_only,
    ops::{
        apply::{self, ApplyError, ApplyPaths, TRADING_UNIT},
        checks::Level,
        edit::write_atomically,
        services::{systemctl_action, Action},
        staging::{
            ConfigMirror, StagedMeta, CONFIG_LINE_TAG, DRAFT_FILE, MAX_DRAFT_BYTES, META_FILE,
        },
    },
};
use serde::{Deserialize, Serialize};

const LAST_APPLY_FILE: &str = "last-apply.json";

#[derive(Debug, Serialize, Deserialize)]
struct LastApply {
    archive_dir: PathBuf,
    applied_at: String,
    /// `applied` or `failed_after_stop`.
    outcome: String,
    requested_by: String,
}

fn emit(level: Level, text: &str) {
    let tag = match level {
        Level::Ok => "ok",
        Level::Warn => "warn",
        Level::Error => "error",
    };
    let mut out = std::io::stdout().lock();
    for line in text.split('\n') {
        let _ = writeln!(out, "{tag}\t{line}");
    }
    let _ = out.flush();
}

struct Failure(u8, String);

fn fail<T>(code: u8, message: impl Into<String>) -> Result<T, Failure> {
    Err(Failure(code, message.into()))
}

fn is_root() -> bool {
    Command::new("id")
        .arg("-u")
        .output()
        .map(|out| String::from_utf8_lossy(&out.stdout).trim() == "0")
        .unwrap_or(false)
}

/// Reads a regular file from a directory another user can write, without
/// following a link and without being swapped between check and read.
fn read_untrusted(path: &Path, limit: u64) -> Result<String, String> {
    use std::os::unix::fs::MetadataExt as _;
    let before = std::fs::symlink_metadata(path)
        .map_err(|error| format!("读不到 {}:{error}", path.display()))?;
    if !before.file_type().is_file() {
        return Err(format!("{} 不是普通文件", path.display()));
    }
    if before.len() > limit {
        return Err(format!("{} 超过 {limit} 字节", path.display()));
    }
    let mut file =
        std::fs::File::open(path).map_err(|error| format!("打不开 {}:{error}", path.display()))?;
    let opened = file
        .metadata()
        .map_err(|error| format!("读不到 {}:{error}", path.display()))?;
    if (opened.dev(), opened.ino()) != (before.dev(), before.ino()) {
        return Err(format!("{} 在读取时被替换", path.display()));
    }
    let mut text = String::new();
    std::io::Read::by_ref(&mut file)
        .take(limit + 1)
        .read_to_string(&mut text)
        .map_err(|error| format!("读取 {} 失败:{error}", path.display()))?;
    if text.len() as u64 > limit {
        return Err(format!("{} 超过 {limit} 字节", path.display()));
    }
    Ok(text)
}

fn lock(state_dir: &Path) -> Result<std::fs::File, Failure> {
    use std::os::unix::fs::PermissionsExt as _;
    if let Err(error) = std::fs::create_dir_all(state_dir) {
        return fail(2, format!("无法创建 {}:{error}", state_dir.display()));
    }
    let _ = std::fs::set_permissions(state_dir, std::fs::Permissions::from_mode(0o700));
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(state_dir.join("ops_apply.lock"))
        .map_err(|error| Failure(2, format!("无法打开锁文件:{error}")))?;
    if file.try_lock_exclusive().is_err() {
        return fail(3, "另一个配置操作正在进行,请稍后再试");
    }
    Ok(file)
}

async fn apply_staged(paths: &ApplyPaths, staging: &Path, state_dir: &Path) -> Result<(), Failure> {
    let _lock = lock(state_dir)?;
    let meta_text = read_untrusted(&staging.join(META_FILE), MAX_DRAFT_BYTES * 2)
        .map_err(|error| Failure(3, error))?;
    let meta: StagedMeta = serde_json::from_str(&meta_text)
        .map_err(|error| Failure(3, format!("暂存说明无法解析:{error}")))?;
    let draft = read_untrusted(&staging.join(DRAFT_FILE), MAX_DRAFT_BYTES)
        .map_err(|error| Failure(3, error))?;
    let db_path = paths.db_path().map_err(|error| Failure(2, error))?;
    let pool = open_read_only(&db_path)
        .await
        .map_err(|error| Failure(2, format!("无法只读打开数据库:{error}")))?;

    let names = apply::current_names(paths);
    let (_, before_export) = apply::base_export(&pool, &names)
        .await
        .map_err(|error| Failure(3, error))?;
    if before_export != meta.base_export {
        return fail(
            3,
            "生成草稿之后配置已经被改过(数据库当前配置与草稿的起点不同),没有做任何改动。请刷新后重新修改。",
        );
    }
    emit(Level::Ok, "正在数据库副本上重新试运行草稿…");
    let prepared = apply::prepare(
        &pool,
        draft,
        &names,
        &apply::read_env(&paths.public_env).unwrap_or_default(),
        &std::env::temp_dir(),
    )
    .await
    .map_err(|error| Failure(3, error))?;
    for (level, text) in apply::preview_lines(&prepared) {
        emit(level, &text);
    }

    let mut progress = |level: Level, text: String| emit(level, &text);
    let result = apply::apply(&pool, paths, &before_export, &prepared, &mut progress).await;
    let record = |archive_dir: &Path, outcome: &str| {
        let record = LastApply {
            archive_dir: archive_dir.to_path_buf(),
            applied_at: chrono::Utc::now().to_rfc3339(),
            outcome: outcome.to_owned(),
            requested_by: meta.requested_by.clone(),
        };
        let text = serde_json::to_string_pretty(&record).unwrap_or_default();
        if let Err(error) = write_atomically(&state_dir.join(LAST_APPLY_FILE), &text, 0o600) {
            emit(Level::Error, &format!("✗ 记录本次应用失败:{error}"));
        }
    };
    match result {
        Ok(applied) => {
            record(&applied.archive_dir, "applied");
            let _ = std::fs::remove_file(staging.join(DRAFT_FILE));
            let _ = std::fs::remove_file(staging.join(META_FILE));
            Ok(())
        }
        Err(ApplyError::NothingChanged(message)) => {
            fail(3, format!("{message}\n没有做任何改动,交易服务没有被打断。"))
        }
        Err(ApplyError::AfterStop {
            message,
            archive_dir,
        }) => {
            record(&archive_dir, "failed_after_stop");
            fail(
                4,
                format!(
                    "{message}\n交易服务目前是停止状态。可以回滚到修改前的配置,再决定是否启动。"
                ),
            )
        }
    }
}

async fn rollback(paths: &ApplyPaths, state_dir: &Path) -> Result<(), Failure> {
    let _lock = lock(state_dir)?;
    let text = std::fs::read_to_string(state_dir.join(LAST_APPLY_FILE))
        .map_err(|_| Failure(3, "没有可回滚的应用记录".to_owned()))?;
    let record: LastApply = serde_json::from_str(&text)
        .map_err(|error| Failure(3, format!("应用记录无法解析:{error}")))?;
    let db_path = paths.db_path().map_err(|error| Failure(2, error))?;
    let pool = open_read_only(&db_path)
        .await
        .map_err(|error| Failure(2, format!("无法只读打开数据库:{error}")))?;
    emit(Level::Warn, "… 正在停止交易服务(回滚期间不运行)");
    if let Err(error) = systemctl_action(Action::Stop, TRADING_UNIT) {
        return fail(3, format!("停止交易服务失败,没有回滚:{error}"));
    }
    if !apply::wait_for_state(TRADING_UNIT, &["inactive", "failed"], 30).await {
        return fail(3, "交易服务 30 秒内没有停下来,没有回滚");
    }
    emit(
        Level::Ok,
        &format!("回滚到 {} 之前的配置", record.applied_at),
    );
    let mut progress = |level: Level, text: String| emit(level, &text);
    if apply::rollback(&pool, paths, &record.archive_dir, &mut progress).await {
        let _ = std::fs::remove_file(state_dir.join(LAST_APPLY_FILE));
        Ok(())
    } else {
        fail(5, "回滚没有完全成功")
    }
}

async fn service(action: &str, state_dir: &Path) -> Result<(), Failure> {
    let _lock = lock(state_dir)?;
    match action {
        "start" => {
            emit(Level::Warn, "… 正在启动交易服务");
            let (level, text) = apply::start_trading().await;
            emit(level, &text);
            if level == Level::Error {
                return fail(3, "启动失败");
            }
        }
        "stop" => {
            emit(Level::Warn, "… 正在停止交易服务");
            if let Err(error) = systemctl_action(Action::Stop, TRADING_UNIT) {
                return fail(3, format!("停止失败:{error}"));
            }
            if !apply::wait_for_state(TRADING_UNIT, &["inactive", "failed"], 30).await {
                return fail(3, "交易服务 30 秒内没有停下来");
            }
            emit(Level::Ok, "✓ 交易服务已停止");
        }
        "restart" => {
            emit(Level::Warn, "… 正在重启交易服务");
            if let Err(error) = systemctl_action(Action::Restart, TRADING_UNIT) {
                return fail(3, format!("重启失败:{error}"));
            }
            let (level, text) = apply::start_trading_status().await;
            emit(level, &text);
        }
        _ => return fail(2, USAGE),
    }
    Ok(())
}

const USAGE: &str = "用法:ops_apply apply-staged | rollback | show-config | service start|stop|restart(不接受其他参数)";

/// Prints the public env file and trading-config.json (no secrets: the
/// credential file is separate and never read here).
fn show_config(paths: &ApplyPaths) -> Result<(), Failure> {
    let public_env = std::fs::read_to_string(&paths.public_env)
        .map_err(|error| Failure(2, format!("读不到 {}:{error}", paths.public_env.display())))?;
    let mirror = ConfigMirror {
        public_env,
        trading_config: std::fs::read_to_string(&paths.trading_config).ok(),
    };
    let json = serde_json::to_string(&mirror)
        .map_err(|error| Failure(2, format!("序列化失败:{error}")))?;
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{CONFIG_LINE_TAG}\t{json}");
    let _ = out.flush();
    Ok(())
}

async fn run(args: &[String]) -> Result<(), Failure> {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    // Validate the fixed command line before touching anything.
    let command = match words.as_slice() {
        ["apply-staged"] | ["rollback"] | ["show-config"] => words[0],
        ["service", "start" | "stop" | "restart"] => "service",
        _ => return fail(2, USAGE),
    };
    if !is_root() {
        return fail(
            2,
            "ops_apply 需要以 root 运行(由 systemd 套接字激活或 root 直接执行)",
        );
    }
    let paths = ApplyPaths::from_env().map_err(|error| Failure(2, error))?;
    let state_dir = apply::path_from_env("POLYCOPY_OPS_STATE_DIR", "/var/lib/polycopy-engine-ops");
    match command {
        "apply-staged" => {
            let staging = apply::path_from_env(
                "POLYCOPY_OPS_STAGING_DIR",
                "/var/lib/polycopy-engine-web/staged",
            );
            apply_staged(&paths, &staging, &state_dir).await
        }
        "rollback" => rollback(&paths, &state_dir).await,
        "show-config" => show_config(&paths),
        _ => service(words[1], &state_dir).await,
    }
}

/// The longest command line accepted from the socket.
const MAX_COMMAND_BYTES: usize = 64;

/// `--stdin` (socket activation): one command line from stdin, e.g.
/// `apply-staged\n`. Anything longer, non-UTF-8 or with extra words is
/// refused like a bad command line.
fn read_command_line() -> Result<Vec<String>, Failure> {
    let mut buffer = Vec::new();
    std::io::stdin()
        .lock()
        .take(MAX_COMMAND_BYTES as u64 + 1)
        .read_until(b'\n', &mut buffer)
        .map_err(|error| Failure(2, format!("读取命令失败:{error}")))?;
    parse_command_line(&buffer)
}

fn parse_command_line(buffer: &[u8]) -> Result<Vec<String>, Failure> {
    if buffer.len() > MAX_COMMAND_BYTES {
        return fail(2, USAGE);
    }
    let text = std::str::from_utf8(buffer).map_err(|_| Failure(2, USAGE.to_owned()))?;
    Ok(text.split_whitespace().map(str::to_owned).collect())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // Socket activation passes the connection as stdin/stdout; the caller
    // cannot see the exit status, so it is also printed as a last line.
    let from_socket = args.as_slice() == ["--stdin"];
    let result = if from_socket {
        match read_command_line() {
            Ok(words) => run(&words).await,
            Err(failure) => Err(failure),
        }
    } else {
        run(&args).await
    };
    let code = match result {
        Ok(()) => 0,
        Err(Failure(code, message)) => {
            emit(Level::Error, &format!("✗ {message}"));
            code
        }
    };
    if from_socket {
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "exit\t{code}");
        let _ = out.flush();
    }
    ExitCode::from(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_the_fixed_command_lines_are_accepted() {
        for bad in [
            vec![],
            vec!["apply-staged", "/tmp/x"],
            vec!["service", "start", "other.service"],
            vec!["service", "enable"],
            vec!["rollback", "--force"],
            vec!["copy_config_apply"],
        ] {
            let args: Vec<String> = bad.iter().map(|s| s.to_string()).collect();
            match run(&args).await {
                Err(Failure(2, message)) => assert_eq!(message, USAGE, "{bad:?}"),
                _ => panic!("{bad:?} must be refused as usage"),
            }
        }
    }

    #[test]
    fn socket_command_lines_are_bounded() {
        assert_eq!(
            parse_command_line(b"apply-staged\n").ok().unwrap(),
            vec!["apply-staged"]
        );
        assert_eq!(
            parse_command_line(b"service restart\n").ok().unwrap(),
            vec!["service", "restart"]
        );
        assert!(parse_command_line(&[b'a'; MAX_COMMAND_BYTES + 1]).is_err());
        assert!(parse_command_line(&[0xff, 0xfe]).is_err());
    }

    #[test]
    fn untrusted_reads_refuse_links_and_oversize() {
        let dir = std::env::temp_dir().join(format!("ops-apply-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("draft.json");
        std::fs::write(&file, "{}").unwrap();
        assert_eq!(read_untrusted(&file, 10).unwrap(), "{}");
        assert!(read_untrusted(&file, 1).is_err());
        let link = dir.join("link.json");
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(&file, &link).unwrap();
        assert!(read_untrusted(&link, 10)
            .unwrap_err()
            .contains("不是普通文件"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
