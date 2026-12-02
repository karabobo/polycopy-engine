//! OPS-11 W2: login, configuration edit/preview/apply and trading-service
//! control. The panel computes the dry-run preview itself (read-only
//! database, scratch copy in its private /tmp); every change is executed by
//! the root `ops_apply` through `polycopy-engine-ops-apply.socket` with one
//! of its fixed command lines, which re-validates the staged draft.
//!
//! Protection for state-changing requests: a login token (from a systemd
//! credential), an in-memory session cookie (`HttpOnly`, `SameSite=Strict`),
//! a per-session CSRF token on every form, and an Origin /
//! `Sec-Fetch-Site` check on every non-GET request ([`same_origin_write`]).

use std::{
    collections::HashMap,
    io::Read as _,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    extract::{Path as UrlPath, State},
    http::{header, HeaderMap, HeaderValue, Method},
    response::{Html, IntoResponse, Redirect, Response},
    routing::get,
    Form, Router,
};
use chrono::Local;
use polycopy_engine::copytrading::ops::{
    apply,
    checks::Level,
    edit::write_atomically,
    roster::{self, RosterAction},
    staging::{ConfigMirror, StagedMeta, CONFIG_LINE_TAG, DRAFT_FILE, MAX_DRAFT_BYTES, META_FILE},
    stats::safety_state,
    web_config::{self, ConfigPage, Confirm, JobView, PreviewPage, RosterRow},
};
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

use super::{loopback_host, PageResult, Shared};

const SESSION_COOKIE: &str = "pc_session";
const SESSION_TTL: Duration = Duration::from_secs(8 * 3600);
const MIN_TOKEN_CHARS: usize = 16;

struct Session {
    expires: Instant,
    csrf: String,
    /// The last successfully dry-run draft, waiting for "apply".
    pending: Option<Pending>,
}

struct Pending {
    draft: String,
    base_export: String,
}

/// One `ops_apply` run.
struct Job {
    command: &'static str,
    started_at: String,
    lines: Vec<(Level, String)>,
    exit: Option<i32>,
}

pub(crate) struct Admin {
    token: Option<String>,
    socket: PathBuf,
    staging: PathBuf,
    sessions: Mutex<HashMap<String, Session>>,
    job: Arc<Mutex<Option<Job>>>,
}

impl Admin {
    pub(crate) fn from_env() -> Self {
        let token = std::env::var_os("POLYCOPY_WEB_PANEL_TOKEN_FILE")
            .and_then(|path| std::fs::read_to_string(path).ok())
            .map(|text| text.trim().to_owned())
            .filter(|token| token.chars().count() >= MIN_TOKEN_CHARS);
        Self {
            token,
            socket: apply::path_from_env(
                "POLYCOPY_OPS_APPLY_SOCKET",
                "/run/polycopy-engine-ops-apply.sock",
            ),
            staging: apply::path_from_env(
                "POLYCOPY_OPS_STAGING_DIR",
                "/var/lib/polycopy-engine-web/staged",
            ),
            sessions: Mutex::new(HashMap::new()),
            job: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) fn writes_enabled(&self) -> bool {
        self.token.is_some()
    }

    fn job_running(&self) -> bool {
        self.job
            .lock()
            .map(|job| job.as_ref().is_some_and(|j| j.exit.is_none()))
            .unwrap_or(true)
    }
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/login", get(login_form).post(login))
        .route("/logout", axum::routing::post(logout))
        .route("/config", get(config))
        .route("/config/preview", axum::routing::post(preview))
        .route("/config/roster", axum::routing::post(roster_action))
        .route("/config/apply", axum::routing::post(apply_draft))
        .route("/config/rollback", get(confirm_rollback).post(rollback))
        .route("/service/{action}", get(confirm_service).post(service))
        .route("/jobs", get(jobs))
}

/// `true` unless a state-changing request comes from another origin.
/// Browsers send `Origin` on POST and `Sec-Fetch-Site` on modern versions;
/// either one naming a different site is refused.
pub(crate) fn same_origin_write(method: &Method, headers: &HeaderMap) -> bool {
    if matches!(*method, Method::GET | Method::HEAD) {
        return true;
    }
    let value = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    if let Some(site) = value("sec-fetch-site") {
        if site != "same-origin" && site != "none" {
            return false;
        }
    }
    match value("origin") {
        None => true,
        Some(origin) => origin
            .strip_prefix("http://")
            .is_some_and(|host| loopback_host(host) && Some(host) == value("host")),
    }
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

fn random_hex() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .map_err(|error| format!("无法生成随机数:{error}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn session_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(name, _)| *name == SESSION_COOKIE)
        .map(|(_, value)| value.to_owned())
}

/// The session id and its CSRF token, when logged in.
fn current(state: &Shared, headers: &HeaderMap) -> Option<(String, String)> {
    let id = session_id(headers)?;
    let mut sessions = state.admin.sessions.lock().ok()?;
    match sessions.get(&id) {
        Some(session) if session.expires > Instant::now() => {
            let csrf = session.csrf.clone();
            Some((id, csrf))
        }
        Some(_) => {
            sessions.remove(&id);
            None
        }
        None => None,
    }
}

/// The session id after verifying a form's CSRF token.
fn authorized(state: &Shared, headers: &HeaderMap, csrf: &str) -> Option<String> {
    let (id, expected) = current(state, headers)?;
    constant_time_eq(&expected, csrf).then_some(id)
}

fn audit(session: &str, action: &str) {
    eprintln!(
        "web_panel audit: session={} action={action}",
        &session[..8.min(session.len())]
    );
}

fn to_login() -> Response {
    Redirect::to("/login").into_response()
}

fn page(html: String) -> PageResult {
    Ok(Html(html).into_response())
}

async fn login_form(State(state): State<Shared>) -> PageResult {
    page(web_config::login_page(None, state.admin.writes_enabled()))
}

#[derive(Deserialize)]
struct LoginForm {
    token: String,
}

async fn login(State(state): State<Shared>, Form(form): Form<LoginForm>) -> PageResult {
    let Some(token) = &state.admin.token else {
        return page(web_config::login_page(None, false));
    };
    if !constant_time_eq(token, form.token.trim()) {
        eprintln!("web_panel audit: login refused");
        tokio::time::sleep(Duration::from_secs(1)).await;
        return page(web_config::login_page(Some("口令不对"), true));
    }
    let id = random_hex()?;
    let csrf = random_hex()?;
    if let Ok(mut sessions) = state.admin.sessions.lock() {
        let now = Instant::now();
        sessions.retain(|_, s| s.expires > now);
        sessions.insert(
            id.clone(),
            Session {
                expires: now + SESSION_TTL,
                csrf,
                pending: None,
            },
        );
    }
    audit(&id, "login");
    let mut response = Redirect::to("/config").into_response();
    let cookie = format!("{SESSION_COOKIE}={id}; HttpOnly; SameSite=Strict; Path=/; Max-Age=28800");
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&cookie).map_err(|e| e.to_string())?,
    );
    Ok(response)
}

#[derive(Deserialize)]
struct CsrfForm {
    csrf: String,
}

async fn logout(
    State(state): State<Shared>,
    headers: HeaderMap,
    Form(form): Form<CsrfForm>,
) -> PageResult {
    if let Some(id) = authorized(&state, &headers, &form.csrf) {
        if let Ok(mut sessions) = state.admin.sessions.lock() {
            sessions.remove(&id);
        }
        audit(&id, "logout");
    }
    let mut response = Redirect::to("/").into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_static("pc_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0"),
    );
    Ok(response)
}

async fn safety_warnings(state: &Shared) -> Vec<String> {
    match safety_state(&state.pool).await {
        Ok(safety) => {
            let mut warnings = Vec::new();
            if let Some((reason, _)) = &safety.fuse {
                warnings.push(format!("保险丝已打开({reason}),交易服务启动后会立即退出。"));
            }
            if !safety.open_cases.is_empty() {
                warnings.push(format!(
                    "有 {} 个未处理的异常单,交易服务启动检查会失败。",
                    safety.open_cases.len()
                ));
            }
            warnings
        }
        Err(error) => vec![format!("读不到安全状态:{error}")],
    }
}

async fn config(State(state): State<Shared>, headers: HeaderMap) -> PageResult {
    if !state.admin.writes_enabled() {
        return page(web_config::login_page(None, false));
    }
    let Some((_, csrf)) = current(&state, &headers) else {
        return Ok(to_login());
    };
    let notice = match refresh_mirror(&state).await {
        Ok(()) => None,
        Err(error) => Some((
            Level::Warn,
            format!("无法刷新服务器上的配置文件,显示的显示名可能不是最新:{error}"),
        )),
    };
    let names = state.names();
    let (live, base_export) = apply::base_export(&state.pool, &names).await?;
    let work = roster::leader_work(&state.pool).await?;
    let rows: Vec<RosterRow> = live
        .leaders
        .iter()
        .map(|leader| {
            let w = work.get(&leader.id).cloned().unwrap_or_default();
            RosterRow {
                name: names
                    .get(&leader.label)
                    .cloned()
                    .unwrap_or_else(|| leader.label.clone()),
                label: leader.label.clone(),
                enabled: leader.enabled,
                archived: leader.archived,
                open_tokens: w.open_tokens,
                open_intents: w.open_intents,
                open_cases: w.open_cases,
            }
        })
        .collect();
    page(web_config::config_page(&ConfigPage {
        csrf: &csrf,
        base_export: &base_export,
        draft: &base_export,
        notice,
        safety_warning: !safety_warnings(&state).await.is_empty(),
        job_running: state.admin.job_running(),
        can_rollback: true,
        roster: &rows,
    }))
}

#[derive(Deserialize)]
struct RosterForm {
    csrf: String,
    base_export: String,
    label: String,
    action: String,
}

/// CONFIG-02 one-click roster actions: turn the configuration the page was
/// rendered from into a draft and dry-run it like any edit.
async fn roster_action(
    State(state): State<Shared>,
    headers: HeaderMap,
    Form(form): Form<RosterForm>,
) -> PageResult {
    let Some(id) = authorized(&state, &headers, &form.csrf) else {
        return Ok(to_login());
    };
    if form.action == "add" {
        return match roster::roster_add_template(&form.base_export) {
            Ok((draft, label)) => page(web_config::config_page(&ConfigPage {
                csrf: &form.csrf,
                base_export: &form.base_export,
                draft: &draft,
                notice: Some((
                    Level::Warn,
                    format!(
                        "已在名单末尾添加模板 {label}(停用状态,参数复制自第一个 leader)。\
                         请修改 label、display_name 和 addresses,确认参数后再试运行。"
                    ),
                )),
                safety_warning: false,
                job_running: state.admin.job_running(),
                can_rollback: false,
                roster: &[],
            })),
            Err(error) => {
                preview_with(
                    &state,
                    &id,
                    &form.csrf,
                    &form.base_export,
                    &form.base_export,
                    Some(error),
                )
                .await
            }
        };
    }
    let draft = RosterAction::from_key(&form.action)
        .ok_or_else(|| format!("不认识的操作 {}", form.action))
        .and_then(|action| roster::roster_edit(&form.base_export, &form.label, action));
    audit(
        &id,
        &format!("roster-preview {} {}", form.action, form.label),
    );
    match draft {
        Ok(draft) => preview_with(&state, &id, &form.csrf, &form.base_export, &draft, None).await,
        Err(error) => {
            preview_with(
                &state,
                &id,
                &form.csrf,
                &form.base_export,
                &form.base_export,
                Some(error),
            )
            .await
        }
    }
}

#[derive(Deserialize)]
struct PreviewForm {
    csrf: String,
    base_export: String,
    draft: String,
}

async fn preview(
    State(state): State<Shared>,
    headers: HeaderMap,
    Form(form): Form<PreviewForm>,
) -> PageResult {
    let Some(id) = authorized(&state, &headers, &form.csrf) else {
        return Ok(to_login());
    };
    preview_with(
        &state,
        &id,
        &form.csrf,
        &form.base_export,
        &form.draft,
        None,
    )
    .await
}

/// Dry-runs `draft` (unless `refused` already explains why not) and shows
/// the result; a passing draft becomes the session's pending apply.
async fn preview_with(
    state: &Shared,
    id: &str,
    csrf: &str,
    base_export: &str,
    draft: &str,
    refused: Option<String>,
) -> PageResult {
    let safety_warning = !safety_warnings(state).await.is_empty();
    let names = state.names();
    let (_, current) = apply::base_export(&state.pool, &names).await?;
    let result: Result<Vec<(Level, String)>, String> = if let Some(reason) = refused {
        Err(reason)
    } else if draft.len() as u64 > MAX_DRAFT_BYTES {
        Err(format!("内容超过 {MAX_DRAFT_BYTES} 字节"))
    } else if current != base_export {
        Err(
            "开始编辑之后配置已经被改过(可能是终端面板或另一个窗口)。请先复制你的改动,\
             点“放弃修改,重新载入”,在最新配置上重新修改。"
                .to_owned(),
        )
    } else {
        let env = state.env().unwrap_or_default();
        apply::prepare(
            &state.pool,
            draft.to_owned(),
            &names,
            &env,
            &std::env::temp_dir(),
        )
        .await
        .map(|prepared| apply::preview_lines(&prepared))
    };
    if let Ok(mut sessions) = state.admin.sessions.lock() {
        if let Some(session) = sessions.get_mut(id) {
            session.pending = result.is_ok().then(|| Pending {
                draft: draft.to_owned(),
                base_export: base_export.to_owned(),
            });
        }
    }
    page(web_config::preview_page(&PreviewPage {
        csrf,
        base_export,
        draft,
        result: result.as_deref().map_err(String::as_str),
        safety_warning,
    }))
}

fn stage(admin: &Admin, pending: &Pending, session: &str) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::create_dir_all(&admin.staging)
        .map_err(|error| format!("无法创建暂存目录 {}:{error}", admin.staging.display()))?;
    let _ = std::fs::set_permissions(&admin.staging, std::fs::Permissions::from_mode(0o700));
    let meta = StagedMeta {
        base_export: pending.base_export.clone(),
        requested_by: format!("web:{}", &session[..8.min(session.len())]),
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    let meta = serde_json::to_string(&meta).map_err(|error| error.to_string())?;
    write_atomically(&admin.staging.join(DRAFT_FILE), &pending.draft, 0o600)?;
    write_atomically(&admin.staging.join(META_FILE), &meta, 0o600)
}

async fn apply_draft(
    State(state): State<Shared>,
    headers: HeaderMap,
    Form(form): Form<CsrfForm>,
) -> PageResult {
    let Some(id) = authorized(&state, &headers, &form.csrf) else {
        return Ok(to_login());
    };
    let pending = state
        .admin
        .sessions
        .lock()
        .ok()
        .and_then(|mut sessions| sessions.get_mut(&id).and_then(|s| s.pending.take()));
    let Some(pending) = pending else {
        return Ok(Redirect::to("/config").into_response());
    };
    if state.admin.job_running() {
        return page(web_config::job_page(None));
    }
    stage(&state.admin, &pending, &id)?;
    audit(&id, "apply-staged");
    start_job(&state, "apply-staged");
    Ok(Redirect::to("/jobs").into_response())
}

async fn confirm_rollback(State(state): State<Shared>, headers: HeaderMap) -> PageResult {
    let Some((_, csrf)) = current(&state, &headers) else {
        return Ok(to_login());
    };
    page(web_config::confirm_page(Confirm::Rollback, &csrf, &[]))
}

async fn rollback(
    State(state): State<Shared>,
    headers: HeaderMap,
    Form(form): Form<CsrfForm>,
) -> PageResult {
    let Some(id) = authorized(&state, &headers, &form.csrf) else {
        return Ok(to_login());
    };
    if !state.admin.job_running() {
        audit(&id, "rollback");
        start_job(&state, Confirm::Rollback.command());
    }
    Ok(Redirect::to("/jobs").into_response())
}

async fn confirm_service(
    State(state): State<Shared>,
    headers: HeaderMap,
    UrlPath(action): UrlPath<String>,
) -> PageResult {
    let Some((_, csrf)) = current(&state, &headers) else {
        return Ok(to_login());
    };
    let Some(confirm) = Confirm::from_service_action(&action) else {
        return Ok(Redirect::to("/config").into_response());
    };
    let warnings = if confirm == Confirm::Stop {
        Vec::new()
    } else {
        safety_warnings(&state).await
    };
    page(web_config::confirm_page(confirm, &csrf, &warnings))
}

async fn service(
    State(state): State<Shared>,
    headers: HeaderMap,
    UrlPath(action): UrlPath<String>,
    Form(form): Form<CsrfForm>,
) -> PageResult {
    let Some(id) = authorized(&state, &headers, &form.csrf) else {
        return Ok(to_login());
    };
    let Some(confirm) = Confirm::from_service_action(&action) else {
        return Ok(Redirect::to("/config").into_response());
    };
    if !state.admin.job_running() {
        audit(&id, confirm.command());
        start_job(&state, confirm.command());
    }
    Ok(Redirect::to("/jobs").into_response())
}

async fn jobs(State(state): State<Shared>, headers: HeaderMap) -> PageResult {
    let csrf = current(&state, &headers).map(|(_, csrf)| csrf);
    let guard = state.admin.job.lock().map_err(|e| e.to_string())?;
    let view = guard.as_ref().map(|job| JobView {
        command: job.command,
        started_at: &job.started_at,
        lines: &job.lines,
        exit: job.exit,
        csrf: csrf.as_deref(),
    });
    page(web_config::job_page(view.as_ref()))
}

// ---- talking to ops_apply ---------------------------------------------

/// One parsed output line of `ops_apply`.
#[derive(Debug, PartialEq, Eq)]
enum OutputLine {
    Step(Level, String),
    Exit(i32),
    Config(ConfigMirror),
    Other(String),
}

fn parse_line(line: &str) -> OutputLine {
    let Some((tag, rest)) = line.split_once('\t') else {
        return OutputLine::Other(line.to_owned());
    };
    match tag {
        "ok" => OutputLine::Step(Level::Ok, rest.to_owned()),
        "warn" => OutputLine::Step(Level::Warn, rest.to_owned()),
        "error" => OutputLine::Step(Level::Error, rest.to_owned()),
        "exit" => rest
            .trim()
            .parse()
            .map(OutputLine::Exit)
            .unwrap_or_else(|_| OutputLine::Other(line.to_owned())),
        tag if tag == CONFIG_LINE_TAG => serde_json::from_str(rest)
            .map(OutputLine::Config)
            .unwrap_or_else(|_| OutputLine::Other("配置内容无法解析".to_owned())),
        _ => OutputLine::Other(line.to_owned()),
    }
}

/// `show-config` only reads two files.
const SHOW_CONFIG_TIMEOUT: Duration = Duration::from_secs(15);
/// Matches the ops-apply@ unit's `RuntimeMaxSec`; an apply normally takes
/// well under a minute.
const JOB_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Sends one fixed command line and hands every output line to `on_line`.
/// Returns the exit code `ops_apply` reported.
async fn call(
    socket: &std::path::Path,
    command: &str,
    limit: Duration,
    on_line: impl FnMut(OutputLine),
) -> Result<i32, String> {
    tokio::time::timeout(limit, call_unbounded(socket, command, on_line))
        .await
        .unwrap_or_else(|_| {
            Err(format!(
                "{} 秒内没有完成,网页不再等待(操作可能仍在服务器上进行,请查看 journalctl -u 'polycopy-engine-ops-apply@*')",
                limit.as_secs()
            ))
        })
}

async fn call_unbounded(
    socket: &std::path::Path,
    command: &str,
    mut on_line: impl FnMut(OutputLine),
) -> Result<i32, String> {
    let mut stream = tokio::net::UnixStream::connect(socket)
        .await
        .map_err(|error| {
            format!(
                "无法连接 {}:{error}(polycopy-engine-ops-apply.socket 是否已启动?)",
                socket.display()
            )
        })?;
    stream
        .write_all(format!("{command}\n").as_bytes())
        .await
        .map_err(|error| format!("发送命令失败:{error}"))?;
    let mut lines = BufReader::new(stream).lines();
    let mut exit = None;
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|error| format!("读取进度失败:{error}"))?
    {
        match parse_line(&line) {
            OutputLine::Exit(code) => exit = Some(code),
            other => on_line(other),
        }
    }
    exit.ok_or_else(|| "ops_apply 没有报告结果就断开了".to_owned())
}

/// Refreshes the panel's copy of the public env file and trading-config.json.
async fn refresh_mirror(state: &Shared) -> Result<(), String> {
    let mut mirror = None;
    let mut errors = Vec::new();
    let code = call(
        &state.admin.socket,
        "show-config",
        SHOW_CONFIG_TIMEOUT,
        |line| match line {
            OutputLine::Config(found) => mirror = Some(found),
            OutputLine::Step(Level::Error, text) => errors.push(text),
            _ => {}
        },
    )
    .await?;
    match (code, mirror) {
        (0, Some(mirror)) => {
            if let Ok(mut current) = state.mirror.write() {
                *current = mirror;
            }
            Ok(())
        }
        _ => Err(errors.join(";")),
    }
}

/// Runs `command` in the background, independent of the browser request,
/// so closing the page never interrupts an apply.
fn start_job(state: &Shared, command: &'static str) {
    if let Ok(mut job) = state.admin.job.lock() {
        *job = Some(Job {
            command,
            started_at: Local::now().format("%m-%d %H:%M:%S").to_string(),
            lines: Vec::new(),
            exit: None,
        });
    }
    let state = state.clone();
    tokio::spawn(async move {
        let job = state.admin.job.clone();
        let push = |level: Level, text: String| {
            if let Ok(mut job) = job.lock() {
                if let Some(job) = job.as_mut() {
                    job.lines.push((level, text));
                }
            }
        };
        let result = call(
            &state.admin.socket,
            command,
            JOB_TIMEOUT,
            |line| match line {
                OutputLine::Step(level, text) => push(level, text),
                OutputLine::Other(text) => push(Level::Warn, text),
                OutputLine::Config(_) | OutputLine::Exit(_) => {}
            },
        )
        .await;
        let code = match result {
            Ok(code) => code,
            Err(error) => {
                push(Level::Error, format!("✗ {error}"));
                -1
            }
        };
        if matches!(command, "apply-staged" | "rollback") {
            if let Err(error) = refresh_mirror(&state).await {
                push(
                    Level::Warn,
                    format!("配置文件副本没有刷新(重启网页面板也会刷新):{error}"),
                );
            }
        }
        eprintln!("web_panel audit: job={command} exit={code}");
        if let Ok(mut guard) = job.lock() {
            if let Some(current) = guard.as_mut() {
                current.exit = Some(code);
            }
        };
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.insert(*name, HeaderValue::from_str(value).unwrap());
        }
        map
    }

    #[test]
    fn cross_origin_writes_are_refused() {
        let post = Method::POST;
        assert!(same_origin_write(
            &Method::GET,
            &headers(&[("origin", "http://evil.example")])
        ));
        assert!(same_origin_write(
            &post,
            &headers(&[
                ("host", "127.0.0.1:8787"),
                ("origin", "http://127.0.0.1:8787")
            ])
        ));
        assert!(!same_origin_write(
            &post,
            &headers(&[
                ("host", "127.0.0.1:8787"),
                ("origin", "http://evil.example")
            ])
        ));
        assert!(!same_origin_write(
            &post,
            &headers(&[
                ("host", "127.0.0.1:8787"),
                ("origin", "http://localhost:9999")
            ])
        ));
        assert!(!same_origin_write(
            &post,
            &headers(&[("host", "127.0.0.1:8787"), ("sec-fetch-site", "cross-site")])
        ));
        assert!(same_origin_write(
            &post,
            &headers(&[
                ("host", "127.0.0.1:8787"),
                ("sec-fetch-site", "same-origin")
            ])
        ));
    }

    #[test]
    fn session_cookie_is_found_among_others() {
        let map = headers(&[("cookie", "a=1; pc_session=abc; b=2")]);
        assert_eq!(session_id(&map).as_deref(), Some("abc"));
        assert_eq!(session_id(&HeaderMap::new()), None);
    }

    #[test]
    fn constant_time_compare() {
        assert!(constant_time_eq("abc", "abc"));
        assert!(!constant_time_eq("abc", "abd"));
        assert!(!constant_time_eq("abc", "abcd"));
    }

    #[test]
    fn output_lines_parse() {
        assert_eq!(
            parse_line("ok\t✓ 已写入"),
            OutputLine::Step(Level::Ok, "✓ 已写入".to_owned())
        );
        assert_eq!(parse_line("exit\t4"), OutputLine::Exit(4));
        assert_eq!(
            parse_line("config\t{\"public_env\":\"A=1\",\"trading_config\":null}"),
            OutputLine::Config(ConfigMirror {
                public_env: "A=1".to_owned(),
                trading_config: None
            })
        );
        assert!(matches!(parse_line("garbage"), OutputLine::Other(_)));
    }

    #[tokio::test]
    async fn call_reads_progress_and_exit_from_the_socket() {
        let dir = std::env::temp_dir().join(format!("web-admin-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("s.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut command = String::new();
            BufReader::new(read).read_line(&mut command).await.unwrap();
            assert_eq!(command, "service stop\n");
            write
                .write_all(b"warn\t\xe2\x80\xa6 stopping\nok\tdone\nexit\t0\n")
                .await
                .unwrap();
        });
        let mut seen = Vec::new();
        let code = call(&path, "service stop", JOB_TIMEOUT, |line| seen.push(line))
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(code, 0);
        assert_eq!(seen.len(), 2);
        assert!(
            call(&dir.join("missing.sock"), "rollback", JOB_TIMEOUT, |_| {})
                .await
                .unwrap_err()
                .contains("ops-apply.socket")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
