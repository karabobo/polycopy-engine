//! Web panel (OPS-11): the operator panel's ledger views in a browser (W1)
//! and, after login, configuration changes and trading-service control
//! through `ops_apply` (W2, see the `admin` module).
//!
//! ```sh
//! # on the server (systemd unit runs it as a non-root user)
//! web_panel
//! # on the operator's machine
//! ssh -N -L 8787:127.0.0.1:8787 <host>   # then open http://127.0.0.1:8787
//! ```
//!
//! Safety boundary: the database is opened read-only and the engine lock is
//! never taken; the server binds loopback only and refuses non-loopback
//! `Host` headers (DNS rebinding); pages carry no scripts. Nothing here
//! prepares, signs, submits or cancels an order. Configuration writes and
//! service control are only requested from the root `ops_apply` through its
//! systemd socket, with its fixed command lines.
//!
//! Environment:
//! - `POLYCOPY_OPS_PUBLIC_ENV` (default `/etc/polycopy-engine/persistent-public.env`):
//!   source of `POLYCOPY_DB_PATH`, and input to the consistency checks.
//! - `POLYCOPY_OPS_TRADING_CONFIG` (default `/etc/polycopy-engine/trading-config.json`):
//!   leader display names only; unreadable means labels are shown.
//! - `POLYCOPY_WEB_PANEL_ADDR` (default `127.0.0.1:8787`): must be loopback.
//! - `POLYCOPY_WEB_PANEL_TOKEN_FILE`: login token (16+ characters); missing
//!   or short means configuration changes are disabled.
//! - `POLYCOPY_OPS_APPLY_SOCKET` (default `/run/polycopy-engine-ops-apply.sock`)
//! - `POLYCOPY_OPS_STAGING_DIR` (default `/var/lib/polycopy-engine-web/staged`)

#[path = "web_panel/admin.rs"]
mod admin;

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, RwLock},
};

use axum::{
    extract::{Path as UrlPath, Query, Request, State},
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Redirect, Response},
    routing::get,
    Router,
};
use chrono::{Duration, Utc};
use polycopy_engine::copytrading::{
    open_read_only,
    ops::{
        checks::consistency_checks,
        env_file::EnvFile,
        live_config::{display_names_from_json, load_live_config, LiveConfig},
        services::{systemctl_show, UNITS},
        staging::ConfigMirror,
        stats::{account_budget, outcomes_last_24h, safety_state},
        tracking::{self, ChainFilter},
        web,
    },
};
use serde::Deserialize;
use sqlx::SqlitePool;

const CHAIN_PAGE_SIZE: u32 = 50;

pub(crate) struct AppState {
    pub(crate) pool: SqlitePool,
    /// The public env file and trading-config.json as last seen: the
    /// service's start-time copies, refreshed through `ops_apply show-config`.
    pub(crate) mirror: RwLock<ConfigMirror>,
    pub(crate) admin: admin::Admin,
}

pub(crate) type Shared = Arc<AppState>;

impl AppState {
    pub(crate) fn names(&self) -> BTreeMap<String, String> {
        self.mirror
            .read()
            .ok()
            .and_then(|m| m.trading_config.as_deref().map(display_names_from_json))
            .unwrap_or_default()
    }

    pub(crate) fn env(&self) -> Option<EnvFile> {
        self.mirror
            .read()
            .ok()
            .map(|m| EnvFile::parse(&m.public_env))
    }
}

fn path_from_env(key: &str, default: &str) -> PathBuf {
    std::env::var_os(key)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(default))
}

/// A page-level failure: logged on the server, shown escaped to the browser.
pub(crate) struct PageError(String);

impl<E: std::fmt::Display> From<E> for PageError {
    fn from(error: E) -> Self {
        PageError(error.to_string())
    }
}

impl IntoResponse for PageError {
    fn into_response(self) -> Response {
        eprintln!("web_panel: {}", self.0);
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Html(web::error_page(&self.0)),
        )
            .into_response()
    }
}

pub(crate) type PageResult = Result<Response, PageError>;

fn not_found(what: &str) -> Response {
    (StatusCode::NOT_FOUND, Html(web::not_found_page(what))).into_response()
}

async fn overview(State(state): State<Shared>) -> PageResult {
    let now = Utc::now();
    let services = tokio::task::spawn_blocking(|| {
        UNITS
            .iter()
            .map(|unit| (*unit, systemctl_show(unit.unit)))
            .collect::<Vec<_>>()
    })
    .await?;
    let live: LiveConfig = load_live_config(&state.pool).await?;
    let budget = match &live.runtime {
        Some(runtime) => Some(account_budget(&state.pool, runtime, now).await),
        None => None,
    };
    let names = state.names();
    let env = state.env();
    // The web user cannot read the credentials file; `None` = not checked.
    let checks = consistency_checks(&live, env.as_ref(), None, &names);
    let page = web::Overview {
        now,
        services,
        safety: safety_state(&state.pool).await?,
        budget,
        outcomes: outcomes_last_24h(&state.pool, now).await?,
        checks,
        leaders: tracking::leader_rows(&state.pool, now).await?,
        names,
    };
    Ok(Html(web::overview_page(&page)).into_response())
}

async fn leaders(State(state): State<Shared>) -> PageResult {
    let rows = tracking::leader_rows(&state.pool, Utc::now()).await?;
    Ok(Html(web::leaders_page(&rows, &state.names())).into_response())
}

#[derive(Deserialize)]
struct ChainQuery {
    filter: Option<String>,
    before: Option<i64>,
}

async fn leader(
    State(state): State<Shared>,
    UrlPath(id): UrlPath<i64>,
    Query(query): Query<ChainQuery>,
) -> PageResult {
    let now = Utc::now();
    let rows = tracking::leader_rows(&state.pool, now).await?;
    let Some(row) = rows.iter().find(|r| r.id == id) else {
        return Ok(not_found(&format!("没有 id 为 {id} 的 leader")));
    };
    let filter = query
        .filter
        .as_deref()
        .and_then(ChainFilter::from_key)
        .unwrap_or_default();
    let live = load_live_config(&state.pool).await?;
    let chain =
        tracking::leader_chain(&state.pool, id, filter, query.before, CHAIN_PAGE_SIZE).await?;
    let reasons = tracking::rejection_breakdown(&state.pool, id, now - Duration::days(7)).await?;
    let positions = tracking::positions(&state.pool, Some(id)).await?;
    let names = state.names();
    let page = web::leader_page(&web::LeaderDetail {
        row,
        live: live.leaders.iter().find(|l| l.id == id),
        names: &names,
        filter,
        chain: &chain,
        reasons: &reasons,
        positions: &positions,
    });
    Ok(Html(page).into_response())
}

async fn positions(State(state): State<Shared>) -> PageResult {
    let rows = tracking::positions(&state.pool, None).await?;
    let live = load_live_config(&state.pool).await?;
    let labels: BTreeMap<i64, String> = live
        .leaders
        .iter()
        .map(|l| (l.id, l.label.clone()))
        .collect();
    Ok(Html(web::positions_page(&rows, &labels, &state.names())).into_response())
}

#[derive(Deserialize)]
struct TraceQuery {
    intent: Option<String>,
    attempt: Option<String>,
}

fn parse_id(value: Option<&str>) -> Option<Result<i64, ()>> {
    let value = value?.trim();
    if value.is_empty() {
        return None;
    }
    Some(value.trim_start_matches('#').parse().map_err(|_| ()))
}

async fn trace(State(state): State<Shared>, Query(query): Query<TraceQuery>) -> PageResult {
    match (
        parse_id(query.intent.as_deref()),
        parse_id(query.attempt.as_deref()),
    ) {
        (Some(Ok(id)), _) => Ok(Redirect::to(&format!("/intents/{id}")).into_response()),
        (None, Some(Ok(attempt))) => {
            match tracking::intent_of_attempt(&state.pool, attempt).await? {
                Some(intent) => Ok(Redirect::to(&format!("/intents/{intent}")).into_response()),
                None => Ok(Html(web::trace_form_page(Some(&format!(
                    "没有 id 为 {attempt} 的下单尝试"
                ))))
                .into_response()),
            }
        }
        (Some(Err(())), _) | (_, Some(Err(()))) => {
            Ok(Html(web::trace_form_page(Some("请输入数字 ID"))).into_response())
        }
        (None, None) => Ok(Html(web::trace_form_page(None)).into_response()),
    }
}

async fn intent(State(state): State<Shared>, UrlPath(id): UrlPath<i64>) -> PageResult {
    let Some(trace) = tracking::intent_trace(&state.pool, id).await? else {
        return Ok(not_found(&format!("没有 id 为 {id} 的意图")));
    };
    let live = load_live_config(&state.pool).await?;
    let label = live
        .leader_label(trace.event.leader_id)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("leader-{}", trace.event.leader_id));
    Ok(Html(web::intent_page(&trace, &label, &state.names())).into_response())
}

async fn healthz(State(state): State<Shared>) -> PageResult {
    sqlx::query_scalar::<_, i64>("SELECT 1")
        .fetch_one(&state.pool)
        .await?;
    Ok("ok".into_response())
}

/// `true` when the request's `Host` names a loopback address.
pub(crate) fn loopback_host(host: &str) -> bool {
    let name = match host.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or_default(),
        None => host.split(':').next().unwrap_or_default(),
    };
    matches!(name, "127.0.0.1" | "localhost" | "::1")
}

/// Rejects non-loopback `Host` headers and adds no-cache, no-framing and a
/// script-free content security policy to every response.
async fn guard(request: Request, next: Next) -> Response {
    let host_ok = request
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .is_some_and(loopback_host);
    if !host_ok {
        return (StatusCode::MISDIRECTED_REQUEST, "loopback only").into_response();
    }
    if !admin::same_origin_write(request.method(), request.headers()) {
        return (StatusCode::FORBIDDEN, "cross-origin request refused").into_response();
    }
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    for (name, value) in [
        (
            header::CONTENT_SECURITY_POLICY,
            "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'",
        ),
        (header::X_FRAME_OPTIONS, "DENY"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::CACHE_CONTROL, "no-store"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    response
}

fn router(state: Shared) -> Router {
    Router::new()
        .route("/", get(overview))
        .route("/leaders", get(leaders))
        .route("/leaders/{id}", get(leader))
        .route("/positions", get(positions))
        .route("/trace", get(trace))
        .route("/intents/{id}", get(intent))
        .route("/healthz", get(healthz))
        .merge(admin::routes())
        .layer(middleware::from_fn(guard))
        .with_state(state)
}

async fn run() -> Result<(), String> {
    let addr: SocketAddr = std::env::var("POLYCOPY_WEB_PANEL_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8787".to_owned())
        .parse()
        .map_err(|error| format!("POLYCOPY_WEB_PANEL_ADDR 无效:{error}"))?;
    if !addr.ip().is_loopback() {
        return Err(format!(
            "只允许监听本机地址(127.0.0.1 或 ::1),收到 {addr};请用 SSH 隧道访问"
        ));
    }
    let public_env = path_from_env(
        "POLYCOPY_OPS_PUBLIC_ENV",
        "/etc/polycopy-engine/persistent-public.env",
    );
    let public_env_text = std::fs::read_to_string(&public_env)
        .map_err(|error| format!("读不到 {}:{error}", public_env.display()))?;
    let env = EnvFile::parse(&public_env_text);
    let db_path = env
        .get("POLYCOPY_DB_PATH")
        .map(PathBuf::from)
        .ok_or_else(|| format!("{} 里没有 POLYCOPY_DB_PATH", public_env.display()))?;
    let pool = open_read_only(&db_path)
        .await
        .map_err(|error| format!("无法只读打开数据库 {}:{error}", db_path.display()))?;
    let trading_config = std::fs::read_to_string(path_from_env(
        "POLYCOPY_OPS_TRADING_CONFIG",
        "/etc/polycopy-engine/trading-config.json",
    ))
    .ok();
    let admin = admin::Admin::from_env();
    eprintln!(
        "web_panel: 配置修改{}",
        if admin.writes_enabled() {
            "已启用(需登录)"
        } else {
            "未启用(没有有效的网页口令),只读"
        }
    );
    let state = Arc::new(AppState {
        pool,
        mirror: RwLock::new(ConfigMirror {
            public_env: public_env_text,
            trading_config,
        }),
        admin,
    });
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|error| format!("无法监听 {addr}:{error}"))?;
    eprintln!("web_panel: 面板监听 http://{addr}");
    axum::serve(listener, router(state))
        .await
        .map_err(|error| error.to_string())
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("web_panel: {error}");
        std::process::exit(2);
    }
}

#[cfg(test)]
mod tests {
    use super::loopback_host;

    #[test]
    fn only_loopback_hosts_pass() {
        for ok in [
            "127.0.0.1:8787",
            "localhost:8787",
            "localhost",
            "[::1]:8787",
        ] {
            assert!(loopback_host(ok), "{ok}");
        }
        for bad in [
            "evil.example:8787",
            "127.0.0.1.evil.example",
            "10.0.0.1",
            "",
        ] {
            assert!(!loopback_host(bad), "{bad}");
        }
    }
}
