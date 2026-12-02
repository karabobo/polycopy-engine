//! HTML pages of the read-only web panel (OPS-11 W1).
//!
//! Pure functions from already-loaded data to HTML strings, so every page is
//! unit-tested without a server. The `web_panel` binary only loads data and
//! serves these strings. Every dynamic value goes through [`esc`]. Pages
//! contain no scripts and no forms that change anything; the only form is the
//! GET lookup on the trace page.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use chrono::{DateTime, Utc};

use super::{
    checks::{Check, Level},
    labels::{ledger_time, short_address, strategy_summary},
    live_config::LiveLeader,
    services::{describe, ServiceStatus, Unit},
    stats::{case_type_zh, AccountBudget, OutcomeCounts, SafetyState},
    tracking::{
        AttemptRow, ChainFilter, ChainPage, EventRow, IntentRow, IntentTrace, LeaderRow,
        PositionRow, ReasonCount,
    },
};

/// HTML-escapes text for element content and quoted attribute values.
pub fn esc(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

fn opt(value: &Option<String>) -> String {
    value.as_deref().map(esc).unwrap_or_else(|| "—".to_owned())
}

fn time(value: &str) -> String {
    esc(&ledger_time(value))
}

fn opt_time(value: &Option<String>) -> String {
    value.as_deref().map(time).unwrap_or_else(|| "—".to_owned())
}

/// Milliseconds from `from` to `to`, both RFC 3339, as a short label.
pub fn gap(from: &str, to: Option<&str>) -> String {
    let parse = |s: &str| DateTime::parse_from_rfc3339(s).ok();
    match (parse(from), to.and_then(parse)) {
        (Some(a), Some(b)) => {
            let ms = (b - a).num_milliseconds();
            if ms.abs() < 10_000 {
                format!("{ms} ms")
            } else {
                format!("{:.1} s", ms as f64 / 1000.0)
            }
        }
        _ => "—".to_owned(),
    }
}

fn level_class(level: Level) -> &'static str {
    match level {
        Level::Ok => "ok",
        Level::Warn => "warn",
        Level::Error => "err",
    }
}

pub fn intent_status_zh(status: &str) -> &str {
    match status {
        "pending" => "待执行",
        "in_progress" => "执行中",
        "partially_filled" => "部分成交",
        "completed" => "已成交",
        "rejected" => "未跟单",
        "cancelled" => "已取消",
        "needs_reconcile" => "待对账",
        "dead_letter" => "无法处理",
        other => other,
    }
}

fn intent_status_class(status: &str) -> &'static str {
    match status {
        "completed" | "partially_filled" => "ok",
        "needs_reconcile" | "dead_letter" => "err",
        "pending" | "in_progress" => "info",
        _ => "muted",
    }
}

pub fn attempt_status_zh(status: &str) -> &str {
    match status {
        "prepared" => "已签名待提交",
        "submitting" => "提交中",
        "uncertain" => "结果不确定",
        "accepted" => "已受理",
        "rejected" => "被交易所拒绝",
        "finalized" => "已结束",
        "error" => "出错",
        other => other,
    }
}

fn side_zh(side: &str) -> &str {
    match side {
        "BUY" => "买入",
        "SELL" => "卖出",
        other => other,
    }
}

/// Leader's display name when configured, otherwise its label.
pub fn leader_name(names: &BTreeMap<String, String>, label: &str) -> String {
    names
        .get(label)
        .cloned()
        .unwrap_or_else(|| label.to_owned())
}

fn names_differ(names: &BTreeMap<String, String>, label: &str) -> bool {
    names.get(label).is_some_and(|name| name != label)
}

/// The label under a display name, only when the two differ.
fn label_note(names: &BTreeMap<String, String>, label: &str) -> String {
    if names_differ(names, label) {
        format!("<br><span class=\"muted\">{}</span>", esc(label))
    } else {
        String::new()
    }
}

const STYLE: &str = r#"
:root{--bg:#f7f7f5;--fg:#1d1d1b;--muted:#6b6b66;--card:#fff;--line:#e3e2dc;
--ok:#1f7a3a;--warn:#9a6700;--err:#b42318;--info:#1d5fa8;--chip:#efeee9}
@media (prefers-color-scheme:dark){:root{--bg:#161615;--fg:#ecebe6;--muted:#9c9b94;
--card:#1f1f1d;--line:#33332f;--ok:#5cc27c;--warn:#e0b04a;--err:#f07a6e;--info:#7fb2ef;--chip:#2a2a27}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.5 -apple-system,"PingFang SC","Noto Sans CJK SC",sans-serif}
header{display:flex;flex-wrap:wrap;gap:16px;align-items:center;padding:12px 16px;border-bottom:1px solid var(--line);background:var(--card)}
header b{font-size:15px}
nav a{margin-right:14px;color:var(--muted);text-decoration:none}
nav a.on{color:var(--fg);font-weight:600}
main{max-width:1200px;margin:0 auto;padding:16px}
section{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:14px 16px;margin-bottom:16px}
h1{font-size:18px;margin:0 0 12px}h2{font-size:15px;margin:0 0 10px}
table{width:100%;border-collapse:collapse}
th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);vertical-align:top}
th{color:var(--muted);font-weight:500;white-space:nowrap}
td.num{font-variant-numeric:tabular-nums}
.scroll{overflow-x:auto}
.ok{color:var(--ok)}.warn{color:var(--warn)}.err{color:var(--err)}.info{color:var(--info)}.muted{color:var(--muted)}
.chip{display:inline-block;padding:1px 8px;border-radius:10px;background:var(--chip);margin-right:6px;color:var(--fg);text-decoration:none}
.chip.on{outline:2px solid var(--info)}
.kpis{display:flex;flex-wrap:wrap;gap:12px}
.kpi{flex:1 1 140px;border:1px solid var(--line);border-radius:6px;padding:8px 10px}
.kpi span{display:block;color:var(--muted);font-size:12px}.kpi b{font-size:18px}
.event{border-top:1px solid var(--line);padding:10px 0}
.event:first-child{border-top:0}
.sub{margin:6px 0 0 18px;padding-left:10px;border-left:2px solid var(--line)}
code,pre{font-family:ui-monospace,Menlo,monospace;font-size:12px}
pre{white-space:pre-wrap;word-break:break-all;background:var(--chip);padding:8px;border-radius:6px}
textarea{width:100%;min-height:420px;font:12px/1.45 ui-monospace,Menlo,monospace;padding:8px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--fg)}
form.inline{display:inline}
.actions{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}
button.primary{background:var(--info);color:#fff;border:0;border-radius:4px}
button.danger{background:var(--err);color:#fff;border:0;border-radius:4px}
.log{font-family:ui-monospace,Menlo,monospace;font-size:12px;white-space:pre-wrap}
input{font:inherit;padding:4px 6px;border:1px solid var(--line);border-radius:4px;background:var(--card);color:var(--fg);width:120px}
button{font:inherit;padding:4px 10px}
"#;

/// Navigation targets, in header order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Nav {
    Overview,
    Leaders,
    Positions,
    Trace,
    Config,
}

/// The common page shell. `refresh_seconds` adds a meta refresh.
pub fn layout(title: &str, nav: Nav, refresh_seconds: Option<u32>, body: &str) -> String {
    let link = |target: Nav, href: &str, text: &str| {
        let class = if target == nav { " class=\"on\"" } else { "" };
        format!("<a href=\"{href}\"{class}>{text}</a>")
    };
    let refresh = refresh_seconds
        .map(|s| format!("<meta http-equiv=\"refresh\" content=\"{s}\">"))
        .unwrap_or_default();
    format!(
        "<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">{refresh}\
         <title>{title} · 跟单面板</title><style>{STYLE}</style></head><body>\
         <header><b>跟单面板</b><nav>{}{}{}{}{}</nav></header>\
         <main>{body}</main></body></html>",
        link(Nav::Overview, "/", "总览"),
        link(Nav::Leaders, "/leaders", "Leader"),
        link(Nav::Positions, "/positions", "持仓"),
        link(Nav::Trace, "/trace", "追溯"),
        link(Nav::Config, "/config", "配置"),
        title = esc(title),
    )
}

pub fn error_page(message: &str) -> String {
    layout(
        "出错",
        Nav::Overview,
        None,
        &format!(
            "<section><h1 class=\"err\">读取失败</h1><p>{}</p></section>",
            esc(message)
        ),
    )
}

pub fn not_found_page(what: &str) -> String {
    layout(
        "未找到",
        Nav::Overview,
        None,
        &format!("<section><h1>未找到</h1><p>{}</p></section>", esc(what)),
    )
}

/// Everything the overview shows, loaded by the binary.
pub struct Overview {
    pub now: DateTime<Utc>,
    pub services: Vec<(Unit, Result<ServiceStatus, String>)>,
    pub safety: SafetyState,
    pub budget: Option<Result<AccountBudget, String>>,
    pub outcomes: OutcomeCounts,
    pub checks: Vec<Check>,
    pub leaders: Vec<LeaderRow>,
    pub names: BTreeMap<String, String>,
}

fn leaders_table(leaders: &[LeaderRow], names: &BTreeMap<String, String>) -> String {
    let mut rows = String::new();
    for l in leaders {
        let state = if l.enabled {
            "<span class=\"ok\">跟随中</span>"
        } else {
            "<span class=\"muted\">已停用</span>"
        };
        let _ = write!(
            rows,
            "<tr><td><a href=\"/leaders/{id}\">{name}</a>{label}</td>\
             <td>{state}</td><td>{last}</td>\
             <td class=\"num\">{de} / {di}</td><td class=\"num ok\">{df}</td><td class=\"num\">{dr}</td>\
             <td class=\"num\">{dc}</td><td class=\"num\">{do_}</td>\
             <td class=\"num\">{we} / {wf}</td><td class=\"num\">{tok}</td></tr>",
            id = l.id,
            name = esc(&leader_name(names, &l.label)),
            label = label_note(names, &l.label),
            last = opt_time(&l.last_event_at),
            de = l.day.events,
            di = l.day.intents,
            df = l.day.filled,
            dr = l.day.rejected,
            dc = l.day.cancelled,
            do_ = l.day.open,
            we = l.week.events,
            wf = l.week.filled,
            tok = l.open_tokens,
        );
    }
    if leaders.is_empty() {
        rows.push_str("<tr><td colspan=\"10\" class=\"muted\">没有配置 leader</td></tr>");
    }
    format!(
        "<div class=\"scroll\"><table><tr><th>Leader</th><th>状态</th><th>最近信号</th>\
         <th>24h 信号/意图</th><th>成交</th><th>未跟单</th><th>取消</th><th>未决</th>\
         <th>7 天 信号/成交</th><th>持仓代币</th></tr>{rows}</table></div>"
    )
}

pub fn overview_page(o: &Overview) -> String {
    let mut body = String::new();

    body.push_str("<section><h1>服务</h1><table><tr><th>服务</th><th>状态</th><th>启动时间</th><th>版本</th></tr>");
    for (unit, status) in &o.services {
        match status {
            Ok(status) => {
                let (level, text) = describe(status);
                let _ = write!(
                    body,
                    "<tr><td>{}</td><td class=\"{}\">{}</td><td>{}</td><td><code>{}</code></td></tr>",
                    esc(unit.name),
                    level_class(level),
                    esc(&text),
                    opt(&status.since),
                    opt(&status.release),
                );
            }
            Err(error) => {
                let _ = write!(
                    body,
                    "<tr><td>{}</td><td class=\"warn\" colspan=\"3\">读不到状态:{}</td></tr>",
                    esc(unit.name),
                    esc(error)
                );
            }
        }
    }
    body.push_str("</table></section>");

    body.push_str("<section><h1>安全状态</h1><div class=\"kpis\">");
    match &o.safety.fuse {
        Some((reason, at)) => {
            let _ = write!(
                body,
                "<div class=\"kpi\"><span>保险丝</span><b class=\"err\">已熔断</b><br>{} · {}</div>",
                esc(reason),
                time(at)
            );
        }
        None => {
            body.push_str("<div class=\"kpi\"><span>保险丝</span><b class=\"ok\">正常</b></div>")
        }
    }
    let cases = o.safety.open_cases.len();
    let _ = write!(
        body,
        "<div class=\"kpi\"><span>待处理异常单</span><b class=\"{}\">{cases}</b></div>",
        if cases == 0 { "ok" } else { "err" }
    );
    match &o.budget {
        Some(Ok(budget)) => {
            let pct = budget.percent();
            let class = match pct {
                p if p >= 90 => "err",
                p if p >= 80 => "warn",
                _ => "ok",
            };
            let _ = write!(
                body,
                "<div class=\"kpi\"><span>滚动额度（窗口 {}）</span><b class=\"{class}\">{} / {} USDC · {pct}%</b><br>\
                 <span>最早释放:{}</span></div>",
                esc(&super::labels::duration_zh(budget.window_seconds)),
                budget.used.normalize(),
                budget.cap.normalize(),
                opt_time(&budget.first_release_at),
            );
        }
        Some(Err(error)) => {
            let _ = write!(
                body,
                "<div class=\"kpi\"><span>滚动额度</span><b class=\"warn\">读取失败</b><br>{}</div>",
                esc(error)
            );
        }
        None => body.push_str(
            "<div class=\"kpi\"><span>滚动额度</span><b class=\"muted\">未配置运行参数</b></div>",
        ),
    }
    let _ = write!(
        body,
        "<div class=\"kpi\"><span>最新 leader 信号</span><b>{}</b></div></div>",
        opt_time(&o.safety.last_signal_at)
    );
    if !o.safety.open_cases.is_empty() {
        body.push_str("<table><tr><th>事项</th><th>类型</th><th>意图</th><th>开启时间</th></tr>");
        for case in &o.safety.open_cases {
            let intent = case
                .intent_id
                .map(|id| format!("<a href=\"/intents/{id}\">#{id}</a>"))
                .unwrap_or_else(|| "—".to_owned());
            let _ = write!(
                body,
                "<tr><td>case {}</td><td>{}</td><td>{intent}</td><td>{}</td></tr>",
                case.id,
                esc(case_type_zh(&case.case_type)),
                time(&case.opened_at)
            );
        }
        body.push_str("</table>");
    }
    body.push_str("</section>");

    let c = &o.outcomes;
    let _ = write!(
        body,
        "<section><h1>最近 24 小时</h1><div class=\"kpis\">\
         <div class=\"kpi\"><span>意图</span><b>{}</b></div>\
         <div class=\"kpi\"><span>成交</span><b class=\"ok\">{}</b></div>\
         <div class=\"kpi\"><span>挂单未成交</span><b>{}</b></div>\
         <div class=\"kpi\"><span>超时取消</span><b>{}</b></div>\
         <div class=\"kpi\"><span>未跟单</span><b>{}</b></div>\
         <div class=\"kpi\"><span>进行中</span><b class=\"info\">{}</b></div></div></section>",
        c.signals, c.filled, c.unfilled, c.deadline_expired, c.rejected, c.in_progress
    );

    let _ = write!(
        body,
        "<section><h1>Leader</h1>{}</section>",
        leaders_table(&o.leaders, &o.names)
    );

    body.push_str("<section><h1>配置检查</h1><table>");
    for check in &o.checks {
        let _ = write!(
            body,
            "<tr><td class=\"{}\">{}</td><td>{}</td></tr>",
            level_class(check.level),
            esc(&check.title),
            esc(&check.detail)
        );
    }
    if o.checks.is_empty() {
        body.push_str("<tr><td class=\"muted\">没有检查结果</td></tr>");
    }
    let _ = write!(
        body,
        "</table></section><p class=\"muted\">数据时间 {}（每 30 秒自动刷新）</p>",
        esc(&o
            .now
            .with_timezone(&chrono::Local)
            .format("%m-%d %H:%M:%S")
            .to_string())
    );

    layout("总览", Nav::Overview, Some(30), &body)
}

pub fn leaders_page(leaders: &[LeaderRow], names: &BTreeMap<String, String>) -> String {
    layout(
        "Leader",
        Nav::Leaders,
        Some(30),
        &format!(
            "<section><h1>Leader 跟单情况</h1>{}</section>",
            leaders_table(leaders, names)
        ),
    )
}

fn attempt_html(a: &AttemptRow) -> String {
    let class = match a.status.as_str() {
        "finalized" => "",
        "uncertain" | "error" => "err",
        "rejected" => "warn",
        _ => "info",
    };
    format!(
        "<div class=\"sub\">尝试 #{n}（id {id}）<span class=\"{class}\">{status}</span>\
         {venue} · 请求 {req} 份 · 成交 {filled} 份（已记账 {acc}）\
         {order}{fail}</div>",
        n = a.attempt_number,
        id = a.id,
        status = esc(attempt_status_zh(&a.status)),
        venue = a
            .venue_status
            .as_deref()
            .map(|v| format!(" <span class=\"muted\">交易所:{}</span>", esc(v)))
            .unwrap_or_default(),
        req = esc(&a.requested_qty),
        filled = opt(&a.filled_qty),
        acc = esc(&a.accounted_filled_qty),
        order = a
            .venue_order_id
            .as_deref()
            .map(|id| format!(" · 订单 <code>{}</code>", esc(&short_address(id))))
            .unwrap_or_default(),
        fail = a
            .failure_detail
            .as_deref()
            .map(|d| format!("<br><span class=\"warn\">{}</span>", esc(d)))
            .unwrap_or_default(),
    )
}

fn intent_html(event: &EventRow, i: &IntentRow) -> String {
    let submitted = i
        .attempts
        .first()
        .and_then(|a| a.submission_started_at.as_deref());
    let mut html = format!(
        "<div class=\"sub\"><a href=\"/intents/{id}\">意图 #{id}</a> \
         <span class=\"{class}\">{status}</span>{tif}\
         {plan}<span class=\"muted\"> · 观测→意图 {g1} · 意图→提交 {g2}</span>{reason}",
        id = i.id,
        class = intent_status_class(&i.status),
        status = esc(intent_status_zh(&i.status)),
        tif = i
            .execution_tif
            .as_deref()
            .map(|t| format!(" <span class=\"chip\">{}</span>", esc(t)))
            .unwrap_or_default(),
        plan = match &i.planned_qty {
            Some(qty) => format!(
                " · 计划 {} 份 @ {}{}",
                esc(qty),
                opt(&i.planned_price),
                i.planned_notional_usdc
                    .as_deref()
                    .map(|n| format!("（{} USDC）", esc(n)))
                    .unwrap_or_default()
            ),
            None => String::new(),
        },
        g1 = gap(&event.observed_at, Some(&i.created_at)),
        g2 = gap(&i.created_at, submitted),
        reason = i
            .rejection_reason
            .as_deref()
            .map(|r| format!("<br><span class=\"warn\">{}</span>", esc(r)))
            .unwrap_or_default(),
    );
    for attempt in &i.attempts {
        html.push_str(&attempt_html(attempt));
    }
    html.push_str("</div>");
    html
}

fn event_html(e: &EventRow) -> String {
    let mut html = format!(
        "<div class=\"event\"><b>{side}</b> {size} 份 @ {price} \
         <span class=\"muted\">代币 <code>{token}</code> · 发生 {at} · 观测延迟 {lag} · {src}</span>",
        side = esc(side_zh(&e.side)),
        size = esc(&e.size),
        price = esc(&e.price),
        token = esc(&short_address(&e.token_id)),
        at = time(&e.occurred_at),
        lag = gap(&e.occurred_at, Some(&e.observed_at)),
        src = if e.realtime_observed {
            "实时"
        } else {
            "REST 回填"
        },
    );
    if e.intents.is_empty() {
        html.push_str(
            "<div class=\"sub muted\">没有生成意图（未到生效时间、信号过期或尚未规划）</div>",
        );
    }
    for intent in &e.intents {
        html.push_str(&intent_html(e, intent));
    }
    html.push_str("</div>");
    html
}

pub struct LeaderDetail<'a> {
    pub row: &'a LeaderRow,
    pub live: Option<&'a LiveLeader>,
    pub names: &'a BTreeMap<String, String>,
    pub filter: ChainFilter,
    pub chain: &'a ChainPage,
    pub reasons: &'a [ReasonCount],
    pub positions: &'a [PositionRow],
}

fn filter_zh(filter: ChainFilter) -> &'static str {
    match filter {
        ChainFilter::All => "全部",
        ChainFilter::Filled => "已成交",
        ChainFilter::Rejected => "未跟单",
        ChainFilter::Cancelled => "已取消",
        ChainFilter::Open => "未决",
    }
}

pub fn leader_page(d: &LeaderDetail<'_>) -> String {
    let row = d.row;
    let name = leader_name(d.names, &row.label);
    let mut body = format!(
        "<section><h1>{name} <span class=\"muted\">{label}id {id}</span></h1>\
         <p>{state} · 生效时间 {activation}</p>",
        name = esc(&name),
        label = if names_differ(d.names, &row.label) {
            format!("{} · ", esc(&row.label))
        } else {
            String::new()
        },
        id = row.id,
        state = if row.enabled {
            "<span class=\"ok\">跟随中</span>"
        } else {
            "<span class=\"muted\">已停用（不再跟随买入和卖出）</span>"
        },
        activation = opt_time(&row.activation_at),
    );
    if let Some(live) = d.live {
        let addresses: Vec<String> = live
            .addresses
            .iter()
            .map(|a| format!("<code>{}</code>", esc(&short_address(a))))
            .collect();
        let _ = write!(
            body,
            "<p>地址:{}{}</p>",
            if addresses.is_empty() {
                "—".to_owned()
            } else {
                addresses.join(" ")
            },
            if live.disabled_address_count > 0 {
                format!(
                    " <span class=\"muted\">（另有 {} 个已停用）</span>",
                    live.disabled_address_count
                )
            } else {
                String::new()
            }
        );
        if let Some(policy) = &live.policy {
            let _ = write!(body, "<p>策略:{}</p>", esc(&strategy_summary(policy)));
        }
    }
    let _ = write!(
        body,
        "<div class=\"kpis\">\
         <div class=\"kpi\"><span>24h 信号</span><b>{}</b></div>\
         <div class=\"kpi\"><span>24h 成交</span><b class=\"ok\">{}</b></div>\
         <div class=\"kpi\"><span>24h 未跟单</span><b>{}</b></div>\
         <div class=\"kpi\"><span>24h 取消</span><b>{}</b></div>\
         <div class=\"kpi\"><span>未决</span><b class=\"info\">{}</b></div>\
         <div class=\"kpi\"><span>持仓代币</span><b>{}</b></div></div></section>",
        row.day.events,
        row.day.filled,
        row.day.rejected,
        row.day.cancelled,
        row.day.open,
        row.open_tokens
    );

    body.push_str("<section><h2>最近 7 天未跟单 / 取消原因</h2>");
    if d.reasons.is_empty() {
        body.push_str("<p class=\"muted\">没有</p>");
    } else {
        body.push_str("<div class=\"scroll\"><table><tr><th>次数</th><th>结果</th><th>原因（数字已归并）</th><th>示例</th></tr>");
        for r in d.reasons {
            let _ = write!(
                body,
                "<tr><td class=\"num\">{}</td><td>{}</td><td>{}</td><td class=\"muted\">{}</td></tr>",
                r.count,
                esc(intent_status_zh(&r.status)),
                esc(&r.reason),
                esc(&r.example)
            );
        }
        body.push_str("</table></div>");
    }
    body.push_str("</section>");

    body.push_str("<section><h2>持仓</h2>");
    if d.positions.is_empty() {
        body.push_str("<p class=\"muted\">没有持仓</p>");
    } else {
        body.push_str("<table><tr><th>代币</th><th>份数</th><th>更新时间</th></tr>");
        for p in d.positions {
            let _ = write!(
                body,
                "<tr><td><code>{}</code></td><td class=\"num\">{}</td><td>{}</td></tr>",
                esc(&short_address(&p.token_id)),
                esc(&p.qty),
                time(&p.updated_at)
            );
        }
        body.push_str("</table>");
    }
    body.push_str("</section>");

    body.push_str("<section><h2>信号与跟单链路</h2><p>");
    for filter in ChainFilter::ALL {
        let _ = write!(
            body,
            "<a class=\"chip{}\" href=\"/leaders/{}?filter={}\">{}</a>",
            if filter == d.filter { " on" } else { "" },
            row.id,
            filter.key(),
            filter_zh(filter)
        );
    }
    body.push_str("</p>");
    if d.chain.events.is_empty() {
        body.push_str("<p class=\"muted\">没有符合条件的信号</p>");
    }
    for event in &d.chain.events {
        body.push_str(&event_html(event));
    }
    if let Some(before) = d.chain.next_before {
        let _ = write!(
            body,
            "<p><a href=\"/leaders/{}?filter={}&amp;before={before}\">更早 →</a></p>",
            row.id,
            d.filter.key()
        );
    }
    body.push_str("</section>");

    layout(&name, Nav::Leaders, None, &body)
}

pub fn positions_page(
    positions: &[PositionRow],
    labels: &BTreeMap<i64, String>,
    names: &BTreeMap<String, String>,
) -> String {
    let mut body = String::from(
        "<section><h1>持仓（虚拟持仓批次，非零）</h1><div class=\"scroll\"><table>\
         <tr><th>Leader</th><th>代币</th><th>份数</th><th>更新时间</th></tr>",
    );
    for p in positions {
        let label = labels
            .get(&p.leader_id)
            .cloned()
            .unwrap_or_else(|| format!("leader-{}", p.leader_id));
        let _ = write!(
            body,
            "<tr><td><a href=\"/leaders/{}\">{}</a></td><td><code>{}</code></td>\
             <td class=\"num\">{}</td><td>{}</td></tr>",
            p.leader_id,
            esc(&leader_name(names, &label)),
            esc(&p.token_id),
            esc(&p.qty),
            time(&p.updated_at)
        );
    }
    if positions.is_empty() {
        body.push_str("<tr><td colspan=\"4\" class=\"muted\">没有持仓</td></tr>");
    }
    body.push_str("</table></div></section>");
    layout("持仓", Nav::Positions, Some(60), &body)
}

pub fn trace_form_page(message: Option<&str>) -> String {
    let note = message
        .map(|m| format!("<p class=\"warn\">{}</p>", esc(m)))
        .unwrap_or_default();
    layout(
        "追溯",
        Nav::Trace,
        None,
        &format!(
            "<section><h1>单笔追溯</h1>{note}\
             <form method=\"get\" action=\"/trace\">\
             <label>意图 ID <input name=\"intent\" inputmode=\"numeric\"></label> \
             <label>或尝试 ID <input name=\"attempt\" inputmode=\"numeric\"></label> \
             <button type=\"submit\">查看</button></form></section>"
        ),
    )
}

pub fn intent_page(
    t: &IntentTrace,
    leader_label: &str,
    names: &BTreeMap<String, String>,
) -> String {
    let name = leader_name(names, leader_label);
    let mut body = format!(
        "<section><h1>意图 #{id} <span class=\"{class}\">{status}</span></h1>\
         <p>Leader <a href=\"/leaders/{leader}\">{name}</a> · {side} · 代币 <code>{token}</code></p>\
         <table><tr><th>Leader 成交</th><td>{lside} {lsize} 份 @ {lprice} · 发生 {occ} · 观测 {obs}（{src}）</td></tr>\
         <tr><th>计划</th><td>{qty} 份 @ {price}{notional} {tif}</td></tr>\
         <tr><th>创建</th><td>{created}（观测→意图 {g1}）</td></tr>\
         <tr><th>GTD 截止</th><td>{gtd}</td></tr>\
         <tr><th>原因</th><td>{reason}</td></tr>\
         <tr><th>当前持仓</th><td>{lot}</td></tr></table>",
        id = t.intent.id,
        class = intent_status_class(&t.intent.status),
        status = esc(intent_status_zh(&t.intent.status)),
        leader = t.event.leader_id,
        name = esc(&name),
        side = esc(side_zh(&t.side)),
        token = esc(&t.token_id),
        lside = esc(side_zh(&t.event.side)),
        lsize = esc(&t.event.size),
        lprice = esc(&t.event.price),
        occ = time(&t.event.occurred_at),
        obs = time(&t.event.observed_at),
        src = if t.event.realtime_observed {
            "实时"
        } else {
            "REST 回填"
        },
        qty = opt(&t.intent.planned_qty),
        price = opt(&t.intent.planned_price),
        notional = t
            .intent
            .planned_notional_usdc
            .as_deref()
            .map(|n| format!("（{} USDC）", esc(n)))
            .unwrap_or_default(),
        tif = opt(&t.intent.execution_tif),
        created = time(&t.intent.created_at),
        g1 = gap(&t.event.observed_at, Some(&t.intent.created_at)),
        gtd = opt_time(&t.gtd_expires_at),
        reason = opt(&t.intent.rejection_reason),
        lot = opt(&t.lot_qty),
    );
    body.push_str("<h2>下单尝试</h2>");
    if t.intent.attempts.is_empty() {
        body.push_str("<p class=\"muted\">没有下单尝试</p>");
    }
    for attempt in &t.intent.attempts {
        body.push_str(&attempt_html(attempt));
    }
    body.push_str("<h2>对账事项</h2>");
    if t.cases.is_empty() {
        body.push_str("<p class=\"muted\">没有</p>");
    } else {
        body.push_str(
            "<table><tr><th>事项</th><th>类型</th><th>详情</th><th>开启</th><th>结案</th></tr>",
        );
        for c in &t.cases {
            let _ = write!(
                body,
                "<tr><td>case {}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                c.id,
                esc(case_type_zh(&c.case_type)),
                opt(&c.detail),
                time(&c.opened_at),
                opt_time(&c.resolved_at)
            );
        }
        body.push_str("</table>");
    }
    let _ = write!(
        body,
        "<h2>策略快照 <span class=\"muted\"><code>{}</code></span></h2><pre>{}</pre></section>",
        esc(&t.config_snapshot_hash),
        esc(&t.config_snapshot_json)
    );
    layout(&format!("意图 #{}", t.intent.id), Nav::Trace, None, &body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::copytrading::ops::{
        stats::OpenCase,
        test_db::TestDb,
        tracking::{self, tests::seed},
    };

    #[test]
    fn escapes_markup() {
        assert_eq!(
            esc("<script>\"a\"&'b'</script>"),
            "&lt;script&gt;&quot;a&quot;&amp;&#39;b&#39;&lt;/script&gt;"
        );
    }

    #[test]
    fn gap_labels() {
        assert_eq!(
            gap("2026-12-01T00:00:00.000Z", Some("2026-12-01T00:00:00.300Z")),
            "300 ms"
        );
        assert_eq!(
            gap("2026-12-01T00:00:00Z", Some("2026-12-01T00:00:12.5Z")),
            "12.5 s"
        );
        assert_eq!(gap("bad", Some("2026-12-01T00:00:00Z")), "—");
        assert_eq!(gap("2026-12-01T00:00:00Z", None), "—");
    }

    #[tokio::test]
    async fn leader_page_shows_chain_and_never_the_signature() {
        let db = TestDb::new().await;
        seed(&db.pool).await;
        let rows = tracking::leader_rows(&db.pool, tracking::tests::now())
            .await
            .unwrap();
        let chain = tracking::leader_chain(&db.pool, 1, ChainFilter::All, None, 50)
            .await
            .unwrap();
        let reasons = tracking::rejection_breakdown(
            &db.pool,
            1,
            tracking::tests::now() - chrono::Duration::days(7),
        )
        .await
        .unwrap();
        let positions = tracking::positions(&db.pool, Some(1)).await.unwrap();
        let mut names = BTreeMap::new();
        names.insert("leader-a".to_owned(), "<Alpha>".to_owned());
        let html = leader_page(&LeaderDetail {
            row: &rows[0],
            live: None,
            names: &names,
            filter: ChainFilter::All,
            chain: &chain,
            reasons: &reasons,
            positions: &positions,
        });
        assert!(html.contains("&lt;Alpha&gt;"), "display names are escaped");
        assert!(!html.contains("<Alpha>"));
        assert!(html.contains("意图 #100"));
        assert!(html.contains("price # above max_price #"));
        assert!(html.contains("REST 回填") || html.contains("实时"));
        assert!(!html.contains("SECRETSIG"), "signed envelope must not leak");

        let trace = tracking::intent_trace(&db.pool, 100)
            .await
            .unwrap()
            .unwrap();
        let html = intent_page(&trace, "leader-a", &names);
        assert!(html.contains("尝试 #1"));
        assert!(html.contains("size_ratio"));
        assert!(!html.contains("SECRETSIG"));
    }

    #[test]
    fn overview_renders_fuse_cases_and_budget() {
        let overview = Overview {
            now: tracking::tests::now(),
            services: vec![(
                crate::copytrading::ops::services::UNITS[0],
                Err("no systemd".to_owned()),
            )],
            safety: SafetyState {
                fuse: Some((
                    "budget <exceeded>".to_owned(),
                    "2026-12-01T10:00:00Z".to_owned(),
                )),
                open_cases: vec![OpenCase {
                    id: 3,
                    case_type: "unknown_submission".to_owned(),
                    intent_id: Some(7),
                    opened_at: "2026-12-01T10:00:00Z".to_owned(),
                }],
                last_signal_at: None,
            },
            budget: Some(Ok(AccountBudget {
                used: "45".parse().unwrap(),
                cap: "50".parse().unwrap(),
                window_seconds: 86_400,
                first_release_at: None,
            })),
            outcomes: OutcomeCounts::default(),
            checks: Vec::new(),
            leaders: Vec::new(),
            names: BTreeMap::new(),
        };
        let html = overview_page(&overview);
        assert!(html.contains("已熔断"));
        assert!(html.contains("budget &lt;exceeded&gt;"));
        assert!(html.contains("/intents/7"));
        assert!(html.contains("下单结果不确定"));
        assert!(html.contains("45 / 50 USDC · 90%"));
        assert!(html.contains("class=\"err\">45"), "90% is red");
        assert!(html.contains("读不到状态"));
    }
}
