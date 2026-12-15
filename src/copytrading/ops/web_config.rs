//! Configuration pages of the web panel (OPS-11 W2): login, the editor,
//! the dry-run preview, service confirmations and the progress of an
//! `ops_apply` job. Pure renderers like [`super::web`]; every form posts to
//! the panel itself and carries the session's CSRF token.

use std::fmt::Write as _;

use super::{
    checks::Level,
    web::{esc, layout, Nav},
};

fn level_class(level: Level) -> &'static str {
    match level {
        Level::Ok => "ok",
        Level::Warn => "warn",
        Level::Error => "err",
    }
}

fn csrf_field(csrf: &str) -> String {
    format!(
        "<input type=\"hidden\" name=\"csrf\" value=\"{}\">",
        esc(csrf)
    )
}

fn lines_html(lines: &[(Level, String)]) -> String {
    let mut html = String::from("<div class=\"log\">");
    for (level, text) in lines {
        let _ = writeln!(
            html,
            "<div class=\"{}\">{}</div>",
            level_class(*level),
            if text.is_empty() {
                "&nbsp;".to_owned()
            } else {
                esc(text)
            }
        );
    }
    html.push_str("</div>");
    html
}

pub fn login_page(message: Option<&str>, writes_enabled: bool) -> String {
    let body = if writes_enabled {
        format!(
            "<section><h1>登录后修改配置</h1>{}\
             <form method=\"post\" action=\"/login\">\
             <label>口令 <input type=\"password\" name=\"token\" autocomplete=\"current-password\" style=\"width:280px\"></label> \
             <button type=\"submit\" class=\"primary\">登录</button></form>\
             <p class=\"muted\">口令在服务器 /etc/polycopy-engine/credentials/web-panel-token。查看页面不需要登录。</p></section>",
            message
                .map(|m| format!("<p class=\"err\">{}</p>", esc(m)))
                .unwrap_or_default()
        )
    } else {
        "<section><h1>配置修改未启用</h1><p>服务器上没有配置网页口令\
         (/etc/polycopy-engine/credentials/web-panel-token,至少 16 个字符),\
         网页面板只能查看。配置仍可在终端面板中修改。</p></section>"
            .to_owned()
    };
    layout("登录", Nav::Config, None, &body)
}

/// The editor: the current configuration (or a draft being fixed) and the
/// apply-time guard against concurrent changes (`base_export`).
pub struct ConfigPage<'a> {
    pub csrf: &'a str,
    pub base_export: &'a str,
    pub draft: &'a str,
    pub notice: Option<(Level, String)>,
    pub safety_warning: bool,
    pub job_running: bool,
    pub can_rollback: bool,
    /// CONFIG-02 roster with one-click actions; empty when showing a draft
    /// being fixed (actions start from the database's configuration).
    pub roster: &'a [RosterRow],
}

/// One leader in the roster table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RosterRow {
    pub label: String,
    pub name: String,
    pub enabled: bool,
    pub archived: bool,
    pub open_tokens: i64,
    pub open_intents: i64,
    pub open_cases: i64,
}

fn roster_button(
    csrf: &str,
    base_export: &str,
    label: &str,
    action: &str,
    text: &str,
    disabled: bool,
) -> String {
    format!(
        "<form method=\"post\" action=\"/config/roster\" class=\"inline\">{}\
         <input type=\"hidden\" name=\"base_export\" value=\"{}\">\
         <input type=\"hidden\" name=\"label\" value=\"{}\">\
         <input type=\"hidden\" name=\"action\" value=\"{action}\">\
         <button type=\"submit\"{}>{text}</button></form>",
        csrf_field(csrf),
        esc(base_export),
        esc(label),
        if disabled { " disabled" } else { "" },
    )
}

fn roster_html(p: &ConfigPage<'_>) -> String {
    let mut body = String::from(
        "<section><h2>Leader 名单</h2><p class=\"muted\">每个操作都只生成一份草稿,\
         照常试运行、确认后才会生效。停用后不再跟随买入和卖出,已有持仓保留;\
         重新启用从当时开始跟随,不补跟停用期间的成交。归档需要先等未完成的意图和异常单结束。</p>\
         <div class=\"scroll\"><table><tr><th>Leader</th><th>状态</th><th>持仓代币</th>\
         <th>未完成意图</th><th>异常单</th><th>操作</th></tr>",
    );
    for row in p.roster {
        let state = match (row.archived, row.enabled) {
            (true, _) => "<span class=\"muted\">已归档</span>",
            (false, true) => "<span class=\"ok\">跟随中</span>",
            (false, false) => "<span class=\"warn\">已停用</span>",
        };
        let busy = row.open_intents > 0 || row.open_cases > 0;
        let mut actions = String::new();
        if row.archived {
            actions.push_str(&roster_button(
                p.csrf,
                p.base_export,
                &row.label,
                "restore",
                "取消归档",
                p.job_running,
            ));
        } else {
            if row.enabled {
                actions.push_str(&roster_button(
                    p.csrf,
                    p.base_export,
                    &row.label,
                    "disable",
                    "停用",
                    p.job_running,
                ));
            } else {
                actions.push_str(&roster_button(
                    p.csrf,
                    p.base_export,
                    &row.label,
                    "enable",
                    "启用",
                    p.job_running,
                ));
            }
            actions.push_str(&roster_button(
                p.csrf,
                p.base_export,
                &row.label,
                "archive",
                if busy { "归档(需等待)" } else { "归档" },
                p.job_running || busy,
            ));
        }
        let _ = write!(
            body,
            "<tr><td>{}<br><span class=\"muted\">{}</span></td><td>{state}</td>\
             <td class=\"num{}\">{}</td><td class=\"num\">{}</td><td class=\"num{}\">{}</td><td>{actions}</td></tr>",
            esc(&row.name),
            esc(&row.label),
            if row.open_tokens > 0 && row.enabled { " warn" } else { "" },
            row.open_tokens,
            row.open_intents,
            if row.open_cases > 0 { " err" } else { "" },
            row.open_cases,
        );
    }
    let _ = write!(
        body,
        "</table></div><div class=\"actions\">{}</div></section>",
        roster_button(
            p.csrf,
            p.base_export,
            "",
            "add",
            "新增 Leader(从模板)",
            p.job_running
        )
    );
    body
}

const SAFETY_WARNING: &str =
    "注意:保险丝已打开或有未处理的异常单,改完配置后交易服务仍然无法启动,需要先处理异常。";

pub fn config_page(p: &ConfigPage<'_>) -> String {
    let mut body = String::from("<section><h1>修改配置</h1>");
    if let Some((level, text)) = &p.notice {
        let _ = write!(
            body,
            "<p class=\"{}\">{}</p>",
            level_class(*level),
            esc(text)
        );
    }
    if p.safety_warning {
        let _ = write!(body, "<p class=\"err\">{SAFETY_WARNING}</p>");
    }
    if p.job_running {
        body.push_str(
            "<p class=\"warn\">有一个配置操作正在进行,完成前不能再提交。<a href=\"/jobs\">查看进度</a></p>",
        );
    }
    body.push_str("</section>");
    if !p.roster.is_empty() {
        body.push_str(&roster_html(p));
    }
    body.push_str("<section><h2>编辑配置文件</h2>");
    body.push_str(
        "<p class=\"muted\">内容就是 trading-config.json,按数据库当前实际配置生成。\
         改好后先“试运行”:在数据库副本上完整执行一遍并列出改动,此时服务和数据不会有任何变化。</p>",
    );
    let _ = write!(
        body,
        "<form method=\"post\" action=\"/config/preview\">{}\
         <input type=\"hidden\" name=\"base_export\" value=\"{}\">\
         <textarea name=\"draft\" spellcheck=\"false\">{}</textarea>\
         <div class=\"actions\"><button type=\"submit\" class=\"primary\"{}>试运行</button>\
         <a class=\"chip\" href=\"/config\">放弃修改,重新载入</a></div></form>",
        csrf_field(p.csrf),
        esc(p.base_export),
        esc(p.draft),
        if p.job_running { " disabled" } else { "" },
    );
    body.push_str("</section>");

    body.push_str("<section><h2>交易服务</h2><div class=\"actions\">");
    for (action, text) in [("start", "启动"), ("stop", "停止"), ("restart", "重启")] {
        let _ = write!(
            body,
            "<a class=\"chip\" href=\"/service/{action}\">{text}交易服务…</a>"
        );
    }
    if p.can_rollback {
        body.push_str("<a class=\"chip\" href=\"/config/rollback\">回滚上一次修改…</a>");
    }
    let _ = write!(
        body,
        "</div></section><form method=\"post\" action=\"/logout\" class=\"inline\">{}\
         <button type=\"submit\">退出登录</button></form>",
        csrf_field(p.csrf)
    );
    layout("修改配置", Nav::Config, None, &body)
}

/// A dry-run result: either the change list with an apply button, or the
/// error with the draft back in the editor.
pub struct PreviewPage<'a> {
    pub csrf: &'a str,
    pub base_export: &'a str,
    pub draft: &'a str,
    pub result: Result<&'a [(Level, String)], &'a str>,
    pub safety_warning: bool,
}

pub fn preview_page(p: &PreviewPage<'_>) -> String {
    match p.result {
        Err(error) => config_page(&ConfigPage {
            csrf: p.csrf,
            base_export: p.base_export,
            draft: p.draft,
            notice: Some((Level::Error, error.to_owned())),
            safety_warning: p.safety_warning,
            job_running: false,
            can_rollback: false,
            roster: &[],
        }),
        Ok(lines) => {
            let mut body = String::from("<section><h1>试运行结果</h1>");
            body.push_str(&lines_html(lines));
            if p.safety_warning {
                let _ = write!(body, "<p class=\"err\">{SAFETY_WARNING}</p>");
            }
            let _ = write!(
                body,
                "<p class=\"muted\">点“应用”后,服务器会用最新数据库再试运行一次,确认配置在此期间没有被改动,\
                 然后按终端面板相同的步骤执行:备份 → 停止交易服务(如需要)→ 写配置 → copy_config_apply → \
                 同步运行参数 → 复查。完成后不会自动启动交易服务。</p>\
                 <div class=\"actions\"><form method=\"post\" action=\"/config/apply\" class=\"inline\">{}\
                 <button type=\"submit\" class=\"danger\">应用</button></form></div></section>",
                csrf_field(p.csrf)
            );
            let _ = write!(
                body,
                "<section><h2>继续修改</h2><form method=\"post\" action=\"/config/preview\">{}\
                 <input type=\"hidden\" name=\"base_export\" value=\"{}\">\
                 <textarea name=\"draft\" spellcheck=\"false\">{}</textarea>\
                 <div class=\"actions\"><button type=\"submit\">重新试运行</button>\
                 <a class=\"chip\" href=\"/config\">放弃</a></div></form></section>",
                csrf_field(p.csrf),
                esc(p.base_export),
                esc(p.draft)
            );
            layout("试运行结果", Nav::Config, None, &body)
        }
    }
}

/// What a confirmation page asks about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confirm {
    Start,
    Stop,
    Restart,
    Rollback,
}

impl Confirm {
    pub fn from_service_action(action: &str) -> Option<Self> {
        match action {
            "start" => Some(Confirm::Start),
            "stop" => Some(Confirm::Stop),
            "restart" => Some(Confirm::Restart),
            _ => None,
        }
    }

    /// The fixed `ops_apply` command line for this action.
    pub fn command(self) -> &'static str {
        match self {
            Confirm::Start => "service start",
            Confirm::Stop => "service stop",
            Confirm::Restart => "service restart",
            Confirm::Rollback => "rollback",
        }
    }

    fn post_path(self) -> &'static str {
        match self {
            Confirm::Start => "/service/start",
            Confirm::Stop => "/service/stop",
            Confirm::Restart => "/service/restart",
            Confirm::Rollback => "/config/rollback",
        }
    }

    fn title(self) -> &'static str {
        match self {
            Confirm::Start => "启动交易服务",
            Confirm::Stop => "停止交易服务",
            Confirm::Restart => "重启交易服务",
            Confirm::Rollback => "回滚上一次修改",
        }
    }

    fn consequence(self) -> &'static str {
        match self {
            Confirm::Start => "启动后会立即按当前配置跟单下单。",
            Confirm::Stop => "停止期间不会跟单,期间的信号会错过;在途订单由下次启动时的恢复流程处理。",
            Confirm::Restart => "重启大约需要 10–20 秒,期间的信号会错过。",
            Confirm::Rollback => {
                "先停止交易服务,再把配置、公开配置文件和运行参数恢复到上一次修改之前,完成后交易服务保持停止。"
            }
        }
    }
}

pub fn confirm_page(action: Confirm, csrf: &str, warnings: &[String]) -> String {
    let mut body = format!(
        "<section><h1>{}</h1><p>{}</p>",
        action.title(),
        action.consequence()
    );
    for warning in warnings {
        let _ = write!(body, "<p class=\"err\">{}</p>", esc(warning));
    }
    let _ = write!(
        body,
        "<div class=\"actions\"><form method=\"post\" action=\"{}\" class=\"inline\">{}\
         <button type=\"submit\" class=\"danger\">确认{}</button></form>\
         <a class=\"chip\" href=\"/config\">取消</a></div></section>",
        action.post_path(),
        csrf_field(csrf),
        action.title()
    );
    layout(action.title(), Nav::Config, None, &body)
}

/// One `ops_apply` run as the panel saw it.
pub struct JobView<'a> {
    pub command: &'a str,
    pub started_at: &'a str,
    pub lines: &'a [(Level, String)],
    pub exit: Option<i32>,
    pub csrf: Option<&'a str>,
}

pub fn exit_meaning(code: i32) -> (Level, &'static str) {
    match code {
        0 => (Level::Ok, "完成"),
        3 => (Level::Warn, "没有执行:没有做任何改动"),
        4 => (
            Level::Error,
            "中途失败:交易服务处于停止状态,可以回滚到修改前的配置",
        ),
        5 => (
            Level::Error,
            "回滚没有完全成功:请不要启动交易服务,联系维护人员",
        ),
        _ => (Level::Error, "出错:没有完成(见上方信息)"),
    }
}

pub fn job_page(job: Option<&JobView<'_>>) -> String {
    let Some(job) = job else {
        return layout(
            "操作进度",
            Nav::Config,
            None,
            "<section><h1>操作进度</h1><p class=\"muted\">还没有执行过配置操作。</p></section>",
        );
    };
    let mut body = format!(
        "<section><h1>操作进度 <span class=\"muted\"><code>{}</code> · {}</span></h1>",
        esc(job.command),
        esc(job.started_at)
    );
    body.push_str(&lines_html(job.lines));
    match job.exit {
        None => body.push_str("<p class=\"info\">进行中…(每 2 秒自动刷新)</p>"),
        Some(code) => {
            let (level, text) = exit_meaning(code);
            let _ = write!(
                body,
                "<p class=\"{}\"><b>{}</b>(退出码 {code})</p>",
                level_class(level),
                text
            );
            if job.csrf.is_some() {
                body.push_str("<div class=\"actions\">");
                if code == 4 {
                    body.push_str("<a class=\"chip\" href=\"/config/rollback\">回滚到修改前…</a>");
                }
                if code == 0 && job.command != "service stop" {
                    body.push_str("<a class=\"chip\" href=\"/service/start\">启动交易服务…</a>");
                }
                body.push_str("<a class=\"chip\" href=\"/config\">返回配置</a><a class=\"chip\" href=\"/\">总览</a></div>");
            }
        }
    }
    body.push_str("</section>");
    let refresh = job.exit.is_none().then_some(2);
    layout("操作进度", Nav::Config, refresh, &body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forms_carry_csrf_and_escape_drafts() {
        let html = config_page(&ConfigPage {
            csrf: "tok\"en",
            base_export: "{\"a\":\"<b>\"}",
            draft: "</textarea><script>",
            notice: None,
            safety_warning: true,
            job_running: false,
            can_rollback: true,
            roster: &[RosterRow {
                label: "x".into(),
                name: "X".into(),
                enabled: true,
                archived: false,
                open_tokens: 2,
                open_intents: 1,
                open_cases: 0,
            }],
        });
        assert!(html.contains("归档(需等待)"));
        assert!(html.contains("value=\"disable\""));
        assert!(html.contains("value=\"tok&quot;en\""));
        assert!(html.contains("&lt;/textarea&gt;&lt;script&gt;"));
        assert!(!html.contains("</textarea><script>"));
        assert!(html.contains("保险丝已打开"));
        assert!(html.contains("/config/rollback"));
    }

    #[test]
    fn preview_error_returns_to_the_editor() {
        let html = preview_page(&PreviewPage {
            csrf: "c",
            base_export: "{}",
            draft: "{bad",
            result: Err("文件有问题"),
            safety_warning: false,
        });
        assert!(html.contains("文件有问题"));
        assert!(html.contains("{bad"));
        assert!(!html.contains("/config/apply"));

        let lines = vec![(Level::Ok, "试运行通过。改动如下:".to_owned())];
        let html = preview_page(&PreviewPage {
            csrf: "c",
            base_export: "{}",
            draft: "{}",
            result: Ok(&lines),
            safety_warning: false,
        });
        assert!(html.contains("/config/apply"));
    }

    #[test]
    fn job_page_offers_rollback_only_after_a_stopped_failure() {
        let lines = vec![(Level::Error, "✗ copy_config_apply 失败".to_owned())];
        let failed = job_page(Some(&JobView {
            command: "apply-staged",
            started_at: "12-01 10:00:00",
            lines: &lines,
            exit: Some(4),
            csrf: Some("c"),
        }));
        assert!(failed.contains("/config/rollback"));
        assert!(!failed.contains("http-equiv=\"refresh\""));
        let running = job_page(Some(&JobView {
            command: "apply-staged",
            started_at: "12-01 10:00:00",
            lines: &lines,
            exit: None,
            csrf: Some("c"),
        }));
        assert!(running.contains("http-equiv=\"refresh\" content=\"2\""));
        assert!(!running.contains("/config/rollback"));
    }

    #[test]
    fn confirm_commands_are_the_fixed_ones() {
        assert_eq!(
            Confirm::from_service_action("start").unwrap().command(),
            "service start"
        );
        assert_eq!(Confirm::from_service_action("enable"), None);
        assert_eq!(Confirm::Rollback.command(), "rollback");
        let html = confirm_page(Confirm::Start, "c", &["保险丝已打开".to_owned()]);
        assert!(html.contains("action=\"/service/start\""));
        assert!(html.contains("保险丝已打开"));
    }
}
