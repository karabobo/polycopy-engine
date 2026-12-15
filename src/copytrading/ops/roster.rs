//! CONFIG-02 roster operations for the web panel: each one turns the
//! current unified configuration into a draft, which then goes through the
//! normal dry run, preview and `ops_apply` path. Nothing here writes.

use std::collections::BTreeMap;

use serde_json::Value;
use sqlx::SqlitePool;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RosterAction {
    Disable,
    Enable,
    Archive,
    Restore,
}

impl RosterAction {
    pub fn from_key(key: &str) -> Option<Self> {
        match key {
            "disable" => Some(Self::Disable),
            "enable" => Some(Self::Enable),
            "archive" => Some(Self::Archive),
            "restore" => Some(Self::Restore),
            _ => None,
        }
    }
}

fn leaders_mut(value: &mut Value) -> Result<&mut Vec<Value>, String> {
    value
        .get_mut("leaders")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| "配置里没有 leaders 列表".to_owned())
}

fn pretty(value: &Value) -> Result<String, String> {
    serde_json::to_string_pretty(value)
        .map(|mut text| {
            text.push('\n');
            text
        })
        .map_err(|error| format!("配置序列化失败:{error}"))
}

/// The draft after `action` on the leader `label`.
pub fn roster_edit(base: &str, label: &str, action: RosterAction) -> Result<String, String> {
    let mut value: Value =
        serde_json::from_str(base).map_err(|error| format!("配置无法解析:{error}"))?;
    let leader = leaders_mut(&mut value)?
        .iter_mut()
        .find(|l| l.get("label").and_then(Value::as_str) == Some(label))
        .ok_or_else(|| format!("配置里没有 leader {label}"))?;
    let archived = leader
        .get("archived")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let object = leader
        .as_object_mut()
        .ok_or_else(|| format!("leader {label} 格式不对"))?;
    match action {
        RosterAction::Disable => {
            object.insert("enabled".into(), Value::from(false));
        }
        RosterAction::Enable => {
            if archived {
                return Err(format!("{label} 已归档,请先取消归档再启用"));
            }
            object.insert("enabled".into(), Value::from(true));
        }
        RosterAction::Archive => {
            object.insert("enabled".into(), Value::from(false));
            object.insert("archived".into(), Value::from(true));
        }
        RosterAction::Restore => {
            object.remove("archived");
        }
    }
    pretty(&value)
}

/// The draft with a disabled template leader appended (policy copied from
/// the first leader), for the operator to fill in label and address.
pub fn roster_add_template(base: &str) -> Result<(String, String), String> {
    let mut value: Value =
        serde_json::from_str(base).map_err(|error| format!("配置无法解析:{error}"))?;
    let leaders = leaders_mut(&mut value)?;
    let policy = leaders
        .first()
        .and_then(|l| l.get("policy"))
        .cloned()
        .ok_or("配置里没有可以复制参数的 leader")?;
    let taken: Vec<String> = leaders
        .iter()
        .filter_map(|l| l.get("label").and_then(Value::as_str).map(str::to_owned))
        .collect();
    let label = (1..)
        .map(|n| format!("new-leader-{n}"))
        .find(|candidate| !taken.contains(candidate))
        .expect("an unused label exists");
    leaders.push(serde_json::json!({
        "label": label,
        "display_name": label,
        "enabled": false,
        "addresses": ["0x0000000000000000000000000000000000000000"],
        "policy": policy,
    }));
    Ok((pretty(&value)?, label))
}

/// Per-leader open work shown next to roster actions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeaderWork {
    pub open_tokens: i64,
    pub open_intents: i64,
    pub open_cases: i64,
}

pub async fn leader_work(pool: &SqlitePool) -> Result<BTreeMap<i64, LeaderWork>, sqlx::Error> {
    let mut work: BTreeMap<i64, LeaderWork> = BTreeMap::new();
    let lots: Vec<(i64, String)> = sqlx::query_as("SELECT leader_id, qty FROM position_lots")
        .fetch_all(pool)
        .await?;
    for (leader, qty) in lots {
        let nonzero = qty
            .parse::<rust_decimal::Decimal>()
            .map_or(true, |q| !q.is_zero());
        if nonzero {
            work.entry(leader).or_default().open_tokens += 1;
        }
    }
    let intents: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT leader_id, COUNT(*) FROM copy_intents \
         WHERE status IN ('pending', 'in_progress', 'needs_reconcile') GROUP BY leader_id",
    )
    .fetch_all(pool)
    .await?;
    for (leader, count) in intents {
        work.entry(leader).or_default().open_intents = count;
    }
    let cases: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT ci.leader_id, COUNT(*) FROM reconciliation_cases rc \
         JOIN copy_intents ci ON ci.id = rc.intent_id \
         WHERE rc.resolved_at IS NULL GROUP BY ci.leader_id",
    )
    .fetch_all(pool)
    .await?;
    for (leader, count) in cases {
        work.entry(leader).or_default().open_cases = count;
    }
    Ok(work)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = r#"{"account":{"label":"a"},"leaders":[
        {"label":"x","enabled":true,"addresses":["0x1"],"policy":{"tick_size":"0.01"}},
        {"label":"y","enabled":false,"archived":true,"addresses":["0x2"],"policy":{}}]}"#;

    fn leader(draft: &str, label: &str) -> Value {
        let value: Value = serde_json::from_str(draft).unwrap();
        value["leaders"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["label"] == label)
            .unwrap()
            .clone()
    }

    #[test]
    fn actions_set_the_expected_flags() {
        let draft = roster_edit(BASE, "x", RosterAction::Archive).unwrap();
        assert_eq!(leader(&draft, "x")["enabled"], false);
        assert_eq!(leader(&draft, "x")["archived"], true);
        let draft = roster_edit(BASE, "x", RosterAction::Disable).unwrap();
        assert_eq!(leader(&draft, "x")["enabled"], false);
        assert!(leader(&draft, "x").get("archived").is_none());
        let draft = roster_edit(BASE, "y", RosterAction::Restore).unwrap();
        assert!(leader(&draft, "y").get("archived").is_none());
        assert_eq!(
            leader(&draft, "y")["enabled"],
            false,
            "restore does not enable"
        );
        assert!(roster_edit(BASE, "y", RosterAction::Enable)
            .unwrap_err()
            .contains("取消归档"));
        assert!(roster_edit(BASE, "missing", RosterAction::Disable).is_err());
        assert_eq!(RosterAction::from_key("delete"), None);
    }

    #[test]
    fn template_is_disabled_with_a_fresh_label_and_copied_policy() {
        let (draft, label) = roster_add_template(BASE).unwrap();
        assert_eq!(label, "new-leader-1");
        let added = leader(&draft, "new-leader-1");
        assert_eq!(added["enabled"], false);
        assert_eq!(added["policy"]["tick_size"], "0.01");
    }
}
