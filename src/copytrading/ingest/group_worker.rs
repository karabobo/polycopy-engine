//! Off-path receipt confirmation. The durable snapshots, slots and claims are
//! recovery state; this task is only a retry driver and never submits orders.
use crate::venue::gtd_chain_evidence::Rpc;
use sqlx::SqlitePool;
use std::{sync::Arc, time::Duration};

pub(super) fn spawn(
    pool: SqlitePool,
    wakeup: Arc<tokio::sync::Notify>,
) -> Result<Option<tokio::task::JoinHandle<()>>, String> {
    let urls = match std::env::var("POLYCOPY_SIGNAL_RPC_URLS") {
        Ok(value) => value
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        Err(std::env::VarError::NotPresent) => {
            eprintln!("SIGNAL_GROUP_EVENT: receipt worker disabled; additional group credits remain unconfirmed");
            return Ok(None);
        }
        Err(_) => return Err("invalid signal RPC configuration".into()),
    };
    let rpc = Rpc::new(urls)?;
    Ok(Some(tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            if let Err(error) = round(&pool, &rpc, &wakeup).await {
                // Evidence/DB errors contain no endpoint or response body.
                eprintln!("SIGNAL_GROUP_EVENT: {error}");
            }
        }
    })))
}
async fn round(pool: &SqlitePool, rpc: &Rpc, wakeup: &tokio::sync::Notify) -> Result<(), String> {
    let work: Option<(i64, String, String, String, String)> = sqlx::query_as(
        "SELECT g.id,g.tx_hash,g.wallet,g.token_id,g.side FROM signal_groups g \
         JOIN signal_group_slots s ON s.group_id=g.id AND s.slot=0 \
         JOIN leader_events e ON e.id=s.event_id JOIN leader_policy p ON p.leader_id=g.leader_id \
         WHERE g.state='open' AND g.next_check_at<=strftime('%Y-%m-%dT%H:%M:%fZ','now') \
         AND EXISTS(SELECT 1 FROM signal_group_snapshots snap WHERE snap.group_id=g.id) \
         AND julianday(e.occurred_at)>=julianday('now')-p.max_signal_age_seconds/86400.0 \
         AND julianday(e.observed_at)>=julianday('now')-p.decision_window_seconds/86400.0 \
         ORDER BY g.next_check_at,g.id LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())?;
    let Some((id, tx, wallet, token, side)) = work else {
        return Ok(());
    };
    // Bound the whole attempt, not just each HTTP request. No DB transaction is
    // held over the network, and neither feed waits for this worker.
    let result = tokio::time::timeout(Duration::from_secs(15), async {
        let proof = rpc.prove_signal_group(&tx, &wallet, &token, &side).await?;
        super::groups::confirm(pool, &proof).await
    })
    .await
    .unwrap_or_else(|_| Err("signal receipt deadline exceeded".into()));
    let error = result.as_ref().err().cloned();
    sqlx::query("UPDATE signal_groups SET last_error=?,next_check_at=strftime('%Y-%m-%dT%H:%M:%fZ','now','+10 seconds') WHERE id=?")
        .bind(error).bind(id).execute(pool).await.map_err(|e|e.to_string())?;
    if let Ok(added) = result {
        if added > 0 {
            wakeup.notify_one();
        }
    }
    Ok(())
}
