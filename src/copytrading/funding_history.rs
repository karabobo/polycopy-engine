//! Durable audit progress, never a source of spendable funding authority.
//! All resumed evidence is independently re-proved by the venue verifier.
use crate::venue::funding_evidence::{CashCheckpoint, FundingProgress, ReconciliationRequest};
use sqlx::SqlitePool;

pub struct SqliteFundingProgress {
    pool: SqlitePool,
    writable: bool,
}
impl SqliteFundingProgress {
    pub fn new(pool: SqlitePool, writable: bool) -> Self {
        Self { pool, writable }
    }
}
fn db(e: sqlx::Error) -> String {
    format!("funding history progress: {e}")
}
fn key(request: &ReconciliationRequest) -> Result<(String, String), String> {
    let raw = serde_json::to_string(request).map_err(|_| "cannot encode funding inventory")?;
    Ok((
        format!("{:x}", alloy::primitives::keccak256(raw.as_bytes())),
        raw,
    ))
}
#[async_trait::async_trait]
impl FundingProgress for SqliteFundingProgress {
    async fn load(&self, request: &ReconciliationRequest) -> Result<Vec<CashCheckpoint>, String> {
        let mut tx = self.pool.begin().await.map_err(db)?;
        let exists:bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='funding_history_runs')")
            .fetch_one(&mut *tx).await.map_err(db)?;
        if !exists {
            return Ok(vec![]);
        } // A dry run never installs the migration.
        let (key, raw) = key(request)?;
        let manifest:Option<(i64,String)> = sqlx::query_as("SELECT protocol_version,request_json FROM funding_history_runs WHERE account_id=? AND inventory_key=?")
            .bind(request.account_id).bind(&key).fetch_optional(&mut *tx).await.map_err(db)?;
        let Some((version, saved)) = manifest else {
            return Ok(vec![]);
        };
        if version != 1 || saved != raw {
            return Err("funding history manifest mismatch".into());
        }
        let rows:Vec<(i64,i64,String)> = sqlx::query_as("SELECT start_block,end_block,checkpoint_json FROM funding_history_segments WHERE account_id=? AND inventory_key=? ORDER BY start_block")
            .bind(request.account_id).bind(&key).fetch_all(&mut *tx).await.map_err(db)?;
        let mut checkpoints = Vec::new();
        for (start, end, raw) in rows {
            let checkpoint: CashCheckpoint =
                serde_json::from_str(&raw).map_err(|_| "corrupt funding checkpoint")?;
            if u64::try_from(start).ok() != Some(checkpoint.start.number)
                || u64::try_from(end).ok() != Some(checkpoint.end.number)
            {
                return Err("funding checkpoint bounds mismatch".into());
            }
            checkpoints.push(checkpoint);
        }
        tx.commit().await.map_err(db)?;
        Ok(checkpoints)
    }
    async fn save(
        &self,
        request: &ReconciliationRequest,
        checkpoint: &CashCheckpoint,
    ) -> Result<(), String> {
        if !self.writable {
            return Ok(());
        }
        let (key, raw) = key(request)?;
        let start =
            i64::try_from(checkpoint.start.number).map_err(|_| "checkpoint height overflow")?;
        let end = i64::try_from(checkpoint.end.number).map_err(|_| "checkpoint height overflow")?;
        if start <= 0 || end <= start || end - start > 20_000 {
            return Err("invalid checkpoint bounds".into());
        }
        let encoded = serde_json::to_string(checkpoint).map_err(|_| "cannot encode checkpoint")?;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
        let fresh =
            super::shared_funding::capture_reconciliation_with_conn(&mut tx, request.account_id)
                .await?;
        if &fresh != request {
            return Err("funding inventory changed before checkpoint".into());
        }
        sqlx::query("INSERT INTO funding_history_runs(account_id,inventory_key,protocol_version,request_json) VALUES(?,?,1,?) ON CONFLICT DO NOTHING")
            .bind(request.account_id).bind(&key).bind(&raw).execute(&mut *tx).await.map_err(db)?;
        let saved: String = sqlx::query_scalar(
            "SELECT request_json FROM funding_history_runs WHERE account_id=? AND inventory_key=?",
        )
        .bind(request.account_id)
        .bind(&key)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        if saved != raw {
            return Err("funding history inventory key collision".into());
        }
        let old:Option<String> = sqlx::query_scalar("SELECT checkpoint_json FROM funding_history_segments WHERE account_id=? AND inventory_key=? AND start_block=?")
            .bind(request.account_id).bind(&key).bind(start).fetch_optional(&mut *tx).await.map_err(db)?;
        if let Some(old) = old {
            if old != encoded {
                return Err("funding checkpoint conflict".into());
            }
        } else {
            let prior:Option<i64> = sqlx::query_scalar("SELECT MAX(end_block) FROM funding_history_segments WHERE account_id=? AND inventory_key=?")
                .bind(request.account_id).bind(&key).fetch_one(&mut *tx).await.map_err(db)?;
            let expected = prior.unwrap_or(
                i64::try_from(
                    request
                        .previous_anchor
                        .as_ref()
                        .map_or(request.binding.history_start_block, |a| a.number),
                )
                .map_err(|_| "history boundary overflow")?,
            );
            if expected != start {
                return Err("funding checkpoint gap or overlap".into());
            }
            sqlx::query("INSERT INTO funding_history_segments(account_id,inventory_key,start_block,end_block,checkpoint_json) VALUES(?,?,?,?,?)")
                .bind(request.account_id).bind(&key).bind(start).bind(end).bind(encoded).execute(&mut *tx).await.map_err(db)?;
        }
        tx.commit().await.map_err(db)
    }
    async fn invalidate(&self, request: &ReconciliationRequest, from: u64) -> Result<(), String> {
        if !self.writable {
            return Ok(());
        }
        let (key, _) = key(request)?;
        let start = request
            .previous_anchor
            .as_ref()
            .map_or(request.binding.history_start_block, |a| a.number);
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?;
        sqlx::query("DELETE FROM funding_history_segments WHERE account_id=? AND inventory_key=? AND (start_block>=? OR ?)")
            .bind(request.account_id).bind(&key).bind(i64::try_from(from).map_err(|_|"checkpoint height overflow")?).bind(from <= start)
            .execute(&mut *tx).await.map_err(db)?;
        if from <= start {
            sqlx::query("DELETE FROM funding_history_runs WHERE account_id=? AND inventory_key=?")
                .bind(request.account_id)
                .bind(key)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        tx.commit().await.map_err(db)
    }
}
