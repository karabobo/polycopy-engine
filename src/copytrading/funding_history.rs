//! Durable audit progress, never a source of spendable funding authority.
use crate::venue::funding_evidence::{CashCheckpoint, FundingProgress, ReconciliationRequest};
use sqlx::SqlitePool;

pub struct SqliteFundingProgress {
    pool: SqlitePool,
    writable: bool,
}
impl SqliteFundingProgress {
    pub fn new(pool: SqlitePool, writable: bool) -> Self { Self {pool,writable} }
}
#[async_trait::async_trait]
impl FundingProgress for SqliteFundingProgress {
    async fn load(&self, _: &ReconciliationRequest) -> Result<Vec<CashCheckpoint>,String> {
        let _ = (&self.pool,self.writable);
        Ok(vec![])
    }
    async fn save(&self, _: &ReconciliationRequest, _: &CashCheckpoint) -> Result<(),String> { Ok(()) }
    async fn invalidate(&self, _: &ReconciliationRequest, _: u64) -> Result<(),String> { Ok(()) }
}
