//! Background renewal of the shared-funding admission lease.
//!
//! Health evidence renews freshness only: it can never raise the baseline or
//! reopen a closed gate. This loop therefore runs entirely off the
//! signal-to-submit path. A failure changes nothing and simply lets the
//! 30-second lease expire, which closes admission (fail-closed) instead of
//! admitting against stale cash.
use super::shared_funding::{apply_health, capture_health};
use crate::venue::funding_evidence::{HealthRequest, VerifiedHealth};
use crate::venue::gtd_chain_evidence::Rpc;
use crate::venue::intl_clob::StrictAccountBalanceReader;
use sqlx::SqlitePool;

/// Must stay well under the 30 s lease that `apply_health` grants.
pub const DEFAULT_HEALTH_RENEWAL_SECONDS: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenewalOutcome {
    /// No funding row, or the account's gate is not `ready`. Nothing to do:
    /// health cannot reopen a closed gate.
    NotEnrolled,
    Renewed,
    /// The proof passed but the request advanced under it (another lane
    /// reserved or a receipt landed). The next tick captures fresh numbers.
    NotApplied,
}

/// Produces a fresh health proof for one captured request. Injectable so the
/// renewal decision can be tested without a live RPC pair.
#[async_trait::async_trait]
pub trait HealthProver: Send + Sync {
    async fn prove(&self, request: HealthRequest) -> Result<VerifiedHealth, String>;
}

/// Proves health with two hash-pinned RPC providers plus the authenticated
/// venue balance/allowance snapshot.
pub struct RpcHealthProver<'a, B: StrictAccountBalanceReader> {
    pub rpc: &'a Rpc,
    pub reader: &'a B,
}

#[async_trait::async_trait]
impl<B: StrictAccountBalanceReader + Sync> HealthProver for RpcHealthProver<'_, B> {
    async fn prove(&self, request: HealthRequest) -> Result<VerifiedHealth, String> {
        self.rpc.prove_funding_health(request, self.reader).await
    }
}

/// One renewal attempt. Never submits an order and never raises the baseline.
pub async fn renew_once_with<P: HealthProver>(
    pool: &SqlitePool,
    account: i64,
    prover: &P,
) -> Result<RenewalOutcome, String> {
    let Some(request) = capture_health(pool, account).await? else {
        return Ok(RenewalOutcome::NotEnrolled);
    };
    let proof = match prover.prove(request).await {
        Ok(proof) => proof,
        Err(error) => {
            // A cash-generation account needs a fresh boundary after a failed
            // observation. Legacy renewal retains its existing lease semantics.
            sqlx::query("UPDATE shared_funding_accounts SET gate='reconcile',health_until_ms=0,revision=revision+1,reason='cash health proof failed; refresh required' WHERE account_id=? AND cash_cutover=1 AND gate='ready'")
                .bind(account).execute(pool).await.map_err(|e|e.to_string())?;
            return Err(error);
        }
    };
    Ok(if apply_health(pool, &proof).await? {
        RenewalOutcome::Renewed
    } else {
        RenewalOutcome::NotApplied
    })
}
