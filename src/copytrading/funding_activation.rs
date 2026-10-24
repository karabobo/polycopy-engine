//! Startup bridge between the restart safety check and the runner.
//!
//! `recover_after_restart` deliberately clears the process session, the health
//! lease and the ready gate whenever the engine starts: an offline operator
//! proof was produced by a different process and cannot authorise live trading.
//! The trading process must therefore prove a fresh quiescent baseline itself
//! before admission can reopen. This module runs the same verifier and the same
//! atomic apply as the operator command, but under the engine's own session, so
//! the restart check is preserved rather than bypassed.
use super::shared_funding::{apply_reconciliation_evidence, capture_reconciliation};
use crate::venue::{
    funding_evidence::{FundingVenueAudit, ReconciliationRequest, VerifiedReconciliation},
    gtd_chain_evidence::Rpc,
};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivationOutcome {
    /// The account has no funding row; venue-based admission is unchanged.
    NotEnrolled,
    Activated {
        epoch: i64,
        anchor_block: u64,
        baseline: Decimal,
    },
}

/// Produces the verified reconciliation for one captured request. Injectable
/// so the startup decision can be tested without live RPCs.
#[async_trait::async_trait]
pub trait ReconciliationProver: Send + Sync {
    async fn prove(
        &self,
        request: ReconciliationRequest,
    ) -> Result<VerifiedReconciliation, String>;
}

/// Proves the baseline with two hash-pinned RPC providers plus the
/// authenticated venue collateral audit.
pub struct RpcReconciliationProver<'a, V: FundingVenueAudit> {
    pub rpc: &'a Rpc,
    pub venue: &'a V,
}

#[async_trait::async_trait]
impl<V: FundingVenueAudit> ReconciliationProver for RpcReconciliationProver<'_, V> {
    async fn prove(
        &self,
        request: ReconciliationRequest,
    ) -> Result<VerifiedReconciliation, String> {
        self.rpc.prove_funding(request, self.venue).await
    }
}

/// Reopens shared-funding admission for one enrolled account after a restart.
///
/// The restart check has already run, so the gate is closed and the session is
/// empty. `capture_reconciliation` additionally refuses a non-quiescent ledger,
/// and `apply_reconciliation_evidence` rechecks the epoch, revision and full
/// obligation snapshot inside the transaction that commits the new baseline,
/// the current process session and a fresh health lease. Any failure leaves
/// admission closed.
pub async fn activate_after_restart_with<P: ReconciliationProver>(
    pool: &SqlitePool,
    account: i64,
    prover: &P,
) -> Result<ActivationOutcome, String> {
    let gate: Option<String> = sqlx::query_scalar(
        "SELECT gate FROM shared_funding_accounts WHERE account_id = ?",
    )
    .bind(account)
    .fetch_optional(pool)
    .await
    .map_err(|error| error.to_string())?;
    let Some(gate) = gate else {
        return Ok(ActivationOutcome::NotEnrolled);
    };
    // `maintenance` is an explicit operator decision. The startup bridge must
    // not silently override it: the operator closes admission to repair or
    // reconcile, and only an explicit rebase with the engine stopped may
    // reopen it. Failing startup keeps that state visible instead of running
    // with a closed gate that looks healthy.
    if gate == "maintenance" {
        return Err(
            "shared funding is in operator maintenance; run `funding_control rebase --apply`              with the engine stopped before starting it"
                .to_owned(),
        );
    }
    let request = capture_reconciliation(pool, account).await?;
    let proof = prover.prove(request).await?;
    apply_reconciliation_evidence(pool, &proof).await?;
    let (epoch, baseline): (i64, String) = sqlx::query_as(
        "SELECT epoch, baseline FROM shared_funding_accounts WHERE account_id = ?",
    )
    .bind(account)
    .fetch_one(pool)
    .await
    .map_err(|error| error.to_string())?;
    let baseline: Decimal = baseline
        .parse()
        .map_err(|_| "invalid applied funding baseline".to_owned())?;
    Ok(ActivationOutcome::Activated {
        epoch,
        anchor_block: proof.anchor().number,
        baseline,
    })
}
