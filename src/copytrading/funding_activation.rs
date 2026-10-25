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
    /// Admission is already open; nothing to prove.
    AlreadyOpen,
    /// Admission stays closed but startup may continue: the ledger still holds
    /// unfinished work (an accepted GTD, an expired never-submitted intent, an
    /// open case, a fuse) or a transient proof failure. The runner owns the
    /// recovery of that work and this call is retried once it is quiescent.
    /// Never a reason to exit the trading process.
    Deferred { reason: String },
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
    pub pool: &'a SqlitePool,
}

#[async_trait::async_trait]
impl<V: FundingVenueAudit> ReconciliationProver for RpcReconciliationProver<'_, V> {
    async fn prove(
        &self,
        request: ReconciliationRequest,
    ) -> Result<VerifiedReconciliation, String> {
        let progress = super::funding_history::SqliteFundingProgress::new(self.pool.clone(), true);
        self.rpc.prove_funding_with_progress(request, self.venue, &progress).await
    }
}

/// Reopens shared-funding admission for one enrolled account after a restart.
///
/// The restart check has already run, so the gate is closed and the session is
/// empty. A ledger with unfinished work cannot be reconciled yet, and only the
/// runner can finish that work, so this call returns `Deferred` instead of an
/// error: the caller starts the engine with new-order admission closed, the
/// runner polls/recovers/sweeps, and the call is retried until quiescence.
/// `maintenance` remains an explicit operator refusal.
pub async fn activate_after_restart_with<P: ReconciliationProver>(
    pool: &SqlitePool,
    account: i64,
    prover: &P,
) -> Result<ActivationOutcome, String> {
    let account_row: Option<(String, i64)> = sqlx::query_as(
        "SELECT gate, operator_maintenance FROM shared_funding_accounts WHERE account_id = ?",
    )
    .bind(account)
    .fetch_optional(pool)
    .await
    .map_err(|error| error.to_string())?;
    let Some((gate, operator_maintenance)) = account_row else {
        return Ok(ActivationOutcome::NotEnrolled);
    };
    // A maintenance request is an explicit operator decision, and
    // `begin_maintenance` deliberately keeps a stricter `reconcile` gate. The
    // durable marker therefore has to block startup activation on its own;
    // otherwise a restart from reconcile would silently reopen admission.
    // Only a verified `rebase --apply` clears it.
    if operator_maintenance != 0 || gate == "maintenance" {
        return Err(
            "shared funding is in operator maintenance; run `funding_control rebase --apply` \
             with the engine stopped before starting it"
                .to_owned(),
        );
    }
    if gate == "ready" {
        return Ok(ActivationOutcome::AlreadyOpen);
    }
    let request = match capture_reconciliation(pool, account).await {
        Ok(request) => request,
        Err(message)
            if message.contains("not quiescent")
                || message.contains("independent safety gates") =>
        {
            return Ok(ActivationOutcome::Deferred { reason: message });
        }
        Err(message) => return Err(message),
    };
    let proof = match prover.prove(request).await {
        Ok(proof) => proof,
        Err(error) => {
            return Ok(ActivationOutcome::Deferred {
                reason: format!("funding proof unavailable: {error}"),
            })
        }
    };
    if let Err(error) = apply_reconciliation_evidence(pool, &proof).await {
        return Ok(ActivationOutcome::Deferred {
            reason: format!("funding proof could not be applied: {error}"),
        });
    }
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
