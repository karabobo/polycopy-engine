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
    funding_evidence::{
        CashOrderReader, FundingVenueAudit, ReconciliationRequest, VerifiedReconciliation,
    },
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
    async fn prove(&self, request: ReconciliationRequest)
        -> Result<VerifiedReconciliation, String>;
}

/// Proves the baseline with two hash-pinned RPC providers plus the
/// authenticated venue collateral audit.
pub struct RpcReconciliationProver<'a, V: FundingVenueAudit> {
    pub rpc: &'a Rpc,
    pub venue: &'a V,
    pub pool: &'a SqlitePool,
}

#[async_trait::async_trait]
impl<V: FundingVenueAudit + CashOrderReader> ReconciliationProver
    for RpcReconciliationProver<'_, V>
{
    async fn prove(
        &self,
        request: ReconciliationRequest,
    ) -> Result<VerifiedReconciliation, String> {
        if request.cash_cutover {
            return self.rpc.prove_cash_cutover(request, self.venue).await;
        }
        let progress = super::funding_history::SqliteFundingProgress::new(self.pool.clone(), true);
        self.rpc
            .prove_funding_with_progress(request, self.venue, &progress)
            .await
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
    let (epoch, baseline): (i64, String) =
        sqlx::query_as("SELECT epoch, baseline FROM shared_funding_accounts WHERE account_id = ?")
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

/// Off-path refresh boundary for opted-in cash accounts. Stop new admission,
/// let the existing runner drain work, then reuse the restart proof/apply path.
/// Explicit operator maintenance is never cleared here.
pub async fn refresh_cash_once_with<P: ReconciliationProver>(
    pool: &SqlitePool,
    account: i64,
    prover: &P,
) -> Result<ActivationOutcome, String> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| e.to_string())?;
    let row:Option<(String,i64,i64,i64,i64)>=sqlx::query_as(
        "SELECT a.gate,a.operator_maintenance,a.health_until_ms,a.cash_cutover,COALESCE(json_extract(e.proof_json,'$.verified_at_ms'),0)
         FROM shared_funding_accounts a LEFT JOIN shared_funding_epochs e ON e.account_id=a.account_id AND e.epoch=a.epoch WHERE a.account_id=?")
        .bind(account).fetch_optional(&mut *tx).await.map_err(|e|e.to_string())?;
    let Some((gate, maintenance, health, cash_mode, verified)) = row else {
        return Ok(ActivationOutcome::NotEnrolled);
    };
    if cash_mode == 0 {
        return Ok(ActivationOutcome::NotEnrolled);
    }
    if maintenance != 0 || gate == "maintenance" {
        return Ok(ActivationOutcome::Deferred {
            reason: "operator maintenance".into(),
        });
    }
    let now = chrono::Utc::now().timestamp_millis();
    if gate == "ready" {
        if health > now && now.saturating_sub(verified) < 60_000 {
            return Ok(ActivationOutcome::AlreadyOpen);
        }
        if health > now {
            let busy:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM copy_intents WHERE account_id=? AND status IN ('in_progress','needs_reconcile')) OR EXISTS(SELECT 1 FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE i.account_id=? AND a.status NOT IN ('rejected','finalized'))")
                .bind(account).bind(account).fetch_one(&mut *tx).await.map_err(|e|e.to_string())?;
            if busy {
                return Ok(ActivationOutcome::AlreadyOpen);
            }
        }
        super::shared_funding::invalidate_with_conn(&mut tx, account, "cash refresh boundary")
            .await?;
    }
    tx.commit().await.map_err(|e| e.to_string())?;
    activate_after_restart_with(pool, account, prover).await
}
