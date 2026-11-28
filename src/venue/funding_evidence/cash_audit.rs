//! Cash-only historical diagnostics. Deliberately not a VerifiedReconciliation.
use super::*;

#[derive(Debug, Serialize)]
pub struct CashOrderAudit {
    pub attempt_id: i64,
    pub accounted_shares: String,
    pub settled_shares: String,
    pub settled_cash_delta: String,
    pub status: &'static str,
}
#[derive(Debug, Serialize)]
pub struct CashHistoryAudit {
    pub anchor: Anchor,
    pub balance: String,
    pub orders: Vec<CashOrderAudit>,
    pub venue_checked: bool,
    pub authorizes_baseline: bool,
    pub authorizes_release: bool,
}
impl Rpc {
    /// Diagnose the complete requested chain history without requiring historical
    /// position attribution. No venue audit, absence proof, checkpoint writes or
    /// conversion to an adoptable proof. The supplied inventory must be captured
    /// separately; success alone does not establish its completeness or freshness.
    pub async fn audit_cash_history(
        &self,
        request: ReconciliationRequest,
    ) -> Result<CashHistoryAudit, String> {
        request.binding.validate_history_boundary()?;
        let target = self
            .verified_finalized_anchor(&request.binding, "funding chain mismatch")
            .await?;
        let mut history = self.start_cash_history(&request, &target).await?;
        self.collect_cash_through(&request, &mut history, &target, &[], &history::NoProgress)
            .await?;
        let mut identities = BTreeSet::new();
        for settlement in &history.settlements {
            if !identities.insert((&settlement.transaction_hash, settlement.log_index)) {
                return Err("duplicate settlement identity across funding segments".into());
            }
        }
        // Recheck every segment boundary after the scan, including both ends.
        for checkpoint in &history.checkpoints {
            if self.agreed_funding_anchor(checkpoint.start.number).await? != checkpoint.start
                || self.agreed_funding_anchor(checkpoint.end.number).await? != checkpoint.end
            {
                return Err("funding history changed during audit".into());
            }
        }
        let mut orders = Vec::new();
        for obligation in &request.obligations {
            let mut shares = Decimal::ZERO;
            let mut cash = Decimal::ZERO;
            for fill in history
                .settlements
                .iter()
                .filter(|s| s.attempt_id == obligation.attempt_id)
            {
                shares = shares
                    .checked_add(amount(&fill.shares)?)
                    .ok_or("share total overflow")?;
                cash = cash
                    .checked_add(
                        Decimal::from_str(&fill.cash_delta).map_err(|_| "invalid cash delta")?,
                    )
                    .ok_or("cash total overflow")?;
            }
            let accounted = amount(&obligation.filled_qty)?;
            orders.push(CashOrderAudit {
                attempt_id: obligation.attempt_id,
                accounted_shares: accounted.normalize().to_string(),
                settled_shares: shares.normalize().to_string(),
                settled_cash_delta: cash.normalize().to_string(),
                status: if shares != accounted {
                    "quantity_mismatch"
                } else if shares == Decimal::ZERO {
                    "absence_unproven"
                } else {
                    "matched_nonzero"
                },
            });
        }
        Ok(CashHistoryAudit {
            anchor: history.cursor,
            balance: history.balance.normalize().to_string(),
            orders,
            venue_checked: false,
            authorizes_baseline: false,
            authorizes_release: false,
        })
    }
}
