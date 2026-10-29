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
        if request.binding.chain_id != 137 || request.binding.history_start_block == 0 {
            return Err("unsupported chain or missing audit boundary".into());
        }
        for value in [
            &request.binding.signer,
            &request.binding.holder,
            &request.binding.collateral,
        ] {
            address_topic(value)?;
        }
        let mut height = u64::MAX;
        for url in &self.endpoints {
            if hex(&self.call(url, "eth_chainId", json!([])).await?)? != request.binding.chain_id {
                return Err("funding chain mismatch".into());
            }
            let impossible = Anchor {
                number: 0,
                hash: format!("0x{}", "0".repeat(64)),
                timestamp_ms: 0,
            };
            if self
                .funding_balance(url, &request.binding, &impossible)
                .await
                .is_ok()
            {
                return Err("RPC ignores hash-pinned state requests".into());
            }
            height = height.min(self.funding_anchor(url, json!("finalized")).await?.number);
        }
        let target = self.agreed_funding_anchor(height).await?;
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
