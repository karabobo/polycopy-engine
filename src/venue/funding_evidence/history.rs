//! Complete history assembled from bounded, independently verified segments.
//! Checkpoints record progress; every resumed segment is re-proved from RPCs.
use super::*;

pub(super) struct NoProgress;
#[async_trait::async_trait]
impl FundingProgress for NoProgress {
    async fn load(&self, _: &ReconciliationRequest) -> Result<Vec<CashCheckpoint>, String> {
        Ok(vec![])
    }
    async fn save(&self, _: &ReconciliationRequest, _: &CashCheckpoint) -> Result<(), String> {
        Ok(())
    }
    async fn invalidate(&self, _: &ReconciliationRequest, _: u64) -> Result<(), String> {
        Ok(())
    }
}

pub(super) struct CashHistory {
    pub cursor: Anchor,
    pub balance: Decimal,
    pub settlements: Vec<CashSettlement>,
    pub transfers: Vec<Value>,
    pub checkpoints: Vec<CashCheckpoint>,
}
impl CashHistory {
    pub fn validate_checkpoints(
        &self,
        cached: &[CashCheckpoint],
        target: u64,
    ) -> Result<(), String> {
        let mut cursor = self.cursor.clone();
        for checkpoint in cached {
            if checkpoint.start != cursor
                || checkpoint.end.number <= cursor.number
                || checkpoint.end.number - cursor.number > 20_000
                || checkpoint.end.number > target
            {
                return Err(
                    "funding checkpoint gap, overlap or regressed finalized history".into(),
                );
            }
            cursor = checkpoint.end.clone();
        }
        Ok(())
    }
    pub fn verify_totals(&mut self, request: &ReconciliationRequest) -> Result<(), String> {
        let mut identities = BTreeSet::new();
        for settlement in &self.settlements {
            if !identities.insert((&settlement.transaction_hash, settlement.log_index)) {
                return Err("duplicate settlement identity across funding segments".into());
            }
        }
        let mut transfers = BTreeMap::new();
        for log in &self.transfers {
            insert_log(&mut transfers, log, false)?;
        }
        for obligation in &request.obligations {
            let total = self
                .settlements
                .iter()
                .filter(|s| s.attempt_id == obligation.attempt_id)
                .try_fold(Decimal::ZERO, |total, s| {
                    total
                        .checked_add(amount(&s.shares)?)
                        .ok_or_else(|| "share total overflow".to_owned())
                })?;
            if total != amount(&obligation.filled_qty)? {
                return Err("settlement shares do not cover the accounted receipt exactly".into());
            }
        }
        self.settlements.sort_by(|a, b| {
            (&a.transaction_hash, a.log_index).cmp(&(&b.transaction_hash, b.log_index))
        });
        Ok(())
    }
}
impl Rpc {
    pub(super) async fn agreed_funding_anchor(&self, number: u64) -> Result<Anchor, String> {
        let mut agreed = None;
        for url in &self.endpoints {
            let anchor = self
                .funding_anchor(url, json!(format!("0x{number:x}")))
                .await?;
            if anchor.number != number || agreed.as_ref().is_some_and(|prior| prior != &anchor) {
                return Err("funding RPC providers disagree on canonical anchor".into());
            }
            agreed = Some(anchor);
        }
        agreed.ok_or_else(|| "missing funding RPC providers".into())
    }
    pub(super) async fn current_funding_anchor(&self) -> Result<Anchor, String> {
        let mut height = u64::MAX;
        for url in &self.endpoints {
            height = height.min(self.funding_anchor(url, json!("finalized")).await?.number);
        }
        let anchor = self.agreed_funding_anchor(height).await?;
        if !(0..=120_000).contains(&(chrono::Utc::now().timestamp_millis() - anchor.timestamp_ms)) {
            return Err("finalized funding anchor is stale".into());
        }
        Ok(anchor)
    }
    pub(super) async fn start_cash_history(
        &self,
        request: &ReconciliationRequest,
        target: &Anchor,
    ) -> Result<CashHistory, String> {
        let start = request
            .previous_anchor
            .as_ref()
            .map_or(request.binding.history_start_block, |a| a.number);
        if target.number < start {
            return Err("funding anchor regressed".into());
        }
        let before = self.agreed_funding_anchor(start).await?;
        if request
            .previous_anchor
            .as_ref()
            .is_some_and(|old| old != &before)
        {
            return Err("previous funding anchor is no longer canonical".into());
        }
        let mut attempts = BTreeSet::new();
        let mut orders = BTreeSet::new();
        for obligation in &request.obligations {
            if obligation.submitted_ms <= before.timestamp_ms
                || obligation.mature_after_ms > target.timestamp_ms
            {
                return Err("funding scan does not cover complete mature order lifetime".into());
            }
            verify_envelope_binding(&obligation.envelope, &request.binding)?;
            if !attempts.insert(obligation.attempt_id)
                || !orders.insert(
                    obligation
                        .envelope
                        .expected_taker_order_id
                        .to_ascii_lowercase(),
                )
            {
                return Err("duplicate obligation or signed order in funding inventory".into());
            }
        }
        let mut balance = None;
        for url in &self.endpoints {
            let observed = self.funding_balance(url, &request.binding, &before).await?;
            if balance.is_some_and(|old| old != observed) {
                return Err("opening cash providers disagree".into());
            }
            balance = Some(observed);
        }
        Ok(CashHistory {
            cursor: before,
            balance: balance.ok_or("missing opening balance")?,
            settlements: vec![],
            transfers: vec![],
            checkpoints: vec![],
        })
    }
    pub(super) async fn collect_cash_through<P: FundingProgress>(
        &self,
        request: &ReconciliationRequest,
        history: &mut CashHistory,
        target: &Anchor,
        cached: &[CashCheckpoint],
        progress: &P,
    ) -> Result<(), String> {
        loop {
            let prior = cached
                .iter()
                .find(|c| c.start.number == history.cursor.number);
            let height = prior.map_or(
                history
                    .cursor
                    .number
                    .saturating_add(20_000)
                    .min(target.number),
                |c| c.end.number,
            );
            let end = self.agreed_funding_anchor(height).await?;
            let mut consensus = None;
            for url in &self.endpoints {
                let snapshot = self
                    .funding_segment(url, request, &history.cursor, &end)
                    .await?;
                if consensus.as_ref().is_some_and(|old| old != &snapshot) {
                    return Err("funding RPC providers disagree on cash segment".into());
                }
                consensus = Some(snapshot);
            }
            let snapshot = consensus.ok_or("missing cash segment providers")?;
            if snapshot.4 != history.balance {
                return Err("cash segments disagree on their shared boundary balance".into());
            }
            let raw =
                serde_json::to_vec(&(&history.cursor, history.balance.to_string(), &snapshot))
                    .map_err(|_| "cannot encode funding segment")?;
            let checkpoint = CashCheckpoint {
                start: history.cursor.clone(),
                end: end.clone(),
                evidence_digest: format!("{:x}", alloy::primitives::keccak256(raw)),
            };
            if prior.is_some_and(|old| old != &checkpoint) {
                progress
                    .invalidate(request, checkpoint.start.number)
                    .await?;
                return Err(
                    "persisted funding segment differs from independently verified evidence".into(),
                );
            }
            if end.number > history.cursor.number {
                progress.save(request, &checkpoint).await?;
            }
            history.checkpoints.push(checkpoint);
            history.cursor = end;
            history.balance = snapshot.1;
            history.settlements.extend(snapshot.2);
            history.transfers.extend(snapshot.3);
            if history.cursor.number == target.number {
                return Ok(());
            }
        }
    }
}
