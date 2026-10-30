//! Cash-only reconciliation: a fresh balance, exact closed receipts, retained
//! responsibilities and existing independent zero-fill proofs. No lot adoption.
use super::*;
use crate::venue::funding_progress::{self, measure_funding_stage as measured, FundingStage};

impl Rpc {
    async fn cutover_anchor(&self, binding: &FundingBinding) -> Result<Anchor, String> {
        if self.endpoints.len() != 2 || binding.chain_id != 137 {
            return Err("cash cutover requires two Polygon providers".into());
        }
        let mut height = u64::MAX;
        for url in &self.endpoints {
            if hex(&self.call(url, "eth_chainId", json!([])).await?)? != binding.chain_id {
                return Err("cash cutover chain mismatch".into());
            }
            let impossible = Anchor {
                number: 0,
                hash: format!("0x{}", "0".repeat(64)),
                timestamp_ms: 0,
            };
            if self
                .funding_balance(url, binding, &impossible)
                .await
                .is_ok()
            {
                return Err("RPC ignores hash-pinned state requests".into());
            }
            height = height.min(self.funding_anchor(url, json!("finalized")).await?.number);
        }
        self.agreed_funding_anchor(height).await
    }
    pub async fn prove_cash_cutover<V: FundingVenueAudit + CashOrderReader>(
        &self,
        request: ReconciliationRequest,
        venue: &V,
    ) -> Result<VerifiedReconciliation, String> {
        measured(
            FundingStage::Cutover,
            self.prove_cash_cutover_inner(request, venue),
        )
        .await
    }
    async fn prove_cash_cutover_inner<V: FundingVenueAudit + CashOrderReader>(
        &self,
        request: ReconciliationRequest,
        venue: &V,
    ) -> Result<VerifiedReconciliation, String> {
        if !request.cash_cutover || !request.tracked_positions.is_empty() {
            return Err("cash cutover requires a cash-only capture".into());
        }
        measured(
            FundingStage::VenueAuditInitial,
            venue.audit_quiescent(&request),
        )
        .await?;
        let anchor = measured(
            FundingStage::InitialAnchor,
            self.cutover_anchor(&request.binding),
        )
        .await?;
        if let Some(previous) = &request.previous_anchor {
            if previous.number > anchor.number
                || self.agreed_funding_anchor(previous.number).await? != *previous
            {
                return Err("previous cash boundary changed".into());
            }
        }
        let indexed = super::cutover_batch::IndexedReader {
            venue,
            index: venue.cash_trade_snapshot(&request.binding).await?.map(super::cutover_batch::TradeIndex::new).transpose()?,
            anchor: &anchor,
        };
        let scoped = self.cash_proof_scope();
        let mut members = Vec::<CashCutoverMember>::new();
        let mut owners = BTreeMap::<String, (&CashObligation, usize)>::new();
        let mut settlements = Vec::new();
        let mut zero_fill_attempts = Vec::new();
        for (index, obligation) in request.obligations.iter().enumerate() {
            funding_progress::obligation(index + 1, request.obligations.len(), async {
            let env = &obligation.envelope;
            let signed = verify_envelope_binding(env, &request.binding)?;
            let hash = env.expected_taker_order_id.to_ascii_lowercase();
            if let Some((prior, index)) = owners.get(&hash) {
                if prior.envelope != *env {
                    return Err("conflicting cutover order aliases".into());
                }
                let owner = &members[*index];
                members.push(CashCutoverMember {
                    attempt_id: obligation.attempt_id,
                    owner_attempt_id: owner.attempt_id,
                    included: owner.included,
                    retained: "0".into(),
                    covered_qty: owner.covered_qty.clone(),
                    covered_principal: owner.covered_principal.clone(),
                });
                return Ok(());
            }
            owners.insert(hash, (obligation, members.len()));
            let mut member = CashCutoverMember {
                attempt_id: obligation.attempt_id,
                owner_attempt_id: obligation.attempt_id,
                included: false,
                retained: "0".into(),
                covered_qty: "0".into(),
                covered_principal: "0".into(),
            };
            let closed_cash = measured(FundingStage::ClosedCash,
                scoped.prove_closed_order_cash(&request.binding, env, &anchor, &indexed)).await;
            if let Ok(proof) = &closed_cash {
                member.included = true;
                member.covered_qty = proof.shares().to_string();
                member.covered_principal = proof.principal().to_string();
                for mut settlement in proof.settlements().iter().cloned() {
                    settlement.attempt_id = obligation.attempt_id;
                    settlements.push(settlement);
                }
            } else if amount(&obligation.filled_qty)? == Decimal::ZERO
                && measured(FundingStage::ZeroFill, scoped.cutover_zero(&request.binding, obligation, &anchor))
                    .await
                    .is_ok()
            {
                member.included = true;
                zero_fill_attempts.push(obligation.attempt_id);
            } else if env.side == "BUY" {
                measured(FundingStage::RetainedCash, async {
                // Use the same persisted fee curve as admission. Missing old
                // metadata cannot be silently interpreted as a zero taker fee.
                let fee = if env.post_only && env.order_type == "GTD" {
                    Decimal::ZERO
                } else {
                    let (rate, exponent, tick) =
                        request
                            .cutover_fees
                            .get(&obligation.attempt_id)
                            .ok_or_else(|| format!(
                                "unresolved BUY lacks a persisted fee ceiling; cash evidence: {}",
                                closed_cash.as_ref().err().map(String::as_str).unwrap_or("unavailable")
                            ))?;
                    crate::venue::fees::TakerFees {
                        rate: amount(rate)?,
                        exponent: *exponent,
                    }
                    .maximum_for_budget(signed.principal, amount(tick)?)?
                    .round_dp_with_strategy(6, rust_decimal::RoundingStrategy::ToPositiveInfinity)
                };
                member.retained = signed
                    .principal
                    .checked_add(fee)
                    .ok_or("retained cash overflow")?
                    .to_string();
                Ok::<(), String>(())
                }).await?;
            }
            members.push(member);
            Ok::<(), String>(())
            }).await?;
        }
        if indexed.index.is_some() {
            let final_index = venue.cash_trade_snapshot(&request.binding).await?
                .ok_or("missing final batch history")?;
            indexed.recheck(&super::cutover_batch::TradeIndex::new(final_index)?, &request, &members)?;
        }
        // Long initial inventories must not force an old balance into a fresh
        // lease. Previously proven receipts stay included in this later anchor.
        let fresh = measured(
            FundingStage::FreshAnchor,
            self.cutover_anchor(&request.binding),
        )
        .await?;
        if fresh.number < anchor.number
            || self.agreed_funding_anchor(anchor.number).await? != anchor
        {
            return Err("cash proof anchor changed".into());
        }
        let balance = measured(FundingStage::BalanceAndAllowance, async {
            let mut balance = None;
            for url in &self.endpoints {
                let current = self.funding_balance(url, &request.binding, &fresh).await?;
                if balance.is_some_and(|prior| prior != current) {
                    return Err("cash providers disagree".into());
                }
                balance = Some(current);
                if hex(&self
                    .funding_call(
                        url,
                        &request.binding.collateral,
                        &selector("decimals()"),
                        &fresh,
                    )
                    .await?)?
                    != 6
                {
                    return Err("unsupported collateral decimals".into());
                }
                for exchange in EXCHANGES {
                    if self
                        .funding_call(url, exchange, &selector("getCollateral()"), &fresh)
                        .await?
                        .as_str()
                        != Some(address_topic(&request.binding.collateral)?.as_str())
                    {
                        return Err("collateral binding mismatch".into());
                    }
                    let input = format!(
                        "{}{}{}",
                        selector("allowance(address,address)"),
                        &address_topic(&request.binding.holder)?[2..],
                        &address_topic(exchange)?[2..]
                    );
                    let raw = self
                        .funding_call(url, &request.binding.collateral, &input, &fresh)
                        .await?;
                    let allowance = U256::from_str_radix(
                        raw.as_str()
                            .and_then(|s| s.strip_prefix("0x"))
                            .ok_or("missing allowance")?,
                        16,
                    )
                    .map_err(|_| "invalid allowance")?;
                    let needed = U256::from_str(
                        &(current * Decimal::from(1_000_000)).normalize().to_string(),
                    )
                    .map_err(|_| "invalid cash units")?;
                    if allowance < needed {
                        return Err("insufficient pinned allowance".into());
                    }
                }
                let head = self.funding_anchor(url, json!("latest")).await?;
                if self.funding_balance(url, &request.binding, &head).await? != current {
                    return Err("cash changed after cutover anchor".into());
                }
            }
            balance.ok_or("no cash providers".to_owned())
        })
        .await?;
        let (venue_cash, allowance) = measured(
            FundingStage::VenueAuditFinal,
            venue.audit_quiescent(&request),
        )
        .await?;
        if venue_cash < balance || allowance < balance {
            return Err("venue vetoed cash cutover".into());
        }
        if !(0..=120_000).contains(&(chrono::Utc::now().timestamp_millis() - fresh.timestamp_ms)) {
            return Err("cash cutover anchor stale".into());
        }
        Ok(VerifiedReconciliation {
            request,
            anchor: fresh,
            balance: balance.to_string(),
            settlements,
            transfer_evidence: vec![],
            zero_fill_attempts,
            cash_members: Some(members),
            verified_at_ms: chrono::Utc::now().timestamp_millis(),
        })
    }
    async fn cutover_zero(
        &self,
        binding: &FundingBinding,
        o: &CashObligation,
        anchor: &Anchor,
    ) -> Result<(), String> {
        let start = self
            .first_block_at(
                u64::try_from(o.submitted_ms).map_err(|_| "invalid submission time")? / 1000,
            )
            .await?;
        let end = self
            .first_block_at(
                u64::try_from(o.mature_after_ms)
                    .map_err(|_| "invalid maturity")?
                    .div_ceil(1000),
            )
            .await?;
        if end > anchor.number {
            return Err("zero-fill boundary after cash anchor".into());
        }
        self.prove_zero_segmented(super::super::gtd_chain_evidence::ScanRequest {
            order_hash: &o.envelope.expected_taker_order_id,
            maker: &binding.holder,
            token: &o.envelope.token_id,
            start,
            end,
            submitted: chrono::DateTime::from_timestamp_millis(o.submitted_ms)
                .ok_or("invalid submission")?,
            settled: chrono::DateTime::from_timestamp_millis(o.mature_after_ms)
                .ok_or("invalid maturity")?,
        })
        .await?;
        Ok(())
    }
}
