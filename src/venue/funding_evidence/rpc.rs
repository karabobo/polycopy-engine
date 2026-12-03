use super::*;
pub(super) type CashSnapshot = (Anchor, Decimal, Vec<CashSettlement>, Vec<Value>, Decimal);

impl Rpc {
    /// Reject a provider that serves a balance for an impossible block hash.
    /// Without this negative control a latest-state response could pass as pinned.
    async fn require_hash_pinned_balance(
        &self,
        url: &str,
        binding: &FundingBinding,
    ) -> Result<(), String> {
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
        Ok(())
    }

    pub(super) async fn verified_finalized_anchor(
        &self,
        binding: &FundingBinding,
        chain_mismatch: &'static str,
    ) -> Result<Anchor, String> {
        let mut height = u64::MAX;
        for url in &self.endpoints {
            if hex(&self.call(url, "eth_chainId", json!([])).await?)? != binding.chain_id {
                return Err(chain_mismatch.into());
            }
            self.require_hash_pinned_balance(url, binding).await?;
            height = height.min(self.funding_anchor(url, json!("finalized")).await?.number);
        }
        self.agreed_funding_anchor(height).await
    }

    /// Health is a veto/freshness observation, never a new funding baseline.
    pub async fn prove_funding_health<B: crate::venue::intl_clob::StrictAccountBalanceReader>(
        &self,
        request: HealthRequest,
        reader: &B,
    ) -> Result<VerifiedHealth, String> {
        let minimum = amount(&request.minimum_balance)?;
        let required = amount(&request.required_allowance)?;
        for url in &self.endpoints {
            if hex(&self.call(url, "eth_chainId", json!([])).await?)? != request.binding.chain_id {
                return Err("funding health chain changed".into());
            }
            self.require_hash_pinned_balance(url, &request.binding)
                .await?;
            if self
                .funding_anchor(url, json!(format!("0x{:x}", request.anchor.number)))
                .await?
                != request.anchor
            {
                return Err("adopted funding anchor is no longer canonical".into());
            }
            let head = self.funding_anchor(url, json!("latest")).await?;
            if !(0..=30_000).contains(&(chrono::Utc::now().timestamp_millis() - head.timestamp_ms))
            {
                return Err("funding health head stale".into());
            }
            if self.funding_balance(url, &request.binding, &head).await? < minimum {
                return Err("observed cash below all reserved responsibilities".into());
            }
            for exchange in EXCHANGES {
                let collateral = self
                    .funding_call(url, exchange, &selector(collateral_getter(exchange)), &head)
                    .await?;
                if collateral.as_str().is_none_or(|v| {
                    !v.eq_ignore_ascii_case(
                        &address_topic(&request.binding.collateral).unwrap_or_default(),
                    )
                }) {
                    return Err("funding collateral route changed".into());
                }
                let input = format!(
                    "{}{}{}",
                    selector("allowance(address,address)"),
                    &address_topic(&request.binding.holder)?[2..],
                    &address_topic(exchange)?[2..]
                );
                let value = self
                    .funding_call(url, &request.binding.collateral, &input, &head)
                    .await?;
                let allowance = U256::from_str_radix(
                    value
                        .as_str()
                        .and_then(|v| v.strip_prefix("0x"))
                        .ok_or("missing health allowance")?,
                    16,
                )
                .map_err(|_| "bad health allowance")?;
                let floor = U256::from_str(
                    &(required * Decimal::from(1_000_000u64))
                        .normalize()
                        .to_string(),
                )
                .map_err(|_| "bad health allowance floor")?;
                if allowance < floor {
                    return Err("funding allowance reduced".into());
                }
            }
        }
        let (balance, allowance) = reader
            .collateral_snapshot_strict()
            .await
            .map_err(|_| "funding venue health query failed")?;
        if balance < minimum || allowance < required {
            return Err("venue vetoed funding health".into());
        }
        Ok(VerifiedHealth {
            request,
            verified_at_ms: chrono::Utc::now().timestamp_millis(),
        })
    }
    pub(super) async fn funding_anchor(&self, url: &str, tag: Value) -> Result<Anchor, String> {
        let block = self
            .call(url, "eth_getBlockByNumber", json!([tag, false]))
            .await?;
        Ok(Anchor {
            number: hex(&block["number"])?,
            hash: digest(&block["hash"])?,
            timestamp_ms: i64::try_from(hex(&block["timestamp"])?)
                .map_err(|_| "invalid block time")?
                .checked_mul(1000)
                .ok_or("block time overflow")?,
        })
    }
    pub(super) async fn funding_call(
        &self,
        url: &str,
        to: &str,
        data: &str,
        anchor: &Anchor,
    ) -> Result<Value, String> {
        self.call(
            url,
            "eth_call",
            json!([{ "to":to,"data":data },{"blockHash":anchor.hash,"requireCanonical":true}]),
        )
        .await
    }
    pub(super) async fn funding_balance(
        &self,
        url: &str,
        binding: &FundingBinding,
        anchor: &Anchor,
    ) -> Result<Decimal, String> {
        let input = format!(
            "{}{}",
            selector("balanceOf(address)"),
            &address_topic(&binding.holder)?[2..]
        );
        let value = self
            .funding_call(url, &binding.collateral, &input, anchor)
            .await?;
        atomic(
            value
                .as_str()
                .and_then(|v| v.strip_prefix("0x"))
                .ok_or("missing pinned balance")?,
        )
    }
    /// Two configured HTTPS providers, finalized canonical blocks and EIP-1898
    /// calls. No latest/height fallback is permitted for the new baseline.
    pub async fn prove_funding<V: FundingVenueAudit>(
        &self,
        request: ReconciliationRequest,
        venue: &V,
    ) -> Result<VerifiedReconciliation, String> {
        self.prove_funding_with_progress(request, venue, &super::history::NoProgress)
            .await
    }

    pub async fn prove_funding_with_progress<V: FundingVenueAudit, P: FundingProgress>(
        &self,
        request: ReconciliationRequest,
        venue: &V,
        progress: &P,
    ) -> Result<VerifiedReconciliation, String> {
        request.binding.validate_history_boundary()?;
        let _ = venue.audit_quiescent(&request).await?;
        let target = self
            .verified_finalized_anchor(&request.binding, "funding chain mismatch")
            .await?;
        let mut history = self.start_cash_history(&request, &target).await?;
        let cached = match progress.load(&request).await {
            Ok(cached) => cached,
            Err(error) => {
                progress.invalidate(&request, history.cursor.number).await?;
                return Err(error);
            }
        };
        if let Err(error) = history.validate_checkpoints(&cached, target.number) {
            progress.invalidate(&request, history.cursor.number).await?;
            return Err(error);
        }
        self.collect_cash_through(&request, &mut history, &target, &cached, progress)
            .await?;
        let anchor = history.cursor.clone();
        let mut zero_fill_attempts = Vec::new();
        for obligation in &request.obligations {
            if amount(&obligation.filled_qty)? != Decimal::ZERO {
                continue;
            }
            let submitted = chrono::DateTime::from_timestamp_millis(obligation.submitted_ms)
                .ok_or("invalid submitted time")?;
            let settled = chrono::DateTime::from_timestamp_millis(obligation.mature_after_ms)
                .ok_or("invalid settled time")?;
            let start = self
                .first_block_at(
                    u64::try_from(obligation.submitted_ms).map_err(|_| "invalid submitted time")?
                        / 1000,
                )
                .await?;
            // Cash needs a fresh finalized anchor; absence needs an older,
            // fully mature order boundary. Reusing the fresh tip would keep
            // moving the 128-block finality target on every retry.
            let settled_seconds = u64::try_from(obligation.mature_after_ms)
                .map_err(|_| "invalid settled time")?
                .div_ceil(1000);
            let end = self.first_block_at(settled_seconds).await?;
            if end > anchor.number {
                return Err("zero-fill boundary is after funding anchor".into());
            }
            // Separate exact-hash absence proof with non-empty all-exchange
            // controls. Missing authenticated trade history is never enough.
            self.prove_zero_segmented(super::super::gtd_chain_evidence::ScanRequest {
                order_hash: &obligation.envelope.expected_taker_order_id,
                maker: &request.binding.holder,
                token: &obligation.envelope.token_id,
                start,
                end,
                submitted,
                settled,
            })
            .await?;
            zero_fill_attempts.push(obligation.attempt_id);
        }
        // Collection may take longer than the baseline freshness lease. Extend
        // to a newly agreed finalized tip after all historical/absence work.
        for _ in 0..3 {
            let target = self.current_funding_anchor().await?;
            if target.number < history.cursor.number {
                return Err("finalized funding height regressed".into());
            }
            if target.number == history.cursor.number {
                break;
            }
            self.collect_cash_through(&request, &mut history, &target, &[], progress)
                .await?;
        }
        history.verify_totals(&request)?;
        let anchor = history.cursor.clone();
        let balance = history.balance;
        let settlements = history.settlements;
        let transfer_evidence = history.transfers;
        let (venue_balance, venue_allowance) = venue.audit_quiescent(&request).await?;
        if venue_balance < balance || venue_allowance < balance {
            return Err("venue cash/allowance vetoes candidate baseline".into());
        }
        for checkpoint in &history.checkpoints {
            if self.agreed_funding_anchor(checkpoint.start.number).await? != checkpoint.start
                || self.agreed_funding_anchor(checkpoint.end.number).await? != checkpoint.end
            {
                progress
                    .invalidate(&request, checkpoint.start.number)
                    .await?;
                return Err("funding history changed during audit".into());
            }
        }
        for url in &self.endpoints {
            if self
                .funding_anchor(url, json!(format!("0x{:x}", anchor.number)))
                .await?
                != anchor
            {
                return Err("funding anchor changed during audit".into());
            }
            let head = self.funding_anchor(url, json!("latest")).await?;
            if self.funding_balance(url, &request.binding, &head).await? != balance {
                return Err("cash changed after candidate anchor".into());
            }
        }
        if !(0..=120_000).contains(&(chrono::Utc::now().timestamp_millis() - anchor.timestamp_ms)) {
            return Err("finalized funding anchor became stale during audit".into());
        }
        Ok(VerifiedReconciliation {
            request,
            anchor,
            balance: balance.to_string(),
            settlements,
            transfer_evidence,
            zero_fill_attempts,
            cash_members: None,
            verified_at_ms: chrono::Utc::now().timestamp_millis(),
        })
    }

    pub(super) async fn funding_segment(
        &self,
        url: &str,
        request: &ReconciliationRequest,
        before: &Anchor,
        anchor: &Anchor,
    ) -> Result<CashSnapshot, String> {
        let binding = &request.binding;
        let start = before.number;
        if anchor.number < start || anchor.number - start > 20_000 {
            return Err("funding audit exceeds bounded complete scan window".into());
        }
        if self
            .funding_anchor(url, json!(format!("0x{start:x}")))
            .await?
            != *before
        {
            return Err("previous funding anchor is no longer canonical".into());
        }
        let decimals = self
            .funding_call(url, &binding.collateral, &selector("decimals()"), anchor)
            .await?;
        if hex(&decimals)? != 6 {
            return Err("unsupported collateral decimals".into());
        }
        let balance = self.funding_balance(url, binding, anchor).await?;
        let initial = self.funding_balance(url, binding, before).await?;
        for exchange in EXCHANGES {
            let collateral = self
                .funding_call(
                    url,
                    exchange,
                    &selector(collateral_getter(exchange)),
                    anchor,
                )
                .await?;
            if collateral.as_str().is_none_or(|v| {
                !v.eq_ignore_ascii_case(&address_topic(&binding.collateral).unwrap_or_default())
            }) {
                return Err("exchange collateral binding mismatch".into());
            }
            let input = format!(
                "{}{}{}",
                selector("allowance(address,address)"),
                &address_topic(&binding.holder)?[2..],
                &address_topic(exchange)?[2..]
            );
            let allowance = self
                .funding_call(url, &binding.collateral, &input, anchor)
                .await?;
            let allowance = U256::from_str_radix(
                allowance
                    .as_str()
                    .and_then(|v| v.strip_prefix("0x"))
                    .ok_or("missing allowance")?,
                16,
            )
            .map_err(|_| "invalid allowance")?;
            let needed = U256::from_str(
                &(balance * Decimal::from(1_000_000u64))
                    .normalize()
                    .to_string(),
            )
            .map_err(|_| "invalid working amount")?;
            if allowance < needed {
                return Err("insufficient pinned exchange allowance".into());
            }
        }
        let holder_topic = address_topic(&binding.holder)?;
        let mut fills = BTreeMap::new();
        let mut transfers = BTreeMap::new();
        for first in ((start + 1)..=anchor.number).step_by(100) {
            let last = (first + 99).min(anchor.number);
            for exchange in EXCHANGES {
                let logs=self.call(url,"eth_getLogs",json!([{ "address":exchange,"fromBlock":format!("0x{first:x}"),"toBlock":format!("0x{last:x}"),"topics":[TOPIC,null,holder_topic] }])).await?;
                for log in logs.as_array().ok_or("missing order settlement logs")? {
                    validate_log(log, exchange, TOPIC, first, last)?;
                    if log["topics"][2] != holder_topic {
                        return Err("settlement holder mismatch".into());
                    }
                    insert_log(&mut fills, log, false)?;
                }
            }
            for topics in [
                json!([transfer_topic(), holder_topic]),
                json!([transfer_topic(), null, holder_topic]),
            ] {
                let logs=self.call(url,"eth_getLogs",json!([{ "address":binding.collateral,"fromBlock":format!("0x{first:x}"),"toBlock":format!("0x{last:x}"),"topics":topics }])).await?;
                for log in logs.as_array().ok_or("missing collateral transfer logs")? {
                    validate_log(log, &binding.collateral, &transfer_topic(), first, last)?;
                    if log["topics"][1] != holder_topic && log["topics"][2] != holder_topic {
                        return Err("transfer holder mismatch".into());
                    }
                    insert_log(&mut transfers, log, true)?;
                }
            }
        }
        let mut net = Decimal::ZERO;
        for log in transfers.values() {
            self.verify_funding_log(url, log, anchor).await?;
            net = net
                .checked_add(transfer_delta(log, &holder_topic)?)
                .ok_or("transfer sum overflow")?;
        }
        if initial.checked_add(net).ok_or("cash flow overflow")? != balance {
            return Err("complete holder cash flow does not reconcile pinned balances".into());
        }
        let mut settlements = Vec::new();
        let mut seen_receipts = BTreeSet::new();
        for log in fills.values() {
            let receipt = self.verify_funding_log(url, log, anchor).await?;
            let transaction = digest(&log["transactionHash"])?;
            if seen_receipts.insert(transaction.clone()) {
                verify_receipt_cash(&receipt, binding)?;
            }
            let hash = digest(&log["topics"][1])?;
            let Some(obligation) = request.obligations.iter().find(|o| {
                o.envelope
                    .expected_taker_order_id
                    .eq_ignore_ascii_case(&hash)
            }) else {
                continue;
            };
            let signed = verify_envelope_binding(&obligation.envelope, binding)?;
            if log["address"]
                .as_str()
                .is_none_or(|address| !address.eq_ignore_ascii_case(&signed.exchange))
            {
                return Err("settlement exchange differs from signed domain".into());
            }
            let data = log["data"].as_str().ok_or("missing settlement data")?;
            let (shares, principal, fee, cash_delta) = decode_cash(data)?;
            let token =
                U256::from_str_radix(&data[66..130], 16).map_err(|_| "invalid settled token")?;
            let side = if cash_delta < Decimal::ZERO {
                "BUY"
            } else {
                "SELL"
            };
            if token.to_string() != obligation.envelope.token_id || side != obligation.envelope.side
            {
                return Err("order settlement token/side mismatch".into());
            }
            // A budget FAK's signed ratio includes SDK share truncation.
            // Bind settlement to those exact amounts, retaining the existing
            // one collateral atomic-unit allowance for fill rounding.
            let limit_cost = if signed.budget_buy {
                shares
                    .checked_mul(signed.principal)
                    .and_then(|cost| cost.checked_div(signed.shares))
            } else {
                shares.checked_mul(amount(&obligation.envelope.price)?)
            }
            .ok_or("settlement price overflow")?;
            if (side == "BUY"
                && principal
                    > limit_cost
                        .checked_add(Decimal::new(1, 6))
                        .ok_or("settlement price overflow")?)
                || (side == "SELL"
                    && principal
                        .checked_add(Decimal::new(1, 6))
                        .ok_or("settlement price overflow")?
                        < limit_cost)
            {
                return Err("settlement violates signed price".into());
            }
            settlements.push(CashSettlement {
                attempt_id: obligation.attempt_id,
                transaction_hash: transaction,
                log_index: hex(&log["logIndex"])?,
                block_hash: digest(&log["blockHash"])?,
                shares: shares.to_string(),
                principal: principal.to_string(),
                fee: fee.to_string(),
                cash_delta: cash_delta.to_string(),
            });
        }
        settlements.sort_by(|a, b| {
            (&a.transaction_hash, a.log_index).cmp(&(&b.transaction_hash, b.log_index))
        });
        Ok((
            anchor.clone(),
            balance,
            settlements,
            transfers.into_values().collect(),
            initial,
        ))
    }

    async fn verify_funding_log(
        &self,
        url: &str,
        log: &Value,
        anchor: &Anchor,
    ) -> Result<Value, String> {
        let number = hex(&log["blockNumber"])?;
        let block = self
            .funding_anchor(url, json!(format!("0x{number:x}")))
            .await?;
        if block.number != number
            || number > anchor.number
            || block.hash != digest(&log["blockHash"])?
        {
            return Err("settlement is not on anchor canonical chain".into());
        }
        let tx = digest(&log["transactionHash"])?;
        let receipt = self
            .call(url, "eth_getTransactionReceipt", json!([tx]))
            .await?;
        if hex(&receipt["status"])? != 1
            || digest(&receipt["transactionHash"])? != tx
            || digest(&receipt["blockHash"])? != block.hash
            || hex(&receipt["blockNumber"])? != number
            || receipt["logs"]
                .as_array()
                .is_none_or(|logs| !logs.iter().any(|entry| same_log(entry, log)))
        {
            return Err("settlement lacks successful matching receipt".into());
        }
        Ok(receipt)
    }
}
