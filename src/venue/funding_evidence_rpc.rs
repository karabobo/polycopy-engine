use super::*;
type CashSnapshot=(Anchor,Decimal,Vec<CashSettlement>,Vec<Value>);

impl Rpc {
    async fn funding_anchor(&self,url:&str,tag:Value)->Result<Anchor,String> {
        let block=self.call(url,"eth_getBlockByNumber",json!([tag,false])).await?;
        Ok(Anchor{number:hex(&block["number"])?,hash:digest(&block["hash"])?,
            timestamp_ms:i64::try_from(hex(&block["timestamp"])?).map_err(|_|"invalid block time")?.checked_mul(1000).ok_or("block time overflow")?})
    }
    async fn funding_call(&self,url:&str,to:&str,data:&str,anchor:&Anchor)->Result<Value,String> {
        self.call(url,"eth_call",json!([{ "to":to,"data":data },{"blockHash":anchor.hash,"requireCanonical":true}])).await
    }
    async fn funding_balance(&self,url:&str,binding:&FundingBinding,anchor:&Anchor)->Result<Decimal,String> {
        let input=format!("{}{}",selector("balanceOf(address)"),&address_topic(&binding.holder)?[2..]);
        let value=self.funding_call(url,&binding.collateral,&input,anchor).await?;
        atomic(value.as_str().and_then(|v|v.strip_prefix("0x")).ok_or("missing pinned balance")?)
    }
    /// Two configured HTTPS providers, finalized canonical blocks and EIP-1898
    /// calls. No latest/height fallback is permitted for the new baseline.
    pub async fn prove_funding<V:FundingVenueAudit>(&self,request:ReconciliationRequest,venue:&V)->Result<VerifiedReconciliation,String> {
        if request.binding.chain_id!=137 || request.binding.history_start_block==0 {return Err("unsupported chain or missing audit boundary".into());}
        for value in [&request.binding.signer,&request.binding.holder,&request.binding.collateral] {address_topic(value)?;}
        let _=venue.audit_quiescent(&request).await?;
        let mut height=u64::MAX;
        for url in &self.endpoints {
            if hex(&self.call(url,"eth_chainId",json!([])).await?)?!=request.binding.chain_id {return Err("funding chain mismatch".into());}
            // Negative control: a provider ignoring blockHash would otherwise
            // make two latest-state reads appear to prove an anchored balance.
            let impossible=Anchor{number:0,hash:format!("0x{}","0".repeat(64)),timestamp_ms:0};
            if self.funding_balance(url,&request.binding,&impossible).await.is_ok() {return Err("RPC ignores hash-pinned state requests".into());}
            height=height.min(self.funding_anchor(url,json!("finalized")).await?.number);
        }
        let mut consensus:Option<CashSnapshot>=None;
        for url in &self.endpoints {
            let anchor=self.funding_anchor(url,json!(format!("0x{height:x}"))).await?;
            let age=chrono::Utc::now().timestamp_millis()-anchor.timestamp_ms;
            if !(0..=120_000).contains(&age) || anchor.number!=height {return Err("finalized funding anchor is stale or invalid".into());}
            let snapshot=self.funding_snapshot(url,&request,&anchor).await?;
            if consensus.as_ref().is_some_and(|old|old!=&snapshot) {return Err("funding RPC providers disagree".into());}
            consensus=Some(snapshot);
        }
        let (anchor,balance,settlements,transfer_evidence)=consensus.ok_or("missing funding RPC providers")?;
        let (venue_balance,venue_allowance)=venue.audit_quiescent(&request).await?;
        if venue_balance<balance || venue_allowance<balance {return Err("venue cash/allowance vetoes candidate baseline".into());}
        for url in &self.endpoints {
            if self.funding_anchor(url,json!(format!("0x{:x}",anchor.number))).await?!=anchor {return Err("funding anchor changed during audit".into());}
            let head=self.funding_anchor(url,json!("latest")).await?;
            if self.funding_balance(url,&request.binding,&head).await?!=balance {return Err("cash changed after candidate anchor".into());}
        }
        Ok(VerifiedReconciliation{request,anchor,balance:balance.to_string(),settlements,transfer_evidence,verified_at_ms:chrono::Utc::now().timestamp_millis()})
    }

    async fn funding_snapshot(&self,url:&str,request:&ReconciliationRequest,anchor:&Anchor)->Result<CashSnapshot,String> {
        let binding=&request.binding;
        let start=request.previous_anchor.as_ref().map(|a|a.number).unwrap_or(binding.history_start_block);
        if anchor.number<start || anchor.number-start>20_000 {return Err("funding audit exceeds bounded complete scan window".into());}
        let before=self.funding_anchor(url,json!(format!("0x{start:x}"))).await?;
        if before.number!=start || request.previous_anchor.as_ref().is_some_and(|old|old!=&before) {return Err("previous funding anchor is no longer canonical".into());}
        for obligation in &request.obligations {
            if obligation.submitted_ms<=before.timestamp_ms || obligation.mature_after_ms>anchor.timestamp_ms {
                return Err("funding scan does not cover complete mature order lifetime".into());
            }
            verify_envelope_binding(&obligation.envelope,binding)?;
        }
        let decimals=self.funding_call(url,&binding.collateral,&selector("decimals()"),anchor).await?;
        if hex(&decimals)?!=6 {return Err("unsupported collateral decimals".into());}
        let balance=self.funding_balance(url,binding,anchor).await?;
        let initial=self.funding_balance(url,binding,&before).await?;
        for exchange in EXCHANGES {
            let collateral=self.funding_call(url,exchange,&selector("getCollateral()"),anchor).await?;
            if collateral.as_str().is_none_or(|v|!v.eq_ignore_ascii_case(&address_topic(&binding.collateral).unwrap_or_default())) {return Err("exchange collateral binding mismatch".into());}
            let input=format!("{}{}{}",selector("allowance(address,address)"),&address_topic(&binding.holder)?[2..],&address_topic(exchange)?[2..]);
            let allowance=self.funding_call(url,&binding.collateral,&input,anchor).await?;
            let allowance=U256::from_str_radix(allowance.as_str().and_then(|v|v.strip_prefix("0x")).ok_or("missing allowance")?,16).map_err(|_|"invalid allowance")?;
            let needed=U256::from_str(&(balance*Decimal::from(1_000_000u64)).normalize().to_string()).map_err(|_|"invalid working amount")?;
            if allowance<needed {return Err("insufficient pinned exchange allowance".into());}
        }
        let holder_topic=address_topic(&binding.holder)?;
        let mut fills=BTreeMap::new();
        let mut transfers=BTreeMap::new();
        for first in ((start+1)..=anchor.number).step_by(100) {
            let last=(first+99).min(anchor.number);
            for exchange in EXCHANGES {
                let logs=self.call(url,"eth_getLogs",json!([{ "address":exchange,"fromBlock":format!("0x{first:x}"),"toBlock":format!("0x{last:x}"),"topics":[TOPIC,null,holder_topic] }])).await?;
                for log in logs.as_array().ok_or("missing order settlement logs")? {
                    validate_log(log,exchange,TOPIC,first,last)?;
                    if log["topics"][2]!=holder_topic {return Err("settlement holder mismatch".into());}
                    insert_log(&mut fills,log,false)?;
                }
            }
            for topics in [json!([transfer_topic(),holder_topic]),json!([transfer_topic(),null,holder_topic])] {
                let logs=self.call(url,"eth_getLogs",json!([{ "address":binding.collateral,"fromBlock":format!("0x{first:x}"),"toBlock":format!("0x{last:x}"),"topics":topics }])).await?;
                for log in logs.as_array().ok_or("missing collateral transfer logs")? {
                    validate_log(log,&binding.collateral,&transfer_topic(),first,last)?;
                    if log["topics"][1]!=holder_topic && log["topics"][2]!=holder_topic {return Err("transfer holder mismatch".into());}
                    insert_log(&mut transfers,log,true)?;
                }
            }
        }
        let mut net=Decimal::ZERO;
        for log in transfers.values() {
            self.verify_funding_log(url,log,anchor).await?;
            net=net.checked_add(transfer_delta(log,&holder_topic)?).ok_or("transfer sum overflow")?;
        }
        if initial+net!=balance {return Err("complete holder cash flow does not reconcile pinned balances".into());}
        let mut settlements=Vec::new();
        let mut seen_receipts=BTreeSet::new();
        for log in fills.values() {
            let receipt=self.verify_funding_log(url,log,anchor).await?;
            let transaction=digest(&log["transactionHash"])?;
            if seen_receipts.insert(transaction.clone()) {verify_receipt_cash(&receipt,binding)?;}
            let hash=digest(&log["topics"][1])?;
            let Some(obligation)=request.obligations.iter().find(|o|o.envelope.expected_taker_order_id.eq_ignore_ascii_case(&hash)) else {continue;};
            let data=log["data"].as_str().ok_or("missing settlement data")?;
            let (shares,principal,fee,cash_delta)=decode_cash(data)?;
            let token=U256::from_str_radix(&data[66..130],16).map_err(|_|"invalid settled token")?;
            let side=if cash_delta<Decimal::ZERO {"BUY"} else {"SELL"};
            if token.to_string()!=obligation.envelope.token_id || side!=obligation.envelope.side {return Err("order settlement token/side mismatch".into());}
            let limit=amount(&obligation.envelope.price)?;
            if (side=="BUY" && principal>shares*limit+Decimal::new(1,6)) || (side=="SELL" && principal+Decimal::new(1,6)<shares*limit) {
                return Err("settlement violates signed price".into());
            }
            settlements.push(CashSettlement {attempt_id:obligation.attempt_id,transaction_hash:transaction,
                log_index:hex(&log["logIndex"])?,block_hash:digest(&log["blockHash"])?,shares:shares.to_string(),
                principal:principal.to_string(),fee:fee.to_string(),cash_delta:cash_delta.to_string()});
        }
        for obligation in &request.obligations {
            let expected=amount(&obligation.filled_qty)?;
            if expected==Decimal::ZERO {return Err("zero-fill obligation needs independent no-fill proof".into());}
            let actual=settlements.iter().filter(|s|s.attempt_id==obligation.attempt_id).try_fold(Decimal::ZERO,|total,s|Ok::<_,String>(total+amount(&s.shares)?))?;
            if actual!=expected {return Err("settlement shares do not cover the accounted receipt exactly".into());}
        }
        settlements.sort_by(|a,b|(&a.transaction_hash,a.log_index).cmp(&(&b.transaction_hash,b.log_index)));
        Ok((anchor.clone(),balance,settlements,transfers.into_values().collect()))
    }

    async fn verify_funding_log(&self,url:&str,log:&Value,anchor:&Anchor)->Result<Value,String> {
        let number=hex(&log["blockNumber"])?;
        let block=self.funding_anchor(url,json!(format!("0x{number:x}"))).await?;
        if block.number!=number || number>anchor.number || block.hash!=digest(&log["blockHash"])? {return Err("settlement is not on anchor canonical chain".into());}
        let tx=digest(&log["transactionHash"])?;
        let receipt=self.call(url,"eth_getTransactionReceipt",json!([tx])).await?;
        if hex(&receipt["status"])?!=1 || digest(&receipt["transactionHash"])?!=tx || digest(&receipt["blockHash"])?!=block.hash
            || hex(&receipt["blockNumber"])?!=number || receipt["logs"].as_array().is_none_or(|logs|!logs.iter().any(|entry|same_log(entry,log))) {
            return Err("settlement lacks successful matching receipt".into());
        }
        Ok(receipt)
    }
}
