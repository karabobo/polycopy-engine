use super::*;

struct ClosedVenue {
    env: PreparedOrderEnvelope,
}
#[async_trait::async_trait]
impl CashOrderReader for ClosedVenue {
    async fn cash_order(
        &self,
        _: &FundingBinding,
        _: &PreparedOrderEnvelope,
    ) -> Result<CashOrderObservation, String> {
        let order = serde_json::from_value(json!({
            "id":self.env.expected_taker_order_id,"status":"MATCHED","owner":"00000000-0000-0000-0000-000000000001",
            "maker_address":binding().holder,"market":format!("0x{}","0".repeat(64)),"asset_id":"900001","side":self.env.side,
            "original_size":"56","size_matched":"56","price":"0.5","associate_trades":["synthetic-trade"],
            "outcome":"YES","created_at":1700000000,"expiration":self.env.expires_at.as_deref().map(|s|chrono::DateTime::parse_from_rfc3339(s).unwrap().timestamp()).unwrap_or(0).to_string(),"order_type":self.env.order_type
        })).unwrap();
        let mut trade:polymarket_client_sdk_v2::clob::types::response::TradeResponse = serde_json::from_value(json!({
            "id":"synthetic-trade","taker_order_id":self.env.expected_taker_order_id,
            "market":format!("0x{}","0".repeat(64)),"asset_id":"900001","side":self.env.side,
            "size":"56","fee_rate_bps":"0","price":"0.5","status":"CONFIRMED","match_time":"1700000000","last_update":"1700000000",
            "outcome":"YES","bucket_index":0,"owner":"00000000-0000-0000-0000-000000000001","maker_address":binding().holder,
            "maker_orders":[],"transaction_hash":format!("0x{:064x}",500),"trader_side":"TAKER"
        })).unwrap();
        if self.env.order_type == "GTD" {
            trade.trader_side = polymarket_client_sdk_v2::clob::types::TraderSide::Maker;
            trade.taker_order_id = "synthetic-counterparty".into();
            trade.maker_orders.push(serde_json::from_value(json!({"order_id":self.env.expected_taker_order_id,"owner":"00000000-0000-0000-0000-000000000001","maker_address":binding().holder,"matched_amount":"56","price":"0.5","fee_rate_bps":"0","asset_id":"900001","outcome":"YES","side":self.env.side})).unwrap());
        }
        Ok(CashOrderObservation {
            order: Some(order),
            trades: vec![trade],
        })
    }
}
struct DirectRpc {
    inner: SettlementRpc,
}
#[async_trait::async_trait]
impl RpcTransport for DirectRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        assert_ne!(
            method, "eth_getLogs",
            "cutover uses exact receipts, never a historical block scan"
        );
        if method == "eth_getBlockByNumber"
            && matches!(params[0].as_str(), Some("latest" | "finalized" | "0x12c"))
        {
            return Ok(
                json!({"jsonrpc":"2.0","id":1,"result":{"number":"0x12c","hash":format!("0x{:064x}",300),"timestamp":format!("0x{:x}",self.inner.base.now)}}),
            );
        }
        self.inner.call(url, method, params).await
    }
}
#[tokio::test]
async fn cutover_proves_settled_cash_from_exact_receipts_without_log_scanning() {
    for side in ["BUY", "SELL"] {
        let now = chrono::Utc::now().timestamp();
        let env = envelope(side);
        let rpc = Rpc {
            transport: Arc::new(DirectRpc {
                inner: SettlementRpc {
                    base: FakeRpc { failure: "", now },
                    env: env.clone(),
                    bad_transfer: false,
                    wrong_exchange: false,
                    fill_amounts: None,
                },
            }),
            endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
        };
        let anchor = Anchor {
            number: 102,
            hash: format!("0x{:064x}", 102),
            timestamp_ms: (now - 5) * 1000,
        };
        let proof = rpc
            .prove_closed_order_cash(&binding(), &env, &anchor, &ClosedVenue { env: env.clone() })
            .await
            .unwrap();
        assert_eq!(proof.shares(), Decimal::from(56));
        assert_eq!(proof.principal(), Decimal::from(28));
        assert_eq!(proof.fee(), Decimal::new(5, 1));
        assert_eq!(
            proof.cash_delta(),
            if side == "BUY" {
                Decimal::new(-285, 1)
            } else {
                Decimal::new(275, 1)
            }
        );
        assert_eq!(proof.anchor(), &anchor);
    }
}

struct ChangedVenue {
    base: ClosedVenue,
    failure: &'static str,
}
#[async_trait::async_trait]
impl CashOrderReader for ChangedVenue {
    async fn cash_order(
        &self,
        b: &FundingBinding,
        e: &PreparedOrderEnvelope,
    ) -> Result<CashOrderObservation, String> {
        let mut v = self.base.cash_order(b, e).await?;
        match self.failure {
            "better-price" => {
                v.order.as_mut().unwrap().size_matched = Decimal::from(70);
                v.trades[0].size = Decimal::from(70);
            }
            "partial-maker" => {
                v.order.as_mut().unwrap().size_matched = Decimal::from(28);
                v.order.as_mut().unwrap().status = serde_json::from_value(json!("CANCELED")).unwrap();
                v.trades[0].maker_orders[0].matched_amount = Decimal::from(28);
            }
            "expiry" => {
                v.order.as_mut().unwrap().expiration = chrono::DateTime::from_timestamp(1700000001, 0).unwrap()
            }
            "pending" => v.trades[0].status = serde_json::from_value(json!("MINED")).unwrap(),
            "failed" => v.trades[0].status = serde_json::from_value(json!("FAILED")).unwrap(),
            "missing" => v.trades.clear(),
            "unrelated" => v.order.as_mut().unwrap().id = "unrelated".into(),
            "open" => v.order.as_mut().unwrap().status = serde_json::from_value(json!("LIVE")).unwrap(),
            "zero" => {
                v.order.as_mut().unwrap().size_matched = Decimal::ZERO;
                v.order.as_mut().unwrap().associate_trades.clear();
                v.trades.clear();
            }
            "duplicate" => v.trades.push(v.trades[0].clone()),
            "conflict" => {
                let mut t = v.trades[0].clone();
                t.size = Decimal::ONE;
                v.trades.push(t);
            }
            _ => {}
        }
        Ok(v)
    }
}
fn direct_rpc(env: &PreparedOrderEnvelope, now: i64) -> Rpc {
    Rpc {
        transport: Arc::new(DirectRpc {
            inner: SettlementRpc {
                base: FakeRpc { failure: "", now },
                env: env.clone(),
                bad_transfer: false,
                wrong_exchange: false,
                fill_amounts: None,
            },
        }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    }
}
#[tokio::test]
async fn cutover_rejects_order_expiry_different_from_signed_envelope() {
    let now = chrono::Utc::now().timestamp();
    let env = envelope("BUY");
    let anchor = Anchor {
        number: 102,
        hash: format!("0x{:064x}", 102),
        timestamp_ms: (now - 5) * 1000,
    };
    assert!(direct_rpc(&env, now)
        .prove_closed_order_cash(
            &binding(),
            &env,
            &anchor,
            &ChangedVenue {
                base: ClosedVenue { env: env.clone() },
                failure: "expiry"
            }
        )
        .await
        .is_err());
}

#[tokio::test]
async fn cutover_pending_failed_zero_and_incomplete_trades_cannot_release_cash() {
    let now = chrono::Utc::now().timestamp();
    let env = envelope("BUY");
    let anchor = Anchor {
        number: 102,
        hash: format!("0x{:064x}", 102),
        timestamp_ms: (now - 5) * 1000,
    };
    for failure in [
        "pending",
        "failed",
        "missing",
        "unrelated",
        "open",
        "zero",
        "conflict",
    ] {
        let result = direct_rpc(&env, now)
            .prove_closed_order_cash(
                &binding(),
                &env,
                &anchor,
                &ChangedVenue {
                    base: ClosedVenue { env: env.clone() },
                    failure,
                },
            )
            .await;
        assert!(result.is_err(), "{failure}");
    }
    let proof = direct_rpc(&env, now)
        .prove_closed_order_cash(
            &binding(),
            &env,
            &anchor,
            &ChangedVenue {
                base: ClosedVenue { env: env.clone() },
                failure: "duplicate",
            },
        )
        .await
        .unwrap();
    assert_eq!(proof.shares(), Decimal::from(56));
    assert_eq!(proof.cash_delta(), Decimal::new(-285, 1));
}
struct BrokenReceiptRpc {
    base: DirectRpc,
    failure: &'static str,
}
#[async_trait::async_trait]
impl RpcTransport for BrokenReceiptRpc {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        if self.failure == "outage" && url.ends_with('b') {
            return Err("injected RPC outage".into());
        }
        let mut v = self.base.call(url, method, params).await?;
        if method == "eth_getTransactionReceipt" {
            let r = &mut v["result"];
            match self.failure {
                "failed" => r["status"] = json!("0x0"),
                "wrong_member" => {
                    r["logs"][2]["transactionHash"] = json!(format!("0x{:064x}", 501))
                }
                "wrong_tx" => r["transactionHash"] = json!(format!("0x{:064x}", 501)),
                "fork" => r["blockHash"] = json!(format!("0x{:064x}", 999)),
                "late" => r["blockNumber"] = json!("0x100"),
                "duplicate" => {
                    let x = r["logs"][0].clone();
                    r["logs"].as_array_mut().unwrap().push(x);
                }
                "missing_fill" => {
                    r["logs"].as_array_mut().unwrap().remove(0);
                }
                "removed" => r["logs"][0]["removed"] = json!(true),
                _ => {}
            }
        }
        Ok(v)
    }
}
#[tokio::test]
async fn cutover_receipt_failure_fork_late_or_missing_cash_cannot_be_covered() {
    let now = chrono::Utc::now().timestamp();
    let env = envelope("BUY");
    let anchor = Anchor {
        number: 102,
        hash: format!("0x{:064x}", 102),
        timestamp_ms: (now - 5) * 1000,
    };
    for failure in [
        "outage",
        "failed",
        "wrong_tx",
        "wrong_member",
        "fork",
        "late",
        "duplicate",
        "missing_fill",
        "removed",
        "bad_cash",
        "wrong_exchange",
    ] {
        let rpc = Rpc {
            transport: Arc::new(BrokenReceiptRpc {
                base: DirectRpc {
                    inner: SettlementRpc {
                        base: FakeRpc { failure: "", now },
                        env: env.clone(),
                        bad_transfer: failure == "bad_cash",
                        wrong_exchange: failure == "wrong_exchange",
                        fill_amounts: None,
                    },
                },
                failure,
            }),
            endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
        };
        assert!(
            rpc.prove_closed_order_cash(
                &binding(),
                &env,
                &anchor,
                &ClosedVenue { env: env.clone() }
            )
            .await
            .is_err(),
            "{failure}"
        );
    }
}

#[tokio::test]
async fn cutover_allocation_does_not_charge_settled_cash_again_and_retains_pending_cash() {
    let now = chrono::Utc::now().timestamp();
    let env = envelope("BUY");
    let anchor = Anchor {
        number: 102,
        hash: format!("0x{:064x}", 102),
        timestamp_ms: (now - 5) * 1000,
    };
    let proof = direct_rpc(&env, now)
        .prove_closed_order_cash(&binding(), &env, &anchor, &ClosedVenue { env: env.clone() })
        .await
        .unwrap();
    let mut pending = env.clone();
    pending.size = "40".into();
    pending.buy_budget_usdc = Some("20".into());
    let mut raw: Value = serde_json::from_str(&pending.signed_order_json).unwrap();
    raw["order"]["makerAmount"] = json!("20000000");
    raw["order"]["takerAmount"] = json!("40000000");
    rehash_envelope(&mut pending, raw);
    let orders = vec![
        CutoverOrder {
            attempt_id: 1,
            envelope: env,
            maximum_fee: None,
        },
        CutoverOrder {
            attempt_id: 2,
            envelope: pending,
            maximum_fee: Some(Decimal::ZERO),
        },
    ];
    let allocation =
        allocate_cutover_cash(&binding(), &anchor, Decimal::from(100), &orders, &[proof]).unwrap();
    assert_eq!(allocation.available, Some(Decimal::from(80)));
    assert_eq!(allocation.retained, Decimal::from(20));
    assert_eq!(allocation.included_buy_cash, Decimal::new(285, 1));
    assert_eq!(allocation.orders[0].treatment, CutoverTreatment::Included);
    assert_eq!(allocation.orders[1].treatment, CutoverTreatment::Retained);
}

#[test]
fn cutover_allocation_preserves_unknown_fees_and_counts_aliases_once() {
    let anchor = Anchor {
        number: 102,
        hash: format!("0x{:064x}", 102),
        timestamp_ms: 1000,
    };
    let env = envelope("BUY");
    let unknown = vec![CutoverOrder {
        attempt_id: 1,
        envelope: env.clone(),
        maximum_fee: None,
    }];
    let allocation =
        allocate_cutover_cash(&binding(), &anchor, Decimal::from(100), &unknown, &[]).unwrap();
    assert_eq!(allocation.available, None);
    assert_eq!(
        allocation.orders[0].treatment,
        CutoverTreatment::FeeBoundMissing
    );
    let fee = Decimal::new(1, 7);
    let aliases = vec![
        CutoverOrder {
            attempt_id: 2,
            envelope: env.clone(),
            maximum_fee: Some(fee),
        },
        CutoverOrder {
            attempt_id: 1,
            envelope: env.clone(),
            maximum_fee: Some(fee),
        },
    ];
    let allocation =
        allocate_cutover_cash(&binding(), &anchor, Decimal::from(100), &aliases, &[]).unwrap();
    assert_eq!(allocation.retained, Decimal::new(28000001, 6));
    assert_eq!(allocation.available, Some(Decimal::new(71999999, 6)));
    assert_eq!(allocation.orders[1].treatment, CutoverTreatment::Alias);
    assert_eq!(allocation.orders[1].owner_attempt_id, 1);
    assert_eq!(allocation.orders[1].retained_cash, Some(Decimal::ZERO));
    let sell = vec![CutoverOrder {
        attempt_id: 1,
        envelope: envelope("SELL"),
        maximum_fee: None,
    }];
    let allocation =
        allocate_cutover_cash(&binding(), &anchor, Decimal::from(100), &sell, &[]).unwrap();
    assert_eq!(
        allocation.available,
        Some(Decimal::from(100)),
        "unsettled SELL never adds cash"
    );
    assert_eq!(
        allocation.orders[0].treatment,
        CutoverTreatment::PendingSell
    );
}

#[tokio::test]
async fn cutover_post_only_partial_cancel_requires_complete_confirmed_maker_receipts() {
    let now = chrono::Utc::now().timestamp();
    let mut env = envelope("BUY");
    env.order_type = "GTD".into();
    env.post_only = true;
    env.expires_at = Some("2023-11-14T22:18:20Z".into());
    let mut raw: Value = serde_json::from_str(&env.signed_order_json).unwrap();
    raw["orderType"] = json!("GTD");
    raw["postOnly"] = json!(true);
    raw["order"]["expiration"] = json!("1700000300");
    rehash_envelope(&mut env, raw);
    let rpc = Rpc {
        transport: Arc::new(DirectRpc {
            inner: SettlementRpc {
                base: FakeRpc { failure: "", now },
                env: env.clone(),
                bad_transfer: false,
                wrong_exchange: false,
                fill_amounts: Some((14_000_000, 7_000_000)),
            },
        }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    let anchor = Anchor {
        number: 102,
        hash: format!("0x{:064x}", 102),
        timestamp_ms: (now - 5) * 1000,
    };
    let proof = rpc
        .prove_closed_order_cash(
            &binding(),
            &env,
            &anchor,
            &ChangedVenue {
                base: ClosedVenue { env: env.clone() },
                failure: "partial-maker",
            },
        )
        .await
        .unwrap();
    assert_eq!(proof.shares(), Decimal::from(28));
    assert_eq!(proof.cash_delta(), Decimal::new(-145, 1));
}

#[async_trait::async_trait]
impl FundingVenueAudit for ClosedVenue {
    async fn audit_quiescent(&self, request:&ReconciliationRequest)->Result<(Decimal,Decimal),String> {
        assert!(request.tracked_positions.is_empty(), "cash cutover must not require historical lot correction");
        Ok((Decimal::from(100),Decimal::from(100)))
    }
}
#[tokio::test]
async fn cash_cutover_verifier_uses_current_cash_and_exact_receipts() {
    let now=chrono::Utc::now().timestamp();
    let env=envelope("BUY");
    let rpc=Rpc {transport:Arc::new(DirectRpc {inner:SettlementRpc {base:FakeRpc {failure:"",now},env:env.clone(),bad_transfer:false,wrong_exchange:false,fill_amounts:None}}),endpoints:vec!["https://synthetic-a".into(),"https://synthetic-b".into()]};
    let mut request=request(); request.cash_cutover=true;
    request.obligations.push(CashObligation {attempt_id:1,intent_id:1,envelope:env.clone(),filled_qty:"56".into(),debit:"28".into(),submitted_ms:1,mature_after_ms:1});
    let proof=rpc.prove_cash_cutover(request,&ClosedVenue {env}).await.unwrap();
    assert_eq!(proof.balance().unwrap(),Decimal::new(715,1));
    assert_eq!(proof.cash_members().unwrap()[0].retained,"0");
    assert!(proof.cash_members().unwrap()[0].included);
    assert_eq!(proof.cash_members().unwrap()[0].covered_principal,"28");
    assert!(!proof.settlements().is_empty());
}

#[tokio::test]
async fn cash_cutover_unproven_order_retains_fee_inclusive_cash_once() {
    let now=chrono::Utc::now().timestamp();let env=envelope("BUY");
    let rpc=Rpc {transport:Arc::new(DirectRpc {inner:SettlementRpc {base:FakeRpc {failure:"",now},env:env.clone(),bad_transfer:true,wrong_exchange:false,fill_amounts:None}}),endpoints:vec!["https://synthetic-a".into(),"https://synthetic-b".into()]};
    let mut request=request();request.cash_cutover=true;
    let obligation=CashObligation {attempt_id:1,intent_id:1,envelope:env.clone(),filled_qty:"56".into(),debit:"28".into(),submitted_ms:1,mature_after_ms:1};
    request.obligations.push(obligation.clone());
    assert!(rpc.prove_cash_cutover(request.clone(),&ClosedVenue {env:env.clone()}).await.is_err(),"missing fee parameters cannot release unverified BUY");
    request.cutover_fees.insert(1,("0.1".into(),1,"0.01".into()));
    request.obligations.push(CashObligation {attempt_id:2,..obligation});
    let proof=rpc.prove_cash_cutover(request,&ClosedVenue {env}).await.unwrap();
    let members=proof.cash_members().unwrap();
    assert!(!members[0].included); assert_eq!(members[0].retained.parse::<Decimal>().unwrap(),Decimal::new(30772,3));
    assert_eq!(members[1].owner_attempt_id,1);assert_eq!(members[1].retained,"0");
    assert!(proof.settlements().is_empty());
}


struct HistoricalVenue {
    base: ClosedVenue,
    failure: &'static str,
}
#[async_trait::async_trait]
impl CashOrderReader for HistoricalVenue {
    async fn cash_order(&self, b: &FundingBinding, e: &PreparedOrderEnvelope) -> Result<CashOrderObservation, String> {
        let mut v = ChangedVenue { base: ClosedVenue {env:self.base.env.clone()}, failure:self.failure }.cash_order(b,e).await?;
        if self.failure == "history-unrelated" { v.trades[0].taker_order_id = "unrelated".into(); }
        if self.failure == "budget-improvement" { v.trades[0].size = Decimal::from(10); }
        if self.failure == "history-recent" { v.trades[0].last_update = chrono::Utc::now(); }
        v.order = None;
        Ok(v)
    }
}
#[async_trait::async_trait]
impl FundingVenueAudit for HistoricalVenue {
    async fn audit_quiescent(&self,r:&ReconciliationRequest)->Result<(Decimal,Decimal),String> {
        self.base.audit_quiescent(r).await
    }
}
#[tokio::test]
async fn cash_cutover_current_balance_accepts_settled_history_without_order_detail() {
    let now=chrono::Utc::now().timestamp();
    let env=envelope("BUY");
    let mut r=request(); r.cash_cutover=true;
    r.obligations.push(CashObligation {attempt_id:1,intent_id:1,envelope:env.clone(),filled_qty:"56".into(),debit:"28".into(),submitted_ms:1,mature_after_ms:1});
    let proof=direct_rpc(&env,now).prove_cash_cutover(r,&HistoricalVenue {base:ClosedVenue {env},failure:""}).await
        .expect("confirmed settled historical cash must not require order detail or a historic fee ceiling");
    assert_eq!(proof.balance().unwrap(),Decimal::new(715,1),"baseline is current cash, not replayed historic spend");
    assert!(proof.cash_members().unwrap()[0].included);
    assert_eq!(proof.cash_members().unwrap()[0].retained,"0");
    assert_eq!(proof.cash_members().unwrap()[0].covered_qty,"56");
}


#[tokio::test]
async fn cash_cutover_history_pending_failed_missing_and_conflicting_keep_cash_reserved() {
    let now=chrono::Utc::now().timestamp();
    let env=envelope("BUY");
    for failure in ["pending","failed","missing","conflict","history-unrelated","history-recent"] {
        let mut r=request(); r.cash_cutover=true;
        r.obligations.push(CashObligation {attempt_id:1,intent_id:1,envelope:env.clone(),filled_qty:"56".into(),debit:"28".into(),submitted_ms:1,mature_after_ms:1});
        r.cutover_fees.insert(1,("0.1".into(),1,"0.01".into()));
        let proof=direct_rpc(&env,now).prove_cash_cutover(r,&HistoricalVenue {base:ClosedVenue {env:env.clone()},failure}).await.unwrap();
        let m=&proof.cash_members().unwrap()[0];
        assert!(!m.included,"{failure}");
        assert_eq!(m.retained.parse::<Decimal>().unwrap(),Decimal::new(30772,3),"{failure}");
        assert!(proof.settlements().is_empty());
    }
}

#[tokio::test]
async fn cash_cutover_history_accepts_expired_partial_gtd_but_not_unexpired_gtd() {
    let now=chrono::Utc::now().timestamp();
    for expired in [true,false] {
        let expiry=if expired {1700000300} else {now+3600};
        let mut env=envelope("BUY");env.order_type="GTD".into();env.post_only=true;
        env.expires_at=Some(chrono::DateTime::from_timestamp(expiry,0).unwrap().to_rfc3339());
        let mut raw:Value=serde_json::from_str(&env.signed_order_json).unwrap();
        raw["orderType"]=json!("GTD");raw["postOnly"]=json!(true);raw["order"]["expiration"]=json!(expiry.to_string());rehash_envelope(&mut env,raw);
        let rpc=Rpc {transport:Arc::new(DirectRpc {inner:SettlementRpc {base:FakeRpc {failure:"",now},env:env.clone(),bad_transfer:false,wrong_exchange:false,fill_amounts:Some((14_000_000,7_000_000))}}),endpoints:vec!["https://synthetic-a".into(),"https://synthetic-b".into()]};
        let mut r=request();r.cash_cutover=true;
        r.obligations.push(CashObligation {attempt_id:1,intent_id:1,envelope:env.clone(),filled_qty:"28".into(),debit:"14".into(),submitted_ms:1,mature_after_ms:1});
        let proof=rpc.prove_cash_cutover(r,&HistoricalVenue {base:ClosedVenue {env},failure:"partial-maker"}).await.unwrap();
        assert_eq!(proof.cash_members().unwrap()[0].included,expired);
        assert_eq!(proof.cash_members().unwrap()[0].retained,if expired {"0"} else {"28"});
    }
}


#[tokio::test]
async fn cash_cutover_legacy_budget_buy_allows_price_improvement_but_not_budget_overrun() {
    let now=chrono::Utc::now().timestamp();
    let env=budget_fak("10");
    for overrun in [false,true] {
        let rpc=Rpc {transport:Arc::new(DirectRpc {inner:SettlementRpc {base:FakeRpc {failure:"",now},env:env.clone(),bad_transfer:false,wrong_exchange:false,fill_amounts:Some((5_000_000,if overrun {2_750_000} else {2_500_000}))}}),endpoints:vec!["https://synthetic-a".into(),"https://synthetic-b".into()]};
        let anchor=Anchor {number:102,hash:format!("0x{:064x}",102),timestamp_ms:(now-5)*1000};
        let result=rpc.prove_closed_order_cash(&binding(),&env,&anchor,&HistoricalVenue {base:ClosedVenue {env:env.clone()},failure:"budget-improvement"}).await;
        if overrun {assert!(result.is_err(),"a better price never permits spending above the signed budget");}
        else {let p=result.expect("budget BUY may acquire more shares at a better price"); assert_eq!(p.shares(),Decimal::from(10));assert_eq!(p.principal(),Decimal::from(5));}
    }
}


#[tokio::test]
async fn cash_cutover_share_target_fak_accounts_actual_better_price_fills() {
    let now=chrono::Utc::now().timestamp();let env=envelope("BUY");
    assert!(env.buy_shares_exact);
    for detail_present in [true,false] {
        let rpc=Rpc {transport:Arc::new(DirectRpc {inner:SettlementRpc {base:FakeRpc {failure:"",now},env:env.clone(),bad_transfer:false,wrong_exchange:false,fill_amounts:Some((35_000_000,14_000_000))}}),endpoints:vec!["https://synthetic-a".into(),"https://synthetic-b".into()]};
        let anchor=Anchor {number:102,hash:format!("0x{:064x}",102),timestamp_ms:(now-5)*1000};
        let proof=if detail_present {
            rpc.prove_closed_order_cash(&binding(),&env,&anchor,&ChangedVenue {base:ClosedVenue {env:env.clone()},failure:"better-price"}).await
        } else {
            rpc.prove_closed_order_cash(&binding(),&env,&anchor,&HistoricalVenue {base:ClosedVenue {env:env.clone()},failure:"better-price"}).await
        }.expect("a FAK BUY share target is not a bound on actual fills below its limit price");
        assert_eq!(proof.shares(),Decimal::from(70));
        assert_eq!(proof.principal(),Decimal::from(28));
    }
}

#[derive(Default)]
struct ProgressRecorder(std::sync::Mutex<Vec<crate::venue::funding_progress::FundingProgressEvent>>);
impl crate::venue::funding_progress::FundingProgressObserver for ProgressRecorder {
    fn record(&self, event: crate::venue::funding_progress::FundingProgressEvent) {
        self.0.lock().unwrap().push(event);
    }
}

#[tokio::test]
async fn cash_cutover_progress_locates_stalled_venue_without_producing_proof() {
    use crate::venue::funding_progress::{observe_funding, FundingPhase, FundingStage};
    struct StalledVenue;
    #[async_trait::async_trait]
    impl FundingVenueAudit for StalledVenue {
        async fn audit_quiescent(&self, _: &ReconciliationRequest) -> Result<(Decimal, Decimal), String> {
            std::future::pending().await
        }
    }
    #[async_trait::async_trait]
    impl CashOrderReader for StalledVenue {
        async fn cash_order(&self, _: &FundingBinding, _: &PreparedOrderEnvelope) -> Result<CashOrderObservation, String> {
            panic!("stalled audit must not proceed to orders")
        }
    }
    let recorder=Arc::new(ProgressRecorder::default());
    let env=envelope("BUY");
    let rpc=direct_rpc(&env,chrono::Utc::now().timestamp());
    let mut r=request(); r.cash_cutover=true;
    let outcome=tokio::time::timeout(std::time::Duration::from_millis(20),
        observe_funding(recorder.clone(), rpc.prove_cash_cutover(r,&StalledVenue))).await;
    assert!(outcome.is_err(),"timeout must not return a partial proof");
    let events=recorder.0.lock().unwrap();
    assert!(events.iter().any(|e|e.stage==FundingStage::VenueAuditInitial && e.phase==FundingPhase::Started));
    assert!(events.iter().any(|e|e.stage==FundingStage::VenueAuditInitial && e.phase==FundingPhase::Cancelled));
    assert!(!events.iter().any(|e|e.stage==FundingStage::Cutover && e.phase==FundingPhase::Completed));
}

#[tokio::test]
async fn cash_cutover_progress_reports_order_rpc_and_final_stages_without_identifiers() {
    use crate::venue::funding_progress::{observe_funding, FundingPhase, FundingStage};
    let recorder=Arc::new(ProgressRecorder::default());
    let now=chrono::Utc::now().timestamp();let env=envelope("BUY");let rpc=direct_rpc(&env,now);
    let mut r=request();r.cash_cutover=true;
    r.obligations.push(CashObligation {attempt_id:1,intent_id:1,envelope:env.clone(),filled_qty:"56".into(),debit:"28".into(),submitted_ms:1,mature_after_ms:1});
    let proof=observe_funding(recorder.clone(),rpc.prove_cash_cutover(r,&ClosedVenue {env:env.clone()})).await.unwrap();
    assert_eq!(proof.cash_members().unwrap().len(),1);
    let events=recorder.0.lock().unwrap();
    for stage in [FundingStage::VenueAuditInitial,FundingStage::InitialAnchor,FundingStage::Obligation,FundingStage::ClosedCash,FundingStage::VenueOrder,FundingStage::FreshAnchor,FundingStage::BalanceAndAllowance,FundingStage::VenueAuditFinal,FundingStage::Cutover] {
        assert!(events.iter().any(|e|e.stage==stage && e.phase==FundingPhase::Completed),"missing {stage:?}");
    }
    assert!(events.iter().any(|e|e.stage==FundingStage::Rpc && e.provider_index==Some(1) && e.method==Some("eth_getTransactionReceipt") && e.obligation_index==Some(1) && e.obligations_total==Some(1)));
    assert!(events.windows(2).all(|pair|pair[0].sequence<pair[1].sequence && pair[0].run_elapsed_ms<=pair[1].run_elapsed_ms));
    let serialized=serde_json::to_string(&*events).unwrap();
    for sensitive in [&env.expected_taker_order_id,&binding().holder,&env.token_id,"https://synthetic-a"] {
        assert!(!serialized.contains(sensitive),"progress must omit identities and endpoints");
    }
}

#[tokio::test]
async fn cash_cutover_progress_reports_error_without_logging_error_payload() {
    use crate::venue::funding_progress::{observe_funding, FundingPhase, FundingStage};
    let recorder=Arc::new(ProgressRecorder::default());
    let env=envelope("BUY");let rpc=direct_rpc(&env,chrono::Utc::now().timestamp());
    let result=observe_funding(recorder.clone(),rpc.prove_cash_cutover(request(),&ClosedVenue {env})).await;
    assert!(result.is_err());
    let events=recorder.0.lock().unwrap();
    assert_eq!(events.len(),2);
    assert_eq!(events[0].stage,FundingStage::Cutover);
    assert_eq!(events[0].phase,FundingPhase::Started);
    assert_eq!(events[1].phase,FundingPhase::Error);
    assert!(!serde_json::to_string(&*events).unwrap().contains("cash-only capture"));
}

struct BatchVenue {
    base: ClosedVenue,
    snapshots: std::sync::atomic::AtomicUsize,
    change_final: bool,
}
#[async_trait::async_trait]
impl CashOrderReader for BatchVenue {
    async fn cash_order(&self, _: &FundingBinding, _: &PreparedOrderEnvelope) -> Result<CashOrderObservation,String> {
        panic!("mature indexed orders must not issue per-order venue reads")
    }
    async fn cash_trade_snapshot(&self, b: &FundingBinding) -> Result<Option<Vec<polymarket_client_sdk_v2::clob::types::response::TradeResponse>>,String> {
        let n=self.snapshots.fetch_add(1,std::sync::atomic::Ordering::SeqCst);
        let mut trades=self.base.cash_order(b,&self.base.env).await?.trades;
        if self.change_final && n>0 { trades[0].price += Decimal::ONE; }
        Ok(Some(trades))
    }
}
#[async_trait::async_trait]
impl FundingVenueAudit for BatchVenue {
    async fn audit_quiescent(&self,r:&ReconciliationRequest)->Result<(Decimal,Decimal),String> { self.base.audit_quiescent(r).await }
}
#[tokio::test]
async fn batch_cash_cutover_reads_two_independent_snapshots_and_rejects_changed_final_trade() {
    for changed in [false,true] {
        let env=envelope("BUY");
        let venue=BatchVenue {base:ClosedVenue {env:env.clone()},snapshots:Default::default(),change_final:changed};
        let mut r=request(); r.cash_cutover=true;
        r.obligations.push(CashObligation {attempt_id:1,intent_id:1,envelope:env.clone(),filled_qty:"56".into(),debit:"28".into(),submitted_ms:1,mature_after_ms:1});
        let result=direct_rpc(&env,chrono::Utc::now().timestamp()).prove_cash_cutover(r,&venue).await;
        assert_eq!(venue.snapshots.load(std::sync::atomic::Ordering::SeqCst),2);
        assert_eq!(result.is_err(),changed);
        if let Ok(proof)=result { assert!(proof.cash_members().unwrap()[0].included); }
    }
}

struct CountingRpc(std::sync::Mutex<Vec<(String,String,Value)>>);
#[async_trait::async_trait]
impl RpcTransport for CountingRpc {
    async fn call(&self,url:&str,method:&str,params:Value)->Result<Value,String> {
        self.0.lock().unwrap().push((url.into(),method.into(),params.clone()));
        Ok(json!({"jsonrpc":"2.0","id":1,"result":if params[0]=="null" {Value::Null} else {json!("0x1")}}))
    }
}
#[tokio::test]
async fn cutover_rpc_cache_is_scoped_provider_bound_and_excludes_volatile_null_reads() {
    let transport=Arc::new(CountingRpc(Default::default()));
    let base=Rpc {transport:transport.clone(),endpoints:vec!["https://synthetic-a".into(),"https://synthetic-b".into()]};
    let cached=base.cash_proof_scope();
    for _ in 0..2 {
        for url in &base.endpoints {
            cached.call(url,"eth_getBlockByNumber",json!(["0x10",false])).await.unwrap();
            cached.call(url,"eth_getBlockByNumber",json!(["latest",false])).await.unwrap();
            cached.call(url,"eth_getTransactionReceipt",json!(["null"])).await.unwrap_err();
        }
    }
    assert_eq!(transport.0.lock().unwrap().len(),10);
    base.call(&base.endpoints[0],"eth_getBlockByNumber",json!(["0x10",false])).await.unwrap();
    base.cash_proof_scope().call(&base.endpoints[0],"eth_getBlockByNumber",json!(["0x10",false])).await.unwrap();
    assert_eq!(transport.0.lock().unwrap().len(),12,"fresh final audit and next request bypass old cache");
}

#[tokio::test]
async fn cash_cutover_zero_fallback_reuses_fixed_blocks_without_releasing_unproven_cash() {
    struct ZeroBoundaryRpc {
        inner: Rpc,
        fixed_reads: std::sync::atomic::AtomicUsize,
        head_reads: std::sync::atomic::AtomicUsize,
    }
    #[async_trait::async_trait]
    impl RpcTransport for ZeroBoundaryRpc {
        async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
            use std::sync::atomic::Ordering::SeqCst;
            if method == "eth_blockNumber" {
                self.head_reads.fetch_add(1, SeqCst);
                return Ok(json!({"jsonrpc":"2.0","id":1,"result":"0x200"}));
            }
            if method == "eth_getBlockByNumber" && params[0] == "0x180" {
                self.fixed_reads.fetch_add(1, SeqCst);
                // This historical boundary predates submission: absence is unproven.
                return Ok(json!({"jsonrpc":"2.0","id":1,"result":{
                    "number":"0x180","hash":format!("0x{:064x}",384),"timestamp":"0x0"
                }}));
            }
            self.inner.transport.call(url, method, params).await
        }
    }
    let env = envelope("BUY");
    let transport = Arc::new(ZeroBoundaryRpc {
        inner: direct_rpc(&env, chrono::Utc::now().timestamp()),
        fixed_reads: Default::default(), head_reads: Default::default(),
    });
    let rpc = Rpc { transport: transport.clone(), endpoints: transport.inner.endpoints.clone() };
    let mut r = request();
    r.cash_cutover = true;
    for id in 1..=2 {
        let mut order = env.clone();
        let mut raw: Value = serde_json::from_str(&order.signed_order_json).unwrap();
        raw["order"]["salt"] = json!(100 + id);
        rehash_envelope(&mut order, raw);
        r.obligations.push(CashObligation {
            attempt_id: id, intent_id: id, envelope: order,
            filled_qty: "0".into(), debit: "0".into(), submitted_ms: 1000, mature_after_ms: 2000,
        });
        r.cutover_fees.insert(id, ("0.1".into(), 1, "0.01".into()));
    }
    let proof = rpc.prove_cash_cutover(r, &ClosedVenue { env }).await.unwrap();
    for member in proof.cash_members().unwrap() {
        assert!(!member.included);
        assert!(member.retained.parse::<Decimal>().unwrap() >= Decimal::from(28));
    }
    use std::sync::atomic::Ordering::SeqCst;
    assert_eq!(transport.head_reads.load(SeqCst), 2, "volatile heads stay fresh");
    assert_eq!(transport.fixed_reads.load(SeqCst), 1, "one fixed boundary read per proof scope");
}
