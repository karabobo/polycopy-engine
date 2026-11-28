use super::*;
use crate::copytrading::{funding_history::SqliteFundingProgress, shared_funding as ledger};

struct HistoricalFills {
    history: HistoricalRpc,
    env: PreparedOrderEnvelope,
    failure: &'static str,
}
impl HistoricalFills {
    fn logs(&self) -> Vec<Value> {
        let source = SettlementRpc {
            base: FakeRpc {
                failure: "",
                now: self.history.base.now,
            },
            env: self.env.clone(),
            bad_transfer: false,
            wrong_exchange: false,
            fill_amounts: None,
        }
        .logs();
        let mut logs = Vec::new();
        for (index, block) in [20_100u64, 20_101].into_iter().enumerate() {
            let mut fill = source[0].clone();
            let mut transfer = source[2].clone();
            transfer["data"] = json!(format!(
                "0x{:064x}",
                if self.env.side == "BUY" {
                    14_250_000u64
                } else {
                    13_750_000
                }
            ));
            for log in [&mut fill, &mut transfer] {
                log["transactionHash"] = json!(format!("0x{:064x}", 500 + index));
                log["blockHash"] = json!(format!("0x{block:064x}"));
                log["blockNumber"] = json!(format!("0x{block:x}"));
            }
            logs.extend([fill, transfer]);
        }
        logs
    }
}
#[async_trait::async_trait]
impl RpcTransport for HistoricalFills {
    async fn call(&self, url: &str, method: &str, params: Value) -> Result<Value, String> {
        let logs = self.logs();
        let result = match method {
            "eth_getLogs" => {
                let filter = &params[0];
                let first = hex(&filter["fromBlock"])?;
                let last = hex(&filter["toBlock"])?;
                assert!(last - first < 100);
                if self.failure == "middle-error" && first > 20_100 {
                    return Err("injected middle history outage".into());
                }
                let mut found: Vec<_> = logs
                    .iter()
                    .filter(|log| {
                        let block = hex(&log["blockNumber"]).unwrap();
                        log["address"] == filter["address"]
                            && block >= first
                            && block <= last
                            && filter["topics"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .enumerate()
                                .all(|(i, t)| t.is_null() || t == &log["topics"][i])
                            && !(block == 20_100
                                && ((self.failure == "missing-old-fill"
                                    && log["topics"][0] == TOPIC)
                                    || (self.failure == "missing-transfer"
                                        && log["topics"][0] == transfer_topic())))
                    })
                    .cloned()
                    .collect();
                if self.failure == "duplicate" && filter["topics"][0] == TOPIC && !found.is_empty()
                {
                    found.push(found[0].clone());
                }
                json!(found)
            }
            "eth_getTransactionReceipt" => {
                let found: Vec<_> = logs
                    .iter()
                    .filter(|log| log["transactionHash"] == params[0])
                    .cloned()
                    .collect();
                let first = found.first().ok_or("missing synthetic receipt")?;
                json!({"status":"0x1","transactionHash":params[0],"blockHash":first["blockHash"],
                    "blockNumber":first["blockNumber"],"logs":found})
            }
            "eth_call"
                if params[0]["data"]
                    .as_str()
                    .unwrap()
                    .starts_with(&selector("balanceOf(address)"))
                    && params[1]["blockHash"] != format!("0x{}", "0".repeat(64)) =>
            {
                let block = u64::from_str_radix(
                    params[1]["blockHash"]
                        .as_str()
                        .unwrap()
                        .trim_start_matches("0x"),
                    16,
                )
                .unwrap();
                let count = if block < 20_100 {
                    0
                } else if block < 20_101 {
                    1
                } else {
                    2
                };
                let cash = if self.env.side == "BUY" {
                    100_000_000u64 - count * 14_250_000
                } else {
                    100_000_000 + count * 13_750_000
                };
                json!(format!("0x{cash:064x}"))
            }
            _ => return self.history.call(url, method, params).await,
        };
        Ok(json!({"jsonrpc":"2.0","id":1,"result":result}))
    }
}
fn historical_fills(side: &str, failure: &'static str) -> (Rpc, ReconciliationRequest) {
    let now = chrono::Utc::now().timestamp();
    let env = envelope(side);
    let submitted = (now - 5 + (100i64 - 40_102) * 2) * 1000 + 1;
    let mut request = request();
    request.obligations.push(CashObligation {
        attempt_id: 1,
        intent_id: 1,
        envelope: env.clone(),
        filled_qty: "56".into(),
        debit: "0".into(),
        submitted_ms: submitted,
        mature_after_ms: submitted,
    });
    (
        Rpc {
            transport: Arc::new(HistoricalFills {
                history: HistoricalRpc {
                    base: FakeRpc { failure: "", now },
                    head: 40_102,
                    ranges: Default::default(),
                },
                env,
                failure,
            }),
            endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
        },
        request,
    )
}
#[tokio::test]
async fn old_partial_fills_and_exact_buy_sell_fees_cross_segment_boundaries() {
    for side in ["BUY", "SELL"] {
        for failure in [
            "",
            "missing-old-fill",
            "missing-transfer",
            "duplicate",
            "middle-error",
        ] {
            let (rpc, request) = historical_fills(side, failure);
            let result = rpc.prove_funding(request, &QuietVenue).await;
            if failure.is_empty() {
                let proof = result.unwrap();
                assert_eq!(proof.settlements().len(), 2);
                assert_eq!(
                    proof.balance().unwrap(),
                    if side == "BUY" {
                        Decimal::new(715, 1)
                    } else {
                        Decimal::new(1275, 1)
                    }
                );
                assert_eq!(
                    proof
                        .settlements()
                        .iter()
                        .map(|s| amount(&s.fee).unwrap())
                        .sum::<Decimal>(),
                    Decimal::new(5, 1)
                );
            } else {
                assert!(
                    result.is_err(),
                    "{side}: {failure} must not retire old cash"
                );
            }
        }
    }
}

#[tokio::test]
async fn verified_history_adopts_legacy_receipts_and_cancel_holds_only_in_one_transaction() {
    let (rpc, request) = historical_fills("BUY", "");
    let path = std::env::temp_dir().join(format!(
        "history-adoption-{}-{}.sqlite",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    let pool = crate::copytrading::open_and_migrate(&path).await.unwrap();
    sqlx::query("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'synthetic',?,'eoa')")
        .bind(&request.binding.signer).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO shared_funding_accounts(account_id,gate,reason,binding_json,baseline,operator_maintenance) VALUES(1,'maintenance','synthetic',?,'100',1)")
        .bind(serde_json::to_string(&request.binding).unwrap()).execute(&pool).await.unwrap();
    sqlx::raw_sql("INSERT INTO leader_config(id,label) VALUES(1,'synthetic');
        INSERT INTO leader_events(id,leader_id,canonical_event_key,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at)
        VALUES(1,1,'history-event','synthetic-condition','900001',0,'BUY','56','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z');
        INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status)
        VALUES(1,1,1,1,'900001','BUY','{}','synthetic',1,3,0,'completed');")
        .execute(&pool).await.unwrap();
    let obligation = &request.obligations[0];
    sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty,status,accounted_filled_qty,submission_started_at) VALUES(1,1,1,?,'56','finalized','56',?)")
        .bind(serde_json::to_string(&obligation.envelope).unwrap())
        .bind(chrono::DateTime::from_timestamp_millis(obligation.submitted_ms).unwrap().to_rfc3339())
        .execute(&pool).await.unwrap();
    sqlx::raw_sql("INSERT INTO shared_funding_holds(intent_id,account_id,epoch,amount,phase) VALUES(1,1,0,'40','settled');
        INSERT INTO post_only_cancel_holds(attempt_id,intent_id,account_id,amount) VALUES(1,1,1,'12.123456');")
        .execute(&pool).await.unwrap();
    let captured = ledger::capture_reconciliation(&pool, 1).await.unwrap();
    assert_eq!(
        captured.obligations.len(),
        1,
        "include legacy attempts with no funding receipt"
    );
    let progress = SqliteFundingProgress::new(pool.clone(), true);
    let proof = rpc
        .prove_funding_with_progress(captured.clone(), &QuietVenue, &progress)
        .await
        .unwrap();
    assert_eq!(progress.load(&captured).await.unwrap().len(), 3);
    assert_eq!(
        ledger::capture_reconciliation(&pool, 1).await.unwrap(),
        captured
    );
    sqlx::raw_sql("CREATE TRIGGER reject_history_adoption BEFORE INSERT ON shared_funding_epochs BEGIN SELECT RAISE(ABORT,'injected epoch crash'); END;")
        .execute(&pool).await.unwrap();
    assert!(ledger::apply_reconciliation_evidence(&pool, &proof)
        .await
        .is_err());
    assert_eq!(
        ledger::capture_reconciliation(&pool, 1).await.unwrap(),
        captured,
        "retirement rolls back with failed epoch write"
    );
    sqlx::query("DROP TRIGGER reject_history_adoption")
        .execute(&pool)
        .await
        .unwrap();
    ledger::apply_reconciliation_evidence(&pool, &proof)
        .await
        .unwrap();
    let state:(String,i64,i64,String) = sqlx::query_as("SELECT baseline,epoch,operator_maintenance,gate FROM shared_funding_accounts WHERE account_id=1")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(amount(&state.0).unwrap(), Decimal::new(715, 1));
    assert_eq!((state.1, state.2, state.3), (1, 0, "ready".into()));
    let receipt: (String, String, i64) = sqlx::query_as(
        "SELECT filled_qty,debit,retired FROM shared_funding_receipts WHERE attempt_id=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(amount(&receipt.0).unwrap(), Decimal::from(56));
    assert_eq!(amount(&receipt.1).unwrap(), Decimal::from(28));
    assert_eq!(receipt.2, 1);
    let cancel: (String, i64) =
        sqlx::query_as("SELECT amount,retired FROM post_only_cancel_holds WHERE attempt_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(cancel, ("0".into(), 1));
    assert!(
        ledger::apply_reconciliation_evidence(&pool, &proof)
            .await
            .is_err(),
        "replay cannot adopt twice"
    );
    ledger::recover_after_restart(&pool).await.unwrap();
    assert!(!ledger::admission_open(&pool, 1).await.unwrap());
    let prover = crate::copytrading::funding_activation::RpcReconciliationProver {
        rpc: &rpc,
        venue: &QuietVenue,
        pool: &pool,
    };
    let activated =
        crate::copytrading::funding_activation::activate_after_restart_with(&pool, 1, &prover)
            .await
            .unwrap();
    assert!(matches!(
        activated,
        crate::copytrading::funding_activation::ActivationOutcome::Activated { epoch: 2, .. }
    ));
    assert!(
        ledger::admission_open(&pool, 1).await.unwrap(),
        "engine must prove its own post-restart session"
    );
    pool.close().await;
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn a_recent_start_or_duplicate_inventory_cannot_hide_old_obligations() {
    let (rpc, mut req) = historical_fills("BUY", "");
    req.binding.history_start_block = 20_100;
    assert!(rpc.prove_funding(req, &QuietVenue).await.is_err());
    let (rpc, mut req) = historical_fills("BUY", "");
    req.obligations.push(req.obligations[0].clone());
    assert!(rpc.prove_funding(req, &QuietVenue).await.is_err());
}

struct AdvancingHistory {
    history: HistoricalRpc,
    calls: std::sync::Mutex<BTreeMap<String, u64>>,
}
#[async_trait::async_trait]
impl RpcTransport for AdvancingHistory {
    async fn call(&self, url: &str, method: &str, mut params: Value) -> Result<Value, String> {
        if method == "eth_getBlockByNumber" && params[0] == "finalized" {
            let mut calls = self.calls.lock().unwrap();
            let count = calls.entry(url.to_owned()).or_default();
            *count += 1;
            params[0] = json!(format!("0x{:x}", if *count == 1 { 20_100 } else { 40_102 }));
        }
        self.history.call(url, method, params).await
    }
}
#[tokio::test]
async fn long_collection_extends_to_a_fresh_finalized_tail_before_adoption() {
    let rpc = Rpc {
        transport: Arc::new(AdvancingHistory {
            history: HistoricalRpc {
                base: FakeRpc {
                    failure: "",
                    now: chrono::Utc::now().timestamp(),
                },
                head: 40_102,
                ranges: Default::default(),
            },
            calls: Default::default(),
        }),
        endpoints: vec!["https://synthetic-a".into(), "https://synthetic-b".into()],
    };
    let proof = rpc.prove_funding(request(), &QuietVenue).await.unwrap();
    assert_eq!(
        proof.anchor().number,
        40_102,
        "never adopt the old collection tip"
    );
    assert!(chrono::Utc::now().timestamp_millis() - proof.anchor().timestamp_ms < 120_000);
}

#[tokio::test]
async fn cash_history_audit_is_independent_of_positions_but_never_authorizes_release() {
    let (rpc, mut request) = historical_fills("BUY", "");
    request.tracked_positions.insert("999".into(), "900".into());
    let report = rpc.audit_cash_history(request).await.unwrap();
    assert_eq!(report.balance, "71.5");
    assert_eq!(report.orders.len(), 1);
    assert_eq!(report.orders[0].settled_shares, "56");
    assert_eq!(report.orders[0].settled_cash_delta, "-28.5");
    assert_eq!(report.orders[0].status, "matched_nonzero");
    assert!(!report.authorizes_baseline);
    assert!(!report.authorizes_release);
    assert!(!report.venue_checked);
}

#[tokio::test]
async fn cash_history_audit_reports_mismatches_without_changing_accounted_quantities() {
    let (rpc, mut request) = historical_fills("BUY", "");
    request.obligations[0].filled_qty = "70".into();
    let report = rpc.audit_cash_history(request).await.unwrap();
    assert_eq!(report.orders[0].accounted_shares, "70");
    assert_eq!(report.orders[0].settled_shares, "56");
    assert_eq!(report.orders[0].status, "quantity_mismatch");
    assert!(!report.authorizes_release);
}

#[tokio::test]
async fn cash_history_audit_refuses_missing_cash_evidence_and_provider_failures() {
    for failure in ["missing-transfer", "duplicate", "middle-error"] {
        let (rpc, request) = historical_fills("BUY", failure);
        assert!(rpc.audit_cash_history(request).await.is_err(), "{failure}");
    }
    for failure in [
        "wrong-chain",
        "fork",
        "ignored-hash",
        "unsupported-hash",
        "logs-error",
        "missing-transfer",
        "allowance",
    ] {
        assert!(
            rpc(failure).audit_cash_history(request()).await.is_err(),
            "{failure}"
        );
    }
}

#[tokio::test]
async fn cash_history_audit_zero_matches_are_not_absence_proofs() {
    let (rpc, mut request) = historical_fills("BUY", "");
    // A different, correctly signed synthetic order with no matching logs.
    request.obligations[0].envelope = envelope("SELL");
    request.obligations[0].filled_qty = "0".into();
    let report = rpc.audit_cash_history(request).await.unwrap();
    assert_eq!(report.orders[0].status, "absence_unproven");
    assert_eq!(report.orders[0].settled_shares, "0");
    assert!(!report.authorizes_release);
}

#[tokio::test]
async fn cash_history_audit_missing_fill_is_a_mismatch_not_settlement_clearance() {
    let (rpc, request) = historical_fills("BUY", "missing-old-fill");
    let report = rpc.audit_cash_history(request).await.unwrap();
    assert_eq!(report.orders[0].settled_shares, "28");
    assert_eq!(report.orders[0].status, "quantity_mismatch");
    assert!(!report.authorizes_release);
}
