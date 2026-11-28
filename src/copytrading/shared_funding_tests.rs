use super::*;
use crate::copytrading::{open_and_migrate, open_read_only};

fn d(value: &str) -> Decimal {
    value.parse().unwrap()
}

async fn seed() -> SqlitePool {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "shared-funding-{}-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let pool = open_and_migrate(path).await.unwrap();
    sqlx::raw_sql("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'test','synthetic-signer','eoa');
        INSERT INTO leader_config(id,label) VALUES(1,'test');
        INSERT INTO shared_funding_accounts(account_id,epoch,gate,reason,binding_json,baseline,health_until_ms,process_session)
        VALUES(1,1,'ready','test-only baseline','{}','100',2000,'test');")
        .execute(&pool).await.unwrap();
    sqlx::query("UPDATE shared_funding_accounts SET process_session=?")
        .bind(process_session())
        .execute(&pool)
        .await
        .unwrap();
    for id in 1..=3 {
        sqlx::query("INSERT INTO leader_events(id,leader_id,canonical_event_key,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at)
            VALUES(?,1,?,'synthetic-condition',?,0,'BUY','80','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')")
            .bind(id).bind(format!("synthetic-event-{id}")).bind(format!("90000{id}")).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status,decision_deadline_at)
            VALUES(?,?,1,1,?,'BUY','{}','test',1,3,?,'in_progress','2099-01-01T00:00:00Z')")
            .bind(id).bind(id).bind(format!("90000{id}")).bind(id-1).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty) VALUES(?,?,1,'{}','80')")
            .bind(id).bind(id).execute(&pool).await.unwrap();
    }
    pool
}

async fn reserve(pool: &SqlitePool, id: i64, amount: &str) -> Result<(), String> {
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    reserve_decision_with_conn(&mut tx, id, d(amount), 1000).await?;
    tx.commit().await.unwrap();
    Ok(())
}

async fn state(pool: &SqlitePool) -> Availability {
    available_with_conn(&mut pool.acquire().await.unwrap(), 1, None, 1000)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn three_lanes_cannot_reserve_the_same_cash() {
    let pool = seed().await;
    let (a, b, c) = tokio::join!(
        reserve(&pool, 1, "40"),
        reserve(&pool, 2, "40"),
        reserve(&pool, 3, "40")
    );
    assert_eq!([a, b, c].iter().filter(|r| r.is_ok()).count(), 2);
    assert_eq!(state(&pool).await.available, d("20"));
}

#[tokio::test]
async fn rollback_never_leaves_a_hold_and_replay_never_doubles_it() {
    let pool = seed().await;
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    reserve_decision_with_conn(&mut tx, 1, d("40"), 1000)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(state(&pool).await.available, d("100"));
    reserve(&pool, 1, "40").await.unwrap();
    reserve(&pool, 1, "40").await.unwrap();
    assert_eq!(state(&pool).await.available, d("60"));
}

#[tokio::test]
async fn receipt_debit_and_unresolved_fee_hold_preserve_cash_under_replay() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(d("40"), d("28"), d("56"))
        .unwrap()
        .with_executed_principal(d("28"))
        .unwrap();
    for _ in 0..2 {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        mark_submitting_with_conn(&mut tx, 1, 1, 1000)
            .await
            .unwrap();
        apply_receipt_with_conn(&mut tx, 1, 1, &receipt)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let view = state(&pool).await;
    assert_eq!(view.debit, d("28"));
    assert_eq!(
        view.held,
        d("12"),
        "unsettled fees/cash cannot be guessed away"
    );
    assert_eq!(view.available, d("60"));
}

#[tokio::test]
async fn maintenance_between_reserve_and_submit_closes_the_boundary() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    begin_maintenance(&pool, 1).await.unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    assert!(mark_submitting_with_conn(&mut tx, 1, 1, 1000)
        .await
        .is_err());
    tx.rollback().await.unwrap();
    assert!(reserve(&pool, 2, "10").await.is_err());
}

#[tokio::test]
async fn restart_never_reuses_a_ready_flag_and_keeps_unknown_holds() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    mark_submitting_with_conn(&mut tx, 1, 1, 1000)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    recover_after_restart(&pool).await.unwrap();
    assert!(reserve(&pool, 2, "10").await.is_err());
    let held: String =
        sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(d(&held), d("40"));
}

#[tokio::test]
async fn stale_health_cannot_authorize_a_new_submission() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    assert!(mark_submitting_with_conn(&mut tx, 1, 1, 2001)
        .await
        .is_err());
}

#[tokio::test]
async fn standard_submit_marker_obeys_the_same_funding_barrier() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    begin_maintenance(&pool, 1).await.unwrap();
    assert!(crate::copytrading::reconcile::mark_attempt_submitting(
        &pool,
        1,
        1,
        chrono::Utc::now()
    )
    .await
    .is_err());
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "prepared");
}

#[tokio::test]
async fn receipt_finalization_commits_cash_and_lots_together() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    mark_submitting_with_conn(&mut tx, 1, 1, 1000)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET status='accepted' WHERE id=1")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(d("40"), d("28"), d("56"))
        .unwrap()
        .with_executed_principal(d("28"))
        .unwrap();
    for _ in 0..2 {
        crate::copytrading::execute::finalize_receipt(&pool, 1, 1, &receipt)
            .await
            .unwrap();
    }
    assert_eq!(state(&pool).await.debit, d("28"));
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE token_id='900001'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(d(&qty), d("56"));
}

struct NoCollateralReads;
#[async_trait::async_trait]
impl crate::venue::intl_clob::StrictTokenBalanceReader for NoCollateralReads {
    async fn position_for_token_strict(
        &self,
        _: &crate::venue::intl_clob::OutcomeTokenId,
    ) -> Result<Decimal, crate::venue::intl_clob::StrictPositionError> {
        panic!("unexpected token read on BUY")
    }
}
#[async_trait::async_trait]
impl crate::venue::intl_clob::StrictAccountBalanceReader for NoCollateralReads {
    async fn collateral_balance_strict(
        &self,
    ) -> Result<Decimal, crate::venue::intl_clob::StrictCollateralError> {
        panic!("local funding BUY must not read collateral")
    }
    async fn collateral_allowance_strict(
        &self,
    ) -> Result<Decimal, crate::venue::intl_clob::StrictCollateralError> {
        panic!("local funding BUY must not read allowance")
    }
}

#[tokio::test]
async fn enabled_local_funding_removes_synchronous_collateral_reads() {
    let pool = seed().await;
    let policy = serde_json::json!({"max_signal_age_seconds":60,"decision_window_seconds":30,"price_tolerance_bps":0,
        "tick_size":"0.01","min_price":"0.01","max_price":"0.99","max_order_notional":"40",
        "min_leader_trade_size":"0","max_order_shares":"80","maker_only":true});
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=? WHERE id=1")
        .bind(policy.to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shared_funding_accounts SET health_until_ms=?")
        .bind(chrono::Utc::now().timestamp_millis() + 60_000)
        .execute(&pool)
        .await
        .unwrap();
    let claimed = crate::copytrading::execute::claim_or_resume_intent(&pool, 1)
        .await
        .unwrap()
        .unwrap();
    let result = crate::copytrading::execute::size_and_reserve(&pool, &NoCollateralReads, &claimed)
        .await
        .unwrap();
    assert!(matches!(
        result,
        crate::copytrading::execute::SizingOutcome::Decision(_)
    ));
    assert_eq!(state(&pool).await.available, d("60"));
}

#[tokio::test]
async fn definitive_no_match_allows_local_funding_to_reprice_the_same_hold() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    mark_submitting_with_conn(&mut tx, 1, 1, 1000)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET status='submitting' WHERE id=1")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    crate::copytrading::reconcile::mark_attempt_rejected(
        &pool,
        1,
        1,
        "no orders found to match with FAK order",
    )
    .await
    .unwrap();
    reserve(&pool, 1, "35").await.unwrap();
    assert_eq!(state(&pool).await.available, d("65"));
}

#[tokio::test]
async fn receipt_failure_rolls_back_both_cash_and_lots() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    mark_submitting_with_conn(&mut tx, 1, 1, 1000)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    // A later SQL failure models a process dying before COMMIT. The complete
    // application receipt transaction must leave neither cash nor lot deltas.
    let receipt = OrderReceipt::from_fak_buy_budget(d("40"), d("28"), d("56"))
        .unwrap()
        .with_executed_principal(d("28"))
        .unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    crate::copytrading::execute::finalize_receipt_with_conn(&mut tx, 1, 1, &receipt)
        .await
        .unwrap();
    assert!(
        sqlx::query("INSERT INTO missing_failure_injection_table VALUES (1)")
            .execute(&mut *tx)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    assert_eq!(state(&pool).await.debit, Decimal::ZERO);
    let lots: i64 = sqlx::query_scalar("SELECT count(*) FROM position_lots")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(lots, 0);
}

fn binding() -> FundingBinding {
    FundingBinding {
        chain_id: 137,
        signer: format!("0x{}", "a".repeat(40)),
        holder: format!("0x{}", "a".repeat(40)),
        signature_type: "eoa".into(),
        collateral: format!("0x{}", "b".repeat(40)),
        history_start_block: 100,
    }
}
async fn quiet(pool: &SqlitePool) {
    sqlx::query("UPDATE shared_funding_accounts SET epoch=0,gate='maintenance',binding_json=?")
        .bind(serde_json::to_string(&binding()).unwrap())
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE accounts SET signing_address=?")
        .bind(binding().signer)
        .execute(pool)
        .await
        .unwrap();
    sqlx::raw_sql("DELETE FROM order_attempts; UPDATE copy_intents SET status='rejected';")
        .execute(pool)
        .await
        .unwrap();
}
fn proof(request: ReconciliationRequest, balance: &str) -> VerifiedReconciliation {
    VerifiedReconciliation::fixture(
        request,
        balance,
        crate::venue::funding_evidence::Anchor {
            number: 200,
            hash: format!("0x{}", "c".repeat(64)),
            timestamp_ms: chrono::Utc::now().timestamp_millis(),
        },
        vec![],
    )
}

#[tokio::test]
async fn new_baseline_is_atomic_and_a_stale_audit_cannot_overwrite_it() {
    let pool = seed().await;
    quiet(&pool).await;
    let request = capture_reconciliation(&pool, 1).await.unwrap();
    let stale = proof(request.clone(), "100");
    let good = proof(request, "92");
    apply_reconciliation_evidence(&pool, &good).await.unwrap();
    assert_eq!(state(&pool).await.available, d("92"));
    assert!(apply_reconciliation_evidence(&pool, &stale).await.is_err());
    assert_eq!(state(&pool).await.available, d("92"));
}

#[tokio::test]
async fn open_signed_or_unknown_obligations_prevent_rebasing() {
    let pool = seed().await;
    sqlx::query("UPDATE shared_funding_accounts SET gate='maintenance',binding_json=?")
        .bind(serde_json::to_string(&binding()).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    assert!(capture_reconciliation(&pool, 1).await.is_err());
    sqlx::query("UPDATE order_attempts SET status='uncertain'")
        .execute(&pool)
        .await
        .unwrap();
    assert!(capture_reconciliation(&pool, 1).await.is_err());
}

#[tokio::test]
async fn existing_financial_safety_case_cannot_be_cleared_by_rebase() {
    let pool = seed().await;
    quiet(&pool).await;
    let candidate = proof(capture_reconciliation(&pool, 1).await.unwrap(), "100");
    sqlx::query("INSERT INTO reconciliation_cases(account_id,token_id,case_type,detail) VALUES(1,'900001','unknown_submission','synthetic')").execute(&pool).await.unwrap();
    assert!(apply_reconciliation_evidence(&pool, &candidate)
        .await
        .is_err());
    let cases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reconciliation_cases WHERE resolved_at IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(cases, 1);
}

#[tokio::test]
async fn health_can_extend_freshness_but_never_increase_cash_or_clear_maintenance() {
    let pool = seed().await;
    quiet(&pool).await;
    apply_reconciliation_evidence(
        &pool,
        &proof(capture_reconciliation(&pool, 1).await.unwrap(), "92"),
    )
    .await
    .unwrap();
    let health = crate::venue::funding_evidence::VerifiedHealth::fixture(
        capture_health(&pool, 1).await.unwrap().unwrap(),
    );
    assert!(apply_health(&pool, &health).await.unwrap());
    assert_eq!(state(&pool).await.available, d("92"));
    begin_maintenance(&pool, 1).await.unwrap();
    assert!(!apply_health(&pool, &health).await.unwrap());
    assert!(!admission_open(&pool, 1).await.unwrap());
}

#[tokio::test]
async fn epoch_failure_before_commit_retains_the_complete_old_ledger() {
    let pool = seed().await;
    quiet(&pool).await;
    let candidate = proof(capture_reconciliation(&pool, 1).await.unwrap(), "92");
    assert!(reconciliation::apply_transaction(&pool, &candidate, true)
        .await
        .is_err());
    let baseline: String =
        sqlx::query_scalar("SELECT baseline FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(baseline, "100");
    let epochs: i64 = sqlx::query_scalar("SELECT count(*) FROM shared_funding_epochs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(epochs, 0);
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    assert_eq!(state(&pool).await.available, d("92"));
}

#[tokio::test]
async fn restart_preserves_manual_maintenance_and_health_survives_safe_reservations() {
    let pool = seed().await;
    quiet(&pool).await;
    apply_reconciliation_evidence(
        &pool,
        &proof(capture_reconciliation(&pool, 1).await.unwrap(), "100"),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE copy_intents SET status='in_progress'")
        .execute(&pool)
        .await
        .unwrap();
    let health = crate::venue::funding_evidence::VerifiedHealth::fixture(
        capture_health(&pool, 1).await.unwrap().unwrap(),
    );
    reserve(&pool, 1, "40").await.unwrap();
    assert!(
        apply_health(&pool, &health).await.unwrap(),
        "new reservations only lower the required cash floor"
    );
    begin_maintenance(&pool, 1).await.unwrap();
    recover_after_restart(&pool).await.unwrap();
    let gate: String =
        sqlx::query_scalar("SELECT gate FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(gate, "maintenance");
}

// This same test binary is launched as a disposable subprocess below. With
// no private test environment it does nothing; it never reads production env.
#[tokio::test]
async fn funding_crash_child() {
    let Ok(path) = std::env::var("POLYCOPY_TEST_FUNDING_CRASH_DB") else {
        return;
    };
    let phase = std::env::var("POLYCOPY_TEST_FUNDING_CRASH_PHASE").unwrap();
    let pool = open_and_migrate(&path).await.unwrap();
    sqlx::query("UPDATE shared_funding_accounts SET process_session=?")
        .bind(process_session())
        .execute(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    reserve_decision_with_conn(&mut tx, 1, d("40"), 1000)
        .await
        .unwrap();
    if phase == "submitted" {
        mark_submitting_with_conn(&mut tx, 1, 1, 1000)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let receipt = OrderReceipt::from_fak_buy_budget(d("40"), d("28"), d("56"))
            .unwrap()
            .with_executed_principal(d("28"))
            .unwrap();
        apply_receipt_with_conn(&mut tx, 1, 1, &receipt)
            .await
            .unwrap();
    }
    std::fs::write(format!("{path}.ready"), "ready").unwrap();
    std::future::pending::<()>().await;
    drop(tx);
}
#[tokio::test]
async fn killed_process_preserves_committed_holds_and_rolls_back_partial_accounting() {
    for phase in ["reserved", "submitted"] {
        let pool = seed().await;
        let row = sqlx::query("PRAGMA database_list")
            .fetch_one(&pool)
            .await
            .unwrap();
        let path: String = row.get("file");
        pool.close().await;
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "copytrading::shared_funding::tests::funding_crash_child",
                "--nocapture",
            ])
            .env("POLYCOPY_TEST_FUNDING_CRASH_DB", &path)
            .env("POLYCOPY_TEST_FUNDING_CRASH_PHASE", phase)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let ready = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !std::path::Path::new(&format!("{path}.ready")).exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        let _ = child.kill();
        let _ = child.wait();
        assert!(ready.is_ok(), "crash fixture did not reach boundary");
        let reopened = open_and_migrate(&path).await.unwrap();
        recover_after_restart(&reopened).await.unwrap();
        assert!(!admission_open(&reopened, 1).await.unwrap());
        let holds: Vec<String> = sqlx::query_scalar("SELECT amount FROM shared_funding_holds")
            .fetch_all(&reopened)
            .await
            .unwrap();
        assert_eq!(
            holds,
            if phase == "submitted" {
                vec!["40".to_owned()]
            } else {
                vec![]
            }
        );
        let debits: Vec<String> = sqlx::query_scalar("SELECT debit FROM shared_funding_receipts")
            .fetch_all(&reopened)
            .await
            .unwrap();
        assert!(debits.iter().all(|v| d(v) == Decimal::ZERO));
        reopened.close().await;
        for suffix in ["", "-wal", "-shm", ".ready"] {
            let _ = std::fs::remove_file(format!("{path}{suffix}"));
        }
    }
}

#[tokio::test]
async fn funding_regression_expired_unsent_hold_is_released() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    crate::copytrading::execute::cancel_expired_intent(&pool, 1)
        .await
        .unwrap();
    let view = state(&pool).await;
    assert_eq!(
        view.available,
        d("100"),
        "an unsent expired decision must release its hold"
    );
    crate::copytrading::execute::cancel_expired_intent(&pool, 1)
        .await
        .unwrap();
    assert_eq!(state(&pool).await.available, d("100"));
}
#[tokio::test]
async fn funding_regression_covered_principal_enrichment_does_not_debit_again() {
    use crate::venue::funding_evidence::{Anchor, CashSettlement};
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    mark_submitting_with_conn(&mut tx, 1, 1, 1000)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET status='accepted',submission_started_at='2026-01-01T00:00:00Z' WHERE id=1").execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let receipt = OrderReceipt::new(d("56"), d("56"), d("56"), Decimal::ZERO).unwrap();
    crate::copytrading::execute::finalize_receipt(&pool, 1, 1, &receipt)
        .await
        .unwrap();
    let env = serde_json::json!({"token_id":"900001","side":"BUY","price":"0.5","size":"56","buy_budget_usdc":"28","buy_shares_exact":true,"salt":1,"order_type":"GTD","expires_at":"2026-01-01T00:05:00Z","post_only":true,"expected_taker_order_id":format!("0x{}","d".repeat(64)),"signed_order_json":"{}"});
    sqlx::query("UPDATE order_attempts SET envelope_json=? WHERE id=1")
        .bind(env.to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE accounts SET signing_address=?")
        .bind(binding().signer)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shared_funding_accounts SET epoch=0,gate='maintenance',binding_json=?")
        .bind(serde_json::to_string(&binding()).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql("DELETE FROM order_attempts WHERE id!=1; UPDATE copy_intents SET status='rejected' WHERE id!=1;").execute(&pool).await.unwrap();
    let request = capture_reconciliation(&pool, 1).await.unwrap();
    let proof = VerifiedReconciliation::fixture(
        request,
        "72",
        Anchor {
            number: 200,
            hash: format!("0x{}", "c".repeat(64)),
            timestamp_ms: chrono::Utc::now().timestamp_millis(),
        },
        vec![CashSettlement {
            attempt_id: 1,
            transaction_hash: format!("0x{}", "e".repeat(64)),
            log_index: 1,
            block_hash: format!("0x{}", "c".repeat(64)),
            shares: "56".into(),
            principal: "28".into(),
            fee: "0".into(),
            cash_delta: "-28".into(),
        }],
    );
    apply_reconciliation_evidence(&pool, &proof).await.unwrap();
    let enriched = receipt.with_executed_principal(d("28")).unwrap();
    crate::copytrading::execute::finalize_receipt(&pool, 1, 1, &enriched)
        .await
        .unwrap();
    let row:(String,String,String,i64)=sqlx::query_as("SELECT f.gate,f.baseline,r.debit,r.retired FROM shared_funding_accounts f JOIN shared_funding_receipts r ON r.account_id=f.account_id WHERE r.attempt_id=1").fetch_one(&pool).await.unwrap();
    assert!(
        admission_open(&pool, 1).await.unwrap(),
        "already covered principal enrichment must remain retired and must not close admission"
    );
    assert_eq!((row.1, row.2, row.3), ("72".into(), "28".into(), 1));
    for _ in 0..2 {
        crate::copytrading::execute::finalize_receipt(&pool, 1, 1, &enriched)
            .await
            .unwrap();
    }
    assert_eq!(state(&pool).await.available, d("72"));
    let lots: String = sqlx::query_scalar("SELECT qty FROM position_lots WHERE token_id='900001'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(d(&lots), d("56"));
    let additional = OrderReceipt::new(d("58"), d("58"), d("58"), Decimal::ZERO)
        .unwrap()
        .with_executed_principal(d("29"))
        .unwrap();
    crate::copytrading::execute::finalize_receipt(&pool, 1, 1, &additional)
        .await
        .unwrap();
    assert!(
        !admission_open(&pool, 1).await.unwrap(),
        "a genuinely new settlement fact must still close admission"
    );
}

#[tokio::test]
async fn funding_regression_expiry_preserves_possible_submissions_and_rolls_back_on_failure() {
    for status in ["submitting", "accepted", "uncertain"] {
        let pool = seed().await;
        reserve(&pool, 1, "40").await.unwrap();
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        mark_submitting_with_conn(&mut tx, 1, 1, 1000)
            .await
            .unwrap();
        sqlx::query("UPDATE order_attempts SET status=?,submission_started_at='2026-01-01T00:00:00Z' WHERE id=1").bind(status).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        crate::copytrading::execute::cancel_expired_intent(&pool, 1)
            .await
            .unwrap();
        assert_eq!(
            state(&pool).await.held,
            d("40"),
            "{status} must retain responsibility"
        );
    }
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    sqlx::raw_sql("CREATE TRIGGER fail_funding_release BEFORE UPDATE OF amount ON shared_funding_holds BEGIN SELECT RAISE(ABORT,'injected release failure'); END;").execute(&pool).await.unwrap();
    assert!(crate::copytrading::execute::cancel_expired_intent(&pool, 1)
        .await
        .is_err());
    let status:(String,String)=sqlx::query_as("SELECT i.status,a.status FROM copy_intents i JOIN order_attempts a ON a.intent_id=i.id WHERE i.id=1").fetch_one(&pool).await.unwrap();
    assert_eq!(status, ("in_progress".into(), "prepared".into()));
    assert_eq!(state(&pool).await.held, d("40"));
}

async fn assert_submit_after_lock(
    persistent: bool,
    expires_while_waiting: bool,
    external_lock: bool,
) {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    sqlx::query("UPDATE copy_intents SET planned_notional_usdc='40' WHERE id=1")
        .execute(&pool)
        .await
        .unwrap();
    let lock_pool = if external_lock {
        sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap()
    } else {
        pool.clone()
    };
    let sampled_before_wait = chrono::Utc::now();
    let until =
        sampled_before_wait.timestamp_millis() + if expires_while_waiting { 100 } else { 60_000 };
    let mut lock = lock_pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("UPDATE shared_funding_accounts SET health_until_ms=? WHERE account_id=1")
        .bind(until)
        .execute(&mut *lock)
        .await
        .unwrap();
    let pool2 = pool.clone();
    let (started, ready) = tokio::sync::oneshot::channel();
    let waiting = tokio::spawn(async move {
        started.send(()).unwrap();
        if persistent {
            let config = crate::copytrading::persistent::PersistentRuntimeConfig::from_values(
                1, true, "1", "100", "1000", 3600, 1, 60,
            )
            .unwrap();
            crate::copytrading::persistent::reserve_budget_and_mark_submitting(
                &pool2,
                &config,
                1,
                1,
                sampled_before_wait,
            )
            .await
            .map_err(|e| e.to_string())
        } else {
            crate::copytrading::reconcile::mark_attempt_submitting(
                &pool2,
                1,
                1,
                sampled_before_wait,
            )
            .await
            .map_err(|e| e.to_string())
        }
    });
    ready.await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    assert!(
        !waiting.is_finished(),
        "submission must wait behind the write lock"
    );
    if expires_while_waiting {
        assert!(chrono::Utc::now().timestamp_millis() > until);
    }
    lock.commit().await.unwrap();
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();
    let attempt: (String, Option<String>) =
        sqlx::query_as("SELECT status,submission_started_at FROM order_attempts WHERE id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    let hold: (String, String) =
        sqlx::query_as("SELECT phase,amount FROM shared_funding_holds WHERE intent_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM shared_funding_receipts")
        .fetch_one(&pool)
        .await
        .unwrap();
    let budgets: i64 = sqlx::query_scalar("SELECT count(*) FROM persistent_budget_reservations")
        .fetch_one(&pool)
        .await
        .unwrap();
    if expires_while_waiting {
        assert!(
            result.is_err(),
            "expired lease allowed submission: {result:?}"
        );
        assert_eq!(attempt, ("prepared".into(), None));
        assert_eq!(hold, ("reserved".into(), "40".into()));
        assert_eq!((receipts, budgets), (0, 0));
    } else {
        result.unwrap();
        assert_eq!(attempt.0, "submitting");
        assert!(attempt.1.is_some());
        assert_eq!(hold, ("submitting".into(), "40".into()));
        assert_eq!((receipts, budgets), (1, i64::from(persistent)));
    }
}

#[tokio::test]
async fn funding_boundary_standard_submit_rechecks_health_after_lock() {
    for external in [false, true] {
        assert_submit_after_lock(false, true, external).await;
    }
}
#[tokio::test]
async fn funding_boundary_persistent_submit_rechecks_health_after_lock() {
    for external in [false, true] {
        assert_submit_after_lock(true, true, external).await;
    }
}
#[tokio::test]
async fn funding_boundary_unexpired_health_allows_both_submit_markers() {
    for persistent in [false, true] {
        for external in [false, true] {
            assert_submit_after_lock(persistent, false, external).await;
        }
    }
}

struct FeeTickReader(Decimal);
#[async_trait::async_trait]
impl crate::venue::intl_clob::StrictTokenBalanceReader for FeeTickReader {
    async fn position_for_token_strict(
        &self,
        _: &crate::venue::intl_clob::OutcomeTokenId,
    ) -> Result<Decimal, crate::venue::intl_clob::StrictPositionError> {
        panic!("BUY must not query token position")
    }
}
#[async_trait::async_trait]
impl crate::venue::intl_clob::StrictAccountBalanceReader for FeeTickReader {
    fn cached_market_tick(&self, _: &str) -> Option<Decimal> {
        Some(self.0)
    }
    async fn taker_fees(&self, _: &str) -> Result<crate::venue::fees::TakerFees, String> {
        Ok(crate::venue::fees::TakerFees {
            rate: d("0.07"),
            exponent: 1,
        })
    }
    async fn collateral_balance_strict(
        &self,
    ) -> Result<Decimal, crate::venue::intl_clob::StrictCollateralError> {
        panic!("shared funding must not query collateral")
    }
    async fn collateral_allowance_strict(
        &self,
    ) -> Result<Decimal, crate::venue::intl_clob::StrictCollateralError> {
        panic!("shared funding must not query allowance")
    }
}

async fn fee_sizing_fixture(baseline: &str) -> SqlitePool {
    let pool = seed().await;
    let policy = serde_json::json!({"execution_strategy":"fak_first_v1",
        "max_signal_age_seconds":60,"decision_window_seconds":30,"price_tolerance_bps":0,
        "tick_size":"0.01","min_price":"0.01","max_price":"0.99","max_order_notional":"40",
        "min_leader_trade_size":"0","size_ratio":"0.2","maker_only":false});
    sqlx::query("UPDATE copy_intents SET config_snapshot_json=?")
        .bind(policy.to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE leader_events SET size='31.3',price='0.5'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shared_funding_accounts SET baseline=?,health_until_ms=?")
        .bind(baseline)
        .bind(chrono::Utc::now().timestamp_millis() + 60_000)
        .execute(&pool)
        .await
        .unwrap();
    pool
}

async fn size_fee_order(
    pool: &SqlitePool,
    id: i64,
    tick: &str,
) -> Result<crate::copytrading::execute::SizingOutcome, crate::copytrading::execute::ExecuteError> {
    let claimed = crate::copytrading::execute::claim_or_resume_intent(pool, id)
        .await
        .unwrap()
        .unwrap();
    crate::copytrading::execute::size_and_reserve(pool, &FeeTickReader(d(tick)), &claimed).await
}

#[tokio::test]
async fn fee_precision_reserves_atomic_ceiling_and_replays_without_double_hold() {
    use crate::copytrading::execute::SizingOutcome;
    for (tick, expected) in [
        ("0.01", "3.346909"),
        ("0.005", "3.348005"),
        ("0.0025", "3.348553"),
        ("0.001", "3.348881"),
        ("0.0001", "3.349079"),
    ] {
        let pool = fee_sizing_fixture(expected).await;
        for _ in 0..2 {
            let result = size_fee_order(&pool, 1, tick).await.unwrap();
            let SizingOutcome::Decision(decision) = result else {
                panic!("{result:?}")
            };
            assert_eq!(decision.buy_budget, Some(d("3.13")));
            assert_eq!(decision.qty, d("6.26"));
            let (held, fee): (String, String) = sqlx::query_as(
                "SELECT h.amount,i.planned_fee_usdc FROM shared_funding_holds h JOIN copy_intents i ON i.id=h.intent_id WHERE i.id=1")
                .fetch_one(&pool).await.unwrap();
            assert_eq!(d(&held), d(expected), "tick {tick}");
            assert_eq!(d(&fee), d(expected) - d("3.13"));
            assert_eq!(state(&pool).await.available, Decimal::ZERO);
        }
    }
}

#[tokio::test]
async fn fee_precision_other_lane_cannot_spend_rounding_residue() {
    use crate::copytrading::execute::SizingOutcome;
    // Enough for two raw fee estimates, but one atomic unit short of two holds.
    let pool = fee_sizing_fixture("6.698157").await;
    let raw_fee = crate::venue::fees::TakerFees {
        rate: d("0.07"),
        exponent: 1,
    }
    .maximum_for_budget(d("3.13"), d("0.0001"))
    .unwrap();
    assert!((d("3.13") + raw_fee) * d("2") <= d("6.698157"));
    assert!(matches!(
        size_fee_order(&pool, 1, "0.0001").await.unwrap(),
        SizingOutcome::Decision(_)
    ));
    assert!(matches!(
        size_fee_order(&pool, 2, "0.0001").await.unwrap(),
        SizingOutcome::Rejected(_)
    ));
    assert_eq!(state(&pool).await.held, d("3.349079"));
    assert_eq!(state(&pool).await.available, d("3.349078"));
}

#[tokio::test]
async fn fee_precision_hold_failure_rolls_back_decision_before_retry() {
    use crate::copytrading::execute::SizingOutcome;
    let pool = fee_sizing_fixture("100").await;
    sqlx::raw_sql("CREATE TRIGGER fail_fee_hold BEFORE INSERT ON shared_funding_holds BEGIN SELECT RAISE(ABORT,'injected hold failure'); END;")
        .execute(&pool).await.unwrap();
    let error = size_fee_order(&pool, 1, "0.001").await.unwrap_err();
    assert!(
        error.to_string().contains("injected hold failure"),
        "{error}"
    );
    let decision: Option<String> =
        sqlx::query_scalar("SELECT planned_fee_usdc FROM copy_intents WHERE id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(decision.is_none());
    assert_eq!(state(&pool).await.available, d("100"));
    sqlx::query("DROP TRIGGER fail_fee_hold")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        size_fee_order(&pool, 1, "0.001").await.unwrap(),
        SizingOutcome::Decision(_)
    ));
    assert_eq!(state(&pool).await.held, d("3.348881"));
}

/// A closed admission gate must be able to become quiescent again. The runner
/// skips new planning while a funding gate is closed and filters recovery to
/// attempts that already crossed the boundary, so an expired intent whose
/// attempt was never submitted would otherwise stay `in_progress` forever and
/// block the reconciliation that reopens the gate. The sweep cancels exactly
/// those intents and releases their holds, never one that may have been
/// submitted.
#[tokio::test]
async fn expired_never_submitted_intents_are_swept_while_closed_admission_recovers() {
    let pool = seed().await;
    // Intent 1: expired, prepared and never submitted, with a live hold.
    sqlx::query(
        "UPDATE copy_intents SET decision_deadline_at = '2020-01-01T00:00:00.000Z' WHERE id = 1",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE order_attempts SET status='prepared', submission_started_at=NULL WHERE intent_id=1",
    )
    .execute(&pool)
    .await
    .unwrap();
    reserve(&pool, 1, "40").await.unwrap();
    assert_eq!(state(&pool).await.available, d("60"));
    // Intent 2: expired, but its attempt may already have crossed the boundary.
    sqlx::query(
        "UPDATE copy_intents SET decision_deadline_at = '2020-01-01T00:00:00.000Z' WHERE id = 2",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE order_attempts SET status='submitting', submission_started_at='2020-01-01T00:00:00.000Z' WHERE intent_id=2",
    )
    .execute(&pool)
    .await
    .unwrap();

    let swept = crate::copytrading::execute::sweep_expired_never_submitted_intents(&pool, 1)
        .await
        .unwrap();
    assert_eq!(
        swept, 1,
        "only the never-submitted expired intent may be swept"
    );
    let swept_row: (String, String) = sqlx::query_as(
        "SELECT i.status, a.status FROM copy_intents i JOIN order_attempts a ON a.intent_id=i.id WHERE i.id=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(swept_row, ("cancelled".into(), "rejected".into()));
    let submitted_row: (String, String) = sqlx::query_as(
        "SELECT i.status, a.status FROM copy_intents i JOIN order_attempts a ON a.intent_id=i.id WHERE i.id=2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        submitted_row,
        ("in_progress".into(), "submitting".into()),
        "an attempt that may have crossed the network boundary is never swept"
    );
    assert_eq!(
        state(&pool).await.available,
        d("100"),
        "the swept intent's reservation must be released"
    );
    assert_eq!(
        crate::copytrading::execute::sweep_expired_never_submitted_intents(&pool, 1)
            .await
            .unwrap(),
        0,
        "the sweep is idempotent"
    );
}

/// A shared-funding health lease that expires between the runner's pre-check
/// and the admission transaction (or another lane's reconciliation closing the
/// gate mid-round) is a refusal to act now, not a database fault. Classifying
/// it as `ExecuteError::Database` made the runner latch the account fuse and
/// stop the engine on a routine gate closure. The signal must be skipped with
/// nothing persisted.
#[tokio::test]
async fn closed_admission_during_sizing_is_a_refusal_not_a_database_error() {
    use crate::copytrading::execute::SizingOutcome;
    let pool = fee_sizing_fixture("100").await;
    sqlx::query("UPDATE shared_funding_accounts SET health_until_ms = 0 WHERE account_id = 1")
        .execute(&pool)
        .await
        .unwrap();
    let claimed = crate::copytrading::execute::claim_or_resume_intent(&pool, 1)
        .await
        .unwrap()
        .unwrap();
    let outcome =
        crate::copytrading::execute::size_and_reserve(&pool, &FeeTickReader(d("0.01")), &claimed)
            .await;
    match outcome {
        Ok(SizingOutcome::AdmissionClosed) => {}
        other => panic!("expected AdmissionClosed, got {other:?}"),
    }
    let planned: Option<String> =
        sqlx::query_scalar("SELECT planned_qty FROM copy_intents WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        planned.is_none(),
        "a refused admission must not persist a decision"
    );
    let holds: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM shared_funding_holds")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(holds, 0, "a refused admission must not take a hold");
}

/// The renewal loop is inert until an account is enrolled and its gate is
/// `ready`; health evidence can never reopen a closed gate. This keeps the
/// production hook harmless for the current, non-enrolled account.
#[tokio::test]
async fn health_renewal_is_a_noop_without_a_ready_enrolled_account() {
    use crate::copytrading::funding_health::{renew_once_with, RenewalOutcome};
    struct NeverProver;
    #[async_trait::async_trait]
    impl crate::copytrading::funding_health::HealthProver for NeverProver {
        async fn prove(
            &self,
            _: crate::venue::funding_evidence::HealthRequest,
        ) -> Result<crate::venue::funding_evidence::VerifiedHealth, String> {
            panic!("health proof must not run without a ready enrolled account")
        }
    }
    let pool = seed().await;
    assert_eq!(
        renew_once_with(&pool, 999, &NeverProver).await.unwrap(),
        RenewalOutcome::NotEnrolled,
        "an account without a funding row has nothing to renew"
    );
    sqlx::query("UPDATE shared_funding_accounts SET gate='maintenance' WHERE account_id=1")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        renew_once_with(&pool, 1, &NeverProver).await.unwrap(),
        RenewalOutcome::NotEnrolled,
        "health cannot renew a gate that is not ready"
    );
}

/// A quiescent, enrolled ledger that a restart left closed: the state the
/// engine finds at startup after `recover_after_restart`.
async fn quiescent_enrolled_db() -> (SqlitePool, std::path::PathBuf) {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "funding-activation-{}-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let pool = open_and_migrate(&path).await.unwrap();
    let binding = binding();
    sqlx::query(
        "INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'test',?,?)",
    )
    .bind(&binding.signer)
    .bind(&binding.signature_type)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO shared_funding_accounts(account_id,epoch,gate,reason,binding_json) VALUES(1,0,'reconcile','restart requires reconciliation',?)",
    )
    .bind(serde_json::to_string(&binding).unwrap())
    .execute(&pool)
    .await
    .unwrap();
    (pool, path)
}

async fn quiescent_enrolled_pool() -> SqlitePool {
    quiescent_enrolled_db().await.0
}

struct FixtureReconciliationProver;
#[async_trait::async_trait]
impl crate::copytrading::funding_activation::ReconciliationProver for FixtureReconciliationProver {
    async fn prove(
        &self,
        request: crate::venue::funding_evidence::ReconciliationRequest,
    ) -> Result<crate::venue::funding_evidence::VerifiedReconciliation, String> {
        use crate::venue::funding_evidence::{Anchor, VerifiedReconciliation};
        Ok(VerifiedReconciliation::fixture(
            request,
            "100",
            Anchor {
                number: 1000,
                hash: format!("0x{}", "c".repeat(64)),
                timestamp_ms: chrono::Utc::now().timestamp_millis(),
            },
            vec![],
        ))
    }
}

struct NeverReconciliationProver;
#[async_trait::async_trait]
impl crate::copytrading::funding_activation::ReconciliationProver for NeverReconciliationProver {
    async fn prove(
        &self,
        _: crate::venue::funding_evidence::ReconciliationRequest,
    ) -> Result<crate::venue::funding_evidence::VerifiedReconciliation, String> {
        panic!("reconciliation proof must not run here")
    }
}

/// The trading process must be able to reopen admission after the restart
/// safety check closed it: the same verifier and atomic apply run under the
/// engine's own process session, and a fresh health lease is installed.
#[tokio::test]
async fn startup_activation_reopens_admission_under_the_engine_session() {
    use crate::copytrading::funding_activation::ActivationOutcome;
    let pool = quiescent_enrolled_pool().await;
    recover_after_restart(&pool).await.unwrap();
    assert!(
        !admission_open(&pool, 1).await.unwrap(),
        "restart safety check must have closed admission"
    );
    let outcome = crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        1,
        &FixtureReconciliationProver,
    )
    .await
    .unwrap();
    match outcome {
        ActivationOutcome::Activated {
            epoch,
            anchor_block,
            baseline,
        } => {
            assert_eq!(epoch, 1);
            assert_eq!(anchor_block, 1000);
            assert_eq!(baseline, d("100"));
        }
        other => panic!("expected activation, got {other:?}"),
    }
    assert!(
        admission_open(&pool, 1).await.unwrap(),
        "the startup bridge must reopen admission under the engine session"
    );
    let (gate, session, health): (String, String, i64) = sqlx::query_as(
        "SELECT gate,process_session,health_until_ms FROM shared_funding_accounts WHERE account_id=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(gate, "ready");
    assert_eq!(session, process_session());
    assert!(health > chrono::Utc::now().timestamp_millis());
}

/// A ready gate is already open; the bridge is idempotent and does not
/// re-reconcile or change state.
#[tokio::test]
async fn startup_activation_is_idempotent_on_an_already_open_gate() {
    use crate::copytrading::funding_activation::ActivationOutcome;
    let pool = quiescent_enrolled_pool().await;
    sqlx::query("UPDATE shared_funding_accounts SET gate='ready' WHERE account_id=1")
        .execute(&pool)
        .await
        .unwrap();
    let outcome = crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        1,
        &NeverReconciliationProver,
    )
    .await
    .unwrap();
    assert_eq!(outcome, ActivationOutcome::AlreadyOpen);
    let gate: String =
        sqlx::query_scalar("SELECT gate FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(gate, "ready");
}

/// Seeds one intent with one attempt so a restart finds unfinished work.
async fn seed_unfinished_work(pool: &SqlitePool, attempt_status: &str, deadline: &str) {
    sqlx::query("INSERT INTO leader_config(id,label) VALUES(1,'test')")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO leader_events(id,leader_id,canonical_event_key,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) \
         VALUES(1,1,'restart-event','cond','900001',0,'BUY','80','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status,decision_deadline_at) \
         VALUES(1,1,1,1,'900001','BUY','{}','test',1,3,0,'in_progress',?)",
    )
    .bind(deadline)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty) VALUES(1,1,1,'{}','80')")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE order_attempts SET status=? WHERE id=1")
        .bind(attempt_status)
        .execute(pool)
        .await
        .unwrap();
}

/// Regression: a restart with an accepted GTD used to kill startup because
/// reconciliation refuses non-quiescent work and the runner (the only thing
/// that can recover the order) had not started yet. The bridge must defer,
/// leave admission closed and keep the gate exactly as it was.
#[tokio::test]
async fn startup_activation_defers_while_an_accepted_gtd_needs_recovery() {
    use crate::copytrading::funding_activation::ActivationOutcome;
    let pool = quiescent_enrolled_pool().await;
    seed_unfinished_work(&pool, "accepted", "2099-01-01T00:00:00Z").await;
    recover_after_restart(&pool).await.unwrap();
    let outcome = crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        1,
        &NeverReconciliationProver,
    )
    .await
    .unwrap();
    match outcome {
        ActivationOutcome::Deferred { reason } => {
            assert!(reason.contains("quiescent"), "{reason}");
        }
        other => panic!("expected Deferred while an accepted GTD exists, got {other:?}"),
    }
    assert!(!admission_open(&pool, 1).await.unwrap());
    let gate: String =
        sqlx::query_scalar("SELECT gate FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(gate, "reconcile");
}

/// Regression: a restart with an expired, never-submitted intent must first
/// defer (the runner's sweep clears it) and only then reopen admission. This is
/// the recovery sequence the startup bridge must not pre-empt.
#[tokio::test]
async fn startup_activation_defers_then_opens_after_the_sweep_clears_expired_work() {
    use crate::copytrading::funding_activation::ActivationOutcome;
    let pool = quiescent_enrolled_pool().await;
    seed_unfinished_work(&pool, "prepared", "2020-01-01T00:00:00.000Z").await;
    recover_after_restart(&pool).await.unwrap();
    let deferred = crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        1,
        &FixtureReconciliationProver,
    )
    .await
    .unwrap();
    assert!(matches!(deferred, ActivationOutcome::Deferred { .. }));
    let swept = crate::copytrading::execute::sweep_expired_never_submitted_intents(&pool, 1)
        .await
        .unwrap();
    assert_eq!(
        swept, 1,
        "the runner's sweeper must clear the expired intent"
    );
    let activated = crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        1,
        &FixtureReconciliationProver,
    )
    .await
    .unwrap();
    assert!(
        matches!(activated, ActivationOutcome::Activated { .. }),
        "admission must open once recovery made the ledger quiescent"
    );
    assert!(admission_open(&pool, 1).await.unwrap());
}

struct FailingReconciliationProver;
#[async_trait::async_trait]
impl crate::copytrading::funding_activation::ReconciliationProver for FailingReconciliationProver {
    async fn prove(
        &self,
        _: crate::venue::funding_evidence::ReconciliationRequest,
    ) -> Result<crate::venue::funding_evidence::VerifiedReconciliation, String> {
        Err("synthetic RPC failure".into())
    }
}

/// A transient proof failure also defers instead of failing startup: admission
/// stays closed and the retry runs once the evidence is available.
#[tokio::test]
async fn startup_activation_defers_on_a_transient_proof_failure() {
    use crate::copytrading::funding_activation::ActivationOutcome;
    let pool = quiescent_enrolled_pool().await;
    recover_after_restart(&pool).await.unwrap();
    let outcome = crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        1,
        &FailingReconciliationProver,
    )
    .await
    .unwrap();
    match outcome {
        ActivationOutcome::Deferred { reason } => {
            assert!(reason.contains("proof unavailable"), "{reason}");
        }
        other => panic!("expected Deferred on a proof failure, got {other:?}"),
    }
    let gate: String =
        sqlx::query_scalar("SELECT gate FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(gate, "reconcile");
}

#[tokio::test]
async fn startup_activation_is_a_noop_without_a_funding_row() {
    use crate::copytrading::funding_activation::ActivationOutcome;
    let pool = quiescent_enrolled_pool().await;
    let outcome = crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        2,
        &NeverReconciliationProver,
    )
    .await
    .unwrap();
    assert_eq!(outcome, ActivationOutcome::NotEnrolled);
}

/// The operator dry run must be a pure check: it opens the database read-only,
/// takes no write transaction, and cannot install a migration just because
/// evidence was requested. This pins the read-only capture path the CLI uses.
#[tokio::test]
async fn dry_run_captures_are_read_only_and_do_not_mutate_the_ledger() {
    let (pool, path) = quiescent_enrolled_db().await;
    recover_after_restart(&pool).await.unwrap();
    let before: (String, i64, i64) = sqlx::query_as(
        "SELECT gate, revision, health_until_ms FROM shared_funding_accounts WHERE account_id=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let migrations_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
        .fetch_one(&pool)
        .await
        .unwrap();

    let read_only = open_read_only(&path).await.unwrap();
    let request =
        crate::copytrading::shared_funding::capture_reconciliation_read_only(&read_only, 1)
            .await
            .unwrap();
    assert_eq!(request.account_id, 1);
    assert_eq!(request.epoch, 0);
    assert!(
        crate::copytrading::shared_funding::capture_health_read_only(&read_only, 1)
            .await
            .unwrap()
            .is_none(),
        "a closed gate has no health request to renew"
    );
    let after: (String, i64, i64) = sqlx::query_as(
        "SELECT gate, revision, health_until_ms FROM shared_funding_accounts WHERE account_id=1",
    )
    .fetch_one(&read_only)
    .await
    .unwrap();
    let migrations_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
        .fetch_one(&read_only)
        .await
        .unwrap();
    assert_eq!(
        after, before,
        "a dry-run capture must not mutate the ledger"
    );
    assert_eq!(
        migrations_after, migrations_before,
        "a dry-run open must not migrate"
    );
}

/// `maintenance` is an explicit operator decision. The startup bridge must not
/// silently reopen it; an operator rebase with the engine stopped is the only
/// way back to `ready`.
#[tokio::test]
async fn startup_activation_refuses_operator_maintenance() {
    let pool = quiescent_enrolled_pool().await;
    sqlx::query("UPDATE shared_funding_accounts SET gate='maintenance' WHERE account_id=1")
        .execute(&pool)
        .await
        .unwrap();
    let error = crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        1,
        &NeverReconciliationProver,
    )
    .await
    .expect_err("operator maintenance must not be reopened by the startup bridge");
    assert!(error.contains("maintenance"), "{error}");
    let gate: String =
        sqlx::query_scalar("SELECT gate FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(gate, "maintenance");
}

/// Regression: requesting maintenance while the gate is already `reconcile`
/// must persist. `begin_maintenance` keeps the stricter gate, so the previous
/// startup bridge (which only refused gate='maintenance') would auto-reconcile
/// after a restart and reopen admission against the operator's decision.
#[tokio::test]
async fn maintenance_requested_from_reconcile_blocks_startup_activation() {
    use crate::copytrading::funding_activation::activate_after_restart_with;
    let pool = quiescent_enrolled_pool().await;
    begin_maintenance(&pool, 1).await.unwrap();
    let (gate, marker): (String, i64) = sqlx::query_as(
        "SELECT gate, operator_maintenance FROM shared_funding_accounts WHERE account_id=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        gate, "reconcile",
        "a stricter reconciliation gate is preserved"
    );
    assert_eq!(marker, 1, "the maintenance request must be durable");
    recover_after_restart(&pool).await.unwrap();
    let error = activate_after_restart_with(&pool, 1, &FixtureReconciliationProver)
        .await
        .expect_err("operator maintenance must block startup activation");
    assert!(error.contains("operator maintenance"), "{error}");
    let (gate, marker, health): (String, i64, i64) = sqlx::query_as(
        "SELECT gate, operator_maintenance, health_until_ms FROM shared_funding_accounts WHERE account_id=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((gate.as_str(), marker), ("reconcile", 1));
    assert_eq!(health, 0);
    assert!(!admission_open(&pool, 1).await.unwrap());
}

/// The maintenance marker is cleared only by an explicit verified rebase, and
/// that same transaction restores a ready gate.
#[tokio::test]
async fn verified_rebase_apply_clears_the_operator_maintenance_request() {
    use crate::venue::funding_evidence::{Anchor, VerifiedReconciliation};
    let pool = quiescent_enrolled_pool().await;
    begin_maintenance(&pool, 1).await.unwrap();
    let request = capture_reconciliation(&pool, 1).await.unwrap();
    let proof = VerifiedReconciliation::fixture(
        request,
        "100",
        Anchor {
            number: 1000,
            hash: format!("0x{}", "c".repeat(64)),
            timestamp_ms: chrono::Utc::now().timestamp_millis(),
        },
        vec![],
    );
    apply_reconciliation_evidence(&pool, &proof).await.unwrap();
    let (gate, marker): (String, i64) = sqlx::query_as(
        "SELECT gate, operator_maintenance FROM shared_funding_accounts WHERE account_id=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(gate, "ready");
    assert_eq!(
        marker, 0,
        "an explicit rebase releases the maintenance request"
    );
}

#[tokio::test]
async fn fund03_capture_extends_only_zero_fak_and_keeps_millisecond_precision() {
    for (tif, filled, expected_delay_ms) in [
        ("FAK", "0.000000", 30 * 60_000),
        ("FAK", "1", 0),
        ("GTD", "0", 35 * 60_000),
    ] {
        let pool = seed().await;
        quiet(&pool).await;
        let submitted = "2026-01-01T00:00:00.123Z";
        let env = serde_json::json!({
            "token_id":"900001", "side":"BUY", "price":"0.5", "size":"56",
            "buy_budget_usdc":"28", "buy_shares_exact":true, "salt":1,
            "order_type":tif, "expires_at":"2026-01-01T00:05:00.123Z",
            "post_only":tif == "GTD", "expected_taker_order_id":format!("0x{}", "d".repeat(64)),
            "signed_order_json":"{}"
        });
        sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty,status,accounted_filled_qty,submission_started_at) VALUES(1,1,1,?,'56','finalized',?,?)")
            .bind(env.to_string()).bind(filled).bind(submitted).execute(&pool).await.unwrap();
        let request = capture_reconciliation(&pool, 1).await.unwrap();
        let obligation = &request.obligations[0];
        assert_eq!(obligation.submitted_ms % 1000, 123);
        assert_eq!(
            obligation.mature_after_ms - obligation.submitted_ms,
            expected_delay_ms,
            "{tif} filled={filled}"
        );
        assert_eq!(
            capture_reconciliation_read_only(&pool, 1).await.unwrap(),
            request
        );
    }
}

#[tokio::test]
async fn diagnostic_health_does_not_grant_a_foreign_or_expired_session_authority() {
    let (pool, path) = quiescent_enrolled_db().await;
    crate::copytrading::funding_activation::activate_after_restart_with(
        &pool,
        1,
        &FixtureReconciliationProver,
    )
    .await
    .unwrap();
    let expected = capture_health(&pool, 1).await.unwrap().unwrap();
    let read_only = open_read_only(&path).await.unwrap();
    for (session, until) in [
        (
            "synthetic-foreign-session",
            chrono::Utc::now().timestamp_millis() + 60_000,
        ),
        ("synthetic-foreign-session", 0),
        (process_session(), 0),
    ] {
        sqlx::query("UPDATE shared_funding_accounts SET process_session=?,health_until_ms=? WHERE account_id=1")
            .bind(session).bind(until).execute(&pool).await.unwrap();
        let before: (String,i64,i64,String,i64) = sqlx::query_as("SELECT gate,revision,health_until_ms,process_session,operator_maintenance FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool).await.unwrap();
        let observed = capture_health_read_only(&read_only, 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed, expected);
        assert!(capture_health(&pool, 1).await.is_err());
        assert!(!admission_open(&pool, 1).await.unwrap());
        assert!(available_with_conn(
            &mut pool.acquire().await.unwrap(),
            1,
            None,
            chrono::Utc::now().timestamp_millis()
        )
        .await
        .is_err());
        let proof = crate::venue::funding_evidence::VerifiedHealth::fixture(observed);
        assert!(
            apply_health(&pool, &proof).await.is_err(),
            "diagnosis cannot renew a foreign/expired trading lease"
        );
        let after: (String,i64,i64,String,i64) = sqlx::query_as("SELECT gate,revision,health_until_ms,process_session,operator_maintenance FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(before, after);
    }
    begin_maintenance(&pool, 1).await.unwrap();
    assert!(capture_health_read_only(&read_only, 1)
        .await
        .unwrap()
        .is_none());
    read_only.close().await;
    pool.close().await;
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn historical_inventory_change_cannot_retire_a_new_or_changed_hold() {
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    quiet(&pool).await;
    let candidate = proof(capture_reconciliation(&pool, 1).await.unwrap(), "100");
    // Simulates a concurrent ledger update without relying solely on revision.
    sqlx::query("UPDATE shared_funding_holds SET amount='41' WHERE intent_id=1")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        apply_reconciliation_evidence(&pool, &candidate)
            .await
            .is_err(),
        "a complete-history proof must bind the full hold inventory"
    );
    let held: String =
        sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE intent_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(held, "41");
    let epoch: i64 =
        sqlx::query_scalar("SELECT epoch FROM shared_funding_accounts WHERE account_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(epoch, 0);
}

#[tokio::test]
async fn historical_checkpoints_survive_reopen_without_releasing_any_cash() {
    use crate::{
        copytrading::funding_history::SqliteFundingProgress,
        venue::funding_evidence::{Anchor, CashCheckpoint, FundingProgress},
    };
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    quiet(&pool).await;
    // A legacy finalized attempt has no shared-funding receipt yet.
    let env = serde_json::json!({"token_id":"900001","side":"BUY","price":"0.5",
        "size":"56","buy_budget_usdc":"28","buy_shares_exact":true,"salt":1,
        "order_type":"FAK","expires_at":null,"post_only":false,
        "expected_taker_order_id":format!("0x{}","d".repeat(64)),"signed_order_json":"{}"});
    sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty,status,accounted_filled_qty,submission_started_at) VALUES(1,1,1,?,'56','finalized','0','2026-01-01T00:00:00Z')")
        .bind(env.to_string()).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO post_only_cancel_holds(attempt_id,intent_id,account_id,amount) VALUES(1,1,1,'12.123456')")
        .execute(&pool).await.unwrap();
    begin_maintenance(&pool, 1).await.unwrap();
    let request = capture_reconciliation(&pool, 1).await.unwrap();
    assert_eq!(
        request.obligations.len(),
        1,
        "legacy receipt-less attempt must remain in full inventory"
    );
    let checkpoint = CashCheckpoint {
        start: Anchor {
            number: 100,
            hash: format!("0x{:064x}", 100),
            timestamp_ms: 1,
        },
        end: Anchor {
            number: 20_100,
            hash: format!("0x{:064x}", 20_100),
            timestamp_ms: 2,
        },
        evidence_digest: "synthetic-digest".into(),
    };
    let store = SqliteFundingProgress::new(pool.clone(), true);
    store.save(&request, &checkpoint).await.unwrap();
    store.save(&request, &checkpoint).await.unwrap();
    drop(store);
    let path: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(&pool)
            .await
            .unwrap();
    pool.close().await;
    let pool = open_and_migrate(&path).await.unwrap();
    let reopened = SqliteFundingProgress::new(pool.clone(), false);
    assert_eq!(
        reopened.load(&request).await.unwrap(),
        vec![checkpoint.clone()]
    );
    // A read-only diagnostic cannot persist new progress.
    reopened.save(&request, &checkpoint).await.unwrap();
    assert_eq!(capture_reconciliation(&pool, 1).await.unwrap(), request);
    let values:(String,String,i64,i64,i64) = sqlx::query_as("SELECT h.amount,c.amount,c.retired,f.operator_maintenance,f.epoch FROM shared_funding_holds h JOIN post_only_cancel_holds c ON c.intent_id=h.intent_id JOIN shared_funding_accounts f ON f.account_id=h.account_id WHERE h.intent_id=1")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(values, ("40".into(), "12.123456".into(), 0, 1, 0));
    assert!(!admission_open(&pool, 1).await.unwrap());
    sqlx::query("UPDATE post_only_cancel_holds SET amount='13' WHERE attempt_id=1")
        .execute(&pool)
        .await
        .unwrap();
    let store = SqliteFundingProgress::new(pool.clone(), true);
    assert!(
        store.save(&request, &checkpoint).await.is_err(),
        "stale inventory cannot checkpoint over new obligations"
    );
}

#[tokio::test]
async fn complete_history_adoption_rechecks_proof_age_after_waiting_for_the_writer() {
    let pool = seed().await;
    quiet(&pool).await;
    let candidate = proof(capture_reconciliation(&pool, 1).await.unwrap(), "92")
        .fixture_at(chrono::Utc::now().timestamp_millis() - 9_500);
    let lock = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let other = pool.clone();
    let pending =
        tokio::spawn(async move { apply_reconciliation_evidence(&other, &candidate).await });
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    lock.rollback().await.unwrap();
    assert!(
        pending.await.unwrap().is_err(),
        "waiting for the writer cannot extend proof freshness"
    );
    let state: (String, i64, String) = sqlx::query_as(
        "SELECT gate,epoch,baseline FROM shared_funding_accounts WHERE account_id=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(state, ("maintenance".into(), 0, "100".into()));
}

#[tokio::test]
async fn corrupt_history_manifest_can_be_recollected_without_touching_funds() {
    use crate::{
        copytrading::funding_history::SqliteFundingProgress,
        venue::funding_evidence::{Anchor, CashCheckpoint, FundingProgress},
    };
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    quiet(&pool).await;
    let request = capture_reconciliation(&pool, 1).await.unwrap();
    let checkpoint = CashCheckpoint {
        start: Anchor {
            number: 100,
            hash: "synthetic-start".into(),
            timestamp_ms: 1,
        },
        end: Anchor {
            number: 200,
            hash: "synthetic-end".into(),
            timestamp_ms: 2,
        },
        evidence_digest: "synthetic".into(),
    };
    let store = SqliteFundingProgress::new(pool.clone(), true);
    store.save(&request, &checkpoint).await.unwrap();
    sqlx::query("UPDATE funding_history_runs SET request_json='corrupt'")
        .execute(&pool)
        .await
        .unwrap();
    assert!(store.load(&request).await.is_err());
    store.invalidate(&request, 100).await.unwrap();
    assert!(
        store.load(&request).await.unwrap().is_empty(),
        "invalidated manifest must not poison every retry"
    );
    store.save(&request, &checkpoint).await.unwrap();
    assert_eq!(store.load(&request).await.unwrap(), vec![checkpoint]);
    sqlx::query("UPDATE funding_history_segments SET start_block=50")
        .execute(&pool)
        .await
        .unwrap();
    assert!(store.load(&request).await.is_err());
    store.invalidate(&request, 100).await.unwrap();
    assert!(store.load(&request).await.unwrap().is_empty());
    assert_eq!(capture_reconciliation(&pool, 1).await.unwrap(), request);
}

#[tokio::test]
async fn legacy_rejected_attempt_with_accounted_shares_is_never_skipped() {
    let pool = seed().await;
    quiet(&pool).await;
    sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty,status,accounted_filled_qty) VALUES(1,1,1,'{}','56','rejected','1')")
        .execute(&pool).await.unwrap();
    assert!(
        capture_reconciliation(&pool, 1).await.is_err(),
        "a contradictory legacy attempt cannot be silently omitted from history"
    );
}

#[tokio::test]
async fn interrupted_checkpoint_transaction_has_no_partial_manifest_or_cash_changes() {
    use crate::{
        copytrading::funding_history::SqliteFundingProgress,
        venue::funding_evidence::{Anchor, CashCheckpoint, FundingProgress},
    };
    let pool = seed().await;
    reserve(&pool, 1, "40").await.unwrap();
    quiet(&pool).await;
    let request = capture_reconciliation(&pool, 1).await.unwrap();
    let checkpoint = CashCheckpoint {
        start: Anchor {
            number: 100,
            hash: "synthetic-start".into(),
            timestamp_ms: 1,
        },
        end: Anchor {
            number: 200,
            hash: "synthetic-end".into(),
            timestamp_ms: 2,
        },
        evidence_digest: "synthetic".into(),
    };
    let store = SqliteFundingProgress::new(pool.clone(), true);
    sqlx::raw_sql("CREATE TRIGGER interrupt_checkpoint BEFORE INSERT ON funding_history_segments BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END;")
        .execute(&pool).await.unwrap();
    assert!(store.save(&request, &checkpoint).await.is_err());
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM funding_history_runs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "manifest and checkpoint share the same transaction"
    );
    assert_eq!(capture_reconciliation(&pool, 1).await.unwrap(), request);
    sqlx::query("DROP TRIGGER interrupt_checkpoint")
        .execute(&pool)
        .await
        .unwrap();
    store.save(&request, &checkpoint).await.unwrap();
    assert_eq!(store.load(&request).await.unwrap(), vec![checkpoint]);
    assert_eq!(capture_reconciliation(&pool, 1).await.unwrap(), request);
}

#[path = "shared_funding_cutover_tests.rs"]
mod cutover_tests;
