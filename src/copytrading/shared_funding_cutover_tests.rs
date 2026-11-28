use super::*;
use crate::venue::funding_evidence::CashCutoverMember;

async fn cutover_seed() -> SqlitePool {
    let pool = seed().await;
    quiet(&pool).await;
    for id in 1..=2 {
        let env = serde_json::json!({"token_id":format!("90000{id}"),"side":"BUY","price":"0.5","size":"60","salt":id,
            "expected_taker_order_id":format!("0x{id:064x}"),"signed_order_json":"{}","buy_budget_usdc":"30"});
        sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,requested_qty,status,accounted_filled_qty,submission_started_at) VALUES(?,?,1,?,'60','finalized','60','2026-01-01T00:00:00Z')")
            .bind(id).bind(id).bind(env.to_string()).execute(&pool).await.unwrap();
    }
    pool
}
fn members() -> Vec<CashCutoverMember> {
    vec![
        CashCutoverMember {
            attempt_id: 1,
            owner_attempt_id: 1,
            retained: "0".into(),
            included: true,
            covered_qty: "60".into(),
            covered_principal: "30".into(),
        },
        CashCutoverMember {
            attempt_id: 2,
            owner_attempt_id: 2,
            retained: "20".into(),
            included: false,
            covered_qty: "0".into(),
            covered_principal: "0".into(),
        },
    ]
}
#[tokio::test]
async fn cash_cutover_installs_atomically_and_replay_preserves_retained_cash() {
    let pool = cutover_seed().await;
    let request = capture_cash_cutover(&pool, 1).await.unwrap();
    let candidate = proof(request, "100").fixture_cutover(members());
    assert!(reconciliation::apply_transaction(&pool, &candidate, true)
        .await
        .is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM funding_cash_members")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    assert_eq!(state(&pool).await.available, d("80"));
    assert!(apply_reconciliation_evidence(&pool, &candidate)
        .await
        .is_err());
    let receipt = OrderReceipt::from_fak_buy_budget(d("30"), d("30"), d("60"))
        .unwrap()
        .with_executed_principal(d("30"))
        .unwrap();
    for _ in 0..2 {
        let mut tx = pool.begin().await.unwrap();
        apply_receipt_with_conn(&mut tx, 1, 1, &receipt)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    assert_eq!(state(&pool).await.available, d("80"));
    recover_after_restart(&pool).await.unwrap();
    assert!(!admission_open(&pool, 1).await.unwrap());
    let request = capture_reconciliation(&pool, 1).await.unwrap();
    assert!(request.cash_cutover);
    assert_eq!(
        request
            .obligations
            .iter()
            .map(|o| o.attempt_id)
            .collect::<Vec<_>>(),
        vec![2]
    );
    let resumed = proof(request, "100").fixture_cutover(vec![members().remove(1)]);
    apply_reconciliation_evidence(&pool, &resumed)
        .await
        .unwrap();
    assert_eq!(state(&pool).await.available, d("80"));
}

#[tokio::test]
async fn cash_cutover_late_fact_cannot_be_erased_by_a_stale_coverage_watermark() {
    let pool = cutover_seed().await;
    let candidate =
        proof(capture_cash_cutover(&pool, 1).await.unwrap(), "100").fixture_cutover(members());
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(d("40"), d("35"), d("70"))
        .unwrap()
        .with_executed_principal(d("35"))
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    apply_receipt_with_conn(&mut tx, 1, 1, &receipt)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(!admission_open(&pool, 1).await.unwrap());
    recover_after_restart(&pool).await.unwrap();
    let request = capture_reconciliation(&pool, 1).await.unwrap();
    assert_eq!(request.obligations.len(), 2);
    let stale = proof(request, "100").fixture_cutover(members());
    assert!(
        apply_reconciliation_evidence(&pool, &stale).await.is_err(),
        "cannot reopen over an uncovered late fact"
    );
    assert!(!admission_open(&pool, 1).await.unwrap());
    let dirty: i64 =
        sqlx::query_scalar("SELECT dirty FROM funding_cash_members WHERE attempt_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(dirty, 1);
}

struct CutoverProver;
#[async_trait::async_trait]
impl crate::copytrading::funding_activation::ReconciliationProver for CutoverProver {
    async fn prove(
        &self,
        request: ReconciliationRequest,
    ) -> Result<VerifiedReconciliation, String> {
        assert!(request.cash_cutover);
        assert_eq!(
            request
                .obligations
                .iter()
                .map(|o| o.attempt_id)
                .collect::<Vec<_>>(),
            vec![2]
        );
        Ok(proof(request, "100").fixture_cutover(vec![members().remove(1)]))
    }
}
#[tokio::test]
async fn cash_cutover_background_recovers_expired_session_without_reauditing_covered_orders() {
    use crate::copytrading::funding_activation::{refresh_cash_once_with, ActivationOutcome};
    let pool = cutover_seed().await;
    let candidate =
        proof(capture_cash_cutover(&pool, 1).await.unwrap(), "100").fixture_cutover(members());
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    sqlx::query("UPDATE shared_funding_accounts SET health_until_ms=0")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        refresh_cash_once_with(&pool, 1, &CutoverProver)
            .await
            .unwrap(),
        ActivationOutcome::Activated { .. }
    ));
    assert!(admission_open(&pool, 1).await.unwrap());
    assert_eq!(state(&pool).await.available, d("80"));
    recover_after_restart(&pool).await.unwrap();
    assert!(matches!(
        refresh_cash_once_with(&pool, 1, &CutoverProver)
            .await
            .unwrap(),
        ActivationOutcome::Activated { .. }
    ));
    begin_maintenance(&pool, 1).await.unwrap();
    assert!(matches!(
        refresh_cash_once_with(&pool, 1, &CutoverProver)
            .await
            .unwrap(),
        ActivationOutcome::Deferred { .. }
    ));
    assert!(!admission_open(&pool, 1).await.unwrap());
}

struct UnhealthyCash;
#[async_trait::async_trait]
impl crate::copytrading::funding_health::HealthProver for UnhealthyCash {
    async fn prove(
        &self,
        _: crate::venue::funding_evidence::HealthRequest,
    ) -> Result<crate::venue::funding_evidence::VerifiedHealth, String> {
        Err("external withdrawal observed".into())
    }
}
#[tokio::test]
async fn cash_cutover_health_does_not_treat_reserved_cash_as_a_withdrawal_buffer() {
    let pool = cutover_seed().await;
    let candidate =
        proof(capture_cash_cutover(&pool, 1).await.unwrap(), "100").fixture_cutover(members());
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    let health = capture_health(&pool, 1).await.unwrap().unwrap();
    assert_eq!(
        health.minimum_balance, "100",
        "retained cash is still owed; observing only available 80 misses a withdrawal"
    );
    assert!(
        crate::copytrading::funding_health::renew_once_with(&pool, 1, &UnhealthyCash)
            .await
            .is_err()
    );
    assert!(!admission_open(&pool, 1).await.unwrap());
}

#[tokio::test]
async fn cash_cutover_capture_is_read_only_and_changed_inventory_cannot_apply() {
    let pool = cutover_seed().await;
    let file: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let ro = open_read_only(&file).await.unwrap();
    let request = capture_cash_cutover(&ro, 1).await.unwrap();
    ro.close().await;
    let candidate = proof(request, "100").fixture_cutover(members());
    sqlx::query("UPDATE order_attempts SET accounted_filled_qty='61' WHERE id=1")
        .execute(&pool)
        .await
        .unwrap();
    assert!(apply_reconciliation_evidence(&pool, &candidate)
        .await
        .is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM funding_cash_members")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn cash_cutover_sql_failure_and_database_reopen_preserve_exact_cash() {
    let pool = cutover_seed().await;
    let file: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let candidate =
        proof(capture_cash_cutover(&pool, 1).await.unwrap(), "100").fixture_cutover(members());
    sqlx::raw_sql("CREATE TRIGGER fail_cutover BEFORE UPDATE OF cash_cutover ON shared_funding_accounts BEGIN SELECT RAISE(ABORT,'synthetic cutover failure'); END;").execute(&pool).await.unwrap();
    assert!(apply_reconciliation_evidence(&pool, &candidate)
        .await
        .is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM funding_cash_members")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    sqlx::raw_sql("DROP TRIGGER fail_cutover")
        .execute(&pool)
        .await
        .unwrap();
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    pool.close().await;
    let reopened = open_and_migrate(&file).await.unwrap();
    recover_after_restart(&reopened).await.unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(d("30"), d("30"), d("60"))
        .unwrap()
        .with_executed_principal(d("30"))
        .unwrap();
    let mut tx = reopened.begin().await.unwrap();
    apply_receipt_with_conn(&mut tx, 1, 1, &receipt)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    crate::copytrading::funding_activation::refresh_cash_once_with(&reopened, 1, &CutoverProver)
        .await
        .unwrap();
    assert_eq!(state(&reopened).await.available, d("80"));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM position_lots")
            .fetch_one(&reopened)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn cash_cutover_cannot_reopen_with_a_hold_below_a_late_cash_fact() {
    let pool = cutover_seed().await;
    let candidate =
        proof(capture_cash_cutover(&pool, 1).await.unwrap(), "100").fixture_cutover(members());
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(d("30"), d("25"), d("50"))
        .unwrap()
        .with_executed_principal(d("25"))
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    apply_receipt_with_conn(&mut tx, 2, 2, &receipt)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let candidate = proof(capture_reconciliation(&pool, 1).await.unwrap(), "100")
        .fixture_cutover(vec![members().remove(1)]);
    assert!(
        apply_reconciliation_evidence(&pool, &candidate)
            .await
            .is_err(),
        "a retained 20 cannot cover a newly observed 25"
    );
}

#[tokio::test]
async fn cash_cutover_periodic_refresh_does_not_close_a_healthy_busy_account() {
    use crate::copytrading::funding_activation::{refresh_cash_once_with, ActivationOutcome};
    let pool = cutover_seed().await;
    let candidate =
        proof(capture_cash_cutover(&pool, 1).await.unwrap(), "100").fixture_cutover(members());
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE shared_funding_epochs SET proof_json=json_set(proof_json,'$.verified_at_ms',?)",
    )
    .bind(chrono::Utc::now().timestamp_millis() - 61_000)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::raw_sql("UPDATE order_attempts SET status='accepted' WHERE id=2; UPDATE copy_intents SET status='in_progress' WHERE id=2;").execute(&pool).await.unwrap();
    assert_eq!(
        refresh_cash_once_with(&pool, 1, &CutoverProver)
            .await
            .unwrap(),
        ActivationOutcome::AlreadyOpen
    );
    assert!(admission_open(&pool, 1).await.unwrap());
}

#[tokio::test]
async fn cash_cutover_late_legacy_receipt_keeps_the_previous_canonical_anchor() {
    let pool = cutover_seed().await;
    let candidate =
        proof(capture_cash_cutover(&pool, 1).await.unwrap(), "100").fixture_cutover(members());
    apply_reconciliation_evidence(&pool, &candidate)
        .await
        .unwrap();
    sqlx::query("UPDATE shared_funding_receipts SET epoch=0,retired=0 WHERE attempt_id=2")
        .execute(&pool)
        .await
        .unwrap();
    recover_after_restart(&pool).await.unwrap();
    assert!(capture_reconciliation(&pool, 1)
        .await
        .unwrap()
        .previous_anchor
        .is_some());
}
