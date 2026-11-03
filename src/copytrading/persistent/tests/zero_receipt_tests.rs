use super::*;
use crate::{copytrading::execute::finalize_receipt, venue::OrderReceipt};

async fn zero_receipt_case(db: &TestDb) -> (i64, i64, OrderReceipt) {
    seed_base(db).await;
    let now = Utc::now();
    let (intent, attempt) =
        seed_attempt(db, "zero-receipt", "1", now + chrono::Duration::minutes(5)).await;
    reserve_budget_and_mark_submitting(db, &cfg(), intent, attempt, now)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET taker_fee_rate='0.02', taker_fee_exponent=1 WHERE id=?")
        .bind(intent)
        .execute(&db.pool)
        .await
        .unwrap();
    let receipt = OrderReceipt::from_fak_buy_budget(Decimal::ONE, Decimal::ONE, Decimal::ZERO)
        .unwrap()
        .with_executed_principal(Decimal::ZERO)
        .unwrap();
    (intent, attempt, receipt)
}

#[tokio::test]
async fn zero_receipt_budget_allows_next_submission_and_replay_after_reopen() {
    for leader_budget in [false, true] {
        let db = TestDb::new().await;
        let (intent, attempt, receipt) = zero_receipt_case(&db).await;
        if leader_budget {
            set_leader_budget(&db, 1, "5", None).await;
        }
        finalize_receipt(&db, intent, attempt, &receipt)
            .await
            .unwrap();
        db.pool.close().await;
        let reopened = open_and_migrate(&db.path).await.unwrap();
        finalize_receipt(&reopened, intent, attempt, &receipt)
            .await
            .unwrap();
        let now = Utc::now();
        assert_eq!(
            rolling_reserved_total(&reopened, 1, cfg().budget_window, now)
                .await
                .unwrap(),
            Decimal::ZERO
        );
        let (next, next_attempt) =
            seed_attempt(&reopened, "next", "1", now + chrono::Duration::minutes(5)).await;
        reserve_budget_and_mark_submitting(&reopened, &cfg(), next, next_attempt, now)
            .await
            .unwrap();
        assert_eq!(
            rolling_reserved_total(&reopened, 1, cfg().budget_window, now)
                .await
                .unwrap(),
            Decimal::ONE
        );
        let lots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots")
            .fetch_one(&reopened)
            .await
            .unwrap();
        assert_eq!(lots, 0);
        reopened.close().await;
    }
}

#[tokio::test]
async fn zero_receipt_budget_failure_rolls_back_before_replay() {
    let db = TestDb::new().await;
    let (intent, attempt, receipt) = zero_receipt_case(&db).await;
    sqlx::query("CREATE TRIGGER fail_finalization BEFORE UPDATE OF status ON order_attempts WHEN NEW.status='finalized' BEGIN SELECT RAISE(ABORT, 'injected finalization failure'); END")
        .execute(&db.pool).await.unwrap();
    assert!(finalize_receipt(&db, intent, attempt, &receipt)
        .await
        .is_err());
    assert_eq!(
        rolling_reserved_total(&db, 1, cfg().budget_window, Utc::now())
            .await
            .unwrap(),
        Decimal::ONE
    );
    let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=?")
        .bind(attempt)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "submitting");
    sqlx::query("DROP TRIGGER fail_finalization")
        .execute(&db.pool)
        .await
        .unwrap();
    finalize_receipt(&db, intent, attempt, &receipt)
        .await
        .unwrap();
    assert_eq!(
        rolling_reserved_total(&db, 1, cfg().budget_window, Utc::now())
            .await
            .unwrap(),
        Decimal::ZERO
    );
}

#[tokio::test]
async fn zero_receipt_budget_fix_still_rejects_negative_and_malformed_entries() {
    for leader_budget in [false, true] {
        for invalid in ["-0.01", "not-a-decimal"] {
            let db = TestDb::new().await;
            let (_, attempt, _) = zero_receipt_case(&db).await;
            if leader_budget {
                set_leader_budget(&db, 1, "5", None).await;
            }
            sqlx::query(
                "UPDATE persistent_budget_reservations SET amount_usdc=? WHERE order_attempt_id=?",
            )
            .bind(invalid)
            .bind(attempt)
            .execute(&db.pool)
            .await
            .unwrap();
            let now = Utc::now();
            assert_eq!(
                rolling_reserved_total(&db, 1, cfg().budget_window, now).await,
                Err(PersistentError::MalformedBudgetState)
            );
            let (next, next_attempt) =
                seed_attempt(&db, "invalid-next", "1", now + chrono::Duration::minutes(5)).await;
            assert_eq!(
                reserve_budget_and_mark_submitting(&db, &cfg(), next, next_attempt, now).await,
                Err(PersistentError::MalformedBudgetState)
            );
            let status: String = sqlx::query_scalar("SELECT status FROM order_attempts WHERE id=?")
                .bind(next_attempt)
                .fetch_one(&db.pool)
                .await
                .unwrap();
            assert_eq!(status, "prepared");
        }
    }
}
