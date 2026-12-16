use super::*;
use crate::copytrading::db::open_and_migrate;
use crate::copytrading::feedback::confirmed_members::{fak_history_terminal, fak_ws_terminal};
use std::sync::atomic::{AtomicU64, Ordering};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture {
    pool: SqlitePool,
    path: std::path::PathBuf,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
async fn fixture() -> Fixture {
    let path = std::env::temp_dir().join(format!(
        "user-feedback-{}-{}.sqlite",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let pool = open_and_migrate(&path).await.unwrap();
    sqlx::raw_sql("INSERT INTO accounts(id,label,signing_address,signature_type) VALUES(1,'test','synthetic-signer','eoa'); INSERT INTO leader_config(id,label) VALUES(1,'leader'); INSERT INTO leader_events(id,canonical_event_key,leader_id,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) VALUES(1,'event',1,'market','1001',0,'BUY','10','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z'); INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status,reserved_qty) VALUES(1,1,1,1,'1001','BUY','{}','policy',1,1,0,'in_progress','10');")
 .execute(&pool).await.unwrap();
    let raw=serde_json::json!({"token_id":"1001","side":"BUY","price":"0.5","size":"10","buy_budget_usdc":"5","buy_shares_exact":true,"salt":1,"order_type":"FAK","expected_taker_order_id":"synthetic-order","signed_order_json":"{}"}).to_string();
    sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,status,requested_qty,submission_started_at) VALUES(1,1,1,?,'accepted','10',strftime('%Y-%m-%dT%H:%M:%fZ','now'))").bind(raw).execute(&pool).await.unwrap();
    Fixture { pool, path }
}
fn trade(state: TradeState) -> UserEvent {
    UserEvent {
        order_id: "synthetic-order".into(),
        market: "market".into(),
        token: "1001".into(),
        side: "BUY".into(),
        price: Decimal::new(5, 1),
        event: EventKind::Trade {
            trade_id: "trade-1".into(),
            state,
            quantity: Decimal::from(2),
        },
    }
}

#[tokio::test]
async fn duplicate_failed_and_out_of_order_members_do_not_release_or_create_money() {
    let f = fixture().await;
    for state in [
        TradeState::Matched,
        TradeState::Retrying,
        TradeState::Failed,
        TradeState::Matched,
    ] {
        enqueue(&f.pool, 1, &[trade(state)]).await.unwrap();
        apply_pending(&f.pool, 1).await.unwrap();
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM user_feedback_inbox")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert_eq!(count, 3);
    let flags: (bool, bool, bool) =
        sqlx::query_as("SELECT matched,retrying,failed FROM user_trade_members")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(flags, (true, true, true));
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert_eq!(reserved, "10");
    let lots: i64 = sqlx::query_scalar("SELECT count(*) FROM position_lots")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert_eq!(lots, 0);
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    // EXEC-37: on NEX a FAILED trade can still be followed by CONFIRMED, so
    // the later confirmation is recorded and is not a conflict.
    let (conflict, confirmed): (bool, bool) =
        sqlx::query_as("SELECT conflict, confirmed FROM user_trade_members")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert!(!conflict);
    assert!(confirmed);
}
#[tokio::test]
async fn inbox_survives_restart_and_apply_failure_rolls_back_projection_and_ack() {
    let f = fixture().await;
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    f.pool.close().await;
    let pool = open_and_migrate(&f.path).await.unwrap();
    sqlx::query("CREATE TRIGGER fail_repair BEFORE INSERT ON user_feedback_rechecks BEGIN SELECT RAISE(ABORT,'injected crash'); END").execute(&pool).await.unwrap();
    assert!(apply_pending(&pool, 1).await.is_err());
    let row:(i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM user_feedback_inbox WHERE applied_at IS NULL),(SELECT count(*) FROM user_trade_members)").fetch_one(&pool).await.unwrap();
    assert_eq!(row, (1, 0));
    sqlx::query("DROP TRIGGER fail_repair")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(apply_pending(&pool, 1).await.unwrap(), 1);
    assert_eq!(apply_pending(&pool, 1).await.unwrap(), 0);
    pool.close().await;
}
#[tokio::test]
async fn account_identity_missing_data_and_changed_member_cannot_be_silently_merged() {
    let f = fixture().await;
    assert_eq!(
        enqueue(&f.pool, 99, &[trade(TradeState::Matched)])
            .await
            .unwrap(),
        0
    );
    let mut wrong = trade(TradeState::Matched);
    wrong.token = "1002".into();
    assert!(enqueue(&f.pool, 1, &[wrong]).await.is_err());
    enqueue(&f.pool, 1, &[trade(TradeState::Matched)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let mut changed = trade(TradeState::Confirmed);
    changed.price = Decimal::new(4, 1);
    enqueue(&f.pool, 1, &[changed]).await.unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT conflict FROM user_trade_members")
            .fetch_one(&f.pool)
            .await
            .unwrap()
    );
}
#[tokio::test]
async fn gap_repairs_all_attempts_and_new_event_cannot_be_acked_by_old_fetch() {
    let f = fixture().await;
    schedule_repair(&f.pool, 1).await.unwrap();
    let before: i64 = sqlx::query_scalar("SELECT generation FROM user_feedback_rechecks")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    acknowledge(&f.pool, 1, before, true).await.unwrap();
    let pending: bool =
        sqlx::query_scalar("SELECT generation>checked_generation FROM user_feedback_rechecks")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert!(pending);
}

#[tokio::test]
async fn cancellation_with_matched_amount_cannot_release_as_zero_even_before_projection() {
    let f = fixture().await;
    let mut event = trade(TradeState::Matched);
    event.event = EventKind::Order {
        state: "cancellation".into(),
        matched: Some(Decimal::from(2)),
        original: Some(Decimal::from(10)),
    };
    enqueue(&f.pool, 1, &[event]).await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    assert!(!verify_settled_quantity(&mut tx, 1, Decimal::ZERO, true)
        .await
        .unwrap());
}

#[tokio::test]
async fn fak_order_events_at_the_tick_aligned_signed_price_are_accepted() {
    let f = fixture().await;
    sqlx::query(
        "UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.price','0.505')",
    )
    .execute(&f.pool)
    .await
    .unwrap();
    for (state, matched, original) in [
        ("placement", "0", "9.9009"),
        ("cancellation", "0", "9.9009"),
        // FAK BUY: rounded original_size is not a cap on received shares.
        ("update", "9.900990", "9.9009"),
    ] {
        let mut event = trade(TradeState::Matched);
        event.event = EventKind::Order {
            state: state.into(),
            matched: Some(matched.parse().unwrap()),
            original: Some(original.parse().unwrap()),
        };
        enqueue(&f.pool, 1, &[event])
            .await
            .expect("tick-aligned FAK order event");
    }
    let mut above = trade(TradeState::Matched);
    above.price = Decimal::new(51, 2);
    above.event = EventKind::Order {
        state: "placement".into(),
        matched: None,
        original: None,
    };
    assert!(
        enqueue(&f.pool, 1, &[above]).await.is_err(),
        "a BUY above its limit still conflicts"
    );
}

#[tokio::test]
async fn gtd_and_sell_order_events_keep_strict_identity() {
    let f = fixture().await;
    sqlx::query(
        "UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.order_type','GTD')",
    )
    .execute(&f.pool)
    .await
    .unwrap();
    let mut off = trade(TradeState::Matched);
    off.price = Decimal::new(49, 2);
    off.event = EventKind::Order {
        state: "placement".into(),
        matched: None,
        original: None,
    };
    assert!(
        enqueue(&f.pool, 1, &[off]).await.is_err(),
        "GTD price stays exact"
    );
    let mut over = trade(TradeState::Matched);
    over.event = EventKind::Order {
        state: "update".into(),
        matched: Some(Decimal::from(11)),
        original: Some(Decimal::from(10)),
    };
    assert!(
        enqueue(&f.pool, 1, &[over]).await.is_err(),
        "GTD matched stays bounded"
    );
}

#[tokio::test]
async fn confirmed_then_stale_pending_is_order_independent_and_failed_member_is_not_recounted() {
    let f = fixture().await;
    for state in [
        TradeState::Confirmed,
        TradeState::Mined,
        TradeState::Retrying,
        TradeState::Matched,
    ] {
        enqueue(&f.pool, 1, &[trade(state)]).await.unwrap();
        apply_pending(&f.pool, 1).await.unwrap();
    }
    let flags: (bool, bool, bool) =
        sqlx::query_as("SELECT confirmed,failed,conflict FROM user_trade_members")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(flags, (true, false, false));
    let mut other = trade(TradeState::Failed);
    if let EventKind::Trade { trade_id, .. } = &mut other.event {
        *trade_id = "failed-member".into();
    }
    enqueue(&f.pool, 1, &[other]).await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    assert!(verify_settled_quantity(&mut tx, 1, Decimal::from(2), true)
        .await
        .unwrap());
}

#[tokio::test]
async fn decimal_scale_changes_do_not_create_a_trade_identity_conflict() {
    let f = fixture().await;
    let mut event = trade(TradeState::Confirmed);
    enqueue(&f.pool, 1, std::slice::from_ref(&event))
        .await
        .unwrap();
    event.price = "0.50".parse().unwrap();
    if let EventKind::Trade { quantity, .. } = &mut event.event {
        *quantity = "2.00".parse().unwrap();
    }
    enqueue(&f.pool, 1, &[event]).await.unwrap();
    let mut conn = f.pool.acquire().await.unwrap();
    assert!(
        verify_settled_quantity(&mut conn, 1, Decimal::from(2), true)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn pr43_ws_execution_survives_later_http_ack_duplicate_and_restart() {
    use crate::copytrading::feedback::{self, ExecutionState, Feedback};
    let f = fixture().await;
    sqlx::query("UPDATE order_attempts SET status='submitting'")
        .execute(&f.pool)
        .await
        .unwrap();
    enqueue(&f.pool, 1, &[trade(TradeState::Matched)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    feedback::record_with_conn(
        &mut tx,
        1,
        1,
        "http",
        Feedback::state(ExecutionState::Delayed),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    enqueue(&f.pool, 1, &[trade(TradeState::Matched)])
        .await
        .unwrap();
    assert_eq!(apply_pending(&f.pool, 1).await.unwrap(), 0);
    f.pool.close().await;
    let pool = open_and_migrate(&f.path).await.unwrap();
    let state = feedback::snapshot(&pool, 1).await.unwrap().unwrap();
    assert_eq!(state.execution_state, "matched");
    assert_eq!(state.confirmed_qty, "0");
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT reserved_qty FROM copy_intents")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "10"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM position_lots")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    pool.close().await;
}

#[tokio::test]
async fn pr43_ws_projection_and_ack_roll_back_together() {
    let f = fixture().await;
    enqueue(&f.pool, 1, &[trade(TradeState::Mined)])
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER fail_ack BEFORE UPDATE ON user_feedback_inbox BEGIN SELECT RAISE(ABORT,'injected ack failure'); END").execute(&f.pool).await.unwrap();
    assert!(apply_pending(&f.pool, 1).await.is_err());
    let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM order_execution_state),(SELECT count(*) FROM user_trade_members),(SELECT count(*) FROM user_feedback_inbox WHERE applied_at IS NULL)").fetch_one(&f.pool).await.unwrap();
    assert_eq!(counts, (0, 0, 1));
    sqlx::query("DROP TRIGGER fail_ack")
        .execute(&f.pool)
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert_eq!(
        crate::copytrading::feedback::snapshot(&f.pool, 1)
            .await
            .unwrap()
            .unwrap()
            .execution_state,
        "matched"
    );
}

#[tokio::test]
async fn pr43_sweep_during_fetch_keeps_generation_and_queue_age() {
    let f = fixture().await;
    schedule_repair(&f.pool, 1).await.unwrap();
    let before: (i64, i64) =
        sqlx::query_as("SELECT generation,next_check_ms FROM user_feedback_rechecks")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    schedule_repair(&f.pool, 1).await.unwrap();
    let after: (i64, i64) =
        sqlx::query_as("SELECT generation,next_check_ms FROM user_feedback_rechecks")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(after, (before.0 + 1, before.1));
    acknowledge(&f.pool, 1, before.0, true).await.unwrap();
    assert!(sqlx::query_scalar::<_, bool>(
        "SELECT generation>checked_generation FROM user_feedback_rechecks"
    )
    .fetch_one(&f.pool)
    .await
    .unwrap());
}

#[tokio::test]
async fn pr43_rejection_preserves_obligation_with_durable_ws_execution() {
    use crate::copytrading::reconcile::mark_attempt_rejected;
    for projected in [false, true] {
        let f = fixture().await;
        sqlx::query("UPDATE order_attempts SET status='submitting'")
            .execute(&f.pool)
            .await
            .unwrap();
        enqueue(&f.pool, 1, &[trade(TradeState::Matched)])
            .await
            .unwrap();
        if projected {
            apply_pending(&f.pool, 1).await.unwrap();
            enqueue(&f.pool, 1, &[trade(TradeState::Failed)])
                .await
                .unwrap();
            apply_pending(&f.pool, 1).await.unwrap();
        }
        assert!(
            !mark_attempt_rejected(&f.pool, 1, 1, "synthetic HTTP rejection")
                .await
                .unwrap()
        );
        let state: (String, String, String) = sqlx::query_as(
            "SELECT a.status,i.status,i.reserved_qty FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(
            state,
            ("uncertain".into(), "needs_reconcile".into(), "10".into())
        );
        let cases: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM reconciliation_cases WHERE order_attempt_id=1 AND resolved_at IS NULL",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(cases, 1);
    }
}

// A split maker fill was reported at 0.6400000496551656 for a 0.64 BUY on the
// venue (2026-11-06): the price is derived from fill amounts. Residue far below
// the smallest tick must not reject the batch, and a later exact repeat of the
// same member must not look like a changed identity.
#[tokio::test]
async fn maker_price_residue_above_limit_is_the_signed_limit() {
    let f = fixture().await;
    let mut noisy = trade(TradeState::Matched);
    noisy.price = "0.5000000496551656".parse().unwrap();
    assert_eq!(enqueue(&f.pool, 1, &[noisy]).await.unwrap(), 1);
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT conflict FROM user_trade_members")
            .fetch_one(&f.pool)
            .await
            .unwrap()
    );
    let mut conn = f.pool.acquire().await.unwrap();
    assert!(
        verify_settled_quantity(&mut conn, 1, Decimal::from(2), true)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn trade_price_above_limit_by_a_real_amount_still_conflicts() {
    let f = fixture().await;
    for excess in ["0.500001", "0.5001", "0.51"] {
        let mut worse = trade(TradeState::Matched);
        worse.price = excess.parse().unwrap();
        assert!(enqueue(&f.pool, 1, &[worse]).await.is_err(), "{excess}");
    }
}

fn small_trade(price: &str, quantity: &str) -> UserEvent {
    let mut event = trade(TradeState::Matched);
    event.price = price.parse().unwrap();
    event.event = EventKind::Trade {
        trade_id: "trade-small".into(),
        state: TradeState::Matched,
        quantity: quantity.parse().unwrap(),
    };
    event
}

// A 0.273914-share maker member of a 0.54 BUY was reported at
// 0.5400016063435969 (2026-11-08): the venue rounds the fill amount to one
// USDC micro-unit, so a small member's derived price carries a residue above a
// fixed 0.000001 price bound. The batch was rejected twice (EXEC-12); the bound
// must follow the member's amount, not its price alone.
#[tokio::test]
async fn small_maker_member_price_residue_within_one_micro_usdc_is_the_signed_limit() {
    let f = fixture().await;
    let noisy = small_trade("0.5000016063435969", "0.273914");
    assert_eq!(enqueue(&f.pool, 1, &[noisy]).await.unwrap(), 1);
    apply_pending(&f.pool, 1).await.unwrap();
    let identity: String = sqlx::query_scalar("SELECT identity_json FROM user_trade_members")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert!(identity.contains("\"0.5\""), "{identity}");
}

#[tokio::test]
async fn small_maker_member_residue_beyond_one_micro_usdc_still_conflicts() {
    let f = fixture().await;
    // 0.000004 * 0.273914 = 0.0000010956 USDC: more than the venue rounding.
    let worse = small_trade("0.500004", "0.273914");
    assert!(enqueue(&f.pool, 1, &[worse]).await.is_err());
}

#[tokio::test]
async fn confirmed_stream_books_without_queries_and_replays_incrementally() {
    let f = fixture().await;
    let registry = Arc::new(ExecutionRegistry::new());
    let event = trade(TradeState::Confirmed);
    enqueue(&f.pool, 1, std::slice::from_ref(&event))
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    // No venue object: neither order lookup, trade history nor chain RPC can run.
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    let read = || async {
        sqlx::query_as::<_, (String,String,String)>("SELECT a.accounted_filled_qty,i.status,i.reserved_qty FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE a.id=1")
            .fetch_one(&f.pool).await.unwrap()
    };
    assert_eq!(
        read().await,
        ("2".into(), "in_progress".into(), "10".into())
    );
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
    let mut second = event.clone();
    if let EventKind::Trade {
        trade_id, quantity, ..
    } = &mut second.event
    {
        *trade_id = "trade-2".into();
        *quantity = Decimal::from(3);
    }
    enqueue(&f.pool, 1, &[event, second]).await.unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    assert_eq!(read().await.0, "5");
    let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert_eq!(qty, "5");
    // A later full REST receipt only closes the order, without adding shares again.
    let receipt = crate::venue::OrderReceipt::from_fak_buy_shares(
        Decimal::TEN,
        Decimal::TEN,
        Decimal::from(5),
    )
    .unwrap()
    .with_executed_principal(Decimal::new(25, 1))
    .unwrap();
    crate::copytrading::execute::finalize_receipt(&f.pool, 1, 1, &receipt)
        .await
        .unwrap();
    assert_eq!(read().await, ("5".into(), "completed".into(), "0".into()));
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
}

#[tokio::test]
async fn confirmed_stream_obeys_ownership_and_rolls_back_failed_accounting() {
    let f = fixture().await;
    let registry = Arc::new(ExecutionRegistry::with_query_limit(1));
    let query = registry.try_claim_query().unwrap();
    let owner = registry.try_claim_intent(1).unwrap();
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
    drop(owner);
    sqlx::raw_sql("CREATE TRIGGER fail_lot BEFORE INSERT ON position_lots BEGIN SELECT RAISE(ABORT, 'injected accounting failure'); END;")
        .execute(&f.pool).await.unwrap();
    assert!(apply_confirmed(&f.pool, 1, &registry).await.is_err());
    let qty: String =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE id=1")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(qty, "0");
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM order_feedback_events WHERE source='user_ws_confirmed'",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(n, 0);
    sqlx::query("DROP TRIGGER fail_lot")
        .execute(&f.pool)
        .await
        .unwrap();
    // A saturated HTTP query pool does not delay local confirmed accounting.
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    drop(query);
}

#[tokio::test]
async fn confirmed_stream_sell_and_gtd_preserve_unfinished_order_reservations() {
    for order_type in ["FAK", "GTD"] {
        let f = fixture().await;
        sqlx::query("UPDATE copy_intents SET side='SELL'")
            .execute(&f.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.side','SELL','$.order_type',?)")
            .bind(order_type).execute(&f.pool).await.unwrap();
        sqlx::query(
            "INSERT INTO position_lots(account_id,leader_id,token_id,qty) VALUES(1,1,'1001','10')",
        )
        .execute(&f.pool)
        .await
        .unwrap();
        let mut event = trade(TradeState::Confirmed);
        event.side = "SELL".into();
        enqueue(&f.pool, 1, &[event]).await.unwrap();
        apply_pending(&f.pool, 1).await.unwrap();
        let registry = Arc::new(ExecutionRegistry::new());
        assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
        let qty: String = sqlx::query_scalar("SELECT qty FROM position_lots")
            .fetch_one(&f.pool)
            .await
            .unwrap();
        assert_eq!(qty, "8");
        let status: String = sqlx::query_scalar("SELECT status FROM order_attempts")
            .fetch_one(&f.pool)
            .await
            .unwrap();
        assert_eq!(status, "accepted");
    }
}

#[tokio::test]
async fn confirmed_stream_rejects_conflicts_and_keeps_provisional_members_unbooked() {
    let f = fixture().await;
    let registry = Arc::new(ExecutionRegistry::new());
    enqueue(&f.pool, 1, &[trade(TradeState::Mined)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    // Conflicting event durable but not yet projected: do not book through it.
    // The same trade ID with a different quantity is a changed identity.
    let mut changed = trade(TradeState::Confirmed);
    changed.event = EventKind::Trade {
        trade_id: "trade-1".into(),
        state: TradeState::Confirmed,
        quantity: Decimal::from(3),
    };
    enqueue(&f.pool, 1, &[changed]).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
    apply_pending(&f.pool, 1).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
}

/// EXEC-37: NEX events can arrive out of order and FAILED is not final, so a
/// FAILED that arrives after CONFIRMED does not block booking the confirmed
/// fill.
#[tokio::test]
async fn confirmed_stream_books_through_a_late_failed_event() {
    let f = fixture().await;
    let registry = Arc::new(ExecutionRegistry::new());
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    enqueue(&f.pool, 1, &[trade(TradeState::Failed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let conflict: bool = sqlx::query_scalar("SELECT conflict FROM user_trade_members")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert!(!conflict);
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    let lot: String = sqlx::query_scalar("SELECT qty FROM position_lots")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert_eq!(lot, "2");
}

#[tokio::test]
async fn confirmed_stream_cash_tracks_actual_principal_once_and_keeps_budget() {
    let f = fixture().await;
    let registry = Arc::new(ExecutionRegistry::new());
    sqlx::query("UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.buy_shares_exact',json('false'))")
        .execute(&f.pool).await.unwrap();
    sqlx::query("UPDATE accounts SET venue_cash_cache_enabled=1")
        .execute(&f.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET planned_price='0.5',planned_notional_usdc='5',planned_fee_usdc='0',taker_fee_rate='0',taker_fee_exponent=1").execute(&f.pool).await.unwrap();
    let mut first = trade(TradeState::Confirmed);
    first.price = Decimal::new(4, 1);
    enqueue(&f.pool, 1, &[first]).await.unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    apply_confirmed(&f.pool, 1, &registry).await.unwrap();
    let mut next = trade(TradeState::Confirmed);
    if let EventKind::Trade { trade_id, .. } = &mut next.event {
        *trade_id = "second-price".into();
    }
    enqueue(&f.pool, 1, &[next]).await.unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    apply_confirmed(&f.pool, 1, &registry).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
    let p: String = sqlx::query_scalar(
        "SELECT principal FROM venue_cash_receipt_watermarks WHERE attempt_id=1",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(p.parse::<Decimal>().unwrap(), Decimal::new(18, 1));
    let spend: Vec<String> = sqlx::query_scalar(
        "SELECT principal_usdc FROM venue_cash_pending_spends WHERE attempt_id=1",
    )
    .fetch_all(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        spend
            .iter()
            .map(|x| x.parse::<Decimal>().unwrap())
            .sum::<Decimal>(),
        Decimal::new(18, 1)
    );
    let requested: String = sqlx::query_scalar(
        "SELECT json_extract(receipt_json,'$.requested') FROM order_attempts WHERE id=1",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        requested, "5",
        "budget-sized FAK receipts retain their request unit"
    );
    let reserved: String = sqlx::query_scalar("SELECT reserved_qty FROM copy_intents WHERE id=1")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert_eq!(reserved, "10");
}

fn budget_fak_trade(trade_id: &str, price: &str, quantity: &str) -> UserEvent {
    let mut event = trade(TradeState::Confirmed);
    event.price = price.parse().unwrap();
    event.event = EventKind::Trade {
        trade_id: trade_id.into(),
        state: TradeState::Confirmed,
        quantity: quantity.parse().unwrap(),
    };
    event
}

async fn budget_fak_fixture(limit: &str) -> Fixture {
    budget_fak_fixture_with(limit, "5").await
}

async fn budget_fak_fixture_with(limit: &str, budget: &str) -> Fixture {
    let f = fixture().await;
    sqlx::query(
        "UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.buy_budget_usdc',?)",
    )
    .bind(budget)
    .execute(&f.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.buy_shares_exact',json('false'),'$.price',?)")
        .bind(limit).execute(&f.pool).await.unwrap();
    sqlx::query("UPDATE accounts SET venue_cash_cache_enabled=1")
        .execute(&f.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE copy_intents SET planned_price=?,planned_notional_usdc=?,planned_fee_usdc='0',taker_fee_rate='0',taker_fee_exponent=1")
        .bind(limit).bind(budget).execute(&f.pool).await.unwrap();
    f
}

// A 5 USDC budget FAK BUY at 0.734 filled 6.849316 shares at 0.73 (production
// intent 255, 2026-11-17): the venue rounded 5/0.73 up to the share micro-unit,
// so price x size is 5.00000068 and rounds to 5.000001. The venue cannot debit
// more than the signed maker amount; the fuse latched on this residue (EXEC-19).
#[tokio::test]
async fn confirmed_budget_fak_principal_residue_within_one_micro_usdc_per_member_is_the_budget() {
    let f = budget_fak_fixture("0.734").await;
    let registry = Arc::new(ExecutionRegistry::new());
    enqueue(
        &f.pool,
        1,
        &[budget_fak_trade("residue", "0.73", "6.849316")],
    )
    .await
    .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    let (filled, principal): (String, String) = sqlx::query_as(
        "SELECT a.accounted_filled_qty,w.principal FROM order_attempts a JOIN venue_cash_receipt_watermarks w ON w.attempt_id=a.id WHERE a.id=1",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(filled, "6.849316");
    assert_eq!(principal.parse::<Decimal>().unwrap(), Decimal::from(5));
    let spend: Vec<String> = sqlx::query_scalar(
        "SELECT principal_usdc FROM venue_cash_pending_spends WHERE attempt_id=1",
    )
    .fetch_all(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        spend
            .iter()
            .map(|x| x.parse::<Decimal>().unwrap())
            .sum::<Decimal>(),
        Decimal::from(5),
        "cash spend never exceeds the signed maker budget"
    );
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
}

#[tokio::test]
async fn confirmed_budget_fak_principal_beyond_the_member_residue_still_fails() {
    let f = budget_fak_fixture("0.734").await;
    let registry = Arc::new(ExecutionRegistry::new());
    // 0.73 x 6.95 = 5.0735 against a 5 USDC budget. Spending at most 5 USDC
    // on 6.95 shares means an effective price of at most 0.7194, which the
    // venue would report as 0.72, never 0.73: this is a real conflict, outside
    // both the member micro-unit residue and the cent rounding of the
    // reported taker price (EXEC-29).
    enqueue(&f.pool, 1, &[budget_fak_trade("excess", "0.73", "6.95")])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert!(apply_confirmed(&f.pool, 1, &registry).await.is_err());
    let filled: String =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE id=1")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(filled, "0");
}

// Production intent 87 (2026-11-28 02:12 UTC): a 5.25 USDC budget FAK BUY at
// limit 0.56 filled 13.846154 shares. The venue spent exactly 5.25 USDC (the
// public tape shows an effective price of 0.3791666625), but the user channel
// and /data/trades report the taker trade price rounded to the cent, 0.38, so
// price x size rebuilt 5.261538 and the fuse latched (EXEC-29). Within half a
// cent per share of rounding, the venue's signed-maker-amount cap means the
// spend is the budget.
#[tokio::test]
async fn confirmed_budget_fak_principal_within_taker_price_cent_rounding_is_the_budget() {
    let f = budget_fak_fixture_with("0.56", "5.25").await;
    let registry = Arc::new(ExecutionRegistry::new());
    enqueue(
        &f.pool,
        1,
        &[budget_fak_trade("rounded", "0.38", "13.846154")],
    )
    .await
    .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    let (filled, principal): (String, String) = sqlx::query_as(
        "SELECT a.accounted_filled_qty,w.principal FROM order_attempts a JOIN venue_cash_receipt_watermarks w ON w.attempt_id=a.id WHERE a.id=1",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(filled, "13.846154");
    assert_eq!(
        principal.parse::<Decimal>().unwrap(),
        "5.25".parse::<Decimal>().unwrap()
    );
    let spend: Vec<String> = sqlx::query_scalar(
        "SELECT principal_usdc FROM venue_cash_pending_spends WHERE attempt_id=1",
    )
    .fetch_all(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        spend
            .iter()
            .map(|x| x.parse::<Decimal>().unwrap())
            .sum::<Decimal>(),
        "5.25".parse::<Decimal>().unwrap(),
        "cash spend never exceeds the signed maker budget"
    );
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
}

#[tokio::test]
async fn fak_terminal_receipts_book_taker_price_cent_rounding_as_the_signed_budget() {
    let f = budget_fak_fixture_with("0.56", "5.25").await;
    enqueue(
        &f.pool,
        1,
        &[budget_fak_trade("rounded", "0.38", "13.846154")],
    )
    .await
    .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let history = [(
        "rounded".to_owned(),
        "0.38".parse::<Decimal>().unwrap(),
        "13.846154".parse::<Decimal>().unwrap(),
    )];
    let receipt = fak_history_terminal(&f.pool, 1, &history)
        .await
        .unwrap()
        .expect("history equals the confirmed member");
    assert_eq!(receipt.filled_qty(), "13.846154".parse().unwrap());
    assert_eq!(receipt.executed_principal(), Some("5.25".parse().unwrap()));
}

fn order_event(state: &str, matched: &str) -> UserEvent {
    let mut event = trade(TradeState::Matched);
    event.event = EventKind::Order {
        state: state.into(),
        matched: Some(matched.parse().unwrap()),
        original: Some(Decimal::from(10)),
    };
    event
}

#[tokio::test]
async fn ws_cancellation_with_zero_matched_is_the_fak_zero_fill_terminal() {
    let f = fixture().await;
    enqueue(&f.pool, 1, &[order_event("placement", "0")])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert!(
        fak_ws_terminal(&f.pool, 1).await.unwrap().is_none(),
        "placement is not terminal"
    );
    enqueue(&f.pool, 1, &[order_event("cancellation", "0")])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let receipt = fak_ws_terminal(&f.pool, 1)
        .await
        .unwrap()
        .expect("venue zero terminal");
    assert_eq!(receipt.filled_qty(), Decimal::ZERO);
    assert_eq!(receipt.remaining_qty(), Decimal::ZERO);
}

#[tokio::test]
async fn ws_cancellation_settles_only_when_confirmed_members_equal_size_matched() {
    let f = fixture().await;
    enqueue(
        &f.pool,
        1,
        &[trade(TradeState::Matched), order_event("cancellation", "2")],
    )
    .await
    .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert!(
        fak_ws_terminal(&f.pool, 1).await.unwrap().is_none(),
        "an unconfirmed member is not terminal evidence"
    );
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let receipt = fak_ws_terminal(&f.pool, 1)
        .await
        .unwrap()
        .expect("complete terminal");
    assert_eq!(receipt.filled_qty(), Decimal::from(2));
    assert_eq!(receipt.executed_principal(), Some(Decimal::ONE));
}

#[tokio::test]
async fn ws_cancellation_with_missing_or_contradictory_members_is_not_terminal() {
    // size_matched above the confirmed total: a member is still unknown.
    let f = fixture().await;
    enqueue(
        &f.pool,
        1,
        &[
            trade(TradeState::Confirmed),
            order_event("cancellation", "3"),
        ],
    )
    .await
    .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert!(fak_ws_terminal(&f.pool, 1).await.unwrap().is_none());
    // A zero cancellation contradicted by a known member never becomes zero.
    let g = fixture().await;
    enqueue(
        &g.pool,
        1,
        &[trade(TradeState::Matched), order_event("cancellation", "0")],
    )
    .await
    .unwrap();
    apply_pending(&g.pool, 1).await.unwrap();
    assert!(fak_ws_terminal(&g.pool, 1).await.unwrap().is_none());
    // A FAILED member blocks the WS terminal; repair keeps ownership of it.
    let h = fixture().await;
    enqueue(
        &h.pool,
        1,
        &[trade(TradeState::Failed), order_event("cancellation", "0")],
    )
    .await
    .unwrap();
    apply_pending(&h.pool, 1).await.unwrap();
    assert!(fak_ws_terminal(&h.pool, 1).await.unwrap().is_none());
}

async fn add_second_attempt(f: &Fixture) {
    sqlx::raw_sql("INSERT INTO leader_events(id,canonical_event_key,leader_id,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) VALUES(2,'event-2',1,'market-2','2002',0,'BUY','10','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z'); INSERT INTO copy_intents(id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status,reserved_qty) VALUES(2,2,1,1,'2002','BUY','{}','policy',1,1,0,'in_progress','10');")
        .execute(&f.pool).await.unwrap();
    let raw=serde_json::json!({"token_id":"2002","side":"BUY","price":"0.5","size":"10","buy_budget_usdc":"5","buy_shares_exact":true,"salt":2,"order_type":"FAK","expected_taker_order_id":"synthetic-order-2","signed_order_json":"{}"}).to_string();
    sqlx::query("INSERT INTO order_attempts(id,intent_id,attempt_number,envelope_json,status,requested_qty,submission_started_at) VALUES(2,2,1,?,'accepted','10',strftime('%Y-%m-%dT%H:%M:%fZ','now'))").bind(raw).execute(&f.pool).await.unwrap();
}

#[tokio::test]
async fn one_contradictory_confirmed_member_does_not_stall_other_intents() {
    let f = fixture().await;
    add_second_attempt(&f).await;
    // Intent 1: a durable confirmed member whose side contradicts the signed order.
    sqlx::query("INSERT INTO user_trade_members(attempt_id,trade_id,identity_json,matched,mined,retrying,confirmed,failed,conflict) VALUES(1,'bad',?,1,1,0,1,0,0)")
        .bind(serde_json::json!(["synthetic-order","market","1001","SELL","0.5","2"]).to_string())
        .execute(&f.pool).await.unwrap();
    let mut good = trade(TradeState::Confirmed);
    good.order_id = "synthetic-order-2".into();
    good.market = "market-2".into();
    good.token = "2002".into();
    enqueue(&f.pool, 1, &[good]).await.unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let registry = Arc::new(ExecutionRegistry::new());
    let error = apply_confirmed(&f.pool, 1, &registry).await.unwrap_err();
    assert!(error.starts_with("intent 1:"), "{error}");
    let accounted: Vec<(i64, String)> =
        sqlx::query_as("SELECT id,accounted_filled_qty FROM order_attempts ORDER BY id")
            .fetch_all(&f.pool)
            .await
            .unwrap();
    assert_eq!(accounted, vec![(1, "0".into()), (2, "2".into())]);
}

#[tokio::test]
async fn fully_accounted_confirmed_members_skip_the_write_transaction() {
    let f = fixture().await;
    let registry = Arc::new(ExecutionRegistry::new());
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    // Another writer holds the database. A pass with nothing new must not
    // queue behind it for the write lock or the token/market guards.
    let other = crate::copytrading::db::open(&f.path).await.unwrap();
    let writer = other.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let pass = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        apply_confirmed(&f.pool, 1, &registry),
    )
    .await;
    writer.rollback().await.unwrap();
    assert_eq!(
        pass.expect("accounted pass waited for the write lock")
            .unwrap(),
        0
    );
}

// The WS-terminal and `resolve-isolated-fak` history closes rebuilt the same
// intent-255 principal as 5.000001 and booked it (2026-11-17, case 10): both
// terminal receipts must use the EXEC-19 member rounding bound (EXEC-20).
#[tokio::test]
async fn fak_terminal_receipts_book_member_rounding_residue_as_the_signed_budget() {
    let f = budget_fak_fixture("0.734").await;
    enqueue(
        &f.pool,
        1,
        &[budget_fak_trade("residue", "0.73", "6.849316")],
    )
    .await
    .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let history = [(
        "residue".to_owned(),
        "0.73".parse::<Decimal>().unwrap(),
        "6.849316".parse::<Decimal>().unwrap(),
    )];
    let receipt = fak_history_terminal(&f.pool, 1, &history)
        .await
        .unwrap()
        .expect("history equals the confirmed member");
    assert_eq!(receipt.filled_qty(), "6.849316".parse().unwrap());
    assert_eq!(receipt.executed_principal(), Some(Decimal::from(5)));
    enqueue(&f.pool, 1, &[order_event("cancellation", "6.849316")])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let receipt = fak_ws_terminal(&f.pool, 1)
        .await
        .unwrap()
        .expect("venue terminal");
    assert_eq!(receipt.executed_principal(), Some(Decimal::from(5)));
}

#[tokio::test]
async fn fak_terminal_receipt_beyond_the_member_residue_still_fails() {
    let f = budget_fak_fixture("0.734").await;
    enqueue(&f.pool, 1, &[budget_fak_trade("excess", "0.73", "6.95")])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let history = [(
        "excess".to_owned(),
        "0.73".parse::<Decimal>().unwrap(),
        "6.95".parse::<Decimal>().unwrap(),
    )];
    assert!(fak_history_terminal(&f.pool, 1, &history).await.is_err());
}

async fn set_recheck(f: &Fixture, generation: i64, checked_ms_ago: i64) {
    let now = chrono::Utc::now().timestamp_millis();
    sqlx::query("INSERT INTO user_feedback_rechecks(attempt_id,generation,checked_generation,next_check_ms) VALUES(1,?,?,?) ON CONFLICT(attempt_id) DO UPDATE SET generation=excluded.generation,checked_generation=excluded.checked_generation,next_check_ms=excluded.next_check_ms")
        .bind(generation).bind(generation).bind(now - checked_ms_ago + RECHECK_COOLDOWN_MS)
        .execute(&f.pool).await.unwrap();
}

async fn terminal_since(f: &Fixture, modifier: &str) {
    sqlx::query("UPDATE order_attempts SET status='finalized',updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now',?) WHERE id=1")
        .bind(modifier).execute(&f.pool).await.unwrap();
}

async fn recheck_generation(f: &Fixture) -> (i64, bool) {
    sqlx::query_as("SELECT generation,generation>checked_generation FROM user_feedback_rechecks WHERE attempt_id=1")
        .fetch_one(&f.pool).await.unwrap()
}

// Every 60 s sweep re-queried all 28 terminal attempts of the last 24 hours on
// production (2026-11-17: 280 REST lookups per 10 minutes with no new fills).
// The periodic sweep now rechecks a terminal attempt at a decaying interval by
// its age; open attempts and gap repairs still recheck everything (EXEC-21).
#[tokio::test]
async fn periodic_sweep_rechecks_terminal_attempts_at_a_decaying_interval() {
    let f = fixture().await;
    // Open attempt: every sweep still queues it.
    set_recheck(&f, 5, 10_000).await;
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    assert_eq!(recheck_generation(&f).await, (6, true));
    // Two hours after terminal: 15-minute interval.
    terminal_since(&f, "-2 hours").await;
    set_recheck(&f, 5, 5 * 60_000).await;
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    assert_eq!(
        recheck_generation(&f).await,
        (5, false),
        "checked 5 min ago"
    );
    set_recheck(&f, 5, 16 * 60_000).await;
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    assert_eq!(
        recheck_generation(&f).await,
        (6, true),
        "checked 16 min ago"
    );
    // Ten hours after terminal: hourly.
    terminal_since(&f, "-10 hours").await;
    set_recheck(&f, 5, 30 * 60_000).await;
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    assert_eq!(recheck_generation(&f).await, (5, false));
    set_recheck(&f, 5, 61 * 60_000).await;
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    assert_eq!(recheck_generation(&f).await, (6, true));
    // Just terminal: every sweep.
    terminal_since(&f, "-2 minutes").await;
    set_recheck(&f, 5, 61_000).await;
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    assert_eq!(recheck_generation(&f).await, (6, true));
    // Twenty minutes after terminal: five-minute interval.
    terminal_since(&f, "-20 minutes").await;
    set_recheck(&f, 5, 3 * 60_000).await;
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    assert_eq!(recheck_generation(&f).await, (5, false));
}

#[tokio::test]
async fn gap_repair_still_rechecks_every_recent_terminal_attempt_immediately() {
    let f = fixture().await;
    terminal_since(&f, "-10 hours").await;
    set_recheck(&f, 5, 60_000).await;
    schedule_repair(&f.pool, 1).await.unwrap();
    assert_eq!(recheck_generation(&f).await, (6, true));
    // A pending generation keeps its queue position on later periodic sweeps.
    let before: i64 = sqlx::query_scalar("SELECT next_check_ms FROM user_feedback_rechecks")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    let after: (i64, i64) =
        sqlx::query_as("SELECT generation,next_check_ms FROM user_feedback_rechecks")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(
        after,
        (6, before),
        "no extra generation while one is pending"
    );
    // Outside the 24-hour window neither sweep queues it.
    terminal_since(&f, "-25 hours").await;
    set_recheck(&f, 5, 2 * 3_600_000).await;
    schedule_repair(&f.pool, 1).await.unwrap();
    schedule_periodic_repair(&f.pool, 1).await.unwrap();
    assert_eq!(recheck_generation(&f).await, (5, false));
}

fn canceled_zero() -> UserEvent {
    let mut event = trade(TradeState::Matched);
    event.event = EventKind::Order {
        state: "cancellation".into(),
        matched: Some(Decimal::ZERO),
        original: Some(Decimal::from(10)),
    };
    event
}

#[tokio::test]
async fn authenticated_zero_cancellation_closes_fak_without_query_after_signal_expiry() {
    let f = fixture().await;
    sqlx::query("UPDATE copy_intents SET decision_deadline_at='2000-01-01T00:00:00Z'")
        .execute(&f.pool)
        .await
        .unwrap();
    enqueue(&f.pool, 1, &[canceled_zero()]).await.unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let registry = Arc::new(ExecutionRegistry::new());
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM order_attempts WHERE id=1")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        "finalized"
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM copy_intents WHERE id=1")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        "in_progress"
    );
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM fak_gtd_continuations")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn zero_cancellation_cannot_override_positive_or_missing_quantity_evidence() {
    for kind in 0..4 {
        let f = fixture().await;
        let mut zero = canceled_zero();
        if kind == 0 {
            zero.event = EventKind::Order {
                state: "cancellation".into(),
                matched: None,
                original: None,
            };
        }
        if kind == 1 {
            zero.event = EventKind::Order {
                state: "update".into(),
                matched: Some(Decimal::ZERO),
                original: None,
            };
        }
        enqueue(&f.pool, 1, &[zero]).await.unwrap();
        if kind == 2 {
            enqueue(&f.pool, 1, &[trade(TradeState::Matched)])
                .await
                .unwrap();
        }
        if kind == 3 {
            let mut positive = canceled_zero();
            positive.event = EventKind::Order {
                state: "update".into(),
                matched: Some(Decimal::ONE),
                original: None,
            };
            enqueue(&f.pool, 1, &[positive]).await.unwrap();
        }
        apply_pending(&f.pool, 1).await.unwrap();
        assert_eq!(
            apply_confirmed(&f.pool, 1, &Arc::new(ExecutionRegistry::new()))
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM order_attempts")
                .fetch_one(&f.pool)
                .await
                .unwrap(),
            "accepted"
        );
    }
}

#[tokio::test]
async fn fak_buy_order_updates_use_tick_price_and_allow_rounded_display_size() {
    let f = fixture().await;
    sqlx::query("UPDATE copy_intents SET tick_size='0.01'")
        .execute(&f.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.price','0.724')",
    )
    .execute(&f.pool)
    .await
    .unwrap();
    let mut event = canceled_zero();
    event.price = Decimal::new(72, 2);
    event.event = EventKind::Order {
        state: "update".into(),
        matched: Some(Decimal::new(6944442, 6)),
        original: Some(Decimal::new(69444, 4)),
    };
    enqueue(&f.pool, 1, &[event.clone()]).await.unwrap();
    event.price = Decimal::new(73, 2);
    assert!(enqueue(&f.pool, 1, &[event.clone()]).await.is_err());
    event.price = Decimal::new(72, 2);
    sqlx::query("UPDATE order_attempts SET envelope_json=json_set(envelope_json,'$.side','SELL')")
        .execute(&f.pool)
        .await
        .unwrap();
    event.side = "SELL".into();
    assert!(enqueue(&f.pool, 1, &[event]).await.is_err());
}

#[tokio::test]
async fn zero_terminal_transaction_rolls_back_and_retries_from_durable_inbox() {
    let f = fixture().await;
    enqueue(&f.pool, 1, &[canceled_zero()]).await.unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    sqlx::raw_sql("CREATE TRIGGER fail_zero BEFORE UPDATE OF status ON order_attempts WHEN NEW.status='finalized' BEGIN SELECT RAISE(ABORT,'injected terminal failure'); END;").execute(&f.pool).await.unwrap();
    let registry = Arc::new(ExecutionRegistry::new());
    assert!(apply_confirmed(&f.pool, 1, &registry).await.is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM fak_gtd_continuations")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM order_attempts")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        "accepted"
    );
    sqlx::query("DROP TRIGGER fail_zero")
        .execute(&f.pool)
        .await
        .unwrap();
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
}

#[test]
fn order_status_canceled_is_terminal_but_unmatched_alone_is_not() {
    for (status, expected) in [("CANCELED", "cancellation"), ("UNMATCHED", "update")] {
        let raw=serde_json::json!({"event_type":"order","type":"UPDATE","status":status,"id":"synthetic-order","market":format!("0x{}","00".repeat(32)),"asset_id":"1001","side":"BUY","price":"0.5","size_matched":"0"}).to_string();
        let decoded = crate::venue::user_stream::decode_message(&raw).unwrap();
        assert!(matches!(&decoded.events[0].event,EventKind::Order {state,..} if state==expected));
    }
}

#[tokio::test]
async fn cancellation_missing_cumulative_quantity_is_not_zero_evidence() {
    let f = fixture().await;
    let mut event = order_event("cancellation", "0");
    event.event = EventKind::Order {
        state: "cancellation".into(),
        matched: None,
        original: Some(Decimal::from(10)),
    };
    enqueue(&f.pool, 1, &[event]).await.unwrap();
    assert!(fak_ws_terminal(&f.pool, 1).await.unwrap().is_none());
}

#[tokio::test]
async fn authenticated_confirmed_rest_can_complete_a_ws_member_left_matched_by_shutdown() {
    let f = fixture().await;
    enqueue(&f.pool, 1, &[trade(TradeState::Matched)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    assert!(fak_ws_terminal(&f.pool, 1).await.unwrap().is_none());
    let members = vec![("trade-1".into(), Decimal::new(5, 1), Decimal::from(2))];
    assert!(fak_history_terminal(&f.pool, 1, &[])
        .await
        .unwrap()
        .is_none());
    let receipt = fak_history_terminal(&f.pool, 1, &members)
        .await
        .unwrap()
        .expect("confirmed REST fills can establish confirmation after a stream gap");
    assert_eq!(receipt.filled_qty(), Decimal::from(2));
    enqueue(&f.pool, 1, &[trade(TradeState::Failed)])
        .await
        .unwrap();
    assert!(fak_history_terminal(&f.pool, 1, &members)
        .await
        .unwrap()
        .is_none());
    apply_pending(&f.pool, 1).await.unwrap();
    assert!(fak_history_terminal(&f.pool, 1, &members)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn raw_cancellations_survive_rejected_batch_and_preserve_wire_quantities() {
    let f = fixture().await;
    let sink = DurableSink {
        pool: f.pool.clone(),
        account: 1,
        notify: Default::default(),
    };
    let mut expected = Vec::new();
    for qty in [
        "",
        r#","size_matched":null"#,
        r#","size_matched":"" "#,
        r#","size_matched":0.000"#,
    ] {
        let raw = format!(
            r#"{{"event_type":"order", "id":"synthetic-order","type":"UPDATE","status":"CANCELED"{qty}}}"#
        );
        let unknown = raw.replace("synthetic-order", "manual-order");
        let frame = format!("[{unknown},{raw}]");
        // Missing market rejects financial feedback. The received cancellation still exists.
        for _ in 0..2 {
            assert!(crate::venue::user_stream::receive_message(&frame, &sink)
                .await
                .is_err());
        }
        expected.push(raw);
    }
    let stored: Vec<String> = sqlx::query_scalar(
        "SELECT raw_json FROM user_order_cancellations WHERE attempt_id=1 ORDER BY id",
    )
    .fetch_all(&f.pool)
    .await
    .unwrap();
    assert_eq!(stored, expected);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM user_feedback_inbox")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

/// PERF-11: the feedback worker never waits for a token busy with a submit.
/// The skipped intent stays unaccounted and is booked exactly once on a later
/// pass after the guard frees.
#[tokio::test]
async fn worker_skips_a_busy_token_and_books_it_once_the_guard_frees() {
    let f = fixture().await;
    let registry = Arc::new(ExecutionRegistry::new());
    enqueue(&f.pool, 1, &[trade(TradeState::Confirmed)])
        .await
        .unwrap();
    apply_pending(&f.pool, 1).await.unwrap();
    let token: String = sqlx::query_scalar("SELECT token_id FROM copy_intents WHERE id=1")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    let held = registry.token_guard(1, &token).lock_owned().await;
    let skipped = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        apply_confirmed(&f.pool, 1, &registry),
    )
    .await
    .expect("the worker must not wait for a busy token")
    .unwrap();
    assert_eq!(skipped, 0);
    assert!(!registry.owns_intent(1));
    let accounted: String =
        sqlx::query_scalar("SELECT accounted_filled_qty FROM order_attempts WHERE id=1")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(accounted.parse::<Decimal>().unwrap(), Decimal::ZERO);
    drop(held);
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 1);
    assert_eq!(apply_confirmed(&f.pool, 1, &registry).await.unwrap(), 0);
}
