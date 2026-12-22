//! The rows that make a reconciliation visible: the blocked intent and its
//! case. Callers own the transaction, the attempt transition and whether an
//! already open case may be repeated.
use sqlx::SqliteConnection;

/// Blocks the intent's account/token until its case is resolved.
pub(super) async fn block_intent(
    conn: &mut SqliteConnection,
    intent_id: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE copy_intents SET status = 'needs_reconcile', \
         updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = ?",
    )
    .bind(intent_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// Records a case for the intent's account and token.
pub(super) async fn insert(
    conn: &mut SqliteConnection,
    intent_id: i64,
    order_attempt_id: Option<i64>,
    case_type: &str,
    detail: &str,
    auto_recoverable: bool,
) -> Result<(), sqlx::Error> {
    let inserted = sqlx::query(
        "INSERT INTO reconciliation_cases \
         (account_id, token_id, intent_id, order_attempt_id, case_type, detail, auto_recoverable) \
         SELECT account_id, token_id, id, ?, ?, ?, ? FROM copy_intents WHERE id = ?",
    )
    .bind(order_attempt_id)
    .bind(case_type)
    .bind(detail)
    .bind(auto_recoverable)
    .bind(intent_id)
    .execute(conn)
    .await?;
    if inserted.rows_affected() != 1 {
        return Err(sqlx::Error::RowNotFound);
    }
    Ok(())
}

/// Like [`insert`], but keeps an open case of the same type and attempt as is.
pub(super) async fn insert_unless_open(
    conn: &mut SqliteConnection,
    intent_id: i64,
    order_attempt_id: Option<i64>,
    case_type: &str,
    detail: &str,
    auto_recoverable: bool,
) -> Result<(), sqlx::Error> {
    let open: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM reconciliation_cases \
         WHERE intent_id = ? AND order_attempt_id IS ? AND case_type = ? AND resolved_at IS NULL)",
    )
    .bind(intent_id)
    .bind(order_attempt_id)
    .bind(case_type)
    .fetch_one(&mut *conn)
    .await?;
    if open {
        return Ok(());
    }
    insert(
        conn,
        intent_id,
        order_attempt_id,
        case_type,
        detail,
        auto_recoverable,
    )
    .await
}
