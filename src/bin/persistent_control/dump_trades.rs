use polycopy_engine::venue::intl_clob_exec::IntlClobCopyAdapter;
use sqlx::SqlitePool;

use super::account_id_from_env;

/// `dump-trades <attempt-id>`: strict read-only incident diagnostic for one submitted attempt.
pub async fn run(pool: &SqlitePool) -> Result<(), polycopy_engine::copytrading::PersistentError> {
    use polycopy_engine::venue::intl_clob::OutcomeTokenId;
    use std::str::FromStr;
    // This command must not acquire an execution lock or migrate the
    // database: it is a strict read-only incident diagnostic.
    let account_id = account_id_from_env()?;
    let attempt_id: i64 = std::env::args()
        .nth(2)
        .ok_or_else(|| {
            polycopy_engine::copytrading::PersistentError::Config(
                "dump-trades requires an attempt id".to_owned(),
            )
        })?
        .parse()
        .map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config("invalid attempt id".to_owned())
        })?;
    let row: Option<(String, String, String, String)> = sqlx::query_as(
        "SELECT ci.token_id, oa.envelope_json, COALESCE(oa.venue_order_id, json_extract(oa.envelope_json, '$.expected_taker_order_id')), oa.submission_started_at \
         FROM order_attempts oa JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ? AND oa.submission_started_at IS NOT NULL",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| polycopy_engine::copytrading::PersistentError::Database(error.to_string()))?;
    let (token_raw, envelope_raw, order_id, started_at) =
        row.ok_or(polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?;
    let envelope: polycopy_engine::copytrading::PreparedOrderEnvelope =
        serde_json::from_str(&envelope_raw)
            .map_err(|_| polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?;
    if !matches!(envelope.order_type.as_str(), "GTD" | "FAK")
        || envelope.token_id != token_raw
        || order_id != envelope.expected_taker_order_id
        || order_id.is_empty()
    {
        return Err(polycopy_engine::copytrading::PersistentError::UnresolvedRecovery);
    }
    let token = OutcomeTokenId::from_str(&token_raw)
        .map_err(|_| polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?;
    let after = chrono::DateTime::parse_from_rfc3339(&started_at)
        .map_err(|_| polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?
        .with_timezone(&chrono::Utc)
        - chrono::Duration::seconds(1);
    let before = chrono::DateTime::parse_from_rfc3339(&started_at)
        .map_err(|_| polycopy_engine::copytrading::PersistentError::UnresolvedRecovery)?
        .with_timezone(&chrono::Utc)
        + chrono::Duration::minutes(30)
        + chrono::Duration::seconds(1);
    let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
        polycopy_engine::copytrading::PersistentError::Config(format!(
            "authenticated trade-history setup failed: {error}"
        ))
    })?;
    adapter
        .verify_account_identity(pool, account_id_from_env()?)
        .await?;
    if envelope.order_type == "FAK" {
        use polycopy_engine::copytrading::CopyExecution;
        use polycopy_engine::venue::types::OrderId;
        match adapter.order_for_receipt(&OrderId(order_id.clone())).await {
            Ok(order) => {
                println!(
                    "exact-order lookup: status={} size_matched={}",
                    order.status, order.size_matched
                );
            }
            Err(_) => println!("exact-order lookup unavailable; not proof of no fill"),
        }
        match adapter.query_delayed_fak(&envelope).await {
            Ok(Some(receipt)) => println!(
                "strict FAK receipt: confirmed filled={}",
                receipt.filled_qty()
            ),
            Ok(None) => println!("strict FAK receipt: pending"),
            Err(error) => println!("strict FAK receipt unavailable: {error}"),
        }
    }
    if envelope.order_type == "GTD" {
        match adapter.gtd_settlement_diagnostic(&order_id).await {
            Ok(lines) => lines.iter().for_each(|line| println!("{line}")),
            Err(error) => println!("exact GTD settlement diagnostic unavailable: {error}"),
        }
    }
    for (label, trades) in [
        (
            "asset-filtered",
            adapter
                .read_adapter()
                .trades_for_token_between(&token, after, before)
                .await,
        ),
        (
            "unfiltered",
            adapter
                .read_adapter()
                .trades_between_unfiltered(&token, after, before)
                .await,
        ),
    ] {
        let trades = trades.map_err(|error| {
            polycopy_engine::copytrading::PersistentError::Config(format!(
                "{label} strict trade-history query failed: {error}"
            ))
        })?;
        let total = trades.len();
        let relevant: Vec<_> = trades
            .iter()
            .filter(|trade| {
                trade.taker_order_id == order_id
                    || trade
                        .maker_orders
                        .iter()
                        .any(|fill| fill.order_id == order_id)
            })
            .collect();
        println!(
            "{label}: trades={total} exact_order_id_trades={} (empty is not proof of no fill)",
            relevant.len()
        );
        for trade in relevant {
            println!(
                "exact-order trade side={:?} role={:?} status={:?} match_time={}",
                trade.side, trade.role, trade.status, trade.match_time
            );
            if trade.taker_order_id == order_id {
                println!("  taker price={} size={}", trade.price, trade.size);
            }
            for fill in trade
                .maker_orders
                .iter()
                .filter(|fill| fill.order_id == order_id)
            {
                println!(
                    "  maker side={:?} price={} matched_amount={}",
                    fill.side, fill.price, fill.matched_amount
                );
            }
        }
    }

    Ok(())
}
