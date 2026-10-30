//! Read-only feasibility of retaining old cash obligations. Not an activation proof.
//! Signed principal is a diagnostic estimate: signatures, settlement and fees
//! remain unverified. No value returned here may grant spending authority.
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::Value;
use sqlx::{Row, SqlitePool};
use std::collections::BTreeMap;

#[derive(Debug, Serialize)]
pub struct RetentionPlan {
    pub historical_attempts: usize,
    pub unique_buy_envelopes: usize,
    pub historical_sell_attempts: usize,
    pub unparsed_buy_attempts: usize,
    pub unresolved_attempts: i64,
    pub unfinished_intents: i64,
    pub tracked_lots: i64,
    pub unverified_buy_signed_principal: String,
    pub existing_unretired_debits: String,
    pub existing_live_holds: String,
    pub observed_balance_unverified: String,
    /// Before fees and other holds; never an admission balance.
    pub signed_principal_only_headroom: Option<String>,
    pub fees_proven: bool,
    pub authorizes_baseline: bool,
}
fn amount(s: &str) -> Result<Decimal, String> {
    let n = s
        .parse::<Decimal>()
        .map_err(|_| "invalid diagnostic amount")?;
    if n < Decimal::ZERO || n.normalize().scale() > 6 {
        return Err("invalid diagnostic amount".into());
    }
    Ok(n)
}
fn add(a: Decimal, b: Decimal) -> Result<Decimal, String> {
    a.checked_add(b)
        .ok_or_else(|| "diagnostic amount overflow".into())
}
fn buy_principal(raw: &str, token: &str) -> Result<(String, Value, Decimal), String> {
    let env: Value = serde_json::from_str(raw).map_err(|_| "invalid envelope")?;
    if env["side"] != "BUY" || env["token_id"] != token {
        return Err("envelope identity differs".into());
    }
    let id = env["expected_taker_order_id"]
        .as_str()
        .ok_or("missing order identity")?;
    if id.len() != 66 || !id.starts_with("0x") || !id[2..].bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err("invalid order identity".into());
    }
    let signed: Value = serde_json::from_str(
        env["signed_order_json"]
            .as_str()
            .ok_or("missing signed payload")?,
    )
    .map_err(|_| "invalid signed payload")?;
    let order = &signed["order"];
    if order["side"] != "BUY" || order["tokenId"] != token {
        return Err("wire identity differs".into());
    }
    let atomic = order["makerAmount"]
        .as_str()
        .ok_or("missing signed principal")?;
    if atomic.is_empty() || !atomic.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid signed principal".into());
    }
    let principal = atomic
        .parse::<Decimal>()
        .map_err(|_| "signed principal overflow")?
        .checked_div(Decimal::from(1_000_000))
        .ok_or("signed principal overflow")?;
    if principal <= Decimal::ZERO {
        return Err("nonpositive signed principal".into());
    }
    Ok((id.to_ascii_lowercase(), signed, principal))
}
pub async fn capture(
    pool: &SqlitePool,
    account: i64,
    observed: Decimal,
) -> Result<RetentionPlan, String> {
    amount(&observed.to_string())?;
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM accounts WHERE id=?)")
        .bind(account)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
    if !exists {
        return Err("account not found".into());
    }
    let rows=sqlx::query("SELECT a.envelope_json,i.side,i.token_id FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id LEFT JOIN shared_funding_receipts r ON r.attempt_id=a.id WHERE i.account_id=? AND a.status='finalized' AND COALESCE(r.retired,0)=0 ORDER BY a.id").bind(account).fetch_all(&mut *tx).await.map_err(|e|e.to_string())?;
    let mut unique = BTreeMap::new();
    let mut unparsed = 0;
    let mut sells = 0;
    let mut principal = Decimal::ZERO;
    for row in &rows {
        match row.get::<String, _>("side").as_str() {
            "SELL" => {
                sells += 1;
            }
            "BUY" => match buy_principal(
                &row.get::<String, _>("envelope_json"),
                &row.get::<String, _>("token_id"),
            ) {
                Ok((id, signed, value)) => match unique.get(&id) {
                    Some(prior) if prior != &signed => {
                        unparsed += 1;
                    }
                    Some(_) => {}
                    None => {
                        principal = add(principal, value)?;
                        unique.insert(id, signed);
                    }
                },
                Err(_) => {
                    unparsed += 1;
                }
            },
            _ => {
                unparsed += 1;
            }
        }
    }
    let unresolved:i64=sqlx::query_scalar("SELECT COUNT(*) FROM order_attempts a JOIN copy_intents i ON i.id=a.intent_id WHERE i.account_id=? AND (a.status NOT IN ('finalized','rejected') OR (a.status='rejected' AND a.accounted_filled_qty!='0'))").bind(account).fetch_one(&mut *tx).await.map_err(|e|e.to_string())?;
    let unfinished:i64=sqlx::query_scalar("SELECT COUNT(*) FROM copy_intents WHERE account_id=? AND status NOT IN ('completed','partially_filled','rejected','cancelled')").bind(account).fetch_one(&mut *tx).await.map_err(|e|e.to_string())?;
    let tracked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM position_lots WHERE account_id=?")
        .bind(account)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
    let debits: Vec<String> = sqlx::query_scalar(
        "SELECT debit FROM shared_funding_receipts WHERE account_id=? AND retired=0",
    )
    .bind(account)
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    let holds:Vec<String>=sqlx::query_scalar("SELECT amount FROM shared_funding_holds WHERE account_id=? AND phase NOT IN ('released','retired') UNION ALL SELECT amount FROM post_only_cancel_holds WHERE account_id=? AND retired=0").bind(account).bind(account).fetch_all(&mut *tx).await.map_err(|e|e.to_string())?;
    let sum = |xs: Vec<String>| {
        xs.into_iter()
            .try_fold(Decimal::ZERO, |a, b| add(a, amount(&b)?))
    };
    let result = RetentionPlan {
        historical_attempts: rows.len(),
        unique_buy_envelopes: unique.len(),
        historical_sell_attempts: sells,
        unparsed_buy_attempts: unparsed,
        unresolved_attempts: unresolved,
        unfinished_intents: unfinished,
        tracked_lots: tracked,
        unverified_buy_signed_principal: principal.normalize().to_string(),
        existing_unretired_debits: sum(debits)?.normalize().to_string(),
        existing_live_holds: sum(holds)?.normalize().to_string(),
        observed_balance_unverified: observed.normalize().to_string(),
        signed_principal_only_headroom: if unparsed == 0 && unresolved == 0 && unfinished == 0 {
            Some(
                observed
                    .checked_sub(principal)
                    .ok_or("diagnostic subtraction overflow")?
                    .max(Decimal::ZERO)
                    .normalize()
                    .to_string(),
            )
        } else {
            None
        },
        fees_proven: false,
        authorizes_baseline: false,
    };
    tx.commit().await.map_err(|e| e.to_string())?;
    Ok(result)
}
