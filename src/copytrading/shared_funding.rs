//! Account-wide funding authority, shared by execution strategies and lanes.
//! All `_with_conn` operations belong to their caller's write transaction.

use rust_decimal::Decimal;
use sqlx::{SqliteConnection, SqlitePool};
use crate::venue::OrderReceipt;

#[derive(Debug, PartialEq, Eq)]
pub struct Availability {
    pub epoch: i64,
    pub revision: i64,
    pub baseline: Decimal,
    pub debit: Decimal,
    pub held: Decimal,
    pub available: Decimal,
}

pub async fn available_with_conn(
    _conn: &mut SqliteConnection, _account_id: i64, _exclude_intent: Option<i64>, _now_ms: i64,
) -> Result<Option<Availability>, String> { todo!("funding admission") }

pub async fn reserve_decision_with_conn(
    _conn: &mut SqliteConnection, _intent_id: i64, _amount: Decimal, _now_ms: i64,
) -> Result<(), String> { todo!("funding reservation") }

pub async fn mark_submitting_with_conn(
    _conn: &mut SqliteConnection, _intent_id: i64, _attempt_id: i64, _now_ms: i64,
) -> Result<(), String> { todo!("funding submit barrier") }

pub async fn apply_receipt_with_conn(
    _conn: &mut SqliteConnection, _intent_id: i64, _attempt_id: i64, _receipt: &OrderReceipt,
) -> Result<(), String> { todo!("funding receipt") }

pub async fn begin_maintenance(_pool: &SqlitePool, _account_id: i64) -> Result<(), String> {
    todo!("funding maintenance")
}

pub async fn recover_after_restart(_pool: &SqlitePool) -> Result<(), String> {
    todo!("funding restart barrier")
}

#[cfg(test)]
#[path = "shared_funding_tests.rs"]
mod tests;
