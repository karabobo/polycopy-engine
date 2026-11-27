use polycopy_engine::copytrading::mark_attempt_gtd_lookup_failed;
use sqlx::SqlitePool;

use super::account_id_from_env;

// Operator command for `docs/poll-resting-gtd-404-permanently-blocks-startup.md`
// Part 2: transitions one stuck `'accepted'` GTD attempt (the
// canonical example is intent 723's attempt 537, which
// `poll_resting_gtd` rejected via unhandled `Err` on every
// startup before the orchestrator-side fix could run) to
// `'uncertain'` so `walk_existing_attempt` no longer routes
// it through `poll_resting_gtd`. Once here, `reconcile-uncertain`
// is the next step -- it now routes a GTD envelope to the
// maker-side trade-history matcher
// (`inspect_uncertain_attempt_for_operator` branches on
// `envelope.order_type`; see "the load-bearing gap" in the doc
// above, now closed).
//
// Strictly narrower than the orchestrator helper:
//   * require `account_id` match (the existing convention
//     for every account-scoped command above; refusing
//     cross-account writes is a defense-in-depth check
//     against the operator working on the wrong database
//     row);
//   * require the attempt's envelope be GTD (a non-GTD
//     `'accepted'` attempt was already covered by the
//     strict-lookup machinery before this fix; if
//     `mark_attempt_gtd_lookup_failed` somehow fires on a
//     FAK, refuse);
//   * require `status = 'accepted'` (the only startup-
//     deadlocking state this command exists to resolve; on
//     any other status the orchestrator machinery already
//     owns the next step).
//
// This command only blocks replay and records the unresolved
// attempt. It does not itself prove a fill or no-fill; run
// `reconcile-uncertain <attempt-id>` next to determine that.
/// `mark-attempt-gtd-uncertain <attempt-id>`.
pub async fn run(pool: &SqlitePool) -> Result<(), polycopy_engine::copytrading::PersistentError> {
    let account_id = account_id_from_env()?;
    let attempt_id = std::env::args()
        .nth(2)
        .ok_or_else(|| {
            polycopy_engine::copytrading::PersistentError::Config(
                "mark-attempt-gtd-uncertain requires an attempt id".to_owned(),
            )
        })?
        .parse()
        .map_err(|_| {
            polycopy_engine::copytrading::PersistentError::Config(
                "invalid attempt id".to_owned(),
            )
        })?;
    // Account-bound lookup: refuse if the attempt either
    // does not exist or belongs to a different account.
    // The same predicate is used by `inspect_uncertain_
    // attempt_for_operator` (the FAK-side counterpart);
    // staying symmetrical keeps the audit on the operator
    // command surface bounded by what the orchestrator
    // itself enforces.
    let lookup: Option<(i64, String, String)> = sqlx::query_as(
        "SELECT oa.intent_id, oa.status, \
                json_extract(oa.envelope_json, '$.order_type') \
         FROM order_attempts oa \
         JOIN copy_intents ci ON ci.id = oa.intent_id \
         WHERE oa.id = ? AND ci.account_id = ?",
    )
    .bind(attempt_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        polycopy_engine::copytrading::PersistentError::Database(error.to_string())
    })?;
    let (intent_id, attempt_status, order_type) = lookup.ok_or_else(|| {
        polycopy_engine::copytrading::PersistentError::Config(format!(
            "attempt {attempt_id} not found for account {account_id} \
             (wrong account or unknown attempt)"
        ))
    })?;
    if order_type != "GTD" {
        return Err(polycopy_engine::copytrading::PersistentError::Config(format!(
            "mark-attempt-gtd-uncertain only applies to GTD attempts; \
             attempt {attempt_id} has order_type={order_type:?} \
             (the orchestrator already has recovery machinery for non-GTD `'accepted'` attempts)"
        )));
    }
    if attempt_status != "accepted" {
        return Err(polycopy_engine::copytrading::PersistentError::Config(format!(
            "mark-attempt-gtd-uncertain only applies to `'accepted'` GTD attempts; \
             attempt {attempt_id} has status={attempt_status:?} \
             (re-routing through the recovery matrix is the orchestrator's job, not this command's)"
        )));
    }
    let detail = "operator manually marked GTD attempt uncertain after \
         poll_resting_gtd's live-order lookup went cold \
         (see docs/poll-resting-gtd-404-permanently-blocks-startup.md)"
        .to_owned();
    let transitioned =
        mark_attempt_gtd_lookup_failed(pool, intent_id, attempt_id, &detail)
            .await
            .map_err(|error| {
                polycopy_engine::copytrading::PersistentError::Database(
                    error.to_string(),
                )
            })?;
    if !transitioned {
        return Err(polycopy_engine::copytrading::PersistentError::Config(
            "mark-attempt-gtd-uncertain: attempt row was no longer in \
             `'accepted'` state when the update ran; another runner tick \
             or operator command already moved it. Re-run reconcile-uncertain \
             to inspect the current status."
                .to_owned(),
        ));
    }
    println!(
        "GTD attempt marked uncertain: account_id={account_id} \
         attempt_id={attempt_id} intent_id={intent_id}; \
         strict_query_failure case opened atomically. \
         Run `persistent_control reconcile-uncertain {attempt_id}` next \
         to determine its true fill status before resuming the service."
    );
    Ok(())
}
