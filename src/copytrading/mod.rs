//! Durable ingestion, planning, execution, reconciliation and operations.
//!
//! `copy_persistent` runs the production scheduler; `copy_run` is bounded.
//! Venue writes use the dedicated `CopyExecution` contract, with persisted
//! decisions, account binding and runtime safety gates. SQLite is the durable
//! ledger; channels are wakeups. See `docs/COPY_ENGINE_BLUEPRINT.md`.

pub mod control_tower;
pub mod db;
#[cfg(feature = "execute")]
pub mod account_identity;
#[cfg(feature = "execute")]
pub mod book_observation;
#[cfg(feature = "execute")]
pub mod book_sampler;
pub mod plan;
pub(crate) mod market_slots;
pub mod notional_tiers;
pub mod strategy;
pub mod setup;

#[cfg(feature = "execute")]
pub mod execute;

#[cfg(feature = "execute")]
pub mod feedback;

#[cfg(feature = "execute")]
pub(crate) mod execution_dependencies;

#[cfg(feature = "execute")]
pub mod timing;

#[cfg(feature = "copy_run")]
pub mod metadata_warmer;

#[cfg(feature = "execute")]
pub mod runner_batch;

#[cfg(all(feature = "execute", feature = "intl_clob"))]
pub mod prepare;

#[cfg(feature = "execute")]
pub mod orchestrate;

#[cfg(feature = "execute")]
pub mod persistent;

#[cfg(feature = "execute")]
pub mod reconcile;

#[cfg(all(feature = "execute", feature = "intl_clob"))]
pub mod registry;

#[cfg(all(feature = "execute", feature = "intl_clob"))]
pub mod gate;

#[cfg(all(feature = "execute", feature = "intl_clob"))]
pub mod runner;

#[cfg(all(feature = "execute", feature = "intl_clob"))]
pub mod funds;

#[cfg(feature = "execute")]
pub mod shared_funding;

/// The opt-in venue-authoritative cash cache (FUND-10).
///
/// It is gated on `db` alone because its settings and validation are part of
/// the unified trading configuration, which the `db`-only build also owns.
#[cfg(feature = "db")]
pub mod venue_cash_cache;

#[cfg(all(feature = "execute", feature = "intl_clob"))]
pub mod funding_health;

#[cfg(all(feature = "execute", feature = "intl_clob"))]
pub mod funding_activation;

#[cfg(feature = "execute")]
pub mod funding_history;

#[cfg(feature = "ingest")]
pub mod ingest;

#[cfg(feature = "dashboard")]
pub mod dashboard;

#[cfg(feature = "ops_panel")]
pub mod ops;

pub use control_tower::{
    leader_intents, leader_lots, leader_reconciliation_cases, leader_status, trace_attempt,
    AccountSummary, AttemptTrace, ControlTowerError, CopyStrategyStatusShim, EventSummary,
    IntentSummary, LeaderStatus, LotSummary, ReconciliationCaseSummary, SignalStatus,
};
pub use db::{open, open_and_migrate, open_read_only, DbError};
pub use plan::{
    plan_next_batch, plan_next_batch_with_limit, verify_schedule_compatible_with_pending_work,
    PlanError, PlanSummary, PolicySnapshot,
};
pub use setup::{
    apply_trading_config, AccountConfigInput, ChangeKind, ConfigApplyOptions, ConfigApplySummary,
    ConfigError, LeaderApplySummary, LeaderConfigInput, LeaderPolicyInput, TradingConfig,
    VenueCashCacheConfig, CONFIG_APPLIED_PREFIX,
};

#[cfg(feature = "dashboard")]
pub use dashboard::{
    classify_log_line, collect_dashboard, draw_ui, AppState, LeaderDashboardSummary, LogLineKind,
    LogTailer,
};

#[cfg(feature = "execute")]
pub use execute::{
    cancel_overdue_pre_submit_intent, execute_intent, finalize_receipt,
    finalize_receipt_replay, ExecuteError,
    ExecutionOutcome, OrderSubmitter, Side, SizedDecision,
};

#[cfg(feature = "execute")]
pub use reconcile::{
    attempts_in_window, inspect_uncertain_attempt_for_operator, load_or_prepare_attempt,
    mark_attempt_gtd_lookup_failed, mark_attempt_rejected, mark_attempt_submitting,
    mark_attempt_uncertain_after_submission_error,
    open_reconciliation_case, permitted_recovery_action, recover_fak_taker_order_from_trades,
    recover_gtd_maker_order_from_trades, recover_lost_submission_response, CopyExecution,
    LostSubmissionRecoveryOutcome, OperatorUncertainLookup, OrderId, PreparedOrderEnvelope,
    ReconcileError, RecoveryAction, SubmitError, TradeHistoryLookup, TradeHistoryRecoveryError,
    TradeHistoryWindow, VenueOrderState, MAX_ATTEMPTS_PER_WINDOW, RETRY_WINDOW_SECONDS,
};

#[cfg(feature = "execute")]
pub use orchestrate::{
    apply_gtd_status, execute_one_intent, execute_one_intent_with_marker,
    fetch_accepted_gtd_status, gtd_poll_requires_fuse, GtdStatusFetch,
    list_runnable_intents, list_runnable_intents_by_phase, live_execute_enabled,
    poll_accepted_gtd_intent, resolve_isolated_fak, IsolatedFakResolution, EnvelopeFactory, OrchestrateError, OrchestrateOutcome,
    StandardSubmitAttemptMarker, SubmitAttemptMarker,
};

#[cfg(feature = "execute")]
pub use persistent::{
    assert_startup_clear as assert_persistent_startup_clear, ensure_fuse_clear,
    fuse_status as persistent_fuse_status, init_config as init_persistent_config,
    pause_fuse as pause_persistent_fuse, reconfigure_config as reconfigure_persistent_config,
    release_definitive_rejection, release_pre_boundary_failure, reserve_budget_and_mark_submitting,
    requeue_gtd_ws_terminal, resolve_dust_lot_sell_case, resolve_expired_sizing_race_case,
    resolve_no_virtual_lot_sell_case,
    resolve_operator_confirmed_no_fill,
    resolve_chain_proven_gtd_no_fill,
    resolve_chain_proven_gtd_historical_fill,
    require_gtd_expiry_settled, require_recovered_fill_expiry_settled,
    GTD_SETTLEMENT_MARGIN_MINUTES,
    resolve_pre_submit_balance_case,
    resolve_exhausted_fak_no_match,
    resolve_exhausted_maker_only_crossing,
    restore_reservation_and_finalize_recovered_fill,
    resume_fuse as resume_persistent_fuse, rolling_reserved_total,
    OwnedPersistentSubmitMarker, PersistentError, PersistentRuntimeConfig,
    PersistentSubmitMarker, EXIT_BUDGET_STATE,
    EXIT_CONFIG, EXIT_FUSE_OPEN, EXIT_LOCK_COLLISION, EXIT_UNRESOLVED_RECOVERY,
};

#[cfg(feature = "execute")]
pub mod funding_retention_plan;

#[cfg(feature = "execute")]
pub mod user_feedback;
