//! Safety-first Polymarket copy-execution engine.
//!
//! Production runs through `copy_persistent`; `copy_run` is a bounded execution
//! entry point and `canary_run` is a separately authorized live probe. The venue
//! execution adapter can submit orders. Runtime gates, persisted decisions,
//! account binding and the engine lock constrain live execution; see
//! `docs/COPY_ENGINE_BLUEPRINT.md` and `RELEASES.md`.

pub mod canary;
pub mod engine_lock;
pub mod venue;

#[cfg(feature = "db")]
pub mod copytrading;

#[cfg(feature = "intl_clob")]
pub mod canary_run;

#[cfg(feature = "intl_clob")]
pub mod ghost;

#[cfg(feature = "intl_clob")]
pub mod ghost_drift;

#[cfg(feature = "intl_clob")]
pub mod ghost_run;

pub use engine_lock::{EngineLock, EngineLockError};
pub use venue::{OrderReceipt, ReceiptError};

#[cfg(feature = "db")]
pub use copytrading::{
    apply_trading_config, AccountConfigInput, ChangeKind, ConfigApplyOptions, ConfigApplySummary,
    ConfigError, LeaderApplySummary, LeaderConfigInput, LeaderPolicyInput, TradingConfig,
    CONFIG_APPLIED_PREFIX,
};

#[cfg(feature = "dashboard")]
pub use copytrading::{
    classify_log_line, collect_dashboard, draw_ui, AppState, LeaderDashboardSummary, LogLineKind,
    LogTailer,
};

#[cfg(feature = "intl_clob")]
pub use ghost::{
    to_record as ghost_to_record, BalanceRecord, BalanceRecordStatus, BalanceVerification,
    ExpectedTokenBalance, GhostRunRecord, GhostSnapshot, GhostSnapshotError, GhostVerification,
    GhostVerifier, TokenBalanceRecord, TokenBalanceVerification,
};

#[cfg(feature = "intl_clob")]
pub use ghost_drift::{build_drift_report, DriftGap, DriftReport, MIN_GHOST_WINDOW_SECONDS};

#[cfg(feature = "intl_clob")]
pub use venue::intl_clob::{
    AccountTrade, AccountTradeRole, AccountTradeSide, AccountTradeStatus, IntlClobReadAdapter,
    OutcomeTokenId, OutcomeTokenIdError, StrictAccountBalanceReader, StrictCollateralError,
    StrictPositionError, StrictTokenBalanceReader, StrictTradeHistoryError,
    StrictTradeHistoryReader,
};
