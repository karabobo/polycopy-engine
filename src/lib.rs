//! Safety-first Polymarket copy-execution engine.
//!
//! Production runs through `copy_persistent`. The venue execution adapter can
//! submit orders. Runtime gates, persisted decisions,
//! account binding and the engine lock constrain live execution; see
//! `docs/COPY_ENGINE_BLUEPRINT.md` and `RELEASES.md`.

pub mod engine_lock;
pub mod venue;

#[cfg(feature = "db")]
pub mod copytrading;

pub use engine_lock::{EngineLock, EngineLockError};

/// The Git commit this build came from: `POLYCOPY_RELEASE_COMMIT` for a
/// release build, otherwise the checkout's HEAD, or "unknown". The release
/// build script requires the exact commit inside `copy_persistent`, which
/// logs it at startup.
pub const BUILD_GIT_COMMIT: &str = env!("POLYCOPY_BUILD_GIT_COMMIT");
pub use venue::{OrderReceipt, ReceiptError};

#[cfg(feature = "db")]
pub use copytrading::{
    apply_trading_config, AccountConfigInput, ChangeKind, ConfigApplyOptions, ConfigApplySummary,
    ConfigError, LeaderApplySummary, LeaderConfigInput, LeaderPolicyInput, TradingConfig,
    CONFIG_APPLIED_PREFIX,
};

#[cfg(feature = "intl_clob")]
pub use venue::intl_clob::{
    AccountTrade, AccountTradeRole, AccountTradeSide, AccountTradeStatus, IntlClobReadAdapter,
    OutcomeTokenId, OutcomeTokenIdError, StrictAccountBalanceReader, StrictCollateralError,
    StrictPositionError, StrictTokenBalanceReader, StrictTradeHistoryError,
    StrictTradeHistoryReader,
};
