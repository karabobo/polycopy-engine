//! Safety-first Polymarket copy-execution engine.
//!
//! Production runs through `copy_persistent`; `canary_run` is a separately
//! authorized live probe. The venue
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

pub use engine_lock::{EngineLock, EngineLockError};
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
