//! Phase 2: Activity-led ingestion. See `docs/COPY_ENGINE_BLUEPRINT.md`
//! section 7.
//!
//! `address_resolver` and `normalize` are pure and fully unit-tested.
//! `activity_ws` owns the official connection pool. Loopback WebSocket tests
//! exercise reconnect, cancellation, persistence delay and duplicate delivery
//! through the same reader/consumer loop used by the runtime.

pub mod activity_ws;
pub mod address_resolver;
pub mod apply;
pub mod backfill;
pub mod chain_signal;
#[cfg(feature = "execute")]
mod group_worker;
pub mod groups;
pub mod latency_report;
pub mod normalize;
pub mod runtime;

pub use activity_ws::{
    process_message, run, run_with_execution_gate, ActivityWsError, WsConnectionEvent,
    WsConnectionEventKind, WsExecutionGate, RTDS_URL, WS_EVENT_PREFIX,
};
pub use address_resolver::AddressResolver;
pub use apply::{apply_trade, ProcessOutcome};
pub use backfill::{backfill_leader, BackfillError, BackfillSummary};
pub use latency_report::{
    build_connection_health_report, build_report, build_ws_pool_report, parse_observe_window,
    query_observation_rows, ConnectionHealthReport, LatencyReport, ObservationRow, ObserveEvent,
    ObserveEventKind, ObserveWindow, SourceLatencyStats, OBSERVE_EVENT_PREFIX,
};
pub use normalize::{MarketHint, NormalizedTrade, ParseResult, TradeSide, MAX_WS_FRAME_BYTES};
pub use runtime::{
    spawn_supervised_ingest, spawn_supervised_ingest_with_prefetch, IngestSupervisor,
};
