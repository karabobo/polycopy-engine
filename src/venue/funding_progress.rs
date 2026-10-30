//! Opt-in diagnostics for read-only funding evidence. Events carry no proof
//! authority and no account, order, token, transaction, URL or error payload.
use serde::Serialize;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FundingStage {
    Capture,
    Cutover,
    VenueAuditInitial,
    InitialAnchor,
    Obligation,
    ClosedCash,
    VenueOrder,
    VenueOrderRecheck,
    VenueOrderDetail,
    VenueTradePage,
    ZeroFill,
    RetainedCash,
    FreshAnchor,
    BalanceAndAllowance,
    VenueAuditFinal,
    Rpc,
    RpcBackoff,
    Apply,
    Replay,
    Reopen,
    Restart,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FundingPhase {
    Started,
    Completed,
    Error,
    Cancelled,
}
#[derive(Clone, Debug, Serialize)]
pub struct FundingProgressEvent {
    pub sequence: u64,
    pub stage: FundingStage,
    pub phase: FundingPhase,
    pub elapsed_ms: u64,
    pub run_elapsed_ms: u64,
    pub obligation_index: Option<usize>,
    pub obligations_total: Option<usize>,
    pub page_index: Option<usize>,
    pub provider_index: Option<usize>,
    pub method: Option<&'static str>,
    pub retry_attempt: Option<u32>,
    pub retry_delay_ms: Option<u64>,
}
/// Implementations should write promptly and must not panic. Logging errors
/// belong to the observer, never to funding proof acceptance or funds release.
pub trait FundingProgressObserver: Send + Sync {
    fn record(&self, event: FundingProgressEvent);
}
struct Context {
    observer: Arc<dyn FundingProgressObserver>,
    started: Instant,
    sequence: AtomicU64,
}
tokio::task_local! {
    static CONTEXT: Arc<Context>;
    static OBLIGATION: (usize, usize);
    static PAGE: usize;
    static RPC: (usize, &'static str);
    static RETRY: (u32, u64);
}
/// Scopes diagnostics to this future. No observer is enabled by default;
/// spawned tasks do not implicitly inherit it. The funding verifier is serial.
pub async fn observe_funding<F: Future>(
    observer: Arc<dyn FundingProgressObserver>,
    future: F,
) -> F::Output {
    CONTEXT
        .scope(
            Arc::new(Context {
                observer,
                started: Instant::now(),
                sequence: AtomicU64::new(0),
            }),
            future,
        )
        .await
}
struct StageGuard {
    context: Option<Arc<Context>>,
    event: FundingProgressEvent,
    started: Option<Instant>,
    completed: bool,
}
impl StageGuard {
    fn new(stage: FundingStage) -> Self {
        let context = CONTEXT.try_with(Arc::clone).ok();
        let obligation = OBLIGATION.try_with(|v| *v).ok();
        let rpc = RPC.try_with(|v| *v).ok();
        let retry = RETRY.try_with(|v| *v).ok();
        let guard = Self {
            started: context.as_ref().map(|_| Instant::now()),
            context,
            event: FundingProgressEvent {
                sequence: 0,
                stage,
                phase: FundingPhase::Started,
                elapsed_ms: 0,
                run_elapsed_ms: 0,
                page_index: PAGE.try_with(|v| *v).ok(),
                obligation_index: obligation.map(|v| v.0),
                obligations_total: obligation.map(|v| v.1),
                provider_index: rpc.map(|v| v.0),
                method: rpc.map(|v| v.1),
                retry_attempt: retry.map(|v| v.0),
                retry_delay_ms: retry.map(|v| v.1),
            },
            completed: false,
        };
        guard.emit(FundingPhase::Started);
        guard
    }
    fn emit(&self, phase: FundingPhase) {
        if let Some(context) = &self.context {
            let mut event = self.event.clone();
            event.phase = phase;
            event.sequence = context.sequence.fetch_add(1, Ordering::Relaxed);
            event.elapsed_ms = self
                .started
                .map(|v| v.elapsed().as_millis().min(u64::MAX as u128) as u64)
                .unwrap_or(0);
            event.run_elapsed_ms =
                context.started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            context.observer.record(event);
        }
    }
    fn finish(mut self, success: bool) {
        self.completed = true;
        self.emit(if success {
            FundingPhase::Completed
        } else {
            FundingPhase::Error
        });
    }
}
impl Drop for StageGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.emit(FundingPhase::Cancelled);
        }
    }
}
/// A cancelled future emits `cancelled` on drop; a hard process kill leaves its
/// earlier `started` record unmatched. Neither is a successful partial proof.
pub async fn measure_funding_stage<T, E, F: Future<Output = Result<T, E>>>(
    stage: FundingStage,
    future: F,
) -> Result<T, E> {
    let guard = StageGuard::new(stage);
    let result = future.await;
    guard.finish(result.is_ok());
    result
}
pub(super) async fn obligation<T, E, F: Future<Output = Result<T, E>>>(
    index: usize,
    total: usize,
    future: F,
) -> Result<T, E> {
    OBLIGATION
        .scope(
            (index, total),
            measure_funding_stage(FundingStage::Obligation, future),
        )
        .await
}
pub(super) async fn rpc<T, E, F: Future<Output = Result<T, E>>>(
    provider: usize,
    method: &str,
    future: F,
) -> Result<T, E> {
    let method = match method {
        "eth_chainId" => "eth_chainId",
        "eth_call" => "eth_call",
        "eth_blockNumber" => "eth_blockNumber",
        "eth_getBlockByNumber" => "eth_getBlockByNumber",
        "eth_getTransactionReceipt" => "eth_getTransactionReceipt",
        "eth_getLogs" => "eth_getLogs",
        _ => "other",
    };
    RPC.scope(
        (provider, method),
        measure_funding_stage(FundingStage::Rpc, future),
    )
    .await
}
pub(super) async fn backoff(attempt: u32, seconds: u64) {
    let _: Result<(), std::convert::Infallible> = RETRY
        .scope(
            (attempt, seconds.saturating_mul(1000)),
            measure_funding_stage(FundingStage::RpcBackoff, async {
                tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                Ok(())
            }),
        )
        .await;
}

pub(super) async fn trade_page<T, E, F: Future<Output = Result<T, E>>>(
    index: usize,
    future: F,
) -> Result<T, E> {
    PAGE.scope(
        index,
        measure_funding_stage(FundingStage::VenueTradePage, future),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Default)]
    struct Recorder(std::sync::Mutex<Vec<FundingProgressEvent>>);
    impl FundingProgressObserver for Recorder {
        fn record(&self, event: FundingProgressEvent) {
            self.0.lock().unwrap().push(event);
        }
    }
    #[tokio::test]
    async fn scoped_rpc_backoff_records_provider_method_and_attempt_without_url() {
        let recorder = Arc::new(Recorder::default());
        let result: Result<(), String> = observe_funding(
            recorder.clone(),
            rpc(1, "eth_getTransactionReceipt", async {
                backoff(2, 0).await;
                Err("sensitive raw response".into())
            }),
        )
        .await;
        assert!(result.is_err());
        let events = recorder.0.lock().unwrap();
        let retry = events
            .iter()
            .find(|e| e.stage == FundingStage::RpcBackoff && e.phase == FundingPhase::Completed)
            .unwrap();
        assert_eq!(retry.provider_index, Some(1));
        assert_eq!(retry.method, Some("eth_getTransactionReceipt"));
        assert_eq!(retry.retry_attempt, Some(2));
        assert_eq!(retry.retry_delay_ms, Some(0));
        assert_eq!(events.last().unwrap().phase, FundingPhase::Error);
        assert!(!serde_json::to_string(&*events)
            .unwrap()
            .contains("sensitive"));
    }
}
