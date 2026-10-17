use super::*;

#[tokio::test(start_paused = true)]
async fn notification_interrupts_tick_without_leaving_extra_permits() {
    let wakeup = Arc::new(tokio::sync::Notify::new());
    let sender = wakeup.clone();
    let start = tokio::time::Instant::now();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        sender.notify_one();
    });
    wait_for_notification(&wakeup, Duration::from_secs(1)).await;
    assert_eq!(start.elapsed(), Duration::from_millis(200));
    wait_for_notification(&wakeup, Duration::from_secs(1)).await;
    assert_eq!(start.elapsed(), Duration::from_millis(1200));
}

#[tokio::test(start_paused = true)]
async fn event_before_wait_retains_one_wakeup_permit() {
    let wakeup = tokio::sync::Notify::new();
    wakeup.notify_one();
    let start = tokio::time::Instant::now();
    wait_for_notification(&wakeup, Duration::from_secs(1)).await;
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test]
async fn a_stopped_ws_worker_does_not_kill_an_independent_rest_worker() {
    let realtime = tokio::spawn(async {});
    while !realtime.is_finished() { tokio::task::yield_now().await; }
    let supervisor = IngestSupervisor {
        realtime,
        audit: tokio::spawn(std::future::pending()),
        execution_gate: WsExecutionGate::default(),
        wakeup: Arc::new(tokio::sync::Notify::new()),
    };
    assert!(!supervisor.realtime_finished(), "REST must remain usable after WS stops");
}
