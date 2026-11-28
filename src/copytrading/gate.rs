//! The shared submission-admission gate.
//!
//! This lives on its own rather than inside `runner` because it has two very
//! different callers: the runner's supervisor, which *closes* it, and the
//! submit marker, which *obeys* it. A gate that only the scheduler can see is
//! not a gate -- an operation that is already blocked on the token lock, on a
//! same-market lock, or on a collateral read has long since passed the point
//! where the runner made its decision, and the network boundary it eventually
//! crosses is downstream of all of them.
//!
//! ## Why there are two bits and not one
//!
//! A realtime reconnect and a latched circuit breaker both have to stop new
//! submissions, but only one of them may clear itself:
//!
//! * [`SupervisorGate::close_admission`] / [`SupervisorGate::open_admission`]
//!   track *execution feed availability*. The supervisor reopens them only after it has
//!   observed a healthy link, never on a timer.
//! * [`SupervisorGate::latch_breaker`] records a condition that needs an
//!   operator or a reconciliation decision. A healthy link does not clear it,
//!   because "the websocket came back" is not evidence that an uncertain
//!   submission, a needs-reconcile outcome or a broken budget state resolved
//!   itself. Collapsing both into one boolean would let the first successful
//!   reconnect quietly reopen admission after a fuse event.
//!
//! Closing the gate never retracts a request that already crossed the network
//! boundary, and it never releases a reservation on its own.

use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug)]
pub struct SupervisorGate {
    /// False when neither execution feed has observed health.
    feed_admission_open: AtomicBool,
    /// Latched by the circuit breaker; only cleared by an explicit decision.
    breaker: AtomicBool,
    stop_requested: AtomicBool,
}

impl Default for SupervisorGate {
    fn default() -> Self {
        Self::new()
    }
}

/// Marker callers without a supervisor drive admission themselves.
pub(crate) fn submission_admitted(gate: Option<&SupervisorGate>) -> bool {
    gate.is_none_or(SupervisorGate::admission_is_open)
}

impl SupervisorGate {
    pub fn new() -> Self {
        Self {
            feed_admission_open: AtomicBool::new(true),
            breaker: AtomicBool::new(false),
            stop_requested: AtomicBool::new(false),
        }
    }

    /// The single question every submission decision asks. Evaluated at the
    /// last point before the venue boundary, not only when work was queued.
    pub fn admission_is_open(&self) -> bool {
        !self.breaker.load(Ordering::SeqCst)
            && !self.stop_requested.load(Ordering::SeqCst)
            && self.feed_admission_open.load(Ordering::SeqCst)
    }

    /// All-feed outage: no new submission until a source is healthy.
    pub fn close_admission(&self) {
        self.feed_admission_open.store(false, Ordering::SeqCst);
    }

    /// The ingest supervisor has *observed* a healthy source. This never
    /// clears a latched breaker or a stop request.
    pub fn open_admission(&self) {
        if self.stop_is_requested() {
            return;
        }
        self.feed_admission_open.store(true, Ordering::SeqCst);
    }

    /// The circuit breaker closed. No new submission is admitted, and a later
    /// healthy realtime link will not reopen it.
    pub fn latch_breaker(&self) {
        self.breaker.store(true, Ordering::SeqCst);
        self.feed_admission_open.store(false, Ordering::SeqCst);
    }

    pub fn breaker_is_latched(&self) -> bool {
        self.breaker.load(Ordering::SeqCst)
    }

    /// Graceful shutdown request. In-flight work finishes first.
    pub fn request_stop(&self) {
        self.stop_requested.store(true, Ordering::SeqCst);
        self.close_admission();
    }

    pub fn stop_is_requested(&self) -> bool {
        self.stop_requested.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod gate_tests {
    use super::*;

    #[test]
    fn a_healthy_realtime_link_does_not_reopen_a_latched_breaker() {
        let gate = SupervisorGate::new();
        assert!(gate.admission_is_open());

        gate.latch_breaker();
        assert!(!gate.admission_is_open());

        // This is the regression: one flag would have been set back to true
        // here and every later signal would have been submitted.
        gate.open_admission();
        assert!(
            !gate.admission_is_open(),
            "a healthy link is not evidence that the breaker resolved"
        );
        assert!(gate.breaker_is_latched());
    }

    #[test]
    fn a_reconnect_gap_closes_and_reopens_on_an_observed_healthy_link() {
        let gate = SupervisorGate::new();
        gate.close_admission();
        assert!(!gate.admission_is_open());
        assert!(
            !gate.breaker_is_latched(),
            "a reconnect gap is not a latched breaker"
        );

        gate.open_admission();
        assert!(gate.admission_is_open());
    }

    #[test]
    fn a_stop_request_outranks_a_healthy_link() {
        let gate = SupervisorGate::new();
        gate.request_stop();
        assert!(gate.stop_is_requested());
        gate.open_admission();
        assert!(
            !gate.admission_is_open(),
            "a graceful stop must not be undone by a reconnect"
        );
    }
}
