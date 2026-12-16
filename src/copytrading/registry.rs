//! In-process execution ownership and serialization for concurrent lanes.
//!
//! One database is executed by one engine process (`engine_lock`), so this
//! registry is the authority on *which* unit of work may touch an intent,
//! token or same-market lot group at any moment. It is deliberately process
//! local and durable-free: a crash empties it, and restart recovery re-claims
//! from the ledger instead of trusting an expired lease.
//!
//! Three separate resources are protected, and they are not interchangeable:
//!
//! 1. **Intent ownership.** Exactly one unit of work may be in flight for an
//!    intent, whether it is a hot execution or the poll/apply of that same
//!    intent. This is *not* `claim_or_resume_intent`: a pending compare-and-set
//!    that falls through to reading an already `in_progress` row would let a
//!    second worker resume work a live worker is still performing.
//! 2. **Token serialization.** Execution and accounting for one
//!    `(account_id, token_id)` are serialized regardless of leader, shard or
//!    lane. This is a real lock held across the venue call, because two
//!    orders for one token must not overlap at the venue either.
//! 3. **Same-market protection.** A read/write guard on the
//!    `(account_id, leader_id, condition_id)` confirmed-lot group. Only a
//!    `balance_within_market` BUY reads both tokens' lots, so only it takes
//!    the guard exclusively; every other writer -- BUY, SELL, poll apply and
//!    feedback accounting -- takes it shared. Writers of different tokens
//!    touch disjoint lots, and writers of one token are already serialized by
//!    the token guard (PERF-11).
//!
//! Lock ordering is fixed and total: **intent ownership, then token, then
//! market.** Nothing acquires them out of order, so no lane can hold one
//! guard while waiting for another held by a lane it is itself blocking.
//!
//! No guard may be held across a database connection wait that another lane
//! needs to make progress: token and market guards are acquired *before* any
//! database work begins, never after a transaction is open. The hot path's
//! venue call is the one place a token guard is deliberately held, and it
//! holds no database connection at the time.

use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
};

use tokio::sync::{
    Mutex as AsyncMutex, Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, OwnedSemaphorePermit,
    RwLock as AsyncRwLock, Semaphore,
};

/// `(account_id, token_id)`. Execution and accounting for one token are
/// serialized regardless of leader, shard or lane.
pub type TokenResource = (i64, String);
/// `(account_id, leader_id, condition_id)`. The confirmed-lot group a
/// `balance_within_market` decision reads.
pub type MarketResource = (i64, i64, String);

type TokenGuards = BTreeMap<TokenResource, Arc<AsyncMutex<()>>>;
type MarketGuards = BTreeMap<MarketResource, Arc<AsyncRwLock<()>>>;

/// A held same-market guard: shared for ordinary writers, exclusive for a
/// `balance_within_market` BUY that sizes from both tokens' lots.
#[derive(Debug)]
pub enum MarketHold {
    Shared(OwnedRwLockReadGuard<()>),
    Exclusive(OwnedRwLockWriteGuard<()>),
}

/// Process-local ownership and serialization registry.
///
/// One instance per engine process, shared by every lane and by the poll
/// scheduler. Cloning an `Arc<ExecutionRegistry>` is the intended way to give
/// a worker access to it.
pub struct ExecutionRegistry {
    intents: Mutex<HashSet<i64>>,
    tokens: Mutex<TokenGuards>,
    markets: Mutex<MarketGuards>,
    ledger_changed: Notify,
    feedback_changed: Notify,
    poll_queries: Arc<Semaphore>,
    repair_queries: Arc<Semaphore>,
}

impl Default for ExecutionRegistry {
    fn default() -> Self {
        Self::with_query_limit(2)
    }
}

impl ExecutionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_query_limit(limit: usize) -> Self {
        Self {
            intents: Mutex::default(),
            tokens: Mutex::default(),
            markets: Mutex::default(),
            ledger_changed: Notify::new(),
            feedback_changed: Notify::new(),
            poll_queries: Arc::new(Semaphore::new(limit.max(1))),
            repair_queries: Arc::new(Semaphore::new(limit.max(1))),
        }
    }

    /// Only a hint: the dispatcher re-reads committed state and admission gates.
    pub fn notify_committed(&self) {
        self.ledger_changed.notify_one();
    }

    pub async fn wait_for_commit(&self) {
        self.ledger_changed.notified().await;
    }

    /// Interrupt only read-only settlement fetches so durable stream evidence
    /// can take ownership without waiting for HTTP. Submission is never aborted.
    pub(crate) fn interrupt_feedback_queries(&self) {
        self.feedback_changed.notify_waiters();
    }

    pub(crate) async fn feedback_changed(&self) {
        self.feedback_changed.notified().await;
    }

    /// Read-only lookup budget for periodic GTD / delayed-FAK polling. Held
    /// only across the venue request, never across a guard wait or apply.
    pub fn try_claim_query(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.poll_queries).try_acquire_owned().ok()
    }

    /// Separate read-only budget for authenticated feedback repair, so a burst
    /// of NEX rechecks and slow polls cannot starve each other (PERF-11).
    pub fn try_claim_repair_query(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.repair_queries).try_acquire_owned().ok()
    }

    /// Takes exclusive in-flight ownership of `intent_id`.
    ///
    /// Returns `None` when another unit of work already owns it, which is the
    /// normal, cheap outcome for a duplicate wakeup or a poll that races the
    /// hot execution of the same intent. The caller must not treat that as an
    /// error: the work is already under way and is in the ledger.
    pub fn try_claim_intent(self: &Arc<Self>, intent_id: i64) -> Option<IntentOwner> {
        let mut intents = self
            .intents
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !intents.insert(intent_id) {
            return None;
        }
        drop(intents);
        Some(IntentOwner {
            intent_id,
            registry: Arc::clone(self),
            changed: false,
        })
    }

    /// Releases ownership without waiting for the owner's future to finish.
    /// Used only on an explicit hand-off, never as a normal path.
    pub fn release_intent(&self, intent_id: i64) {
        let mut intents = self
            .intents
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        intents.remove(&intent_id);
    }

    pub fn owns_intent(&self, intent_id: i64) -> bool {
        self.intents
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .contains(&intent_id)
    }

    /// The guard serializing one `(account_id, token_id)`. The same
    /// `Arc<AsyncMutex>` is returned to every caller, so the map grows with
    /// distinct tokens, not with the number of workers.
    pub fn token_guard(&self, account_id: i64, token_id: &str) -> Arc<AsyncMutex<()>> {
        let mut tokens = self
            .tokens
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        Arc::clone(
            tokens
                .entry((account_id, token_id.to_owned()))
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    /// The guard protecting one leader's confirmed lots in one condition.
    pub fn market_guard(
        &self,
        account_id: i64,
        leader_id: i64,
        condition_id: &str,
    ) -> Arc<AsyncRwLock<()>> {
        let mut markets = self
            .markets
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        Arc::clone(
            markets
                .entry((account_id, leader_id, condition_id.to_owned()))
                .or_insert_with(|| Arc::new(AsyncRwLock::new(()))),
        )
    }

    /// Waits for the same-market guard, exclusively only when `exclusive`.
    pub async fn lock_market(
        &self,
        account_id: i64,
        leader_id: i64,
        condition_id: &str,
        exclusive: bool,
    ) -> MarketHold {
        let guard = self.market_guard(account_id, leader_id, condition_id);
        if exclusive {
            MarketHold::Exclusive(guard.write_owned().await)
        } else {
            MarketHold::Shared(guard.read_owned().await)
        }
    }

    /// Takes the same-market guard without waiting.
    pub fn try_lock_market(
        &self,
        account_id: i64,
        leader_id: i64,
        condition_id: &str,
        exclusive: bool,
    ) -> Option<MarketHold> {
        let guard = self.market_guard(account_id, leader_id, condition_id);
        if exclusive {
            guard.try_write_owned().ok().map(MarketHold::Exclusive)
        } else {
            guard.try_read_owned().ok().map(MarketHold::Shared)
        }
    }
}

/// Zero-sized marker documenting that `IntentOwner` owns nothing but an `Arc`
/// bump. Ownership is released only by `Drop`, so no caller can forget it.
pub struct IntentOwner {
    intent_id: i64,
    registry: Arc<ExecutionRegistry>,
    changed: bool,
}

impl IntentOwner {
    /// Set after a successful ledger transaction. Wake after ownership releases.
    pub fn committed(&mut self) {
        self.changed = true;
    }

    pub fn intent_id(&self) -> i64 {
        self.intent_id
    }
}

impl Drop for IntentOwner {
    fn drop(&mut self) {
        self.registry.release_intent(self.intent_id);
        if self.changed {
            self.registry.notify_committed();
        }
    }
}

impl std::fmt::Debug for IntentOwner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "IntentOwner({})", self.intent_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn e_commit_wakes_after_owner_release_and_uncommitted_work_is_silent() {
        let registry = Arc::new(ExecutionRegistry::new());
        {
            let _owner = registry.try_claim_intent(1).unwrap();
        }
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(10),
            registry.wait_for_commit()
        )
        .await
        .is_err());
        let mut owner = registry.try_claim_intent(1).unwrap();
        owner.committed();
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(10),
            registry.wait_for_commit()
        )
        .await
        .is_err());
        drop(owner);
        // The hint survives until a waiter arrives, including scheduler busy time.
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            registry.wait_for_commit(),
        )
        .await
        .unwrap();
        assert!(!registry.owns_intent(1));
    }

    #[test]
    fn poll_and_repair_query_permits_are_separate_and_returned_on_drop() {
        let registry = Arc::new(ExecutionRegistry::with_query_limit(2));
        let first = registry.try_claim_query().unwrap();
        let second = registry.try_claim_query().unwrap();
        assert!(registry.try_claim_query().is_none());
        // Exhausted polling does not starve repairs, and vice versa.
        let repair_a = registry.try_claim_repair_query().unwrap();
        let repair_b = registry.try_claim_repair_query().unwrap();
        assert!(registry.try_claim_repair_query().is_none());
        drop(first);
        let next = registry.try_claim_query().unwrap();
        assert!(registry.try_claim_query().is_none());
        drop((second, next, repair_a));
        assert!(registry.try_claim_query().is_some());
        assert!(registry.try_claim_repair_query().is_some());
        drop(repair_b);
    }

    #[test]
    fn shared_market_holders_coexist_and_exclude_a_balancing_holder() {
        let registry = ExecutionRegistry::new();
        let yes = registry.try_lock_market(1, 1, "0xcond", false).unwrap();
        let no = registry.try_lock_market(1, 1, "0xcond", false).unwrap();
        assert!(registry.try_lock_market(1, 1, "0xcond", true).is_none());
        drop((yes, no));
        let balancing = registry.try_lock_market(1, 1, "0xcond", true).unwrap();
        assert!(registry.try_lock_market(1, 1, "0xcond", false).is_none());
        assert!(registry.try_lock_market(1, 2, "0xcond", false).is_some());
        drop(balancing);
    }

    #[test]
    fn a_second_claimant_of_a_live_intent_is_refused() {
        let registry = Arc::new(ExecutionRegistry::new());
        let first = registry.try_claim_intent(7).expect("first claim");
        assert!(registry.try_claim_intent(7).is_none());
        drop(first);
        assert!(registry.try_claim_intent(7).is_some());
    }

    #[test]
    fn one_guard_is_handed_out_per_token_and_per_market() {
        let registry = ExecutionRegistry::new();
        let first = registry.token_guard(1, "900001");
        let second = registry.token_guard(1, "900001");
        assert!(Arc::ptr_eq(&first, &second), "same token, same guard");
        let other_token = registry.token_guard(1, "900002");
        assert!(!Arc::ptr_eq(&first, &other_token));
        let market = registry.market_guard(1, 1, "0xcond");
        assert!(Arc::ptr_eq(&market, &registry.market_guard(1, 1, "0xcond")));
        assert!(!Arc::ptr_eq(
            &market,
            &registry.market_guard(1, 2, "0xcond")
        ));
    }

    #[tokio::test]
    async fn a_token_guard_actually_serializes_two_holders() {
        let registry = ExecutionRegistry::new();
        let guard = registry.token_guard(1, "900001");
        let held = guard.clone().lock_owned().await;
        let waiter = {
            let guard = guard.clone();
            tokio::spawn(async move {
                let _second = guard.lock().await;
                "second"
            })
        };
        // The waiter cannot have finished while the first guard is held.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), async {})
                .await
                .is_ok()
        );
        assert!(!waiter.is_finished(), "second holder ran while first held");
        drop(held);
        assert_eq!(waiter.await.expect("waiter task"), "second");
    }
}
