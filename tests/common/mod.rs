//! Synthetic venue + database harness for `tests/concurrent_execution.rs`.
//!
//! Every identifier here is synthetic (leader `0xleader`, condition `0xcond`,
//! token `900001`, account `1`). No wallet address, order hash, transaction
//! hash or real token id appears in this file, and nothing in it reaches a
//! network: the venue is an in-process fake, so a failing test can never
//! place a real order.
//!
//! This file is *only* a venue and a fixture builder. Every scheduling,
//! funding, ownership and lifecycle decision under test is made by production
//! code (`polycopy_engine::copytrading::...`), never by the harness.

#![allow(dead_code)]

use std::{
    collections::BTreeSet,
    env, process,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use polycopy_engine::{
    copytrading::{
        open_and_migrate, CopyExecution, EnvelopeFactory, OrderId, PreparedOrderEnvelope, Side,
        SizedDecision, SubmitAttemptMarker, SubmitError, VenueOrderState,
    },
    venue::fees::TakerFees,
    AccountTrade, OrderReceipt, OutcomeTokenId, StrictAccountBalanceReader, StrictCollateralError,
    StrictPositionError, StrictTokenBalanceReader, StrictTradeHistoryError,
    StrictTradeHistoryReader,
};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

// ---------------------------------------------------------------- database --

pub async fn open_temp_db(tag: &str) -> SqlitePool {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time must be after the Unix epoch")
        .as_nanos();
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!(
        "polycopy-engine-concurrency-{tag}-{}-{nonce}-{counter}.sqlite",
        process::id()
    ));
    open_and_migrate(&path)
        .await
        .expect("migrations must apply to a fresh database")
}

pub async fn seed_account_and_schedule(pool: &SqlitePool, lane_count: i64) {
    sqlx::query(
        "INSERT INTO accounts (id, label, signing_address, signature_type) \
         VALUES (1, 'primary', '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'eoa')",
    )
    .execute(pool)
    .await
    .expect("account row");
    sqlx::query(
        "INSERT INTO leader_config (id, label, enabled, activation_at) \
         VALUES (1, 'leader-one', 1, '2020-01-01T00:00:00Z')",
    )
    .execute(pool)
    .await
    .expect("leader row");
    sqlx::query(
        "INSERT INTO leader_wallet_aliases (leader_id, address, enabled) VALUES (1, '0xleader', 1)",
    )
    .execute(pool)
    .await
    .expect("alias row");
    sqlx::query(
        "INSERT INTO leader_policy \
         (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
          tick_size, max_order_notional, min_leader_trade_size) \
         VALUES (1, 315360000, 300, 100, '0.01', '100', '1')",
    )
    .execute(pool)
    .await
    .expect("policy row");
    sqlx::query(
        "INSERT INTO execution_schedule (id, shard_scheme_version, shard_algorithm, lane_count) \
         VALUES (1, 1, 'hash_mod_lane_count', ?)",
    )
    .bind(lane_count)
    .execute(pool)
    .await
    .expect("schedule row");
}

pub fn allowed_leaders() -> BTreeSet<i64> {
    BTreeSet::from([1])
}

/// Enables the venue-authoritative cash cache and adopts a fresh snapshot.
///
/// With the cache enabled, the venue snapshot minus pending spends is the
/// authority for collateral, which is what makes several independent
/// operations fundable at the same time. `baseline` is the synthetic
/// spendable amount the account starts with.
pub async fn enable_venue_cash_cache(pool: &SqlitePool, account_id: i64, baseline: &str) {
    use polycopy_engine::copytrading::venue_cash_cache;
    let amount: rust_decimal::Decimal = baseline.parse().expect("baseline decimal");
    sqlx::query(
        "UPDATE accounts SET venue_cash_cache_enabled=1, \
         venue_cash_cache_refresh_interval_ms=2000, \
         venue_cash_cache_max_age_ms=3600000 WHERE id=?",
    )
    .bind(account_id)
    .execute(pool)
    .await
    .expect("enable venue cash cache");
    let request = venue_cash_cache::issue_snapshot_request(pool, account_id)
        .await
        .expect("issue snapshot request");
    venue_cash_cache::adopt_snapshot(
        pool,
        account_id,
        &request,
        amount,
        amount,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .expect("adopt snapshot");
}

/// Inserts one canonical leader event and plans it into a copy intent.
/// Returns the intent id.
/// Seeds one intent in the engine's default synthetic market.
///
/// Prefer [`seed_intent_in_condition`] whenever a test needs two intents to be
/// able to run at the same time: execution holds the same-market lock for
/// every writer of a Leader's confirmed lots in one market, so two intents
/// sharing a condition cannot overlap even on different shards.
pub async fn seed_intent(
    pool: &SqlitePool,
    token_id: &str,
    side: Side,
    size: &str,
    price: &str,
    event_key: &str,
) -> i64 {
    seed_intent_in_condition(pool, token_id, side, size, price, event_key, "0xcond").await
}

pub async fn seed_intent_in_condition(
    pool: &SqlitePool,
    token_id: &str,
    side: Side,
    size: &str,
    price: &str,
    event_key: &str,
    condition_id: &str,
) -> i64 {
    let side = match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    };
    let now = chrono::Utc::now().to_rfc3339();
    sqlx::query(
        "INSERT INTO leader_events \
         (leader_id, canonical_event_key, condition_id, token_id, outcome_index, side, size, \
          price, occurred_at, observed_at) \
         VALUES (1, ?, ?, ?, 0, ?, ?, ?, ?, ?)",
    )
    .bind(event_key)
    .bind(condition_id)
    .bind(token_id)
    .bind(side)
    .bind(size)
    .bind(price)
    .bind(now.clone())
    .bind(now)
    .execute(pool)
    .await
    .expect("leader event row");
    polycopy_engine::copytrading::plan_next_batch(pool, 1)
        .await
        .expect("planner must accept a synthetic event");
    sqlx::query_scalar(
        "SELECT ci.id FROM copy_intents ci JOIN leader_events le ON le.id = ci.event_id \
         WHERE le.canonical_event_key = ?",
    )
    .bind(event_key)
    .fetch_one(pool)
    .await
    .expect("planned intent row")
}

/// Seeds the confirmed virtual lot a SELL is sized against.
/// Switches the leader to a fixed-share, all-or-nothing BUY policy: the
/// configured share target is placed whole or not at all. Sizing never
/// silently shrinks it, which makes it the honest way to show a refusal.
pub async fn set_fixed_share_policy(pool: &SqlitePool, shares: &str) {
    sqlx::query("UPDATE leader_policy SET max_order_shares = ? WHERE leader_id = 1")
        .bind(shares)
        .execute(pool)
        .await
        .expect("policy update");
}

/// Lets one leader queue a second same-direction order for the same market.
/// Without this the planner's market/direction backstop rejects the repeat at
/// planning time, which is correct engine behaviour but makes it impossible
/// to build a backlog for a queueing test.
pub async fn set_allow_repeated_market_direction(pool: &SqlitePool) {
    sqlx::query("UPDATE leader_policy SET allow_repeated_market_direction = 1 WHERE leader_id = 1")
        .execute(pool)
        .await
        .expect("policy update");
}

/// Adds a second enabled leader that mirrors the first one's policy.
///
/// Two leaders let a test ask what happens when two *different* leaders want
/// the same token: the token guard is keyed by the token, not by the leader,
/// so their work must still serialize.
pub async fn add_second_leader(pool: &SqlitePool) {
    sqlx::query(
        "INSERT INTO leader_config (id, label, enabled, activation_at) \
         VALUES (2, 'leader-two', 1, '2020-01-01T00:00:00Z')",
    )
    .execute(pool)
    .await
    .expect("second leader row");
    sqlx::query(
        "INSERT INTO leader_wallet_aliases (leader_id, address, enabled) VALUES (2, '0xleader-two', 1)",
    )
    .execute(pool)
    .await
    .expect("second leader alias row");
    sqlx::query(
        "INSERT INTO leader_policy \
         (leader_id, max_signal_age_seconds, decision_window_seconds, price_tolerance_bps, \
          tick_size, max_order_notional, min_leader_trade_size, allow_repeated_market_direction) \
         VALUES (2, 315360000, 300, 100, '0.01', '100', '1', 1)",
    )
    .execute(pool)
    .await
    .expect("second leader policy row");
}

/// Inserts one canonical leader event for an explicit leader and plans it.
///
/// Unlike [`seed_intent_in_condition`] this names the leader, so a test can
/// give two leaders the same token.
pub async fn seed_intent_for_leader(
    pool: &SqlitePool,
    token_id: &str,
    side: Side,
    size: &str,
    price: &str,
    event_key: &str,
    identity: (&str, i64),
) -> i64 {
    let (condition_id, leader_id) = identity;
    let side = match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    };
    let now = chrono::Utc::now().to_rfc3339();
    sqlx::query(
        "INSERT INTO leader_events \
         (leader_id, canonical_event_key, condition_id, token_id, outcome_index, side, size, \
          price, occurred_at, observed_at) \
         VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, ?)",
    )
    .bind(leader_id)
    .bind(event_key)
    .bind(condition_id)
    .bind(token_id)
    .bind(side)
    .bind(size)
    .bind(price)
    .bind(now.clone())
    .bind(now)
    .execute(pool)
    .await
    .expect("leader event row");
    polycopy_engine::copytrading::plan_next_batch(pool, 1)
        .await
        .expect("planner must accept a synthetic event");
    sqlx::query_scalar(
        "SELECT ci.id FROM copy_intents ci JOIN leader_events le ON le.id = ci.event_id \
         WHERE le.canonical_event_key = ?",
    )
    .bind(event_key)
    .fetch_one(pool)
    .await
    .expect("planned intent row")
}

/// Installs a per-token submit gate and returns it.
///
/// The gate starts closed: a submit for that token waits until the test
/// adds a permit. Unlike a delay this is deterministic, so a test can prove
/// that one submit was still open while another one ran.
pub fn gate_submits(script: &mut VenueScript, token: &str) -> Arc<tokio::sync::Semaphore> {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    script
        .submit_gates
        .lock()
        .expect("script lock")
        .insert(token.to_owned(), Arc::clone(&gate));
    gate
}

/// Turns an intent into an accepted resting post-only GTD without going near
/// a venue: the poll path is about what the engine does with an order that is
/// already on the book.
/// A complete synthetic resting GTD envelope. `load_latest_attempt`
/// deserializes it into the real `PreparedOrderEnvelope`, so every required
/// field has to be present.
pub fn resting_gtd_envelope_json(order_id: &str) -> String {
    serde_json::json!({
        "token_id": "900000",
        "side": "BUY",
        "price": "0.50",
        "size": "20",
        "buy_budget_usdc": "10",
        "buy_shares_exact": false,
        "salt": 1,
        "order_type": "GTD",
        "expires_at": "2099-01-01T00:00:00Z",
        "post_only": true,
        "expected_taker_order_id": order_id,
        "signed_order_json": "{}",
    })
    .to_string()
}

pub async fn make_maker_only_and_resting(pool: &SqlitePool, intent_id: i64) {
    sqlx::query("UPDATE leader_policy SET maker_only = 1 WHERE leader_id = 1")
        .execute(pool)
        .await
        .expect("policy update");
    // `time_in_force` on the intent only ever records FAK; the resting
    // order's GTD lives in its attempt envelope, which is what the poll
    // path reads.
    sqlx::query("UPDATE copy_intents SET status = 'in_progress' WHERE id = ?")
        .bind(intent_id)
        .execute(pool)
        .await
        .expect("intent update");
    sqlx::query(
        "INSERT INTO order_attempts (intent_id, attempt_number, envelope_json, status, requested_qty) \
         VALUES (?, 1, ?, 'accepted', '10')",
    )
    // Embed the token in the order id so the FakeVenue's poll log can
    // attribute lookups back to the token. The format matches
    // `FakeVenue::prepare`, which the live poller would also see.
    .bind(intent_id)
    .bind(resting_gtd_envelope_json(&format!(
        "synthetic-order-{token_id}",
        token_id = token_id_for(pool, intent_id).await
    )))
    .execute(pool)
    .await
    .expect("attempt row");
}

async fn token_id_for(pool: &SqlitePool, intent_id: i64) -> String {
    sqlx::query_scalar::<_, String>("SELECT token_id FROM copy_intents WHERE id = ?")
        .bind(intent_id)
        .fetch_one(pool)
        .await
        .expect("token id for intent")
}

/// Backdates a resting order's `expires_at` past the settlement margin.
///
/// A failed lookup before that margin is a retryable observation, not a
/// reconciliation case. To exercise the escalation that must reach the fuse,
/// the order has to already be past it.
pub async fn expire_resting_attempt(pool: &SqlitePool, intent_id: i64) {
    sqlx::query(
        "UPDATE order_attempts SET envelope_json = \
         json_set(envelope_json, '$.expires_at', '2020-01-01T00:00:00Z') \
         WHERE intent_id = ?",
    )
    .bind(intent_id)
    .execute(pool)
    .await
    .expect("attempt envelope update");
}

/// Turns a maker-only policy back off for leaders that should use the plain
/// marketable path.
pub async fn set_maker_only(pool: &SqlitePool, enabled: bool) {
    sqlx::query("UPDATE leader_policy SET maker_only = ? WHERE leader_id = 1")
        .bind(i64::from(enabled))
        .execute(pool)
        .await
        .expect("policy update");
}

pub async fn seed_lot(pool: &SqlitePool, token_id: &str, qty: &str) {
    sqlx::query(
        "INSERT INTO position_lots (account_id, leader_id, token_id, qty) VALUES (1, 1, ?, ?)",
    )
    .bind(token_id)
    .bind(qty)
    .execute(pool)
    .await
    .expect("lot row");
}

/// The shard the planner persisted for a token, read back from the ledger
/// rather than recomputed here: a test must not carry its own copy of the
/// sharding rule.
pub async fn shard_of(pool: &SqlitePool, token_id: &str) -> i64 {
    sqlx::query_scalar("SELECT shard_id FROM copy_intents WHERE token_id = ? ORDER BY id LIMIT 1")
        .bind(token_id)
        .fetch_one(pool)
        .await
        .expect("planned intent")
}

/// Finds `count` distinct synthetic tokens that the planner persisted into
/// `count` different shards, so a concurrency test genuinely has one lane's
/// worth of work per lane instead of a hash collision queueing everything.
pub async fn tokens_in_distinct_shards(pool: &SqlitePool, count: i64) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    let mut candidate = 900_000i64;
    while found.len() as i64 != count {
        let token = candidate.to_string();
        // One market per token: the same-market guard is held by every writer
        // of a Leader's confirmed lots in a market, so sharing a condition
        // here would serialize the lanes and this fixture would stop proving
        // what it exists to prove.
        let _ = seed_intent_in_condition(
            pool,
            &token,
            Side::Buy,
            "20",
            "0.50",
            &format!("shard-{token}"),
            &format!("0xcond-{token}"),
        )
        .await;
        let shard = shard_of(pool, &token).await;
        let mut clashes = false;
        for existing in &found {
            if shard_of(pool, existing).await == shard {
                clashes = true;
            }
        }
        if !clashes {
            found.push(token);
        }
        candidate += 1;
        assert!(
            candidate < 910_000,
            "could not find {count} distinct shards"
        );
    }
    found
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntentRow {
    pub status: String,
    pub rejection_reason: String,
    pub planned_qty: String,
    pub reserved_qty: String,
}

pub async fn intent_row(pool: &SqlitePool, intent_id: i64) -> IntentRow {
    let (status, reason, qty, reserved): (String, Option<String>, Option<String>, Option<String>) =
        sqlx::query_as(
            "SELECT status, rejection_reason, planned_qty, reserved_qty FROM copy_intents WHERE id = ?",
        )
        .bind(intent_id)
        .fetch_one(pool)
        .await
        .expect("intent row");
    IntentRow {
        status,
        rejection_reason: reason.unwrap_or_default(),
        planned_qty: qty.unwrap_or_default(),
        reserved_qty: reserved.unwrap_or_default(),
    }
}

// ------------------------------------------------------------------- venue --

/// Everything the synthetic venue is told to do. Plain data only, so a test
/// can build a fully deterministic world and replay it.
pub struct VenueScript {
    pub balance: Mutex<Decimal>,
    pub allowance: Decimal,
    pub position: Decimal,
    pub submit_delay: Duration,
    /// Fired inside `enter_submit`, before the submit hits its barrier or
    /// sleep. A test that races new signals against a slow submit needs a
    /// reliable "the slow submit is now in flight" signal -- otherwise a
    /// `time::sleep` masquerades as one and the test passes for the wrong
    /// reason whenever the slow submit has not yet started.
    pub submit_started_notify: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// Per-token submit latency, taking precedence over `submit_delay`. A
    /// test needs one shard to be genuinely slow and another genuinely fast;
    /// a single global delay cannot express that, and without it "did the
    /// other lane finish first" is not observable.
    pub submit_delays: Mutex<std::collections::HashMap<String, Duration>>,
    /// Per-token submit gates.
    ///
    /// A submit for a token that has a gate waits for a permit from that
    /// gate's semaphore, and the permit is only added when the test releases
    /// it. Unlike a delay this is deterministic: the submit is provably
    /// still open, and the test decides -- not a timer -- when it closes.
    ///
    /// A semaphore is used rather than a notifier because a notifier can
    /// lose a notification that arrives before the waiter registers, which
    /// would make "release the gate" a race. Permits are counted, so the
    /// release cannot be missed.
    pub submit_gates: Mutex<std::collections::HashMap<String, Arc<tokio::sync::Semaphore>>>,
    /// Venue order-lookup latency, used to make a slow poll observable.
    pub lookup_delay: Duration,
    /// When set, the strict collateral read parks on this notifier until the
    /// test releases it. Unlike `balance_barrier` it needs no known number of
    /// participants, which is what lets a test close the admission gate while
    /// an order is provably parked *before* the venue boundary.
    pub balance_release: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// When set, every submit waits on this barrier before completing. With
    /// N parties it cannot be satisfied unless N submits are genuinely in
    /// flight at once, which is what the lane test needs to prove.
    pub submit_barrier: Mutex<Option<Arc<tokio::sync::Barrier>>>,
    /// Waited on inside the strict collateral read. This is the barrier a
    /// funding race needs: it forces N lanes to have read the *same* balance
    /// before any of them admits, which is exactly the window a
    /// read-outside-the-transaction design loses.
    pub balance_barrier: Mutex<Option<Arc<tokio::sync::Barrier>>>,
    /// When set, `submit_inner` parks on this notifier instead of returning
    /// a receipt. The runner therefore observes a permanently in-flight
    /// submit, which is what the bounded-finalization test needs to prove.
    pub submit_park: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// Per-token canned responses for the strict trade-history query. Each
    /// entry holds the trades to return when the orchestrator asks about
    /// that token within the recovery window; missing tokens yield the
    /// empty list, the strict reader's honest "no evidence" answer.
    pub trades_by_token: Mutex<std::collections::HashMap<OutcomeTokenId, Vec<AccountTrade>>>,
    /// When set, every `trades_for_token_between` call observes this error
    /// once and is then cleared, so a single failing query can be scripted
    /// without poisoning the next read.
    pub trade_query_error: Mutex<Option<String>>,
    /// When set for a token, every history query for *that* token fails with
    /// this detail and the failure is never cleared. The global
    /// `trade_query_error` cannot express "one permanently broken candidate
    /// among healthy ones": it poisons whichever token is asked about
    /// first, so a test cannot prove that the batch still reaches the
    /// candidates behind it.
    pub trade_query_error_by_token: Mutex<std::collections::HashMap<OutcomeTokenId, String>>,
    /// The tokens whose history was queried, in call order. A batch that
    /// always visits the same head can never rotate past a poisoned or
    /// parked candidate, and that is only observable from the order of the
    /// queries themselves.
    pub history_call_order: Mutex<Vec<OutcomeTokenId>>,
    /// When set, the strict trade-history query parks on this notifier
    /// instead of returning. A test that wants to prove "the runner
    /// never blocks on a stuck history lookup" parks every query here
    /// and asserts the runner keeps dispatching and the deadline still
    /// fires.
    pub history_park: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// Atomic counter for how many times `trades_for_token_between` has
    /// been called. A retry-after-Filled test sets the canned response
    /// after the first call so a later periodic reconciliation pass
    /// observes fresh evidence.
    pub history_call_count: std::sync::atomic::AtomicUsize,
    /// When set, `submit_exact_envelope` returns this transport failure once.
    pub submit_error: Mutex<Option<String>>,
    pub submit_delayed_once: Mutex<bool>,
    pub resting_status: String,
    pub resting_matched: Mutex<Decimal>,
    pub order_lookup_error: Mutex<Option<String>>,
    /// Per-token strict position-query failure, for token-scoped fault
    /// injection (sizing fails for one token while others stay healthy).
    pub strict_position_error_by_token: Mutex<std::collections::HashMap<String, String>>,
    /// Global strict collateral balance failure, for account-level fault
    /// injection: no token can be sized safely, so the account fuse opens.
    pub strict_collateral_error: Mutex<Option<String>>,
    /// The market's real tick, served from the warmed cache. A SELL and a
    /// ratio FAK BUY are both priced on it, and neither may reach the venue
    /// on a missing tick.
    pub market_tick: Decimal,
}

impl VenueScript {
    pub fn new(balance: &str) -> Self {
        Self {
            balance: Mutex::new(dec(balance)),
            allowance: dec("1000000"),
            position: dec("0"),
            submit_delay: Duration::ZERO,
            submit_delays: Mutex::new(std::collections::HashMap::new()),
            submit_gates: Mutex::new(std::collections::HashMap::new()),
            submit_started_notify: Mutex::new(None),
            lookup_delay: Duration::ZERO,
            balance_release: Mutex::new(None),
            submit_barrier: Mutex::new(None),
            balance_barrier: Mutex::new(None),
            submit_park: Mutex::new(None),
            trades_by_token: Mutex::new(std::collections::HashMap::new()),
            trade_query_error: Mutex::new(None),
            trade_query_error_by_token: Mutex::new(std::collections::HashMap::new()),
            history_call_order: Mutex::new(Vec::new()),
            history_park: Mutex::new(None),
            history_call_count: std::sync::atomic::AtomicUsize::new(0),
            submit_error: Mutex::new(None),
            submit_delayed_once: Mutex::new(false),
            resting_status: "LIVE".to_owned(),
            resting_matched: Mutex::new(Decimal::ZERO),
            order_lookup_error: Mutex::new(None),
            strict_position_error_by_token: Mutex::new(std::collections::HashMap::new()),
            strict_collateral_error: Mutex::new(None),
            market_tick: dec("0.01"),
        }
    }
}

/// Records every venue call so a test can assert what actually crossed the
/// network boundary, how often, and how many were simultaneously open.
#[derive(Default)]
pub struct VenueLog {
    pub submits: Mutex<Vec<String>>,
    pub submit_arrivals: AtomicUsize,
    pub strict_balance_reads: AtomicUsize,
    pub live_submits: AtomicUsize,
    pub max_live_submits: AtomicUsize,
    pub order_lookups: AtomicUsize,
    pub concurrent_lookups: AtomicUsize,
    pub max_concurrent_lookups: AtomicUsize,
    /// `(token_id, submitted_at, replied_at)` per submit. Wall-clock overlap
    /// between two windows is what distinguishes "two lanes ran at once"
    /// from "two lanes ran one after another", which a counter cannot tell.
    pub submit_windows: Mutex<Vec<(String, Instant, Instant)>>,
    /// `(token_id, arrived_at)` per submit, recorded the moment the request
    /// reached the venue and *before* the venue answers.
    ///
    /// `submit_windows` can only describe a submit that already got its
    /// answer, so it cannot say when a held submit reached the venue. This
    /// list can: it is the arrival side of the same window.
    pub submit_arrival_times: Mutex<Vec<(String, Instant)>>,
    /// Order-lookup counts keyed by token. A fairness test asserts every
    /// resting intent was queried at least once, not just the first N in
    /// insertion order.
    pub order_lookups_by_token: Mutex<std::collections::HashMap<String, usize>>,
    /// Total number of strict trade-history queries the venue has served.
    /// Used by retry tests that want to confirm a periodic reconciliation
    /// pass issued a second query after the Filled event had already
    /// completed.
    pub history_calls: AtomicUsize,
}

impl VenueLog {
    pub fn submit_count(&self) -> usize {
        self.submits.lock().expect("log lock").len()
    }

    /// Current in-flight submit count, taken directly from the atomic that
    /// `enter_submit`/`leave_release` touch. Tests use it to know when a spawn
    /// has provably crossed the boundary rather than racing the dispatch.
    pub fn live_submits(&self) -> usize {
        self.live_submits.load(Ordering::SeqCst)
    }

    pub fn submit_tokens(&self) -> Vec<String> {
        self.submits.lock().expect("log lock").clone()
    }

    /// The number of lookups a specific token has had.
    pub fn lookups_for(&self, token: &str) -> usize {
        self.order_lookups_by_token
            .lock()
            .expect("log lock")
            .get(token)
            .copied()
            .unwrap_or(0)
    }

    /// True when every submit of `early` had replied before the first submit
    /// of `late` did. Strictly stronger than overlap: a scheduler that waits
    /// for a whole batch before starting the next one cannot satisfy it.
    pub fn replied_before(&self, early: &str, late: &str) -> bool {
        let windows = self.submit_windows.lock().expect("log lock");
        let last_early = windows.iter().filter(|w| w.0 == early).map(|w| w.2).max();
        let first_late = windows.iter().filter(|w| w.0 == late).map(|w| w.2).min();
        match (last_early, first_late) {
            (Some(last_early), Some(first_late)) => last_early < first_late,
            _ => false,
        }
    }

    /// True when some submit started before `token` had replied. Uses
    /// `submitted_at < replied_at` strictly, so two submits that merely
    /// interleave at the same instant do not count as concurrent.
    pub fn overlapped_a_slow_submit(&self, token: &str) -> bool {
        let windows = self.submit_windows.lock().expect("log lock");
        let Some((_, _, slow_replied_at)) = windows.iter().find(|w| w.0 == token) else {
            return false;
        };
        windows
            .iter()
            .any(|w| w.1 < *slow_replied_at && w.0 != token)
    }
}

pub struct FakeVenue {
    pub script: VenueScript,
    pub log: Arc<VenueLog>,
}

impl FakeVenue {
    pub fn script(&self) -> &VenueScript {
        &self.script
    }

    pub fn new(script: VenueScript) -> (Arc<Self>, Arc<VenueLog>) {
        let log = Arc::new(VenueLog::default());
        let venue = Arc::new(Self {
            script,
            log: log.clone(),
        });
        (venue, log)
    }

    fn enter_submit(&self) {
        let live = self.log.live_submits.fetch_add(1, Ordering::SeqCst) + 1;
        self.log.max_live_submits.fetch_max(live, Ordering::SeqCst);
        self.log.submit_arrivals.fetch_add(1, Ordering::SeqCst);
        let notify = {
            self.script
                .submit_started_notify
                .lock()
                .expect("script lock")
                .clone()
        };
        if let Some(notify) = notify {
            notify.notify_one();
        }
    }
}

pub fn dec(value: &str) -> Decimal {
    value
        .parse()
        .unwrap_or_else(|_| panic!("{value} must be a decimal literal"))
}

#[async_trait]
impl StrictTokenBalanceReader for FakeVenue {
    async fn position_for_token_strict(
        &self,
        token_id: &OutcomeTokenId,
    ) -> Result<Decimal, StrictPositionError> {
        let error = self
            .script
            .strict_position_error_by_token
            .lock()
            .expect("script lock")
            .get(&token_id.to_string())
            .cloned();
        if let Some(detail) = error {
            return Err(StrictPositionError::Query {
                token_id: token_id.clone(),
                source: polymarket_client_sdk_v2::error::Error::validation(detail),
            });
        }
        Ok(self.script.position)
    }
}

#[async_trait]
impl StrictAccountBalanceReader for FakeVenue {
    fn cached_market_tick(&self, _token_id: &str) -> Option<Decimal> {
        Some(self.script.market_tick)
    }

    async fn collateral_balance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        self.log.strict_balance_reads.fetch_add(1, Ordering::SeqCst);
        if let Some(detail) = self
            .script
            .strict_collateral_error
            .lock()
            .expect("script lock")
            .clone()
        {
            return Err(StrictCollateralError::Query {
                source: polymarket_client_sdk_v2::error::Error::validation(detail),
            });
        }
        let barrier = {
            self.script
                .balance_barrier
                .lock()
                .expect("script lock")
                .clone()
        };
        if let Some(barrier) = barrier {
            barrier.wait().await;
        }
        let release = {
            self.script
                .balance_release
                .lock()
                .expect("script lock")
                .clone()
        };
        if let Some(release) = release {
            release.notified().await;
        }
        let balance = *self.script.balance.lock().expect("script lock");
        eprintln!("FakeVenue::collateral_balance_strict -> {}", balance);
        Ok(balance)
    }

    async fn collateral_allowance_strict(&self) -> Result<Decimal, StrictCollateralError> {
        Ok(self.script.allowance)
    }

    async fn taker_fees(&self, _token_id: &str) -> Result<TakerFees, String> {
        Ok(TakerFees {
            rate: Decimal::ZERO,
            exponent: 0,
        })
    }
}

#[async_trait]
impl StrictTradeHistoryReader for FakeVenue {
    async fn trades_for_token_between(
        &self,
        token_id: &OutcomeTokenId,
        after: chrono::DateTime<chrono::Utc>,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<AccountTrade>, StrictTradeHistoryError> {
        self.log
            .history_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.script
            .history_call_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.script
            .history_call_order
            .lock()
            .expect("script lock")
            .push(token_id.clone());
        let park = {
            self.script
                .history_park
                .lock()
                .expect("script lock")
                .clone()
        };
        if let Some(park) = park {
            park.notified().await;
        }
        let token_error = self
            .script
            .trade_query_error_by_token
            .lock()
            .expect("script lock")
            .get(token_id)
            .cloned();
        let query_error = token_error.or_else(|| {
            self.script
                .trade_query_error
                .lock()
                .expect("script lock")
                .clone()
        });
        if let Some(detail) = query_error {
            return Err(StrictTradeHistoryError::Query {
                token_id: token_id.clone(),
                source: polymarket_client_sdk_v2::error::Error::validation(detail),
            });
        }
        let canned = self
            .script
            .trades_by_token
            .lock()
            .expect("script lock")
            .get(token_id)
            .cloned();
        // A real venue only returns trades whose match_time is inside
        // the requested window. Mirror that so a too-narrow caller
        // window (e.g. a "now - 1h" fallback) actually drops a row.
        Ok(canned
            .unwrap_or_default()
            .into_iter()
            .filter(|trade| trade.match_time > after && trade.match_time <= before)
            .collect())
    }
}

impl CopyExecution for FakeVenue {
    async fn position_for_token_strict(&self, _token_id: &str) -> Result<Decimal, String> {
        Ok(self.script.position)
    }

    async fn order_for_receipt(&self, order_id: &OrderId) -> Result<VenueOrderState, String> {
        let live = self.log.concurrent_lookups.fetch_add(1, Ordering::SeqCst) + 1;
        self.log
            .max_concurrent_lookups
            .fetch_max(live, Ordering::SeqCst);
        self.log.order_lookups.fetch_add(1, Ordering::SeqCst);
        let outcome = match self
            .script
            .order_lookup_error
            .lock()
            .expect("script lock")
            .take()
        {
            Some(detail) => Err(detail),
            None => Ok(VenueOrderState {
                gtd_settlement: polycopy_engine::venue::types::GtdSettlement::Confirmed,
                order_id: order_id.clone(),
                status: self.script.resting_status.clone(),
                size_matched: *self.script.resting_matched.lock().expect("script lock"),
            }),
        };
        // The order id has the form `synthetic-order-<token>`; key the
        // per-token counter by the trailing token so a test can ask
        // `lookups_for(<token>)`.
        let token = order_id
            .0
            .rsplit_once('-')
            .map(|(_, t)| t.to_owned())
            .unwrap_or(order_id.0.clone());
        self.log
            .order_lookups_by_token
            .lock()
            .expect("log lock")
            .entry(token)
            .and_modify(|c| *c += 1)
            .or_insert(1);
        self.log.concurrent_lookups.fetch_sub(1, Ordering::SeqCst);
        outcome
    }

    async fn query_delayed_fak(
        &self,
        _: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        tokio::time::sleep(self.script.lookup_delay).await;
        Ok(None)
    }

    async fn query_prepared_envelope(
        &self,
        _envelope: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>, String> {
        Ok(None)
    }

    async fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        self.enter_submit();
        let submitted_at = Instant::now();
        self.log
            .submit_arrival_times
            .lock()
            .expect("log lock")
            .push((envelope.token_id.clone(), submitted_at));
        let outcome = self.submit_inner(envelope).await;
        let replied_at = Instant::now();
        self.log.submit_windows.lock().expect("log lock").push((
            envelope.token_id.clone(),
            submitted_at,
            replied_at,
        ));
        self.log.live_submits.fetch_sub(1, Ordering::SeqCst);
        outcome
    }
}

impl FakeVenue {
    async fn submit_inner(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt, SubmitError> {
        // Bind before awaiting: a `std::sync::MutexGuard` held across an await
        // point would make this future non-Send, and the runner spawns it.
        let barrier = {
            self.script
                .submit_barrier
                .lock()
                .expect("script lock")
                .clone()
        };
        if let Some(barrier) = barrier {
            barrier.wait().await;
        }
        let park = { self.script.submit_park.lock().expect("script lock").clone() };
        if let Some(park) = park {
            park.notified().await;
            // The parked submit must look like a permanently in-flight call,
            // not a slow one. After release it still has to complete with a
            // receipt so the spawned task can resolve with whatever state the
            // orchestrator expects from a real network round-trip.
            let token_delay = {
                self.script
                    .submit_delays
                    .lock()
                    .expect("script lock")
                    .get(&envelope.token_id)
                    .copied()
                    .unwrap_or(self.script.submit_delay)
            };
            if !token_delay.is_zero() {
                tokio::time::sleep(token_delay).await;
            }
        }
        let gate = {
            self.script
                .submit_gates
                .lock()
                .expect("script lock")
                .get(&envelope.token_id)
                .cloned()
        };
        if let Some(gate) = gate {
            // `acquire_owned` keeps the future `Send`, which the runner's
            // spawned task needs.
            let permit = gate.acquire_owned().await.expect("submit gate");
            permit.forget();
        }
        let token_delay = {
            self.script
                .submit_delays
                .lock()
                .expect("script lock")
                .get(&envelope.token_id)
                .copied()
                .unwrap_or(self.script.submit_delay)
        };
        if !token_delay.is_zero() {
            tokio::time::sleep(token_delay).await;
        }
        if std::mem::take(&mut *self.script.submit_delayed_once.lock().expect("script lock")) {
            self.log
                .submits
                .lock()
                .expect("log lock")
                .push(envelope.token_id.clone());
            return Err(SubmitError::Delayed("accepted pending".into()));
        }
        let injected = { self.script.submit_error.lock().expect("script lock").take() };
        if let Some(detail) = injected {
            return Err(SubmitError::Transport(detail));
        }
        self.log
            .submits
            .lock()
            .expect("log lock")
            .push(envelope.token_id.clone());
        // A FAK receipt is built from the venue's actual matched shares in the
        // order's own unit: USDC budget for a BUY, shares for a SELL. A
        // `OrderReceipt::new` built from the request size would be missing the
        // executed principal that finalization needs.
        let size = dec(&envelope.size);
        let price = dec(&envelope.price);
        let receipt = if envelope.side == "BUY" {
            let budget = envelope
                .buy_budget_usdc
                .as_deref()
                .map(dec)
                .unwrap_or(size * price);
            // A BUY receipt carries the USDC actually spent, which is what
            // finalization turns into a lot and a budget reservation.
            OrderReceipt::from_fak_buy_budget(budget, budget, size)
                .and_then(|receipt| receipt.with_executed_principal(size * price))
        } else {
            OrderReceipt::from_fak_sell_shares(size, size, size)
        };
        receipt.map_err(|error| SubmitError::Local(error.to_string()))
    }
}

impl EnvelopeFactory for FakeVenue {
    async fn prepare(&self, decision: &SizedDecision) -> Result<PreparedOrderEnvelope, String> {
        Ok(PreparedOrderEnvelope {
            token_id: decision.token_id.clone(),
            side: match decision.side {
                Side::Buy => "BUY".to_owned(),
                Side::Sell => "SELL".to_owned(),
            },
            price: decision.limit_price.to_string(),
            size: decision.qty.to_string(),
            buy_budget_usdc: decision.buy_budget.map(|b| b.to_string()),
            buy_shares_exact: decision.buy_shares_exact,
            salt: 1,
            order_type: "FAK".to_owned(),
            expires_at: None,
            post_only: false,
            expected_taker_order_id: format!("synthetic-order-{}", decision.token_id),
            signed_order_json: "{}".to_owned(),
        })
    }
}

/// Records how many intents reached the submit gate, so a test can assert the
/// runner really submitted rather than short-circuiting on a refusal.
pub struct RecordingMarker {
    pub reached: Arc<AtomicUsize>,
}

impl SubmitAttemptMarker for RecordingMarker {
    fn mark_submitting<'a>(
        &'a self,
        _pool: &'a SqlitePool,
        _intent_id: i64,
        _attempt_id: i64,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<(), polycopy_engine::copytrading::OrchestrateError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.reached.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}
