# Concurrent execution: design, protocol and review notes

Branch `codex/concurrent-execution`, based on `efa7047`. This file is the
maintenance documentation for the concurrent runner: what changed, which
invariants make it safe, and what is deliberately *not* proven yet.

Nothing here changes trading policy. Shares, size ratio, price tolerance,
maker pricing, FAK/GTD retry counts, per-market and per-direction limits,
leader allow-lists, budget ceilings and signal age are all untouched.

## What the runner is

`src/copytrading/runner.rs` holds the scheduling loop that places real
orders. `src/bin/copy_persistent.rs` keeps only the process lifecycle:
acquire the single-engine lock, verify configuration and the persisted lane
schedule, run the crash-left recovery gate, start supervised ingest and the
metadata warmers, then drive the runner and render its report.

That split exists because the loop was previously untestable -- reverting it
to the old behaviour passed every test (recorded in `docs/archive/concurrency-review-history.md`). It is
now driven directly by `tests/concurrent_execution.rs` through the same
functions production calls.

The durable ledger remains the source of executable work. In-memory wakeups
are hints: every round re-reads the ledger, so a lost notification delays
work by at most one round and never loses it.

## Ownership and serialization

`src/copytrading/registry.rs` owns three separate resources. They are not
interchangeable and none replaces another.

1. **Intent ownership.** Exactly one unit of work is in flight per intent,
   covering hot execution *and* that intent's poll/apply.
   `claim_or_resume_intent` cannot provide this: when its pending
   compare-and-set fails it falls through to reading an already
   `in_progress` row, so a second worker would resume work a live worker is
   still doing. Ownership is released only by `IntentOwner`'s `Drop`.
2. **Token serialization.** One `(account_id, token_id)` at a time,
   regardless of leader, shard or lane. Held across the venue call, because
   two orders for one token must not overlap at the venue either.
3. **Same-market protection.** `(account_id, leader_id, condition_id)`,
   taken unconditionally by every operation that can change that Leader's
   confirmed lots in that market -- BUY, SELL and poll apply alike. It is
   deliberately *not* tied to any intent's own `balance_within_market`
   snapshot: an intent planned while the flag was off (an older resting order,
   a SELL, a poll apply) would otherwise write the opposite token's lots
   without the guard, while a new balancing intent held it and was sizing from
   the same rows. The resource is the confirmed-lot group, so every writer of
   that group takes it, whatever its own policy says.

   The cost is throughput, not correctness: two intents for one Leader in one
   market serialize even on different shards. Distinct-market work is what
   `lane_count` actually buys.

Lock order is fixed and total: **ownership, then token, then market.**
Nothing acquires them out of order, so no lane can hold one guard while
waiting for a lane it is itself blocking.

The live pool has exactly one SQLite connection, so a guard is never acquired
while holding a connection, and no guard is held across a database
connection wait another lane needs. That single-connection setting is load
bearing: a test that violates the rule deadlocks rather than passes slowly.

## Scheduling

* Work is routed to the shard it was **persisted** under. An intent whose
  persisted shard is outside the active lane count is refused, never folded
  into a lane that does not own it: misrouting would let two lanes believe
  they own it.
* Within a shard, each token contributes only its queue head (lowest
  persisted id), so a later intent for a token can never overtake an earlier
  one. Between those heads the earliest deadline wins; a missing deadline
  sorts last.
  *This is one deliberate behaviour change at `lane_count = 1`*: the old
  query ordered by `(deadline, id)` across all tokens, so for a single token
  two intents could be taken out of persisted order. The specification
  requires the persisted-order rule so a later SELL cannot overtake an
  earlier related BUY.
* One executable operation per lane at a time. Because the candidate set
  holds at most one intent per shard and the shard count is the lane count,
  the bound is structural rather than a queue policed at runtime. An intent a
  lane declines stays in the ledger for a later pass; nothing is dropped.
* **The dispatcher is continuous, not a batch.** Each operation is held as a
  future; whichever finishes first is handled first, and the next dispatch
  happens on the very next iteration. A slow shard therefore holds back
  nothing: an idle lane takes its next intent as soon as it frees, and a
  signal that arrived mid-flight is picked up by an idle lane instead of
  waiting for a whole round to drain.
* The ledger is re-read only when re-reading can admit something: an idle
  lane, or a GTD lookup that has become due. With every lane busy, dispatch
  is a no-op, so draining costs one select per freed lane rather than one
  per completed intent.
* While other operations are in flight, an idle lane also waits on the same
  coalesced ingestion notification used by the idle runner. A committed-work
  hint returns through supervision, planning and ledger selection immediately;
  it does not carry an executable event or bypass any gate. The remaining
  `tick` interval is a fallback when a notification is absent or lost. The
  timer-only wakeup used without an ingest supervisor waits that interval
  rather than returning immediately. When all lanes are busy, completion and
  supervision still govern progress; a notification cannot create another lane.
* Each lane builds its own short-lived collateral cache. A cache shared by
  all workers would serve a figure the account has since moved past.
* The execution ceiling is read from the persisted `execution_schedule`. It
  is not a second configuration knob.

## Execution latency diagnostics

The monotonic timing fields are diagnostic only. They add no network request,
extra pre-submit database query, persisted timestamp or migration. They do not
change deadlines, fixed shares, original price ceilings, funding reservations,
submission recovery or serialization. Event observations remain bounded to 4096
process-local keys; duplicate WS/REST observations retain the first clock.
Dispatch/lock marks live in the executing task and cannot be consumed by another
lane with the same numeric intent id.

| Field | Measured interval |
|---|---|
| `ingest_apply` | Common normalized-trade apply entry to successful commit, including SQLite waits and local busy retries |
| `plan_wait` | First observed commit to evaluation of this account's event; includes dispatch/planner backlog and any wait for REST completeness |
| `plan` | Event evaluation through durable intent/claim commit |
| `ready_wait` | Committed intent to lane dispatch; includes scheduler selection and lane backlog, not exclusively lane contention |
| `dispatch_setup` | Lane dispatch through task scheduling and identity lookup, before serialization guards |
| `token_wait` | Account/token guard acquisition |
| `market_wait` | Same-market guard acquisition after the token guard |

`tick_wait` retains its old meaning: first observed **commit** to the start of
instrumented execution. It never included socket receive or ingestion writes.
`queue` remains the combined token/market guard interval, a subset of
`tick_wait`; do not add the two. `total` begins after the guards and measures
execution through its outcome. The new phases subdivide the pre-execution wait
(with small instrumentation/rounding gaps), while `ingest_apply` precedes it.
WS reader-to-consumer queue time remains in `WS_MESSAGE.queue_us`, and
`WS_MESSAGE.persist_us` covers that consumer's apply call; these overlap the
new ingestion measurement and must not be summed blindly.

Initial plan/ready stamps are consumed after the first measured execution; a
retry retains its own dispatch/guard timings without calling previous execution
time initial queueing.

Absent, evicted or pre-restart monotonic evidence renders `unavailable`, never
zero or a wall-clock-derived estimate. The breakdown identifies where to
investigate; a long `ready_wait` alone does not prove shard collisions, and a
long `plan` alone does not prove database lock contention. Compare the same
strategy/funding mode and distinguish first-submit RTT, cumulative submit RTT,
retries and time to an actual fill. No production latency reduction is claimed
from regression tests.

## Funding admission

Funding is the P0 gate. Three protections exist and none substitutes for the
others: account collateral and allowance (`funds.rs`), per-token sellable
quantity and lots (`execute.rs`), and rolling budgets (`persistent.rs`).

The final decision is written under `BEGIN IMMEDIATE`, and everything another
lane can change is re-derived inside that same transaction: collateral
availability, other intents' reservations, the tracked lot
behind a SELL, and the confirmed lots behind a balancing BUY. A deferred
`BEGIN` takes its read snapshot lazily, so a read-modify-write under it can
read state, lose the race and write on top of the winner.

That `BEGIN IMMEDIATE` is a real SQLx `Transaction` (`Pool::begin_with`),
not a hand-rolled `BEGIN` plus `?`, so every early return and every
cancellation rolls back and returns the connection clean.

The admission check **refuses rather than resizes.** Silently shrinking a
fixed-share or balancing order would reintroduce exactly the drift those
policies exist to prevent, so the intent is rejected and recomputed on a
later round against fresh state.

### Venue-authoritative funding (owner accepted 2026-10-16)

The owner accepts the production trust premise: strict venue balance and
allowance observations plus venue admission checks. The experimental permanent
shadow-spend/retirement model has been removed from execution.


```text
available = max(0, min(venue balance, venue allowance)
                   - other active BUY reservations)
```

The decision transaction re-reads reservations before writing its own decision.
Concurrent tasks cannot ignore another intent's still-active reservation.
Reservations retain the existing receipt lifecycle and query-first recovery;
confirmed fills update lots and actual principal plus fees update rolling
budgets atomically. They do not create another permanent collateral deduction.
A later venue snapshot may therefore fund another BUY without proving a
per-order relationship to a chain block.

Read sequences are still taken before network reads and bootstrapped against
the persisted watermark. Older local observations cannot overwrite newer ones.
This orders local requests; it does not certify venue freshness. The latest
non-zero decrease is diagnostic only and never becomes a credit pool.

### Accepted limitation and retained protections

This model cannot prove that the venue has reflected every completed fill or
external transfer. If the venue reports stale funds after a reservation is
released, another order can be admitted against that figure. This is the
explicitly accepted trust premise, not a claim that settlement visibility has
been proven. The chain-anchored proposal is archived research, not a release
prerequisite for this funding model.

Account/leader rolling budgets, fees, the fuse, token/same-market locks, GTD
queries and uncertain-attempt recovery remain active. No periodic history or
balance task is spawned to retire shadow spends. Migrations 0023–0025 are retained for compatibility.
`unproven_collateral_spends` holds legacy shadow rows and is not deducted from
funding. `account_funds_state` remains active for stored balance/allowance and
read-sequence watermarks in `@src/copytrading/funds.rs`
(`record_snapshot_and_read_collateral`). `runner_events_log` is retained, but
the current source has no reader/writer for that table. Preserve the tables
and applied migration checksums.

## GTD queries

`fetch_accepted_gtd_status` performs no write at all: it returns the intent,
attempt and order identity plus the observation. `apply_gtd_status`
re-checks the reconciliation lock, the intent status and the attempt identity
before touching anything, so a result that arrives after the intent moved on
is discarded instead of being applied to a newer attempt. A *failed*
observation for a superseded attempt is not discarded silently -- it stays
with the existing attempt-scoped reconciliation path.

Lookups run on a bounded pool separate from the hot lanes, holding a permit
only across the venue call; the apply half takes the token and the same-market
guard and is short. A resting order waiting for the venue therefore does not
occupy an execution slot.

The tick throttle is applied **before** a lookup is dispatched, never after.
A throttle applied after dispatch discards the result of a lookup that has
already run -- including a NeedsReconcile or an uncertain outcome that has to
reach the fuse. Once dispatched, a lookup's result is always handled.

## Circuit breaker and shutdown

`copytrading::gate::SupervisorGate` is the linearization point, and it is
checked in two places, not one.

**At dispatch**, so a closed gate admits no new work at all rather than
claiming an intent and reporting it as executed.

**At `mark_submitting`**, which is the last step before the venue boundary and
the only point that is still enforceable. An intent that was dispatched and
then parked on the token lock, the same-market lock or a collateral read is
past every decision the dispatcher could have made, by an unbounded time.
Both submit markers carry the gate and refuse there. That refusal is a
refusal to act *now*: nothing is submitted, no budget reservation is taken,
the attempt closes out, and the intent stays runnable. A closed gate never
rejects an order.

The gate holds two bits, not one. A realtime reconnect closes and reopens
admission on an **observed healthy link**. A latched breaker does not reopen:
"the websocket came back" is not evidence that an uncertain submission, a
needs-reconcile outcome or a broken budget state resolved itself. With one
boolean, the first successful reconnect would have silently reopened
submission after a fuse event.

Work already in flight keeps its ledger state and finishes. A request that
already crossed the network boundary is never retracted and never has its
reservation released on the strength of a local failure. A stop request ends
the loop without losing queued work. A panicked worker is surfaced as a
latch, never as a clean round.

## Testing

`tests/concurrent_execution.rs` drives production code through an in-process
synthetic venue. No test reaches a network, can place a real order, or
contains a real identifier.

* `runner_` the extracted loop, including the drain decision and a lost
  wakeup.
* `funds_` the funding races, under real lane concurrency.
* `lanes_` concurrency, same-token serialization, ownership, queueing.
* `lifecycle_` bounded queries, breaker, shutdown, panic, late results.
* `timing_` attribution and the unmeasured-wait rule.
* `recovery_` receipt replay and crash-left state.
* `load_` serial versus parallel over an identical world.
* `schedule_` the lane-schedule change gates.

Assertions build interleavings with barriers, controlled futures and
controlled clock latency rather than by hoping a short sleep is long enough.

### Regression tests for the first review

The first review returned six P1s. The table retains the non-shadow-model
regressions from that review. Funding now has a replacement test for the
owner-accepted venue model; its test-only commit fails on the preceding base.
The original review's rollback evidence is historical, not a claim about the
replacement funding test.

| Issue | Test |
|---|---|
| Funding model superseded by owner decision in `@docs/CONCURRENT_EXECUTION.md` — “Venue-authoritative funding (owner accepted 2026-10-16)” | `venue_funding_a_confirmed_buy_is_not_deducted_from_the_next_snapshot_twice` |
| P1-2 global batch barrier between rounds | `lanes_a_freed_lane_refills_while_another_shard_is_still_in_flight` |
| P1-3 GTD throttling after dispatch dropped results | `lifecycle_a_lookup_that_ran_always_reaches_the_fuse_when_it_needs_one` |
| P1-4 admission gate not consulted at the boundary | `lifecycle_a_closed_gate_stops_an_order_that_is_already_past_dispatch` |
| P1-5 same-market guard only for balancing intents | `lanes_two_orders_in_one_market_never_run_at_the_same_time` |

P1-6 (the funding transaction) is the exception. The reported failure mode --
a leaked write transaction poisoning every later reservation and fuse write
-- **could not be reproduced**: SQLx resets a SQLite connection when it
returns one to the pool, so a hand-rolled `BEGIN IMMEDIATE` left open was not
observable from outside. The transaction is a real `Transaction` now, so
rollback is explicit and covers cancellation, but
`funds_an_admission_error_inside_the_transaction_leaves_nothing_behind`
guards the ledger invariant rather than a driver bug.

## Not proven here

* **A real process kill and restart.** The crash-left tests build the state a
  kill would leave and assert the recovery contract, but they do not kill a
  real process. That remains open.
* **Production latency.** Nothing here can claim a production P95. The load
  numbers are a deterministic scheduling comparison under a simulated venue,
  and real improvement has to be observed after release.
* **Venue freshness and multi-actor collateral**, under `@docs/CONCURRENT_EXECUTION.md` — “Accepted limitation and retained protections”.
* **Rollback to an older binary.** Migration 0023 adds tables the older
  binary knows nothing about. Rolling back means deploying the previous
  binary *and* deciding what to do with the new tables; symlinking back alone
  is not a rollback. The first-phase fallback was to keep `lane_count = 1`;
  subsequent three-lane activation is recorded in `@RELEASES.md` — “Configuration only: three lanes — 2026-10-20 14:57”.

## Enabling concurrency

`execution_schedule.lane_count` is the switch. Startup already refuses to run
when the schedule changed while non-terminal work exists, so the change has
to be made while the account is drained, and the engine restarted. Lane count
cannot change mid-flight because that would strand shard assignments. The
PERF-03 account option below bounds active work separately, without resharing
existing intents; it is also read only at startup.

## PERF-03 opt-in bounded independent work

`account.max_inflight_orders` in Trading Config is an optional positive integer
(up to u32::MAX), persisted by additive migration 0035. Missing/null clears the
option and restores legacy scheduling at the next start. Apply/export/panel
preview include it; the engine reads it only at startup. It is separate from
persisted lane count and never changes existing shard identities. Enhanced
scheduling requires a shared-funding account; unenrolled accounts retain the
legacy scheduler. Configuration does not enroll or activate funding.

Enhanced dispatch counts active hot operations, not busy shard IDs. It selects
the oldest eligible ID per token, orders independent heads by deadline and skips
contended token/market guards without spawning lock waiters. Guards transfer to
the worker and remain through accounting. The same guards protect polling.
Due GTD lookup tasks retain their independent bound (`max_gtd_queries`, currently
2 in the binary); they are not charged against hot-operation capacity. A hot
operation can internally overlap metadata/book requests, so the configured
number is an operation bound, not a global HTTP semaphore. FAK fallback and
post-only replacement remain sequential within an intent.

Skipped dependency/capacity contention appears in ready_wait/tick_wait, not in
worker token_wait. No extra venue request is introduced by scheduling. Tests
use synthetic venues; live queueing benefit and venue request peaks remain
unmeasured. Deployment and activation require separate authorization.
