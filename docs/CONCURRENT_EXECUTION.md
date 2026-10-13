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
to the old behaviour passed every test (recorded in `docs/STATUS.md`). It is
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
* An idle lane also races a `tick`-paced re-read against the next completion.
  That is what lets work queued while every other lane was busy reach an idle
  lane without waiting for the slow one. The pacing is what stops a wakeup
  that finds nothing from turning the loop into a spin.
* Each lane builds its own short-lived collateral cache. A cache shared by
  all workers would serve a figure the account has since moved past.
* The execution ceiling is read from the persisted `execution_schedule`. It
  is not a second configuration knob.

## Funding admission

Funding is the P0 gate. Three protections exist and none substitutes for the
others: account collateral and allowance (`funds.rs`), per-token sellable
quantity and lots (`execute.rs`), and rolling budgets (`persistent.rs`).

The final decision is written under `BEGIN IMMEDIATE`, and everything another
lane can change is re-derived inside that same transaction: collateral
availability, other intents' reservations, unproven spend, the tracked lot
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

### The balance snapshot protocol

Moving reservation arithmetic into a transaction is necessary but not
sufficient. If intent A fills and releases its reservation while B is still
reading the balance, B can commit against money already spent.

No local signal can detect that. A quiet local epoch proves nothing changed
locally; a repeated read of the same number proves nothing about the venue.
Neither is evidence of absorption, and neither is used.

A decrease may only retire spend that was **already outstanding when the
decrease was observed**. Whatever cannot be attributed at that moment is
dropped and recorded in `account_funds_state.unattributed_decrease_usdc` for
operators. It is never banked: carrying an unattributed decrease forward and
spending it against a later fill turns a stale venue reading into an
over-commitment, because a balance that fell for some other reason bankrolls
the next order and a venue still reporting the old figure never contradicts
it.

Concurrent reads can also arrive out of order, so every read carries a
monotonic local sequence taken *before* it is issued. A read older than the
last applied one is refused outright: it neither updates the baseline nor
retires spend, and availability falls back to the newest stored snapshot.

So a completed spend is recorded as an **unproven collateral spend** and
stays held until a later venue read is *observed to fall* by at least that
amount:

```text
available = min(observed balance, observed allowance)
         - reservations held by other in-flight intents
         - unproven spends not yet observed as absorbed
```

Every term is either read from the venue or an upper bound on money that may
already be gone, so `available` can lag reality but never lead it.

Details that matter:

* **Retirement is partial and FIFO.** A decrease that covers half a spend
  retires half of it. Retiring a whole row with a partial decrease would
  release funds the venue was never shown to take.
* **Unused decrease carries forward.** A balance drop observed before the
  spend it will eventually cover must still be available to absorb it.
* **A rise is never evidence.** Deposits and other upward moves retire
  nothing.
* **Recording is idempotent per order attempt**, so replaying a receipt
  cannot double-count.
* **It is written in the same transaction that finalizes the receipt.**
  Recording it separately opens a window where the reservation is free and
  the venue money is gone.
* **It only stands in for a reservation that was actually held.** An intent
  that held nothing must not gain a hold no future snapshot could retire,
  which would make the account permanently less spendable while protecting
  nothing.
* **Actual size, not planned size.** A real fill larger than planned is
  booked at its real size and is never refused to protect a plan; the
  surplus simply stays held until the venue shows the decrease. A maker fill
  with no principal in its receipt is charged at its signed limit price,
  which over-states rather than under-states.
* **Restart-safe.** Both tables are durable, so a restart cannot lose the
  hold.
* **Cost when the venue lags.** If the venue never shows the decrease, the
  funds stay held and admission is refused. That is the correct answer when
  the engine cannot prove the money came back, and it is the one behaviour
  an owner should watch after any venue change.

### Known residual risk

Retirement credits an observed decrease to the oldest unproven spends. That
is exact when this engine is the only actor on the account, which the process
lock and the single-account configuration enforce. If the owner ever lets
another process move this account's collateral, an external movement could be
credited against this engine's spend. A per-attempt venue confirmation
endpoint would remove the assumption; today it is an owner-level constraint,
not a code-level guarantee.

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

The first review returned six P1s. Each has a test named for the issue it
guards, and five of the six were confirmed to **fail with their fix
reverted**, so they are known to discriminate:

| Issue | Test |
|---|---|
| P1-1 an unattributed balance decrease became spending power | `funds_an_unattributed_balance_drop_never_becomes_spending_power_later` |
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
* **Multi-actor collateral**, as described under known residual risk.
* **Rollback to an older binary.** Migration 0023 adds tables the older
  binary knows nothing about. Rolling back means deploying the previous
  binary *and* deciding what to do with the new tables; symlinking back alone
  is not a rollback. Enabling concurrency is the decision under review, and
  the safe position is to keep `lane_count = 1` until an owner approves it.

## Enabling concurrency

`execution_schedule.lane_count` is the switch. Startup already refuses to run
when the schedule changed while non-terminal work exists, so the change has
to be made while the account is drained, and the engine restarted. There is
no runtime knob: changing the lane count mid-flight would strand the
shard assignment of in-flight intents.