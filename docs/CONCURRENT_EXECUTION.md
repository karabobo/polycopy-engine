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
   taken by every operation that can change the confirmed lots a
   `balance_within_market` decision reads -- BUY, SELL and poll apply alike
   -- not only by the BUY whose policy turned the flag on.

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
* One executable operation per lane per round. Because the candidate set
  holds at most one intent per shard and the shard count is the lane count,
  the bound is structural rather than a queue policed at runtime. An intent a
  lane declines stays in the ledger for a later round; nothing is dropped.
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
only across the venue call; the apply half takes the token (and, when the
policy needs it, the same-market) guard and is short. A resting order waiting
for the venue therefore does not occupy an execution slot.

## Circuit breaker and shutdown

`SupervisorGate` is the linearization point. Closing admission refuses at
dispatch, so a closed gate admits no new work at all rather than claiming an
intent and reporting it as executed. Work already in flight keeps its ledger
state and finishes; work not yet admitted stays queued. A request that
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