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

   PERF-11 makes it a read/write guard: only a `balance_within_market` BUY
   reads both tokens' lots, so only it takes the guard exclusively. Every
   other writer (BUY, SELL, poll apply, feedback accounting) takes it shared;
   writers of different tokens touch disjoint lots and writers of one token
   are already serialized by the token guard. The balancing decision is
   re-derived inside the admission transaction. See
   `@docs/NEX_PARALLELISM.md` — “放宽的限制”.

   Sizing and that recheck share one lot query. It finds the market through
   the intent's own row (`copy_intents.id`, then that row's `event_id`).
   Intent ids and leader event ids are separate sequences and may differ, so
   neither can stand in for the other. Until 2026-12-22 the query matched the
   intent id against `event_id`; when the two differed it missed the sibling
   lot or read another market's (EXEC-38).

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
* 派发器在有空闲执行容量或到期 GTD 查询时读取可运行意图；规划有独立的唤醒与兜底时钟。
  通道全部占用时仍可将新信号规划成持久化意图，执行容量与代币／市场锁不变。
* 摄取提示在入库后触发，合并重复提示；提示不携带可执行工作。持续循环先派发已就绪的
  执行任务，再推进一个规划切片，随后派发新增意图及到期 GTD 查询。
  网络请求在独立执行任务中等待，规划无需等待其响应。完成结果优先于下一次积压唤醒处理。
* 规划积压持续推进；没有积压或提示时，按 `tick` 兜底扫描。通知丢失不会丢失持久化工作。
* 实时回报应用提交后也唤醒派发器；后台补查与轮询共用查询容量。后继订单依赖与现金缓存并发见 `@docs/EXECUTION_FEEDBACK.md` — “派发与并发（阶段 E）”。
* Each lane builds its own short-lived collateral cache. A cache shared by
  all workers would serve a figure the account has since moved past.
* The execution ceiling is read from the persisted `execution_schedule`. It
  is not a second configuration knob.

### 规划与派发解耦（PERF-08）

持续 runner 使用一个有序规划器，每个切片最多处理 16 个事件，时间预算为 10ms。
预算在事件之间检查：至少推进一个事件，意图、队列消费和游标更新仍在原事务中完成。
这是软预算，数据库等待或单个事件处理可以超过 10ms；不会为满足预算中断事务。
公开的 `plan_next_batch` / `plan_next_batch_with_limit` 和确定性 `run_round` 保留原有批处理语义。

切片多取一个候选事件判断积压，同时覆盖游标之后的新事件和游标之前重新入队的事件。
有剩余候选时让出执行权后继续规划，不依赖新的通知，也不要求前一批产生成功订单。
重启后重新读取持久化队列与游标，不依赖内存中的积压标记。

已有可运行意图先获得执行机会，不再等待最多 200 个新事件全部规划。
每个代币仍按持久化意图顺序执行，各代币已规划队首之间仍按原截止时间规则选择；
新的规划时机会改变哪些意图已进入候选集，以及哪些信号能赶上原有效期。
这不是吞吐上限的提升：同一代币／市场持续过载仍会排队，订单数量、定量和有效期规则不变。

规划切片之间重新检查监督状态。暂停、来源不可用或资金准入关闭时不继续新规划。
GTD 查询在本轮规划之后启动，随后进入完成等待，保留单连接数据库下的查询／监督进度。
规划错误先关闭准入，按现有停止期限处理在途结果，再返回原错误；未完成的规划工作留在账本。
数据库忙时沿用有界重试并推迟后续规划尝试，避免积压标记触发空转。

新增匿名日志 `scheduler_timing`：

| stage | 字段与口径 |
| --- | --- |
| `planning` | `elapsed_us` 为本次规划调用及重试耗时；`processed` 为本次成功返回的处理数，`has_more` 为是否仍有候选；空批次不输出 |
| `dispatch_scan` | `elapsed_us` 为读取并筛选可运行意图的耗时，另含执行与查询候选数；无候选时不输出 |

这些计时帮助区分批次处理和选择开销，不能与包含它们的 `plan_wait`、`ready_wait` 或
`tick_wait` 直接相加。规划调用若部分提交后遇到数据库忙并重试，成功返回的计数只覆盖最后一次尝试。

回归入口：`@tests/concurrent_execution/planning.rs` 验证满通道规划、丢失／合并通知、
拒绝事件积压、已有任务优先、暂停恢复以及规划错误时在途回执处理；
`@src/copytrading/plan.rs` 的 `planning_slice_*` 测试验证事务边界时间预算与旧事件队列顺序。
本地离线验证不代表实盘延迟已改善，部署与观测结果分别记录于 `@RELEASES.md` — “Production releases”
和 `@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “分段计时与观测部署（PERF-07）”。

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
zero or a wall-clock-derived estimate. Compare the same strategy/funding mode and separate scheduling waits, planning,
first-submit RTT, cumulative submit RTT, retries and time to a fill.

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

### 并发资金耗尽的局部拒绝（TEST-02）

BUY 定量可能在另一笔订单预留完现金后读到零可用资金，也可能在预算按分向下
取整后得到零数量。这是当前订单无法定量，应拒绝该意图；不代表余额漂移，
不创建对账事项或触发账户熔断。已完成预留的并发订单继续走原有提交校验。
余额查询失败、SELL 的真实持仓差异和不确定提交仍按各自对账路径处理。

`tests/bounded_inflight.rs` 的 A05 曾因这个分类错误偶发返回零次提交：
第二笔先读到零余额并触发熔断，第一笔尚未越过提交边界；若两笔都先读到
足够余额，后续事务内预留校验会正常拒绝竞争失败的一笔，因此重复运行未必复现。
`@tests/bounded_inflight/funding_exhaustion.rs` 使用生产定量函数先完成第一笔预留，
在信封准备阶段用信号量固定交错顺序，复现相同的 `Blocked` 和零提交结果。
回归覆盖已获资金的订单完成、另一笔拒绝、无对账或熔断、实际扣款与剩余保留
不超出单份预留，以及交易所余额路径中的零余额／不足一分余额。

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

If the venue reports stale funds after a reservation is released, another order
can be admitted against that figure. This mode uses the venue balance and funds
checks; the chain-anchored alternative is archived research.

Account/leader rolling budgets, fees, the fuse, token/same-market locks, GTD
queries and uncertain-attempt recovery remain active. No periodic history or
balance task is spawned to retire shadow spends. Migrations 0023–0025 are retained for compatibility.
`unproven_collateral_spends` holds legacy shadow rows and is not deducted from
funding. `account_funds_state` remains active for stored balance/allowance and
read-sequence watermarks in `@src/copytrading/funds.rs`
(`record_snapshot_and_read_collateral`). `runner_events_log`, `market_order_locks`
and `intent_wait_observations` had no current reader/writer; migration 0051
drops them. Preserve applied migration checksums.

## 用户回报后台补查（EXEC-09 C）

常驻引擎的认证用户 WS 将回报写入收件箱，独立补查任务复用 runner 的意图所有权及 token/market 锁。先查网络、归还查询许可，再加锁应用现有结算事务；收件箱投影不等待网络查询。补查与 GTD／延迟 FAK 轮询各有独立的查询许可（各 4 个，PERF-11），互不挤占；热执行容量、同 token 提交串行规则和资金模式不受影响。worker 的已确认记账不等待 token／市场锁：锁被占时跳过该意图，下一轮（≤250 ms）补记，记账提交后唤醒派发器。

C 不解除后继任务依赖；D 将市场名额冲突区分为未决等待与确认成交拒绝，规则见 `@docs/EXECUTION_FEEDBACK.md` — “D：零成交续接与市场名额等待”。重连、迟到消息和终态比较细节见 `@docs/EXECUTION_FEEDBACK.md` — “连接与补查”；后续统一容量和派发工作见 `@specs/REFACTOR_LATEST.md` — “实施路径”。

## GTD queries

`fetch_accepted_gtd_status` performs no write at all: it returns the intent,
attempt and order identity plus the observation. `apply_gtd_status`
re-checks the reconciliation lock, the intent status and the attempt identity
before touching anything, so a result that arrives after the intent moved on
is discarded instead of being applied to a newer attempt. A *failed*
observation for a superseded attempt is not discarded silently -- it stays
with the existing attempt-scoped reconciliation path.

Lookups run on a bounded pool separate from the hot lanes, holding a permit
only across the venue call (released before the guards are awaited, PERF-11);
the apply half takes the token and the same-market guard and is short. A resting order waiting for the venue therefore does not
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

### Process signals (OPS-05)

`copy_persistent` turns SIGTERM (`systemctl stop`/`restart`) and SIGINT into
`RunnerStopHandle::request_stop`: the gate closes, an idle loop wakes at once,
and in-flight work finishes within `finalization_deadline` (30 s). A clean
drain exits 0. A submit still parked at the deadline exits with
`FinalizationDeadline` and stays `submitting`, so the next start queries the
venue instead of resending. An external stop starts that same bounded clock as
a fuse; before OPS-05 it did not, and a parked submit could hold a stop until
systemd killed the process. A signal before the runner starts (for example
during the paused warmup) abandons startup and exits 0: no order work has been
admitted, and dropping the startup future rolls back any open transaction.
Repeated signals are only logged. The unit sets `TimeoutStopSec=60s`, above
the deadline, so systemd's SIGKILL is a last resort rather than the normal
stop path.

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
  real process. That remains open. `tests/paused_startup_process.rs` sends a
  real SIGTERM only during the paused warmup; SIGTERM with live in-flight work
  is covered in-process by
  `external_stop_request_with_a_parked_submit_is_bounded_by_the_finalization_deadline`.
* **Production latency.** Nothing here can claim a production P95. The load
  numbers are a deterministic scheduling comparison under a simulated venue,
  and real improvement has to be observed after release.
* **Venue freshness and multi-actor collateral**, under `@docs/CONCURRENT_EXECUTION.md` — “Accepted limitation and retained protections”.
* **Rollback to an older binary.** Migration 0023 adds tables the older
  binary knows nothing about. Rolling back means deploying the previous
  binary *and* deciding what to do with the new tables; symlinking back alone
  is not a rollback. The first-phase fallback was to keep `lane_count = 1`;
  subsequent three-lane activation is recorded in `@docs/releases/2026-10.md` — “Configuration only: three lanes — 2026-10-20 14:57”.

## Enabling concurrency

Since PERF-11 an account with an enabled venue cash cache runs the enhanced
scheduler by default (capacity 8 when `max_inflight_orders` is unset), so
`lane_count` only names shard identities and is not a concurrency switch.
Without the cash cache, `execution_schedule.lane_count` is still the switch. Startup already refuses to run
when the schedule changed while non-terminal work exists, so the change has
to be made while the account is drained, and the engine restarted. Lane count
cannot change mid-flight because that would strand shard assignments. The
PERF-03 account option below bounds active work separately, without resharing
existing intents; it is also read only at startup.

## PERF-03 opt-in bounded independent work

`account.max_inflight_orders` in Trading Config is an optional positive integer
(up to u32::MAX), persisted by additive migration 0035. Missing/null selects the
PERF-11 default capacity (8) at the next start when the venue cash cache is
enabled, and legacy scheduling otherwise. Apply/export/panel
preview include it; the engine reads it only at startup. It is separate from
persisted lane count and never changes existing shard identities. Enhanced
scheduling requires an enabled venue cash cache.
Accounts using neither keep the legacy scheduler. Configuration does not enroll
or activate funding; cache freshness remains an admission check.

Enhanced dispatch counts active hot operations, not busy shard IDs. It selects
the oldest eligible ID per token, orders independent heads by deadline and skips
contended token/market guards without spawning lock waiters. Guards transfer to
the worker and remain through accounting. The same guards protect polling.
An intent refused with `NotAdmitted` is skipped for 25 ms (PERF-13), or until
any other operation reports a different outcome; it stays runnable in the
ledger and still holds back later intents of its token.
Periodic lookups and user-feedback repair each have their own bound of
`max_gtd_queries` permits (4 per group in the binary since PERF-11);
they are not charged against hot-operation capacity. A hot
operation can internally overlap metadata/book requests, so the configured
number is an operation bound, not a global HTTP semaphore. FAK fallback and
post-only replacement remain sequential within an intent.

Skipped dependency/capacity contention appears in ready_wait/tick_wait, not in
worker token_wait. No extra venue request is introduced by scheduling. Tests
use synthetic venues. Measure live queueing and venue request peaks during rollout.
