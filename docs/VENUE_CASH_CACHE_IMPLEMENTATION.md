# FUND-10: CLOB cash snapshots off the BUY hot path

Implementation and acceptance for the venue cash cache. Current work is in
`@PLAN.md` — “Current work”; deployments are recorded in
`@RELEASES.md` — “Production releases”. The funding decision is documented in
`@docs/adr/0003-venue-cash-authority-for-latency.md` — “ADR 0003: Venue-authoritative cash snapshots for BUY latency”.

`47.238.228.42` 保留 `014e62a`，2026-11-03 13:10 CST 已按用户要求暂停并停止引擎；FUND-11 历史重复占用已解除；
`8.220.180.39` 已部署 `6571a61`，2026-11-03 16:42 CST 完成 OPS-09 本地构建部署、缓存预热并恢复 REST v2 回填，两名 Leader 配置不变。详见
`@RELEASES.md` — “47.238.228.42 暂停运行待滑点修复部署 — 2026-11-03 13:10 CST”和
“8.220.180.39 REST v2 修复部署 — 2026-11-03 16:42 CST”。

## Goal and scope

Remove the synchronous collateral balance/allowance request from eligible BUY
sizing, FAK-to-GTD fallback and submission revalidation. Use account-wide durable
CLOB snapshots, reservations and uncovered spend. Keep the existing original price
cap, fixed shares, fees, budgets, fuse, uncertain-order recovery and token/market
locks. The measured ~220 ms saving is a hypothesis for later rollout, not a
promised p50/p95 or sub-millisecond SQLite latency.

This mode uses venue snapshots rather than Polygon RPC history scans. Cash
refresh preserves GTD obligations and existing position attribution; no-fill
resolution and position correction use their respective operator procedures.

Excluded: PERF-03 unbinding, same-token overlap, market-lock changes, FAK/post-only
strategy changes, cancellation/repricing redesign, pending signals, vendor source
semantics, historical correction, production changes, and HTTP transport rewrites.

## Trust boundary (implement this, do not reopen the RPC project)

This is the owner's venue-authoritative funding model. For a precisely identified
confirmed spend, a successful fresh authenticated venue snapshot requested after
confirmation can retire its local pending deduction. This deliberately trusts
CLOB's balance/allowance freshness and final funds checks. Local request order and
CONFIRMED do not mathematically prove cross-endpoint linearizability. Do not label
this as independently verified settlement visibility or 100% proof of balance
inclusion. Do not replace this trust boundary with dual RPC checks.

The SDK provides balance reading and explicit balance-cache update operations.
Verify their actual locked-version contracts. A background explicit cache refresh
before the post-confirmation read may be used if supported; an update acknowledgement
alone is not a balance snapshot. Never use it in BUY sizing. Document which calls
are made. Tests exercise stale cached responses and delayed/reordered requests;
they do not invent a server consistency guarantee.

Manual trading/transfers are handled by subsequent venue snapshots. A decrease
reduces admission funds; a deposit or SELL credit comes from the snapshot only,
never an additional local credit. Unseen external activity between observations
is a bounded observation gap, not something this local module claims to prevent.

## Integration map

Read AGENTS.md, PLAN.md, docs/README.md, RELEASES.md, CONTEXT.md and the current
funding/concurrency topic docs first. Trace these paths before editing:

- src/copytrading/funds.rs: account_funds_state, next_read_sequence,
  record_snapshot_and_read_collateral, sum_active_buy_reservation.
- src/copytrading/execute.rs: size_and_reserve,
  reprice_fixed_share_buy_after_no_fak, submission admission and
  finalize_receipt_with_conn / replay / recovery callers.
- src/copytrading/orchestrate/: partial GTD polling, terminalization, recovery,
  uncertain submissions and authentic cancel confirmation. Preserve these rules.
- src/venue/intl_clob.rs: collateral_snapshot_strict and authenticated trade
  readers; reuse exact-order/trade identity and confirmed-fill checking already
  present. Inspect OrderReceipt's actual principal/fee evidence.
- src/bin/copy_persistent.rs: startup identity/recovery and background lifecycle.
- Locate unified trading-config runtime parsing, persistence, export and ops panel
  preview paths. Follow existing optional-runtime-setting conventions.
- migrations/: additive migration after existing 0035; inspect numbering again
  before editing. No destructive schema cleanup.

Prefer a small funds helper/background module over making the runner or venue
adapter own the financial ledger. No new framework or generated specs tree.

## Protocol and invariants

### 1. Opt-in and authority

Add an explicit optional venue-cash-cache setting in unified trading configuration;
absent/disabled preserves current behavior. Choose concrete names consistent with
existing runtime fields. Persist and round-trip enablement, refresh cadence and
maximum snapshot age; validation rejects zero, invalid/overflow values and a
cadence that cannot refresh before the maximum age. Current defaults when enabled:
1 s minimum refresh spacing, 2 s maximum snapshot age (refresh is on-demand). These
are freshness settings, not financial limits.
Do not introduce a hidden env-only enable switch or edit existing risk limits.

This mode is the single funding authority; the retired shared-funding ledger was
never enrolled in production. The mode is implemented and enabled for the
production account's configuration.

### 2. Durable observation and request sequencing

The existing next_read_sequence tracks local reads, not server settlement.
Persist a per-account highest ISSUED snapshot sequence before network I/O; the
highest APPLIED sequence is not sufficient. At request start capture the current
process generation and exact spend/confirmation watermarks eligible for retirement.
No network operation occurs under the SQLite writer transaction.

On a new confirmed accounting delta, write/update a durable spend record in the
same transaction as receipt accounting/reservation transition. Use durable order
identity (account + attempt/exact order identity) and cumulative principal/fees;
repeated receipts create no new debit. Record the highest issued request sequence
as a floor. A request already in flight cannot retire this new fact.

When exact trade confirmation is recorded, record the highest issued sequence and
confirmed cumulative amount/version in that same transaction. A future snapshot
may retire only the captured confirmed amount with snapshot sequence strictly
above the confirmation floor. Never retire a newer partial fill or a late fee
increase using an older confirmation or an older snapshot.

An implementation can use one cumulative row per attempt with covered and observed
watermarks rather than one row per replay. Keep covered/tombstone identity after
retirement so old callbacks cannot recreate spend. No floats for money.

### 3. Availability and atomic snapshot adoption

Compute availability inside BEGIN IMMEDIATE, alongside reservation persistence.
Use min(balance, allowance) less existing outstanding responsibilities and uncovered
spend; floor at zero. Recheck freshness/process authority after waiting for the lock.
A raw in-memory TTL cache alone is not the authority.

Avoid counting an active order's full reservation and its contained spend twice.
For the first version a conservative per-intent max(active fee-inclusive reservation,
uncaptured cumulative spend) is acceptable while active, transitioning atomically
to uncovered-spend-only after terminalization. If a different formula is used,
prove partial-fill and multi-attempt coverage in tests; never drop one representation
before installing its replacement. Fully covered spend is not added to availability.

Adopt the new snapshot and advance ONLY eligible captured spend watermarks in one
writer transaction. A failed transaction changes neither. Reject older responses,
wrong account/binding/process generation, stale responses and mutated confirmation
versions. A successful background read does not reset fuse or token reconciliation.

Freshness is bounded from request start, not merely response arrival. Slow responses
cannot gain a fresh lifetime by arriving late. No background DB writer lock is held
across network calls. Failed snapshots are not zero balances and are not new authority.

### 4. Partial fills, confirmation, and ambiguous work

Reuse authenticated exact trade identity: account, order, token, side, maker/taker
member, trade id, matched quantity and fee basis. Account for multiple partial fills
and multiple trades per order; CONFIRMED must cover the amount being retired.
MATCHED, MINED, RETRYING, missing history, pagination failure and unrelated trades
must not retire a deduction. FAILED trades never add virtual holdings. A missing
fee is not fee=0; retain the existing fee ceiling until an authoritative outcome
allows transition. Preserve rejected-before-send vs uncertain-after-send behavior.

Background reconciliation queries only outstanding work from this mode, using
bounded batches of relevant exact orders/trades and existing pagination support.
Do not scan all historic attempts or all token history indefinitely. No constant
N-second expiry may silently release unsettled cash. A stuck item remains visible
as an item with a concrete reason; available unrelated cash can still fund orders.
Existing independent no-fill rules are not bypassed by this implementation.

### GTD 互补代币成交与资金确认（FUND-11）

2026-11-03 对 47.238.228.42 的只读核对发现，3 笔终态 GTD 订单的
9.7971、2.0629、14.588 USDC 支出一直未完成缓存确认。按代币筛选的
认证成交历史未匹配到这些订单；相同时间窗口的无代币筛选查询分别找到
2、1、1 条 `CONFIRMED` maker 成交。每条成交的本订单明细代币和方向均匹配，
外层 taker 代币则不同，成交本金合计与账本的 26.448 USDC 完全一致。

这使余额 31.702674 USDC 被再次扣减至可用 5.254674 USDC，导致
Leader2 的 10 份 BUY 在价格上限 0.64、预算 6.40 USDC 时被本地拒绝，
没有提交到交易所；固定份数配置未改变。

资金后台确认改为按已持久化的订单类型选择查询：GTD 使用完整分页的
无代币筛选认证历史，FAK 沿用代币筛选查询。GTD 必须在完整历史中核对
精确订单号、maker 明细代币、方向、角色及成交状态，使用明细价格和数量。
不能只在筛选结果为空时补查，因为部分成交可能出现在筛选结果中，
另一些成交位于互补代币下。

每笔查询仍有 5 秒截止时间，每批最多 16 笔；查询在后台运行，
不增加下单关键路径网络请求。分页失败或超时保留占用，重复成交不重复确认，
部分确认只覆盖对应本金，费用按原有证据处理。确认记录写入后，
仍需下一次余额快照才能释放对应扣留；不改持仓或交易策略，无数据库迁移。

本地回归覆盖互补代币的多次部分成交、重复记录、查询失败、错误订单或
代币/方向/角色、未确认状态、旧快照以及手续费保留。

修复 `0998c23` 已于 2026-11-03 02:20 CST 部署。暂停预热期间，后台确认全部
26.448 USDC，后续快照序号 88084 覆盖确认门槛 88083；三笔额外占用均归零。
恢复原跟单状态后，02:22 CST 核验余额与可用资金均为 31.702674 USDC，
资金缓存持续刷新，配置指纹未变，未关闭对账事项为 0。
详细发布与备份记录见 `@RELEASES.md` — “47.238.228.42 FUND-11 资金确认修复 — 2026-11-03 02:20 CST”。

### 5. Bootstrap and restart without historical replay

Initialize a durable cutover watermark/generation under the existing engine lock.
Use a fresh venue snapshot and current outstanding local work; do not require a
proof for every previously completed historical order. Preserve all nonterminal/uncertain responsibilities and independent gates.
Cutover leaves historical position accounting unchanged.

Persist the cutoff for pre-mode historical attempts. Replaying an identical old
receipt must not create a new deduction. A genuinely increased late receipt must be
handled as a new fact requiring current venue reconciliation, not discarded by id.
Do not rewrite old lots or old receipt_json. Test both covered replay and new facts.

On restart invalidate cached process authority, preserve all pending amounts and
request/confirmation watermarks, then refresh off-path. A fresh snapshot can enable
admission with still-pending spends deducted; it need not wait for every spend to
confirm. Existing startup blocks for unknown submissions/open cases remain. Renew
confirmation evidence when required by the spend-retirement checks.
Do not reuse the previous process's positive cache merely because its timestamp is
recent. No full-history audit and no RPC on startup for this mode.

### 6. Background loop and hot path

One bounded worker per account with two independent loops, woken on demand
(startup, stale/cold admission, submission reply, confirmed receipt) through a
per-account signal: the refresh loop coalesces snapshots to at most one per
refresh interval, and the confirmation loop runs trade-history passes only while
unconfirmed pending spends remain. A slow confirmation pass therefore never
holds a snapshot back, and a confirmed spend asks the refresh loop for a new
snapshot instead of taking one without spacing. Retries back off exponentially
(up to 30 s) while nothing is confirmed or a request fails; a new event resets
the delay. An idle account makes no venue calls. At most one snapshot request in flight per account; preserve test seams
for out-of-order stale completions. Bound network deadlines and batch size, cancel
workers on shutdown, release no money on cancellation/error. Busy trading need not
reach global quiescence to refresh a snapshot; ledger transactions reconcile races.

A fresh cache allows BUY sizing/fallback/admission without any collateral network
request. Cold/stale/error state yields a recoverable not-admitted outcome and wakes
the background worker, never a synchronous venue fallback, never a database-error
fuse for ordinary cache staleness. Do not block SELL position checks on this change.

Expose cache age, last issued/applied seq, pending amount/count, freshness/admission
reason and background failure reason in the existing diagnostic path. No identifiers
or credentials in log examples/tests/docs. Mark unavailable timings unavailable.

## Test-first implementation slices

Commit each behavior regression before its corresponding implementation. Execute it
on unchanged behavior and save the failure (a behavior failure, not just a missing
symbol compile error). Reuse actual integration seams and scripted venue responses.

1. A01/A02 hot-path and request-order regressions; implement opt-in/schema/sequencing
   and local-only admission. Keep old mode default and exercise real Runner/execute.
2. A03-A07 receipt, confirmation, partial-fill, overlap and atomic adoption tests;
   implement durable pending/covered amounts and authenticated bounded confirmation.
3. A08-A11 bootstrap/restart/failure/staleness tests; wire bounded background worker.
4. A12-A14 config isolation, unchanged safety and observability/performance checks.
   Update affected current topic docs, then run full gates and provide handoff.

| ID | Acceptance scenario and required observation |
|---|---|
| A01 | Healthy opted-in BUY, FAK fallback and submit validation use zero collateral balance/allowance/snapshot calls; panic-on-call reader proves it. No chain RPC is configured. |
| A02 | Snapshot seq 11 issued but not applied, then a spend/confirmation arrives while last-applied=10; seq 11 returns and cannot retire it. New eligible seq 12 may. Also reverse two replies; older response cannot replace newer balance or resurrect authority. |
| A03 | Initial 100, confirmed BUY 20: pending amount protects the request-overlap window. Under the explicit venue-authority contract, eligible post-confirmation balance 80 retires only the covered 20 and leaves available 80, never 100 or 60. Repeated adoption/receipt is unchanged. |
| A04 | MATCHED/MINED/RETRYING/FAILED, missing/foreign trade, incomplete pagination and unknown fee do not prematurely retire spend or change confirmed lots. Multiple confirmed trade members must cover the exact retired amount. |
| A05 | Partial cumulative spend 10 then 20; first confirmation/snapshot covers only 10, later 10 remains. Older callback is a no-op; later fee/cash increase stays held. |
| A06 | Two tokens/lanes reserve concurrently against one account; combined claims never exceed local authority. Test active reservation to pending-spend transition without a gap or double charge, including FAK rejection/fallback and partially filled GTD. |
| A07 | Inject failure between snapshot write, covered-watermark update and commit; old snapshot and pending amounts survive. Repeat after SQLite close/reopen. |
| A08 | Restart with pending spends, active GTD and uncertain work; prior process cache is invalid, holds persist, background refresh restores only permitted admission. No history/RPC call, no duplicate debit. |
| A09 | First enable uses current snapshot plus outstanding work and durable old-attempt cutoff. Old identical receipt replay does not add spend; increased late fact is not ignored; no old lot/receipt rewrite. |
| A10 | Paused/slow/failed background I/O does not hold the writer or block fresh-cache BUY. Once cache expires, BUY waits/refuses without HTTP fallback. Lock-wait crossing freshness deadline is refused. |
| A11 | Manual withdrawal reduces future local availability, deposit/SELL credits enter once through venue snapshot. An unobserved external change is documented as venue-freshness risk, not claimed solved. |
| A12 | Opt-in absent/disabled preserves behavior. Config apply/export/panel preview round-trip. Invalid bounds rejected. Chain-enrolled conflict rejected without mutation. No production configuration changed. |
| A13 | Original cap, fixed shares, fee-inclusive budgets/fuse, uncertain submission handling, token/market serialization and GTD no-fill/cancel obligations preserved. No enabling PERF-03 or new cancellation route. |
| A14 | Background calls are bounded/coalesced and cancelled on shutdown. Deterministic injected-220ms reader test demonstrates hot-path call elimination, with no assertion that live p50/p95 or SQLite <1ms is guaranteed. |

Run yourself and include exit codes and test totals:

```sh
cargo test --all-features --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
git diff --check
```

No production evidence/canary may be invented from these local gates. Report exact
branch/head, regression commits and RED outputs, final gates, migration number,
config default, changed symbols, residual limitations and unverified live savings.
Codex reviews the report and full diff and reruns gates before acceptance. Do not
push/merge/deploy/activate as part of this handoff.

## Separate B: existing sample analysis (Codex, read-only)

Use the saved 64 first-execution / 56 BUY sample, not all current history. Dedup by
journal timestamp, invocation and intent, then retain only each intent's first
execution. Resolve actual persisted strategy, version and order attempts from the
isolated ledger. A single-submit BUY is not necessarily a successful FAK; multiple
submits do not automatically prove exactly one FAK then one GTD.

For every row report observed FAK outcome, confirmed quantity, average executed
price vs leader price, actual evidenced fee (unknown if absent), fallback outcome,
submit counts/RTTs, operation total and ready_wait. Report GTD exchange fill timestamp
only where present; local ledger completion/update is a separate recognition time,
not the maker matching time. Aggregate by anonymized leader/strategy and route.

For slow first submits >800ms, compare preceding submit silence >30s and concurrent
request intervals only where independently recorded. submit_at/reply_at can refer
to the last submit; do not mislabel these as the first FAK timestamps. Missing book/
poll start/end logs are unobservable, not zero overlaps. No causal conclusion from
correlation alone and no strategy/config switch. A fourth queued order saves at
most 3*220ms of waiting behind three prior orders; 4*220ms also includes its own
service-time saving, under otherwise identical saturated FIFO assumptions.

Future POST instrumentation is a separate small task: measure only observable
build/sign/send-call-to-headers/body stages; reqwest execute timing alone cannot
separate pool queue/DNS/TCP/TLS/request-send/TTFB. No fake stage attribution and no
vendor semantic changes in FUND-10.

## Final review corrections (2026-10-31)

The review branch is `codex/venue-cash-cache-final-review`, based on the
implementation commit `e05f138`.
Migration 0037 adds per-attempt cumulative principal/fee watermarks. Receipt
watermarks, pending cash changes and normal accounting share one transaction.
Repeated receipts do not debit twice; a higher cumulative principal or fee
adds only its positive difference, including unchanged-quantity fee updates.
Retired spend rows and receipt watermarks survive restart. For an old attempt
without a cash watermark, an already-accounted identical receipt establishes
its watermark without a debit. A new increased fact with no historical cash
watermark retains the entire newly observed cumulative cash amount rather than
inferring the old execution price; this can conservatively hold extra cash.

Restart clears the old observation as well as its authority. Merely issuing
HTTP does not restore it. Prepared BUY recovery rechecks freshness and total
held cash inside both submit-marker transactions, before a network request.
Accepted and uncertain orders continue their existing query-only recovery.
`needs_reconcile` intents and prepared/submitting/uncertain/accepted attempts
retain their fee-inclusive cash reservation, even if intent status changes.
Authenticated trade pagination overlap is deduplicated by trade identity;
confirmation updates are serialized with snapshot issuance/adoption.

Remaining limits: the venue freshness trust boundary in ADR 0003 still applies.
Trade-history responses do not carry an exact paid-fee field. Known FAK fees
are computed from the authenticated confirmed members using the intent's pinned
fee rate and exponent, as detailed below. Unknown fee evidence remains held.
Measure live latency savings during rollout. Direct maker replacement
(post_only_gtd_v1 repricing) is retired with the shared-funding ledger.

## Confirmation follow-up (2026-10-31)

Branch `codex/venue-cash-confirmation-fixes` starts at `93a4fc7` and does not
include later mcode panel changes.

- Migration 0038 adds an account-local durable confirmation cursor. Each pass
  claims at most 16 eligible rows in cyclic ID order and persists its last ID
  before network I/O. Missing history, failed calls, cancellation or unknown fees
  do not starve later IDs. Cursor movement never changes money or releases holds.
- GTD receipts without explicit executed principal use that attempt's immutable
  signed envelope price; neither the original tolerance ceiling nor a newer
  attempt's price is used. A missing signed GTD price is an error. Confirmed
  maker history uses the exact maker member's side, quantity and price.
- FAK fallback rechecks cached cash and request-start freshness inside
  `BEGIN IMMEDIATE`, before reservation changes. Refusal leaves the original
  fixed shares and reservation untouched and does not call the venue.
- Fee retirement uses only deduplicated CONFIRMED exact-order taker members and
  the persisted rate/exponent, via the existing fee formula. The verified fee is
  capped by the recorded fee responsibility. The reservation ceiling is never
  promoted to a paid fee merely because principal matched. Partial confirmation
  covers only its own members; missing/invalid policy confirms principal only.
  Unverified residuals remain held and participate in fair polling.
- Confirmed principal plus verified fee advances the confirmation watermark in
  one writer transaction. A snapshot must be issued strictly after that fact to
  retire it; already-issued snapshots, failed transactions and replay do not
  release it. A late fee increase remains subject to new confirmation and a
  later snapshot. This is the venue-authority trust model in ADR 0003, not an
  independently queried on-chain fee proof. No RPC dependency was added.
- Removed `receipt_money_delta`; cutover/replay tests now call the production
  receipt recording function, preserving cumulative cash watermarks.

### Paused process startup

The process startup boundary permits an enabled venue cash cache to refresh
while the persistent fuse is paused. It retains engine-lock, account-identity,
configuration, schedule and recovery checks. Ingestion and execution are not
started until explicit fuse resume; recovery checks run again at that boundary.
The cache-ready state alone never enables trading. Cancellation stops the worker
without releasing obligations. A disabled cache keeps the previous fuse-open
startup rejection. This does not change an already-running runner's fuse-stop
behavior or enable PERF-03.

### Real-process paused-startup acceptance

`tests/paused_startup_process.rs` launches the actual `copy_persistent` child
binary, with a temporary SQLite ledger, a pending synthetic BUY, synthetic
credentials and a loopback HTTP CLOB fixture. It requires at least three observed
balance requests and adopted snapshots while the child stays alive; the fuse
and pending intent remain unchanged and no order attempt or non-balance CLOB
request is allowed. Forced child termination must release the engine lock.

This is a native debug-build process test, not a production or cross-built Linux
release execution claim. `POLYCOPY_DEBUG_CLOB_HOST` is compiled only into debug
builds and accepts only HTTP IP-loopback origins with explicit ports. Release
builds do not read it and retain the fixed production CLOB host. No signing,
identity, startup or fuse check is bypassed by the fixture. The test clears the
child environment and never uses real credentials or production data.

## 47.238.228.42 与 8.220.180.39 的延迟观测（2026-11-02）

数据来自 `47.238.228.42` 的服务器端聚合及 `8.220.180.39` 已校验的本地归档。
按日志时间、进程会话和意图去重，每个意图只取首次执行，并筛选至少发生一次提交的 BUY。
`8.220.180.39` 取 `e47e223` 发布后的近期窗口（2026-10-26 21:40 至 10-30 00:43 CST），142 笔；
`47.238.228.42` 为 2026-10-31 05:56 至 11-02 01:11 CST，36 笔。此口径独立于前述 64／56 笔历史样本。

单位为毫秒。P95 使用线性插值分位数；`total` 是本轮执行耗时，
`tick_wait + total` 是信号入库至本轮执行结束的单调时钟耗时，不是交易所实际撮合时间。

| 指标 | 8.220.180.39 P50／P95 | 47.238.228.42 P50／P95 |
| --- | --- | --- |
| 首次提交调用（含 SDK 内部处理） | 402.5／1213.6 | 273.5／872.8 |
| 同步余额查询阶段 | 224／250 | 0／0 |
| 本轮执行总耗时 | 863.5／2001.3 | 637.5／1282 |
| 信号入库至本轮执行结束 | 1131／3956.7 | 740.5／2223.3 |
| 执行前就绪等待 | 2／2153.8 | 0／1121 |
| 规划前等待 | 0／1 | 2／821.5 |

按提交次数拆分后，单次提交 BUY 为 55 对 29 笔：首次调用往返 P50 为 407 对 269，
执行总耗时 P50 为 652 对 420（下降 35.6%）。多次提交 BUY 为 87 对 7 笔：
首次调用往返 P50 为 394 对 275，但执行总耗时 P50 为 927 对 1225（上升 32.1%）。
多次提交占比从 61.3% 降至 19.4%，因此总体耗时的变化也受路径比例影响。

观察到常见路径加快，同步余额请求已移出 BUY 热路径；毫秒计时中的 0 表示该阶段未执行或耗时不足 1 毫秒。
两组来自不同时段、负载及配置（近期对照为 3 通道，47.238.228.42 为 1 通道），
不能将全部差异归因于服务器线路。47.238.228.42 的首次调用最大耗时仍为 1779 毫秒；
多次提交总耗时及规划前等待是后续定位方向。该组没有 SELL 下单样本。

## 47.238.228.42 的首次提交长尾与 FAK 转 GTD 耗时定位（2026-11-02）

延续上述 36 笔 BUY 样本，只读提取匿名计时值并核对 `f6079a6` 对应源码。
`submit_rtt_first` 的计时范围覆盖 `submit_exact_envelope`，包括 SDK 的 `post_order` 完整调用；
SDK 在 POST 返回缺少交易哈希但含 trade IDs 时，还会查询成交记录以补齐哈希，
轮询间隔 250ms、轮询窗口 30 秒。因此该指标不是纯 POST 网络往返。

### 首次提交长尾

31 笔首次调用为 236–337ms，3 笔为 400／502／740ms，2 笔超过 800ms：

| 首次调用 ms | 本轮执行总耗时 ms | 执行前等待 ms | 距上次记录到的提交回复 |
| --- | --- | --- | --- |
| 1271 | 1294 | 9 | 820ms |
| 1779 | 2236 | 6 | 约 5 小时 51 分钟 |

两笔余额、构建及签名阶段均记录为 0ms。1271ms 的一笔没有明显的提交前额外等待；
1779ms 的一笔在首次提交标记前另有约 444ms。长尾主要落在 SDK 提交调用内部，
但现有日志无法分离 POST、连接建立、服务端处理和 SDK 成交补查各自的耗时。
空闲超过 30 秒的 18 笔首次调用 P50 为 277.5ms，不超过 30 秒的 17 笔为 269ms；
另有 1 笔缺少前序回复。两笔长尾各落在一组，不能据此认定是冷连接造成。

### 双提交路径

7 笔均已核对为初次 FAK 明确无匹配后转 GTD，非重复重发同一签名订单。
下表均为毫秒；提交前及提交间的估计值使用持久化提交标记、日志时间和调用计时推导，
包含标记／日志调度误差，不作为单个 HTTP 接口的精确测量。

| 本轮总耗时 | 首次 FAK 调用 | GTD 调用 | 首次提交标记前约 | 两次调用之间约 | 两次调用之外合计 |
| --- | --- | --- | --- | --- | --- |
| 586 | 275 | 268 | 15 | 22 | 43 |
| 589 | 275 | 276 | 11 | 20 | 38 |
| 811 | 270 | 278 | 12 | 244 | 263 |
| 1225 | 284 | 275 | 433 | 226 | 666 |
| 1236 | 264 | 273 | 459 | 234 | 699 |
| 1267 | 314 | 273 | 440 | 234 | 680 |
| 1278 | 323 | 273 | 444 | 230 | 682 |

GTD 调用本身稳定在 268–278ms。4 笔较慢样本同时包含提交前 433–459ms 和两次调用之间
226–234ms 的等待，最终回复后的开销仅约 3–4ms。源码中对应的未单独计时路径包括：
首次定量的冷 tick 查询、与定量并行但必须等待结束的元数据预热，以及 FAK 拒绝后的盘口等待、
GTD 市场信息缓存未命中查询和后备订单准备。现有数据定位到这些阶段，尚不能判定每笔命中了哪个接口。

后续计时应拆分：POST 收到响应与 SDK 成交补查；首次定量与元数据预热；
FAK 拒绝后等待盘口、市场信息缓存命中／查询、GTD 准备及第二次提交。
本次未改动执行代码、服务器配置或运行服务。

## 分段计时与观测部署（PERF-07）

为定位上述两类延迟，沿用原执行流程增加以下执行结束日志：

- `stage_timing`：`sizing`、`metadata_warm`、`cold_tick`、`fallback_book_wait`、
  `fallback_market`、`fallback_reprice`、`fallback_build`、`fallback_prepare`，记录微秒耗时与调用次数。
- `venue_timing`：元数据的 tick、neg-risk、fee-exponent、version 及必要的 fee-rate 查询；
  GTD 市场信息的缓存命中或实际查询。被原有超时取消的元数据查询标记 `completed=0`。
- `operation=sdk_submit`：按 `submit_index` 区分每次调用，记录 `build_auth_us`、
  `http_headers_us`（发送调用至响应头）、`http_body_us`（响应体读取与 JSON 解码）、
  `typed_decode_us`、`resolve_requested`、`resolve_us`、`resolve_queries`、
  `resolve_query_us`、`resolve_sleep_us` 及 HTTP 状态码。

`metadata_warm` 与 `sizing` 并行，`fallback_prepare` 包含后备准备子阶段；这些时间不能直接相加。
字段缺失表示未观察或未执行，微秒值 0 表示不足一微秒；计数及布尔标记不使用时间单位。
所有观测归属于当前任务，不从后台预热继承，也不进入交易决策。该变更不增加网络调用、
不改变资金记账、订单内容、重试及超时，不需要数据库迁移。

目标为 `47.238.228.42`，部署时保留该机账户、策略、通道数和执行开关。
观察自然交易，分别检查长尾的 POST／SDK 补查占比，以及双提交的预热、盘口和市场信息阶段。

只读汇总工具：`tools/observe_latency_stages.py --host ali-47 --since 'YYYY-MM-DD HH:MM:SS UTC'`。
每个意图保留首次实际提交的执行；初始缓存暂缓不遮盖之后的首次提交。
工具在服务器端按日志归组，仅输出匿名耗时与阶段统计，不导出订单或账户标识。
离线测试：`python3 -m unittest discover -s tools -p test_observe_latency_stages.py`。

验证：引擎全功能 938 项测试、SDK 的库及 CLOB 共 167 项测试、严格 Clippy、默认与独立 ingest
编译通过。全仓 `cargo fmt --check` 存在改动前已有的格式差异；新模块及 SDK 修改已用 rustfmt 处理，
未为本次观测重排无关历史代码。依赖及锁文件未变。

已于 2026-11-02 05:09 CST 部署 `887b0b7`，恢复原有执行，配置哈希及 schema 38 未变。
05:13 CST 服务与缓存复核通过；暂无新自然下单计时样本。后续只读观察每 30 分钟执行，
两类路径取得足够分段证据后汇报并结束本轮，最晚至 2026-11-05 05:09 CST。
部署记录见 `@RELEASES.md` — “47.238.228.42 分段计时部署 — 2026-11-02 05:09 CST”。


### 首批分段实测 — 2026-11-02 08:41 CST

当前版本 `a4204ee`，金额分档未启用。部署后已观察到 4 个自然提交的首次执行，
全部包含可读的 SDK 分段字段；其中 1 个为双提交，暂无首次调用超过 800ms 的样本。

双提交样本总耗时 1119ms，首、次 SDK 提交分别为 220.062ms／222.955ms，
HTTP 状态为 400／200。两次发送至响应头分别占 219.971ms／222.885ms；
认证构建仅 0.051ms／0.041ms，响应体读取及 JSON 解码为 0.034ms／0.017ms。
两次均 `resolve_requested=0`、`resolve_queries=0`、`resolve_query_us=0`、
`resolve_sleep_us=0`，该样本未进行 SDK 成交补查或补查退避。
发送至响应头的时间尚不能进一步区分网络路径与交易所处理。

| 阶段 | 实测耗时 | 范围与解释 |
| --- | --- | --- |
| `metadata_warm` | 434.301ms | 与 `sizing` 并行；四个查询中 fee-exponent 最慢（434.189ms），tick 200.353ms、version 212.630ms、neg-risk 0.003ms |
| `sizing` | 425.273ms | 包含 `cold_tick` 207.113ms；现有数据不能再拆分剩余定量时间 |
| `fallback_prepare` | 212.978ms | 包含以下后备子阶段，不与子阶段重复相加 |
| `fallback_market` | 203.050ms | 实际 `gtd_market_fetch` 203.034ms，本次发生市场信息查询 |
| `fallback_reprice` | 4.073ms | 后备重新定量及资金校验 |
| `fallback_build` | 0.170ms | 后备信封构建阶段 |

该样本的额外耗时主要可定位至首次提交前的元数据准备，以及 FAK 转 GTD 时的市场信息查询。
未记录 `fallback_book_wait` 字段，不能将缺失值当作 0，也不据此推断初始盘口预取耗时。
最新单提交样本总耗时 271ms、SDK 调用 232.953ms，元数据预热 0.017ms、定量 4.560ms。
这只是当前样本对照，不作为总体延迟分布。

单引擎、通知与现金缓存正常，无重启、暂停或未关闭对账事项。首次调用长尾仍缺新样本，
继续按原期限只读观察；本轮未改动生产配置、程序或交易逻辑。


### 第二个双提交样本 — 2026-11-02 11:19 CST

累计 8 个已提交的首次执行，其中 2 个双提交，仍无首次调用超过 800ms 的样本。
新双提交总耗时 1162ms，两次 SDK 调用 239.813ms／230.907ms，
发送至响应头分别为 239.741ms／230.830ms；认证构建 0.041ms／0.045ms，
响应体读取与 JSON 解码 0.023ms／0.018ms，仍未触发 SDK 成交补查或退避。

新样本 `metadata_warm` 449.074ms，与 `sizing` 438.715ms 并行；
其中 `cold_tick` 228.255ms 包含在定量内，预热的 tick 查询 211.422ms、
fee-exponent 查询 448.968ms、neg-risk 13.993ms、version 不足 1 微秒。
即使 version 查询已快速返回，fee-exponent 准备仍约 449ms，
因此 version 查询不是这两个样本共同的最慢元数据阶段。

`fallback_prepare` 216.184ms 内，实际 GTD 市场查询 206.254ms
（`fallback_market` 206.274ms），重新定量 3.999ms，信封构建 0.199ms。
仍未记录 `fallback_book_wait`，不将其当作 0。
第二个样本再次呈现约 434–449ms 的元数据准备和 203–206ms 的后备市场查询；
继续等待首次调用长尾样本，不改变生产行为。


### 第三个双提交样本及观测中断 — 2026-11-02 12:26 CST

累计 9 个自然提交的首次执行、3 个双提交，暂无首次调用超过 800ms 的样本。
第三个双提交总耗时 1110ms，两次 SDK 调用 215.187ms／227.176ms，
其中发送至响应头 215.090ms／227.072ms、认证构建 0.040ms／0.043ms、
响应体读取与 JSON 解码 0.049ms／0.048ms；无 SDK 成交补查或退避。
元数据预热 427.916ms，与定量 425.839ms 并行；定量含冷 tick 210.583ms。
预热查询为 tick 219.554ms、fee-exponent 427.816ms、neg-risk 40.547ms，
version 不足 1 微秒。后备准备 213.057ms，包含市场信息阶段 203.117ms
（实际 GTD 查询 203.096ms）、重新定量 4.193ms、信封构建 0.173ms。
该样本未记录后备盘口等待阶段。三个样本一致呈现约 428–449ms 的元数据准备与
203–206ms 的 GTD 市场查询，仍不能替代首次调用长尾的分段证据。

11:59:12 CST，服务因 `GTD settlement unresolved` 触发熔断并以状态码 21 退出。
本地账本保留 1 项未关闭对账事项；订单到期时间 11:54:12 CST，等待至到期后 5 分钟仍未取得
完整结算确认。用户已在停机诊断中获知此状态，本轮未重启或清除熔断。
停止期间资金缓存不再刷新，不另判为缓存刷新故障。观测任务已记录该基线：
状态不变时静默，恢复后继续收集，截止时间仍为 2026-11-05 05:09 CST。


### leader2 密集成交时的延迟 — 2026-11-02 23:38 CST

单独统计23:38:12–23:38:48的26个实际提交意图，26/26有完整计时。
全部单次FAK提交、HTTP 200，无二次提交、无首次调用超过800ms，未请求SDK成交补查。
版本be849ee，leader2仍为原固定10份策略。

| 指标（毫秒） | P50 | P95 | 最大值 |
| --- | ---: | ---: | ---: |
| SDK提交调用 | 242.744 | 301.203 | 318.537 |
| 执行本身 total | 268 | 340 | 341 |
| 规划前等待 plan_wait | 181 | 1127 | 1127 |
| 已规划、等待调度 ready_wait | 570 | 1647 | 1838 |
| 执行前等待 tick_wait | 794 | 2782 | 2792 |
| 本地摄取处理开始至执行结束 | 1060 | 3063 | 3147 |

最后一行逐笔合计互不重叠的 ingest_apply + tick_wait + total 后再求分位数，
不将阶段分位数相加；毫秒日志有截断误差。该口径不包括Leader成交至信号送达的外部传播，
也不是链上最终结算耗时。平均完整耗时1232.8ms，其中执行前等待943.7ms（约77%）、
SDK提交254.9ms（约21%）。queue与token/market锁等待均不足1ms，不代表规划和调度前没有积压。

定量P50为5.240ms、最大13.855ms；元数据预热P50为19微秒、最大125微秒，
各元数据读取均为微秒级，未见此前冷准备的428–449ms。SDK时间主要在发送至响应头
（P50 242.671ms、最大318.408ms），认证构建P50 0.046ms，响应体读取及JSON解码P50 0.036ms。
不能再拆分为DNS/TLS/交易所处理。单执行通道、tick_seconds=1与当前规划/派发节奏需后续独立验证。

另9个未提交即过期的新意图，9/9有计时：执行前等待3063–4048ms，P50 3071ms；
已规划后等调度P50 1942ms、最大3112ms。信号发生于23:38:11–23:38:12，
处理到终态距事件时间4244–4679ms（事件时间只有秒精度），均未提交。
仅看成功成交样本会漏掉这部分延迟影响。

匿名统计保存于 `/Users/karabobo/Documents/server-observations/polycopy-engine/47.238.228.42/PERF-07/burst-20261102T1538Z-summary.json`。
本次仅只读统计，未改参数或恢复交易，调查暂停保持。
