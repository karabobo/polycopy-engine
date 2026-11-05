# Current work

Iteration: consolidate panel documentation and remove obsolete project-origin text.
Repository records migrated on 2026-10-23. Latest deployment check: 2026-11-05.
项目采用多服务器独立部署，以下状态分别对应各台服务器。
`47.238.228.42`（`ali-47`）保留 `014e62a`，已于 2026-11-03 13:10 CST 按用户要求暂停并停止引擎，等待滑点修复部署；
`8.220.180.39`（`aliyun-8-220-180-39`）2026-11-04 05:11 CST 熔断停机；2026-11-05 23:32 CST 人工补记两笔漏记成交（OPS-10），open_cases=0；23:50 CST 切换到 `eea1579`（PR #44，含 EXEC-09），迁移 0042–0045 待下次启动时应用，账本仍为 schema 41。仍 paused=1，引擎及通知停机，未恢复交易，两个 Leader 的配置不变。
详见 `@RELEASES.md` — “47.238.228.42 暂停运行待滑点修复部署 — 2026-11-03 13:10 CST”及
`@RELEASES.md` — “8.220.180.39 部署 `eea1579`（EXEC-09 及漏记成交修复，保持停机）— 2026-11-05 23:50 CST”。

The coordinator assigns tasks here. Update the corresponding row on assignment,
substantive blocking/unblocking, merge completion or cancellation; keep ongoing
progress and verification in the PR. IDs stay stable; avoid reordering others'
rows. Empty PR/ADR cells mean no link has been established, not missing paperwork.
At iteration end remove completed rows once durable knowledge and evidence have
homes; Git/PR history retains the work. Unassigned follow-ups are not commitments.

| ID | Task / completion evidence | State | Owner | Branch / PR | Relevant reference / ADR |
|---|---|---|---|---|---|
| EXEC-09 | 执行回报与结算拆分 A–F、双单计时及飞书通知 | A–F 本地实现：执行/结算分离、实时回报、续接、结果唤醒及四路预热；1092 项 Rust、48 项 Python、严格 Clippy、默认及 copy_run 编译通过，57 场景离线矩阵完成。百笔本地开销及多单续接仍超预算，生产 300ms 未验证；全仓 fmt 有既有差异。PR #43 审查修复及 WS 执行投影完成；新增 13 项离线回归，Rust 全量 1105 项、Python 56 项、严格 Clippy 及两位独立复审通过。尚未部署，G 待实施 | Codex | `codex/execution-feedback-pipeline` | `@docs/EXECUTION_FEEDBACK.md` — “本轮实现范围” |
| EXEC-08 | 无成交名额释放、BUY/SELL 分离和 GTD 可用性 | 已通过 PR #42 合并并本地构建部署 `19d5b83` 到 8.220.180.39；无成交事务释放/历史回收、BUY/SELL 分离及缓存 GTD 预判完成；1036 项测试、严格 Clippy、双独立审查和 PR/main CI 通过。配置不变，保留停机，待自然样本 | Codex | `codex/fix-delayed-reconciliation` | `@docs/MARKET_ENTRY_LIFECYCLE.md` — “名额生命周期” |
| EXEC-07 | 延迟 FAK 自动对账闭环 | 已通过 PR #42 合并并部署 `19d5b83` 到 8.220.180.39；完整历史、成熟双 RPC 证据和后续成交否决、45 分钟等待及冷却隔离完成；RPC 读取端点已配置。1036 项完整测试和 PR/main CI 通过；原未决事项与暂停保留 | Codex | `codex/fix-delayed-reconciliation` | `@docs/SHARED_FUNDING.md` — “延迟 FAK 证据闭环（EXEC-07）” |
| EXEC-06 | 8.220.180.39 全链路复查：信号→FAK→GTD→对账与市场去重 | 排查完成：21:07 再次因 DELAYED 30 分钟未决熔断；只读双 RPC 缺席核验通过但未写账本。确认市场锁永久占位、比例单 GTD 最小量不满足等缺口；现有 5 组定向测试通过；优先级 1–3 由 EXEC-07/08 交付，同步/异步结算口径统一仍待后续处理 | Codex | `codex/audit-order-lifecycle` | `@docs/ORDER_LIFECYCLE_AUDIT_2026_11_03.md` — “已确认的问题与影响” |
| EXEC-05 | FAK DELAYED 受理后持续查单，不立即账户熔断 | 已部署 `010251e` 到 8.220.180.39；18:55 CST 对账后恢复，预留已释放、配置不变。回归先失败后通过，完整 1005 项测试、严格 Clippy、默认/ingest 编译及双独立审查通过；新版本 DELAYED 自然样本待出现 | Codex | `codex/fix-delayed-fak` | `@docs/SHARED_FUNDING.md` — “FAK 延迟受理恢复（EXEC-05）” |
| CONFIG-06 | leader1 改用固定滑点并修复买入限价向上取整越界 | 47.238.228.42 已设 abs=0.02、bps=0，leader2 和其他配置不变；BUY 严格上限修复已完成本地验证：3 项回归先失败后通过，完整 978 项测试和严格 Clippy 通过；修复提交 1e5af3b，远端 f5c14f8 已包含相同代码，本轮整合记录；47.238.228.42 已暂停停机，未部署。优先本地检查，减少 GitHub Actions | Codex | `codex/fix-strict-price-tolerance` | `@RELEASES.md` — “47.238.228.42 leader1 滑点调整为 2 美分 — 2026-11-03 03:35 CST”；`@docs/SHARED_FUNDING.md` — “买入滑点上限与价格步长” |
| OPS-10 | 8.220.180.39 熔断停机排查及漏记成交对账 | 已完成：attempt 24（GTD，6.94 股）与 attempt 20（FAK，11.627907 股）的认证历史均显示已成交但本地未记账；副本彩排后用 `reconcile-fill` 补记，事项 #3、#4 结案，open_cases=0。attempt 24 执行前未备份；attempt 20 前已备份。熔断保留，引擎停机，恢复交易待用户决定。根因修复 `eea1579`（PR #44）已于 23:50 CST 部署但未启动；`deploy/backup-db.sh` 已改为备份引擎环境中的 `POLYCOPY_DB_PATH`（`4850f7b`） | Claude | [PR #44](https://github.com/karabobo/polycopy-engine/pull/44) | `@RELEASES.md` — “8.220.180.39 两笔漏记成交的人工对账 — 2026-11-05 23:32 CST” |
| OPS-09 | 8.220.180.39 信号源健康排查 | 2026-11-03 16:06 CST：引擎/通知运行，队列与资金无积压；REST /activity 自日志 12:35:59 起返回 410（v1 退役），30 分钟内两名 Leader 合计失败 60 次。只读 curl 验证 v2 可用，最新交易均早于本轮部署；v2 字段及游标分页修复、回填落后/恢复告警已实现；完整 Rust 995 项、SDK 65 项、通知 30 项及严格 Clippy 通过，两轮独立双人审查通过，包含重复游标回归；6571a61 已于 16:42 CST 本地构建部署，两个回填游标追上，11 条历史信号按时效拒绝，未增加订单 | Codex | `codex/fix-data-v2` | `@docs/SERVER_DEPLOYMENT.md` — “2026-11-03 信号源只读核验” |
| OPS-08 | 8.220.180.39 部署及运行 | 6571a61／schema 41；OPS-09 本地构建部署，16:42 CST 恢复运行及 REST v2 回填；缓存正常，未关闭对账事项 0，配置不变 | Codex | `codex/deploy-8-latest` | `@RELEASES.md` — “8.220.180.39 REST v2 修复部署 — 2026-11-03 16:42 CST” |
| CONFIG-05 | 8.220.180.39 双 Leader 跟单规则 | 固定 5 USDC 与 10%／5 USDC 上限配置保留，2 美分严格上限修复已部署；两个 Leader 的新版本自然提交与一小时 GTD 样本待观察 | Codex | [PR #41](https://github.com/karabobo/polycopy-engine/pull/41) | `@docs/SHARED_FUNDING.md` — “FUND-12 修复行为” |
| FUND-12 | 零预算熔断、空 FAK 响应与价格上限修复 | f5c14f8 已本地构建部署并恢复；989 项测试、严格 Clippy 通过。认证历史与独立 RPC 核验首单无成交窗口，历史零支出保留，过期未提交意图已关闭。PR #41 已合并 main（13c9258）；两轮独立双人审查、991 项本地测试、严格 Clippy 与 PR CI 全通过；诊断补充已随 main 8bee7c7 本地构建部署 | Codex | [PR #41](https://github.com/karabobo/polycopy-engine/pull/41) | `@docs/SHARED_FUNDING.md` — “FUND-12 修复行为” |
| FUND-11 | 修复 GTD 互补代币成交漏查造成的资金重复扣留 | PR #38 已合并 main；本地构建 0998c23 并部署，3 笔历史占用合计 26.448 USDC 已由后台确认及后续快照全部覆盖；配置不变，跟单已恢复。4 项回归、完整 972 项测试及严格 Clippy 通过；CI 复核见发布记录 | Codex | [PR #38](https://github.com/karabobo/polycopy-engine/pull/38) | `@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “GTD 互补代币成交与资金确认（FUND-11）” |
| PERF-08 | 规划与派发解耦、短批次规划及积压持续唤醒 | PR #37 已合并 main，b33f988 已部署至 47.238.228.42；PR/main CI 全通过，13 个程序校验通过；无迁移，配置未变；2026-11-03 01:30 CST 启动、缓存就绪后恢复跟单，运行核验通过；延迟改善待自然样本验证 | Codex | [PR #37](https://github.com/karabobo/polycopy-engine/pull/37) | `@docs/CONCURRENT_EXECUTION.md` — “规划与派发解耦（PERF-08）”；`@RELEASES.md` — “47.238.228.42 PERF-08 部署（保留调查暂停） — 2026-11-03 01:20 CST” |
| OPS-06 | 核对 47.238.228.42 的独立部署状态 | 已完成：f6079a6，13 个程序校验通过；引擎及通知运行，交易开启，单通道、schema 38；缓存持续刷新，订单尝试全部终态。与远端 main 仅文档差异；现有远程部署脚本仍固定指向 8.220.180.39，已明确标注 | Codex | | [`@RELEASES.md` · 47.238.228.42 部署状态核对 — 2026-11-02 04:27 CST](RELEASES.md#4723822842-部署状态核对--2026-11-02-0427-cst) |
| OPS-05 | Stop deployment on 8.220.180.39, verify local backups and remove old build directories; redeployment deferred | Completed 2026-11-02: all six project services/timers stopped; local archive verified (3,357 files, 56 SQLite databases); removed ten old target directories (~10.2 GiB), preserved current/previous binaries and all source/data/config backups; retained-file hashes and current binary manifest passed. No redeployment | Codex | | [`@RELEASES.md` · Production releases](RELEASES.md#production-releases) |
| FUND-10-STARTUP | Warm venue cash cache while operator fuse remains paused | Merged via PR #35 and deployed 9d39bc7; 935 tests, strict Clippy, release compilation and all CI passed. Real-process acceptance passed on Linux CI. Production paused warmup verified over four samples: snapshots advancing, no refresh errors or new orders. Explicit resume still required; see RELEASES | Codex | [PR #35](https://github.com/karabobo/polycopy-engine/pull/35) | [`@docs/OPERATIONS.md` · Operations](docs/OPERATIONS.md#operations) |
| FUND-10-RELEASE | Package and verify local Linux artifacts without replacing existing releases | Merged via PR #34 (fd64333), all PR CI gates passed; close guard and release tooling together: manifest persistence, immutable destination and safe no-argument probe; six script tests, 928 Rust tests, strict Clippy and existing artifact package check passed. Uploaded/verified on the execution host in release 834ae93 (see RELEASES); safe probe passed. Startup blocker fixed and warmup verified in 9d39bc7 via PR #35; trading not resumed | Codex | `codex/fund10-release-prep` / [PR #34](https://github.com/karabobo/polycopy-engine/pull/34) | [`@docs/OPERATIONS.md` · Operations](docs/OPERATIONS.md#operations) |
| FUND-10 | Remove synchronous BUY collateral reads using a venue-authoritative background snapshot and durable pending spend | Merged to main via PR #33 (b8fdcae): reviewed 540e812 core plus configuration preview; fair confirmation polling, attempt-specific maker price, transactional FAK fallback and verified fee retirement. 923 local tests, strict Clippy, standalone ingest and all PR CI gates passed. Additive migrations 0036–0038; default off. Cross-process runtime panel diagnostics deferred. Deployed 9d39bc7 with cache enabled and paused warmup verified; snapshots refresh normally. Trading not resumed, live BUY savings not yet measured (see RELEASES) | Codex | [PR #33](https://github.com/karabobo/polycopy-engine/pull/33) | [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · FUND-10: CLOB cash snapshots off the BUY hot path](docs/VENUE_CASH_CACHE_IMPLEMENTATION.md#fund-10-clob-cash-snapshots-off-the-buy-hot-path), [`@docs/adr/0003-venue-cash-authority-for-latency.md` · ADR 0003: Venue-authoritative cash snapshots for BUY latency](docs/adr/0003-venue-cash-authority-for-latency.md#adr-0003-venue-authoritative-cash-snapshots-for-buy-latency) |
| FUND-09 | RPC-based background cash refresh | Parked by owner direction; prior work remains on its independent branch, not integrated into FUND-10. No deployment/activation | Codex | `codex/funding-background-refresh` | [`@docs/adr/0003-venue-cash-authority-for-latency.md` · ADR 0003: Venue-authoritative cash snapshots for BUY latency](docs/adr/0003-venue-cash-authority-for-latency.md#adr-0003-venue-authoritative-cash-snapshots-for-buy-latency) |
| PERF-07 | 补充分段计时并部署至 47.238.228.42，观察首次提交长尾与 FAK 转 GTD 延迟 | 计时随 b33f988 安装；累计 35 个自然提交均有分段字段，3 个双提交呈现元数据预热和 GTD 市场查询延迟，首次调用 >800ms 样本为 0；2026-11-03 01:30 CST 已恢复运行。原定时任务在应用中不存在，未重新创建；匿名计数和案例指纹已重建保留。PERF-08 的自然提交计时待核验 | Codex | [PR #36](https://github.com/karabobo/polycopy-engine/pull/36) / [PR #37](https://github.com/karabobo/polycopy-engine/pull/37) | `@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “分段计时与观测部署（PERF-07）”；`@RELEASES.md` — “47.238.228.42 PERF-08 部署（保留调查暂停） — 2026-11-03 01:20 CST” |
| PERF-06 | 分别定位 47.238.228.42 的首次提交长尾及双提交耗时 | 只读定位完成：首次调用长尾 1271／1779ms，计时包含 SDK 成交补查，现有日志无法拆出纯 POST；7 笔均为 FAK 无匹配转 GTD，第二次调用 268–278ms，慢样本主要多出提交前 433–459ms 及提交间 226–234ms。具体接口归因需补分段计时，未部署或修改执行逻辑 | Codex | | `@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “47.238.228.42 的首次提交长尾与 FAK 转 GTD 耗时定位（2026-11-02）” |
| PERF-05 | 比较 47.238.228.42 与 8.220.180.39 的实际交易延迟 | 已完成只读聚合：BUY 36 对 142 笔；首次下单往返 P50 为 273.5 对 402.5ms；单次提交总耗时 P50 为 420 对 652ms。多次提交仅 7 笔，总耗时中位数较高；规划等待及长尾仍需定位。服务器、交易配置均未改动 | Codex | | [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · 47.238.228.42 与 8.220.180.39 的延迟观测（2026-11-02）](docs/VENUE_CASH_CACHE_IMPLEMENTATION.md#4723822842-与-822018039-的延迟观测2026-11-02) |
| PERF-04 | Existing BUY sample: FAK outcome/fallback cost and submit-tail correlations | Read-only analysis; 56 BUY denominator to be checked per intent. Unknown fees/fill timestamps/request overlap stay unknown. No strategy changes | Codex | | [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · Separate B: existing sample analysis (Codex, read-only)](docs/VENUE_CASH_CACHE_IMPLEMENTATION.md#separate-b-existing-sample-analysis-codex-read-only) |

| FUND-06 | Remove synchronous BUY balance reads (~220 ms observed); reuse local reservations and implement a bounded cash cutover | Merged to main via PR #30 (`54cbb09`): atomic cash generations (migration 0034), covered-receipt replay guard, retained obligations, cash-cutover dry-run/apply and startup/background recovery. 852 tests passed with default scheduling; strict Clippy passed. Periodic refresh waits for idle without blocking healthy GTD work. Code installed in `9d39bc7`, schema 38; shared-funding enrollment remains empty, so cash cutover is not activated. Actual-account activation and live measurements remain pending; PERF-03 subsequently merged via PR #31 | Codex | `codex/funding-cash-cutover` / [PR #30](https://github.com/karabobo/polycopy-engine/pull/30) | [BUY latency cutover plan](docs/SHARED_FUNDING.md#buy-latency-cash-cutover-implemented-not-activated) |
| EXEC-05 | Prevent premature GTD accounting: polling, recovery and cancel confirmation require settled fill evidence; retain unresolved obligations and restart idempotency. Historical correction is design only | Merged to main via PR #29 (6cd1172); failing regressions reproduced before fixes; complete maker settlement gates polling/recovery/cancel confirmation, retains unresolved obligations and restart idempotency. 826 tests, strict Clippy and PR CI passed; historical correction remains a proposal. Not deployed; production unchanged | Codex | `fix/gtd-settlement-accounting` / [PR #29](https://github.com/karabobo/polycopy-engine/pull/29) | [`@docs/SHARED_FUNDING.md` · Shared funding module](docs/SHARED_FUNDING.md#shared-funding-module) |
| OPS-04 | Owner-authorized deploy and trading resume of reviewed main `e47e223`; preserve risk settings and existing venue-balance funding path | Completed: deployed `e47e223` and resumed at 14:13 CST on 2026-10-26; schema 33, single engine and feed recovery verified. Existing funding/strategy configuration preserved; no fresh-fill timing sample yet | Codex | `codex/deploy-main-20261026` | [`@docs/OPERATIONS.md` · Operations](docs/OPERATIONS.md#operations), [`@RELEASES.md` · Production releases](RELEASES.md#production-releases) |
| OPS-01 | Decide rollback procedure for migration 0023; verify binary/schema compatibility rather than assuming a symlink rollback | Owner decision needed | Owner; implementation unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| EXEC-01 | Verify current proportional SELL implementation/review/release status before scheduling remaining work | Needs verification | Unassigned | `fix/proportional-sell` (legacy record) | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) |
| EXEC-02 | Decide whether the share-capped FAK canary is still needed; execution requires owner authorization | Owner decision needed | Owner | | [`@docs/PHASE_0_5_CANARY_REPORT.md` · Phase 0.5 CLOB submission-safety canary](docs/PHASE_0_5_CANARY_REPORT.md#phase-05-clob-submission-safety-canary) |
| EXEC-03 | FAK-first fallback pricing: use immutable original FAK ceiling and budget, align to market tick without a second leader-price floor; retain fixed shares, funding gates and existing retry lifecycle | Merged via PR #21; final CI passed. Separate failing-test/fix commits cover price-limit loss and fixed-share budget ratchet; 745 Rust tests and strict Clippy passed. No cancel/replace; code deployed in `e47e223` on 2026-10-26 (see RELEASES) | Codex | `codex/fak-fallback-pricing` / [PR #21](https://github.com/karabobo/polycopy-engine/pull/21) | [`@docs/SHARED_FUNDING.md` · Shared funding module](docs/SHARED_FUNDING.md#shared-funding-module) |
| EXEC-04 | Direct post-only pricing and bounded cancel/replace; preserve original price/budget/share limits, durable cancel confirmation and recovery, shared funding safety | Merged via PR #22; final PR CI passed and merge commit is e85f476. Owner-approved exact-order cancel acknowledgement plus later terminal matched quantity permits replacement only; old cash obligations remain until chain reconciliation. Test-first failure/replay/restart coverage; 761 Rust tests and strict Clippy passed. Additive migration 0031; code deployed in `e47e223` on 2026-10-26 (see RELEASES); no strategy override activated during deployment | Codex | `codex/post-only-limited-repricing` / [PR #22](https://github.com/karabobo/polycopy-engine/pull/22) | [`@docs/SHARED_FUNDING.md` · Shared funding module](docs/SHARED_FUNDING.md#shared-funding-module) |
| TEST-02 | 修复资金耗尽误触发并发熔断 | PR #39 合并 main，014e62a 本地构建并部署至 47.238.228.42；PR/main CI、完整 975 项测试、严格 Clippy 及 400 次重复测试通过。配置指纹未变，缓存和服务正常，已恢复原跟单状态；无迁移、SDK 或关键路径请求变更 | Codex | [PR #39](https://github.com/karabobo/polycopy-engine/pull/39) | `@docs/CONCURRENT_EXECUTION.md` — “并发资金耗尽的局部拒绝（TEST-02）”；`@RELEASES.md` — “47.238.228.42 TEST-02 并发资金拒绝修复 — 2026-11-03 03:08 CST” |
| TEST-01 | Close reliability evidence gaps: real process kill/restart, end-to-end startup and operator command coverage | Backlog | Unassigned | | [`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](docs/archive/concurrency-review-history.md#concurrent-runner-review-evidence) |
| PERF-01 | Measure live three-lane overlap/latency and tick_wait p90/p95 when an authorized observation window exists | Blocked on observation window | Unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes), [`@RELEASES.md` · Production releases](RELEASES.md#production-releases) |
| PERF-02 | Add immediate ingestion wakeups while other lanes are in flight and advisory execution-wait breakdown; test first, retain timer fallback, durable ownership, serialization and funding gates | Merged via PR #28 at `03e6f17` after review and green CI. Notification regression reproduced on base; 812 all-feature tests, strict Clippy and standalone ingest check passed. Timer fallback, replay/serialization/funding coverage and first-execution-only timing retained. No migration; deployed in `e47e223` on 2026-10-26; trading resumed (see RELEASES) | Codex | `codex/runner-wakeup-timing` / [PR #28](https://github.com/karabobo/polycopy-engine/pull/28) (base `74303d8`) | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| PERF-03 | Separate ordered decisions/reservations/accounting from bounded in-flight network requests; attribute results by durable order identity | Merged to main via PR #31 (`fd263b5`), after FUND-06 PR #30; coordinator fixed stored-capacity overflow, panel preview and token-ID ordering; 879 tests and strict Clippy passed. Main integration CI passed; migration 0035 installed in `9d39bc7`; `max_inflight_orders = NULL`, so enhanced scheduling remains disabled. Synthetic acceptance and reused lifecycle evidence documented; live latency/process-kill/HTTP peak not proven. Current enhanced_scheduling still requires shared_funding enrollment; venue cash cache alone does not enable PERF-03, and integration remains pending | Codex final review / mcode initial implementation | `codex/perf03-mcode-implement` / [PR #31](https://github.com/karabobo/polycopy-engine/pull/31) (FUND-06 merged first; main integration CI passed) | [`@docs/PERF_03_IMPLEMENTATION.md` · PERF-03 bounded independent execution: mechanical handoff](docs/PERF_03_IMPLEMENTATION.md#perf-03-bounded-independent-execution-mechanical-handoff), [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| FUND-01 | Measure venue balance-read lag and refusal/uncertain rates; do not infer block-bound settlement consistency | Backlog | Unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| FUND-02 | Implement shared durable funding reservations, receipt debits, evidence-bound quiescent rebasing and recovery; retain versioned post-only GTD and FAK-first strategies | Main integration merged via PR #18. Activation integration merged via [PR #19](https://github.com/karabobo/polycopy-engine/pull/19); code deployed in `e47e223` on 2026-10-26 (see RELEASES). Branch `fix/shared-funding-activation-prereq`: review must-fixes, expired pre-submit sweep, admission-close classification, health-proof negative control, off-path health renewal, `funding_control` operator tooling, in-engine startup activation bridge (restart check preserved; engine re-proves its own session; a restart with unfinished work defers and retries after the runner recovers, with accepted-GTD and expired-intent regressions; a maintenance request from a reconcile gate is durable and blocks auto-activation), and strictly read-only dry-run semantics. FAK taker-fill `OrderFilled` layout confirmed against six existing real fills. FUND-03 is integrated; shared funding remains unenrolled. Actual-provider/account evidence and any required owner-approved canary remain prerequisites for separate activation | Codex | `fix/shared-funding-activation-prereq` | [`@docs/SHARED_FUNDING.md` · Shared funding module](docs/SHARED_FUNDING.md#shared-funding-module) |
| FUND-03 | Extend the zero-fill FAK absence window through submission plus the existing 30-minute settlement margin; preserve fresh cash anchors, 128-confirmation boundaries, dual-RPC controls and cash-flow vetoes | Merged via PR #20; 742 Rust tests, strict Clippy and CI passed. Nonzero FAK and GTD unchanged. Code deployed in `e47e223` on 2026-10-26 (see RELEASES); shared funding remains unenrolled | Codex | `codex/funding-fak-window` | [`@docs/SHARED_FUNDING.md` · Shared funding module](docs/SHARED_FUNDING.md#shared-funding-module) |
| FUND-04 | Fix funding status totals for retained cancel holds and cross-process read-only health diagnostics; preserve trading-session and lease gates | Merged via [PR #23](https://github.com/karabobo/polycopy-engine/pull/23) at e0a8990 after two independent reviews and green CI; 764 local Rust tests and strict Clippy passed. Trading session/lease gates unchanged; code deployed in `e47e223` on 2026-10-26 (see RELEASES); shared funding remains unenrolled | Codex | `codex/funding-diagnostics` | [`@docs/SHARED_FUNDING.md` · Shared funding module](docs/SHARED_FUNDING.md#shared-funding-module) |
| FUND-05 | Implement complete-history bootstrap and segmented reconciliation without skipping obligations or relaxing evidence | Merged via [PR #24](https://github.com/karabobo/polycopy-engine/pull/24) at a1f4537 after green CI and two independent reviews. Complete historical obligations, non-authoritative checkpoints and atomic adoption; 780 local tests and strict Clippy passed. Additive migration 0032; actual-provider/account dry run pending; code deployed in `e47e223` on 2026-10-26 (see RELEASES); shared funding remains unenrolled | Codex | `codex/funding-history` | [`@docs/SHARED_FUNDING.md` · Complete-history bootstrap and segmented reconciliation](docs/SHARED_FUNDING.md#complete-history-bootstrap-and-segmented-reconciliation) |
| REVIEW-01 | Obtain full review report and triage remaining Medium/Low items beyond M1/M2/M5 | Blocked on review report | Unassigned | | |
| RESEARCH-01 | Review leader 2/3/4 sizing, slippage, fees, latency, SELL following and P&L over an identified settings/window | Backlog | Unassigned | | [`@docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md` · Polymarket public outcome, trade, and PnL research](docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md#polymarket-public-outcome-trade-and-pnl-research) |
| INGEST-01 | Assess conflicting valid outcome indices between feeds and historical unsupported-index rows; sentinel rejection does not resolve or replay them | Backlog | Unassigned | | [`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](docs/DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds), [`@RELEASES.md` · Production releases](RELEASES.md#production-releases) |
| INGEST-02 | Prioritize reducing signal identity ambiguity; assess pending-first discovery and redundant Activity WS without production changes | Read-only comparison and offline group-association prototype complete. Added an active BTC 5-minute research address for a separate 45-minute window; dual-RPC receipt closure and second-exchange replay verified. Historical duplicate-field fills can be preserved as complete groups; paging, price discrepancies and SELL cash direction remain explicit. Research prerequisites integrated via PR #25; durable execution integration is tracked in INGEST-03. No deployment or trading resume | Codex | `codex/pending-signal-observation` (base `eb721fb`) | [`@docs/PENDING_SIGNAL_LONG_REPORT.md` · Pending 信号只读比较与减少歧义方案](docs/PENDING_SIGNAL_LONG_REPORT.md#pending-信号只读比较与减少歧义方案), [`@docs/PENDING_SIGNAL_LONG_SOURCES.md` · Target-account pending study: source and provider checks](docs/PENDING_SIGNAL_LONG_SOURCES.md#target-account-pending-study-source-and-provider-checks), [`@docs/PENDING_SIGNAL_DESIGN.md` · Pending 优先信号：设计与只读验证](docs/PENDING_SIGNAL_DESIGN.md#pending-优先信号设计与只读验证) |
| INGEST-03 | Durable Activity fill groups, confirmed member identities and unique per-account execution rights; test cross-source replay, partial fills and restart recovery | Merged via PR #25 at aef80e6 after green PR CI and two independent reviews; 797 local Rust tests, strict Clippy and 10 offline decoder tests passed. Additive migration 0033. Automatic extra-member confirmation requires explicit signal RPC configuration; aggregate-only conflicts remain unresolved. Standalone `ingest` build failure recorded at this integration is addressed separately in BUILD-01. Deployed in `e47e223` on 2026-10-26; trading resumed (see RELEASES) | Codex | `codex/signal-group-entitlements` / [PR #25](https://github.com/karabobo/polycopy-engine/pull/25) | [`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](docs/DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds) |
| INGEST-04 | Official Activity WS connection pool and connection-level observation; preserve group claims, restart idempotency and financial gates | Merged via PR #27 at 0e7ac64 after green CI and diff review. Independent reader leases, bounded receiver queue, durable connection provenance and read-only coverage reports; loopback tests cover duplicate delivery, disconnect, reconnect, database reopen, abort and SQLite lock delay. 807 all-feature tests, strict Clippy, standalone ingest all-target check and 167 ingest library tests passed. This PR adds no migration or pending execution. Deployment preparation checked stopped service and schema 26; full main rollout requires 0027–0033 and separate funding/signal RPC activation checks. Deployed in `e47e223` on 2026-10-26; trading resumed (see RELEASES) | Codex | `codex/activity-ws-multiconnection` / [PR #27](https://github.com/karabobo/polycopy-engine/pull/27) | [`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](docs/DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds) |
| BUILD-01 | Fix standalone `ingest` compilation without enabling execution; preserve shared budget-window validation bounds | Merged via PR #26 at a023c0d after green PR CI and diff review; standalone ingest all-target compilation and 161 ingest library tests passed; 798 all-feature tests and strict Clippy passed. CI regression was committed and reproduced both missing execution-gated imports before the fix. Budget-window values and public constant paths preserved. No migration; deployed in `e47e223` on 2026-10-26; trading resumed (see RELEASES) | Codex | `codex/standalone-ingest-build` / [PR #26](https://github.com/karabobo/polycopy-engine/pull/26) | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) |
| DOC-02 | Consolidate panel behavior/history, retain unresolved actions and remove obsolete identity text | Ready for review | Documentation agent | `docs/topic-consolidation` / [PR #11](https://github.com/karabobo/polycopy-engine/pull/11) | [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明), [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) |
| OPS-02 | Establish evidence for the panel apply/rollback workflow on the target host; local tests do not prove production use | Needs verification; any writes require owner scope | Unassigned | | [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明) |
| OPS-03 | Assess pre-build disk checks and release-retention policy; current deploy script preserves old releases, so automatic deletion needs a separate decision | Backlog | Unassigned | | [`@docs/OPERATIONS.md` · Operations](docs/OPERATIONS.md#operations) |
| OPS-07 | 核实 GTD 结算熔断并修复恢复 | 已完成：认证历史与双 RPC 证明成交一致，备份和副本预演后用既有工具恢复记账；无未决事项，缓存就绪后恢复；其后因 leader2 密集信号主动暂停。停机时具体缺失字段未能重建，未部署推测性规则变更 | Codex | `be849ee` 运行版本 | `@RELEASES.md` — “47.238.228.42 结算对账与恢复 — 2026-11-02 23:38 CST” |
| CONFIG-04 | leader1 挂单延长至市场结束 | 已合并 main 并应用 be849ee／schema 40；仅 leader1 至市场结束，leader2 及旧订单保持。959 项测试、Clippy 通过；配置与备份比对通过；结算对账后于23:38 CST恢复服务 | Codex | `codex/leader-market-close` | `@docs/LEADER_ORDER_EXPIRY.md` — “配置” |
| CONFIG-03 | 按 Leader 事件成交金额分档配置 BUY 跟单量 | 已合并 main 并部署 a4204ee 至 47.238.228.42；955 项测试、严格 Clippy 和 main CI 通过，schema 39。原有配置哈希一致，档位全部 NULL，保持原跟单规则及执行状态；固定金额、比例与跳过可逐档混用 | Codex | `main` / `a4204ee` | `@docs/LEADER_NOTIONAL_TIERS.md` — “配置设计” |
| CONFIG-02 | Make the operational leader/address roster easy to add, edit, disable, archive and restore while retaining ledger identity/history | Planning only, requested 2026-10-29. Existing config apply already supports membership changes; assess panel/archive UX and pending-work semantics before implementation. Independent of FUND-06/PERF-03 | Unassigned | | [`@PLAN.md` · Mutable leader roster](#mutable-leader-roster), [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明), [`@docs/adr/0001-trading-config-apply-is-declarative.md` · Trading Config apply disables any Leader left out of it](docs/adr/0001-trading-config-apply-is-declarative.md#trading-config-apply-disables-any-leader-left-out-of-it) |
| CONFIG-01 | Identify whether the old local trading-config copy still exists and is used before proposing removal; verify old leader-setting requests against current intent | Needs verification | Unassigned | | [`@docs/archive/ops-panel-implementation.md` · Historical panel implementation plan](docs/archive/ops-panel-implementation.md#historical-panel-implementation-plan) |
| ARCH-01 | Restore venue dependency direction and add a parsed-source regression; align runtime documentation and locked CI | Merged in PR #13; deployed a877a79 on 2026-10-24 (see RELEASES) | Codex | `codex/architecture-governance` / [PR #13](https://github.com/karabobo/polycopy-engine/pull/13) | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) |
| ARCH-02 | Verified all source paths and endpoint IDs; qualified the shared library source mapping, corrected external flags and SQLx/scratch-copy relationships. Preserve runtime containers; shared-directory and external-endpoint recognition still limit the scanner | Model corrections complete; remaining scanner limitation documented | Codex | [PR #13 scope and evidence](https://github.com/karabobo/polycopy-engine/pull/13) | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Archyl source mapping and interpretation](docs/COPY_ENGINE_BLUEPRINT.md#archyl-source-mapping-and-interpretation) |

Previously listed WS/REST, venue-funding and notification implementation rows
are not carried forward as pending releases: deployment/integration history
supersedes those stale entries. Detailed old review narratives remain in the
[`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](docs/archive/concurrency-review-history.md#concurrent-runner-review-evidence) where useful;
other former status text remains in Git history at `4f714e5:docs/STATUS.md`.

RESEARCH-01 includes the old small-trade analysis before changing minimum trade
size. Archived setting requests require current verification. DOC-01 was merged
in [PR #10](https://github.com/karabobo/polycopy-engine/pull/10).

## BUY latency implementation sequence

Agreed direction (2026-10-29): shared funding and bounded in-flight requests
are complementary. Ordered cash mutations do not require serial network waits.
Keep these as two implementation steps, not one combined rewrite.

1. **FUND-06 first — remove the synchronous BUY balance read.** Complete atomic
   cash-baseline initialization, durable covered-receipt replay protection and
   startup/background integration using the existing shared reservations. Both
   FAK-first (including GTD fallback) and direct post-only retain their original
   price limits, fixed shares and funding constraints. The observed roughly
   220 ms per BUY is the removable request cost, not a measured end-to-end
   improvement from this implementation. Historical position attribution work
   remains separate from this latency goal.
2. **PERF-03 next — shorten the submission entry and track bounded in-flight
   work.** Persist the decision, reserve funds and record submission ownership
   in short ordered transactions before sending. End the database transaction
   before network I/O. Subject to available funding and concurrency limits,
   independent orders may overlap their network requests; responses are
   attributed by durable attempt/order identity and applied atomically and
   idempotently, regardless of arrival order. Reuse the funding module rather
   than introducing a second balance or reservation authority.

The current runner already overlaps work across lanes and refills idle lanes;
its one-operation-per-lane rule can still make unrelated orders on the same
lane wait behind a slow request. PERF-03 should separate this network wait from
ordered admission while preserving dependency serialization for
`(account_id, token_id)`. Sending a request alone does not make dependent work
safe to run. Do not alter the persisted schedule while non-terminal work exists.
An uncertain submission keeps its cash obligation and is recovered by exact
order lookup before a release or further submission. Confirmed receipts move reserved cash into accounted spend exactly once.
Restart recovery must retain in-flight ownership and prevent duplicate execution.

Verification for PERF-03 starts with regressions for reversed response order,
shared-account reservation contention, timeout/late receipts, duplicate replies,
restart recovery and same-token dependencies. Demonstrate that a slow request
does not block eligible independent work and that the in-flight limit is enforced.
Measure scheduling wait separately from submission RTT: overlap targets queueing,
not the venue's own response time. Compare live outcomes in a rollout observation window. Use ordered state transitions around bounded network requests.

## PERF-03 implementation slices (implementation complete; review pending)

Scope agreed 2026-10-30: reduce scheduling wait behind independent network
requests after FUND-06. Keep FUND-06 review isolated; implementation must include
its reviewed fixes before integration. No deployment or cash activation is
included. No new order forms, pricing changes, historical corrections or roster
changes. Reuse existing attempt transitions and cash authority; do not build a
second order ledger or add network calls to the signal hot path.

### 1. Prove the scheduler change with failing regressions

Use deterministic venue barriers, not timing sleeps: two independent token/market
heads on the same persisted shard; hold A's response and require B to reach the
venue before releasing A. Verify the global bound, same-token persisted ordering,
same-market exclusion, earliest-deadline selection among eligible heads, and no
starvation of due polls/recovery. Commit and run failures before implementation.
Keep the current legacy scheduler behavior covered when the option is disabled.

### 2. Separate lane assignment from active-work capacity

Keep shard algorithm/version/lane count unchanged. Select eligible token queue
heads beyond the first busy head on a shard. Acquire intent ownership and
nonblocking token/market ownership in the existing total order; skip blocked
candidates without letting waiting tasks consume all available capacity. These
existing dependency guards remain held through execution/result application.

Introduce an explicit bounded active-work capacity independent of shard count;
wire it through unified Trading Config with validation, a compatibility default
that retains the existing scheduler, and startup application for the first slice.
No live concurrency resizing in this slice. Maintain a separate bounded lookup
budget so submissions cannot starve recovery/polling; document the combined
network bound, including each strategy's sequential fallback/retry calls.
Do not create an unbounded queue of spawned futures or reserve cash for work
waiting indefinitely for capacity.

Enhanced overlap requires shared-funding admission for the account; keep the
existing path for unenrolled accounts. Ordered decision/preparation/reservation
and durable submission marking must finish before network submission, with no
DB transaction held over HTTP. Recheck deadline, admission and health at the
existing submission boundary. Preserve full cash obligations until the existing
verified lifecycle completes their conversion/release. FAK fallback and direct
post-only cancel/replace remain sequential within each intent.

### 3. Independently apply results and recover ownership

Reuse durable intent/attempt/order identities and atomic idempotent receipt
application. In-memory completion only wakes the scheduler; it is not evidence
that an order failed or funds can be released. Release capacity on completion
without dropping a possibly submitted obligation. Timeout, task cancellation or
panic after submission marking retains uncertainty and follows exact-order
recovery; it must not cause a new envelope to be sent automatically.

Add reversed-response, duplicate/late response, shared-cash contention and
transaction-failure regressions. Reopen a real test database at preparation,
submission-marking and post-send/pre-apply boundaries; verify single execution
ownership and exactly-once accounting. Exercise GTD polling and cancellation
alongside new work, including admission closure while requests are in flight.
Existing fail-closed startup rules remain in force for uncertain submissions.

### 4. Validate queueing benefit and hand off

Run the full test suite and strict Clippy. Compare old/new scheduling with the
same deterministic workload and venue delays: independent same-shard work should
start before a slow response, total capacity must remain bounded, and dependent
work must not overtake. Report ready_wait, capacity/dependency waits, submit RTT,
completed/uncertain counts and cash invariants separately. Keep existing timing
field meanings; add capacity wait observation only if it cannot be derived.

Update CONCURRENT_EXECUTION and OPS_PANEL with the implemented contract, option
and rollback behavior in the implementation PR. A rollout comparison starts
with FUND-06 active and the enhanced scheduler disabled first, then enables the
scheduler, so balance-read removal and queueing gains remain distinguishable.

## Mutable leader roster

Requested 2026-10-29; plan only. Here "roster" means the configured leaders and
wallet aliases, not deletion of the execution database. Clarify a different
roster/database target before implementing if the owner means another store.

Current behavior already permits adding leaders, changing policies/display names,
and adding/removing enabled wallet aliases through Trading Config. Omitted
leaders and aliases are disabled rather than physically deleted (ADR 0001).
Leader identity is referenced by events, intents and position lots; retaining
those rows does not require keeping the leader on the active operational list.

Proposed scope:
- Reuse the existing config-apply and panel preview workflow for membership
  changes. Present add, disable, archive/remove-from-active-list and restore as
  clear operations. Keep archived entries available in history and avoid
  unintentionally reactivating them when exporting/reapplying configuration.
- Preserve stable leader IDs and historical wallet attribution. Change display
  names independently; do not repurpose an old leader identity for a new trader.
- Specify what happens to already planned work and existing positions when a
  leader is disabled: new-entry admission, pending/unsubmitted intents, accepted
  orders, recovery and later SELL following must have explicit semantics. Keep
  outstanding order recovery and cash obligations intact. Do not silently assume
  disabling a leader means flattening its positions or releasing its reservations.
- Validate disable/restore, alias changes/conflicts, configuration round trips,
  historical attribution and restart behavior with regression tests before code
  changes. This is separate from shared-funding activation and not a prerequisite
  for the BUY latency work.

Initial effort assessment: ordinary membership/policy changes are already
supported and low effort; a clear archive/restore panel workflow is small to
medium scope, subject to configuration round-trip behavior. Live hot reload and
new exit-only behavior are separate medium-scope extensions, not implied here.
Physical deletion of referenced leader/history rows is a larger data-lifecycle
change and is not needed to make the roster adjustable; it is outside this plan.
