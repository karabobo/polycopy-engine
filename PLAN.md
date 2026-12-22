# Current work

Iteration: consolidate panel documentation and remove obsolete project-origin text.
Repository records migrated on 2026-10-23.
项目采用多服务器独立部署。各服务器当前版本与运行状态只在
`@docs/OPERATIONS.md` — “服务器与命令目标” 的状态表维护，部署经过见 `@RELEASES.md` — “Production releases”。

The coordinator assigns tasks here. Update the corresponding row on assignment,
substantive blocking/unblocking, merge completion or cancellation; keep ongoing
progress and verification in the PR. IDs stay stable; avoid reordering others'
rows. Empty PR/ADR cells mean no link has been established, not missing paperwork.
At iteration end remove completed rows once durable knowledge and evidence have
homes; Git/PR history retains the work. Unassigned follow-ups are not commitments.

| ID | Task / completion evidence | State | Owner | Branch / PR | Relevant reference / ADR |
|---|---|---|---|---|---|
| EXEC-37 | NEX 撮合引擎切换准备（2026-12-14） | Polymarket 2026-12-14 06:00–08:00 UTC 停盘切换到 NEX，合约、签名、接口路由不变。影响引擎的规则：`associate_trades` 废弃（GTD 成交核实与延迟 FAK 结算依赖它）、`FAILED` 不再是最终状态、同一成交编号可含多笔成交、事件可能乱序。处理方式与受影响代码见主题文档；切换当日 13:50–16:10（北京时间）暂停引擎 | 已部署 `caaa11e`（2026-12-10）；NEX 已于 2026-12-14 08:13 UTC 切换完成，期间引擎因用户 12-11 要求暂停而未交易；2026-12-16 起无跟单对象、无活动账本，文档“待核实”各项待新账本恢复交易后核对 | Claude | endriskolas96 PR #35 | `@docs/NEX_MIGRATION.md` — “NEX 撮合引擎切换准备（EXEC-37）” |
| PERF-11 | NEX 并行执行优化：默认增强调度、查询许可拆分且只覆盖网络、WS 回报非阻塞记账、同市场读写锁、定量元数据并发 | 已合并 main（`3346b14`，2026-12-16）；2026-12-22 随 `4decaa0` 部署到 8.220.180.39，但未交易，恢复交易需用户另行授权。待办：恢复交易后小额观察 `ready_wait`、`token_wait` 与交易所请求峰值（默认热容量 8） | Claude | `codex/nex-parallelism` / [PR #121](https://github.com/karabobo/polycopy-engine/pull/121) | [`@docs/NEX_PARALLELISM.md` · NEX 并行执行优化（PERF-11）](docs/NEX_PARALLELISM.md#nex-并行执行优化perf-11) |
| PERF-12 | GTD 市场信息预取：纯挂单与 FAK 回退的冷市场查询改为与盘口/FAK 并行（生产实测 26% 提交多等约 200ms） | 已合并 main（`22af768`，2026-12-16）；2026-12-22 随 `4decaa0` 部署到 8.220.180.39，但未交易，恢复交易需用户另行授权。待办：恢复交易后从 `market` 分段确认冷市场等待消失 | Claude | `codex/gtd-market-prefetch` / [PR #123](https://github.com/karabobo/polycopy-engine/pull/123) | [`@docs/NEX_PARALLELISM.md` · GTD 市场信息预取（PERF-12）](docs/NEX_PARALLELISM.md#gtd-市场信息预取perf-12) |
| PERF-13 | 冷市场元数据合并为一次读取；未准入意图重试节流 25 ms | 已合并 main（`d16a35c`，2026-12-22）；2026-12-23 随 `9de7c16` 部署到 8.220.180.39，但未交易，恢复交易需用户另行授权。待办：恢复交易后确认 `sizing` 冷查询约减半、`pending_cash_wait` 不再连续重跑 | Claude | `codex/hot-path-latency` / [PR #126](https://github.com/karabobo/polycopy-engine/pull/126) | [`@docs/NEX_PARALLELISM.md` · 冷市场一次读取与未准入重试节流（PERF-13）](docs/NEX_PARALLELISM.md#冷市场一次读取与未准入重试节流perf-13) |
| EXEC-38 | 同市场平衡买入按意图 id 查对侧持仓（原先误按事件 id 关联，两者不等时漏查对侧或读到其他市场的持仓） | 已合并 main（`820713c`，2026-12-22）；2026-12-23 随 `820713c` 部署到 8.220.180.39，但未交易，恢复交易需用户另行授权。只影响 `balance_within_market` 买入的数量；8.220.180.39 的归档账本从未启用该策略 | Claude | `codex/fix-same-market-lot-join` / [PR #129](https://github.com/karabobo/polycopy-engine/pull/129) | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| ARCH-02 | 架构整理：删除无生产调用的代码；拒绝/等待/熔断按类型判定，不再比较文案；对账单写入与过期取消各归一处 | 已合并 main（`4b5ec56`，2026-12-22）；2026-12-23 随 `820713c` 部署到 8.220.180.39，但未交易，恢复交易需用户另行授权。下单参数、数据库结构和持久化文案不变 | Claude | `codex/architecture-cleanup` / [PR #128](https://github.com/karabobo/polycopy-engine/pull/128) | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Dependency graph and review decisions](docs/COPY_ENGINE_BLUEPRINT.md#dependency-graph-and-review-decisions) |
| EVIDENCE-01 | 交易所证据优先，重规划成交确认、结算及执行链路 | 审计与规划完成，待实施；ADR 已更新；3秒只限首次信号为推荐方案，待采纳。DELAYED 35–42 的终态缺失已核实，失败原因未确认 | Codex | `codex/fix-fak-confirmed-settlement` | [交易证据与执行链路重规划](docs/TRADE_EVIDENCE_PLAN.md) |
| EXEC-18 | post-only 改价判定不可追溯 | 已退役：2026-12-15 改价替换随共享资金账本移除（历史记录见 git） | Claude | main | 已退役（`post_only_gtd_v1` 策略同步退役） |
| EXEC-09 | 执行回报与结算拆分 A–F、双单计时及飞书通知 | PR #43 已合并 main，随 `eea1579` 部署至 8.220.180.39（引擎未启动）。待办：G 阶段；生产 300ms 延迟未验证 | Codex | `codex/execution-feedback-pipeline` | `@docs/EXECUTION_FEEDBACK.md` — “本轮实现范围” |
| EXEC-06 | 8.220.180.39 全链路复查：信号→FAK→GTD→对账与市场去重 | 排查完成，优先级 1–3 由 EXEC-07/08 交付。待办：同步/异步结算口径统一 | Codex | `codex/audit-order-lifecycle` | `@docs/ORDER_LIFECYCLE_AUDIT_2026_11_03.md` — “已确认的问题与影响” |
| CONFIG-06 | leader1 改用固定滑点并修复买入限价向上取整越界 | 已取消：47.238.228.42 于 2026-12-05 停用，修复不再部署到该机。BUY 严格上限修复已在 main（f5c14f8），8.220.180.39 已随 FUND-12 部署 | Codex | `codex/fix-strict-price-tolerance` | `@docs/releases/2026-11.md` — “47.238.228.42 leader1 滑点调整为 2 美分 — 2026-11-03 03:35 CST”；`docs/SHARED_FUNDING.md`（2026-12-15 删除，见 Git 历史） — “买入滑点上限与价格步长” |
| FUND-09 | RPC-based background cash refresh | Parked by owner direction; prior work remains on its independent branch, not integrated into FUND-10. No deployment/activation | Codex | `codex/funding-background-refresh` | [`@docs/adr/0003-venue-cash-authority-for-latency.md` · ADR 0003: Venue-authoritative cash snapshots for BUY latency](docs/adr/0003-venue-cash-authority-for-latency.md#adr-0003-venue-authoritative-cash-snapshots-for-buy-latency) |
| PERF-07 | 补充分段计时并部署至 47.238.228.42，观察首次提交长尾与 FAK 转 GTD 延迟 | 已取消：分段计时曾随 b33f988 安装于 47.238.228.42；该服务器于 2026-12-05 停用，PERF-08 计时核验不再在该机进行 | Codex | [PR #36](https://github.com/karabobo/polycopy-engine/pull/36) / [PR #37](https://github.com/karabobo/polycopy-engine/pull/37) | `@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “分段计时与观测部署（PERF-07）”；`@docs/releases/2026-11.md` — “47.238.228.42 PERF-08 部署（保留调查暂停） — 2026-11-03 01:20 CST” |
| PERF-04 | Existing BUY sample: FAK outcome/fallback cost and submit-tail correlations | Read-only analysis; 56 BUY denominator to be checked per intent. Unknown fees/fill timestamps/request overlap stay unknown. No strategy changes | Codex | | [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · Separate B: existing sample analysis (Codex, read-only)](docs/VENUE_CASH_CACHE_IMPLEMENTATION.md#separate-b-existing-sample-analysis-codex-read-only) |
| FUND-06 | Remove synchronous BUY balance reads (~220 ms observed); reuse local reservations and implement a bounded cash cutover | PR #30 已合并；共享资金账本 2026-12-15 移除，不再启用 | Codex | `codex/funding-cash-cutover` / [PR #30](https://github.com/karabobo/polycopy-engine/pull/30) | 已退役（共享资金账本 2026-12-15 移除，现金权威统一为 `venue_cash_cache`） |
| OPS-01 | Decide rollback procedure for migration 0023; verify binary/schema compatibility rather than assuming a symlink rollback | Owner decision needed | Owner; implementation unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| EXEC-01 | Verify current proportional SELL implementation/review/release status before scheduling remaining work | Needs verification | Unassigned | `fix/proportional-sell` (legacy record) | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) |
| TEST-01 | Close reliability evidence gaps: real process kill/restart, end-to-end startup and operator command coverage | Backlog | Unassigned | | [`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](docs/archive/concurrency-review-history.md#concurrent-runner-review-evidence) |
| PERF-01 | Measure live three-lane overlap/latency and tick_wait p90/p95 when an authorized observation window exists | Blocked on observation window | Unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes), [`@RELEASES.md` · Production releases](RELEASES.md#production-releases) |
| PERF-03 | Separate ordered decisions/reservations/accounting from bounded in-flight network requests; attribute results by durable order identity | PR #31 已合并；`max_inflight_orders = NULL`，增强调度未启用。实盘延迟、进程中止与 HTTP 峰值未验证 | Codex final review / mcode initial implementation | `codex/perf03-mcode-implement` / [PR #31](https://github.com/karabobo/polycopy-engine/pull/31) (FUND-06 merged first; main integration CI passed) | [`@docs/PERF_03_IMPLEMENTATION.md` · PERF-03 bounded independent execution: mechanical handoff](docs/PERF_03_IMPLEMENTATION.md#perf-03-bounded-independent-execution-mechanical-handoff), [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| FUND-01 | Measure venue balance-read lag and refusal/uncertain rates; do not infer block-bound settlement consistency | Backlog | Unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| FUND-05 | Implement complete-history bootstrap and segmented reconciliation without skipping obligations or relaxing evidence | PR #24 已合并；共享资金账本 2026-12-15 移除 | Codex | `codex/funding-history` | 已退役（共享资金账本 2026-12-15 移除） |
| REVIEW-01 | Obtain full review report and triage remaining Medium/Low items beyond M1/M2/M5 | Blocked on review report | Unassigned | | |
| RESEARCH-01 | Review leader 2/3/4 sizing, slippage, fees, latency, SELL following and P&L over an identified settings/window | Backlog | Unassigned | | [`@docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md` · Polymarket public outcome, trade, and PnL research](docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md#polymarket-public-outcome-trade-and-pnl-research) |
| RESEARCH-02 | 观察 Polymarket 新一代合约 `polymarket-v2-external` 是否接入 CLOB | 已触发：2026-12-02 CLOB 首次出现 `"v":"v2"` 市场（leader 2 的天气市场），旧合约签名被拒并导致熔断，见 EXEC-30。官方 SDK 0.8.0 起支持 Exchange V3（`0xe3333700…00Aa`）持仓订单；支持工作转入 EXEC-31。2026-11-26 只读核对：当前 SDK 0.7.0 的 V2 订单签名对象（`0xE111…996B`／负风险 `0xe222…0F59`，域 `"Polymarket CTF Exchange"` 版本 `"2"`）与公开仓库 `Polymarket/ctf-exchange-v2` 的生产地址一致，无需改动。`Polymarket/polymarket-v2-external`（2026-09 建库）是另一套系统：PositionManager 加模块化市场，新交易合约 `0xe333…00Aa`，签名域 `"Polymarket Exchange"` 版本 `"1"`，订单去掉 `taker`／`expiration`，持仓编号改为结构化格式并通过 `migratePositions` 迁移旧持仓，与当前签名、代币编号及持仓批次不兼容；引擎与 SDK 均未引用。触发条件：官方 SDK 发布支持新交易合约的版本、CLOB `/version` 返回值变化或官方公告迁移。届时单独规划 SDK 升级、签名、代币编号映射、旧持仓迁移后的持仓批次与对账，按资金变更流程评审 | Triggered | Unassigned | | `@docs/VENDORED_DEPENDENCIES.md` — “`polymarket_client_sdk_v2`” |
| INGEST-01 | Assess conflicting valid outcome indices between feeds and historical unsupported-index rows; sentinel rejection does not resolve or replay them | Backlog | Unassigned | | [`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](docs/DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds), [`@RELEASES.md` · Production releases](RELEASES.md#production-releases) |
| DOC-02 | Consolidate panel behavior/history, retain unresolved actions and remove obsolete identity text | Ready for review | Documentation agent | `docs/topic-consolidation` / [PR #11](https://github.com/karabobo/polycopy-engine/pull/11) | [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明), [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) |
| OPS-02 | Establish evidence for the panel apply/rollback workflow on the target host; local tests do not prove production use | Needs verification; any writes require owner scope | Unassigned | | [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明) |
| OPS-03 | Assess pre-build disk checks and release-retention policy; current deploy script preserves old releases, so automatic deletion needs a separate decision | Backlog | Unassigned | | [`@docs/OPERATIONS.md` · Operations](docs/OPERATIONS.md#operations) |
| CONFIG-02 | Make the operational leader/address roster easy to add, edit, disable, archive and restore while retaining ledger identity/history | 随 OPS-11 W2 实现，待合并：迁移 0049 `archived_at`、统一配置 `archived` 字段、归档需无未完成工作、地址归属校验、重新启用重设 `activation_at`（不补跟停用期间成交）、网页名单一键操作 | Claude | `codex/web-panel-w2`
| CONFIG-01 | Identify whether the old local trading-config copy still exists and is used before proposing removal; verify old leader-setting requests against current intent | Needs verification | Unassigned | | [`@docs/archive/ops-panel-implementation.md` · Historical panel implementation plan](docs/archive/ops-panel-implementation.md#historical-panel-implementation-plan) |
2026-11-05 精简：移除了已完成且已有归宿的任务行（发布见 RELEASES，变更与验证见各 PR，
行为见主题文档），以及已完成的 FUND-06／PERF-03 实施顺序与切片（现见
`@docs/PERF_03_IMPLEMENTATION.md` — “PERF-03 bounded independent execution: mechanical handoff”）。
精简前的完整内容见 `79e73f3:PLAN.md`。
2026-12-15 精简：移除 42 行已合并/已部署/已完成的任务（ARCH-01；EXEC-29…EXEC-10 与 EXEC-07；
OPS-10、OPS-08…OPS-04；PERF-10/09；NOTIFY-01；CONFIG-08/07/05；SETTLE-03/02/01；
EVIDENCE-03/02；TEST-03；DOC-03；撤单报文留存）。证据见各 PR、RELEASES 与主题文档，
精简前的完整内容见 `965b197:PLAN.md`。仍带未完成待办、未部署或待决事项的行保留。
Previously listed WS/REST, venue-funding and notification implementation rows
are not carried forward as pending releases: deployment/integration history
supersedes those stale entries. Detailed old review narratives remain in the
[`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](docs/archive/concurrency-review-history.md#concurrent-runner-review-evidence) where useful;
other former status text remains in Git history at `4f714e5:docs/STATUS.md`.
RESEARCH-01 includes the old small-trade analysis before changing minimum trade
size. Archived setting requests require current verification. DOC-01 was merged
in [PR #10](https://github.com/karabobo/polycopy-engine/pull/10).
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
  changes. This is independent of the venue cash cache work and not a prerequisite
  for the BUY latency work.
Initial effort assessment: ordinary membership/policy changes are already
supported and low effort; a clear archive/restore panel workflow is small to
medium scope, subject to configuration round-trip behavior. Live hot reload and
new exit-only behavior are separate medium-scope extensions, not implied here.
Physical deletion of referenced leader/history rows is a larger data-lifecycle
change and is not needed to make the roster adjustable; it is outside this plan.
