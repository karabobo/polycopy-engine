# Documentation navigation

Start with [`@AGENTS.md` · polycopy-engine：代理工作指南](../AGENTS.md#polycopy-engine代理工作指南), [`@PLAN.md` · Current work](../PLAN.md#current-work) and the latest
[`@RELEASES.md` · Production releases](../RELEASES.md#production-releases); then load only references relevant to the task.

## Current references

| Topic | Read here | Use |
|---|---|---|
| Project and local commands | [`@README.md` · polycopy-engine](../README.md#polycopy-engine) | Build and entry points; phase narratives are background |
| Vocabulary | [`@CONTEXT.md` · Polycopy Engine](../CONTEXT.md#polycopy-engine) | Shared domain terms |
| Implementation intent | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) | Execution intent and financial correctness; phase labels organize the design |
| Execution lanes | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) | Runner design and residual risks; old shadow-funding reviews are historical |
| BUY collateral latency work | [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · FUND-10: CLOB cash snapshots off the BUY hot path](VENUE_CASH_CACHE_IMPLEMENTATION.md#fund-10-clob-cash-snapshots-off-the-buy-hot-path), [`@docs/adr/0003-venue-cash-authority-for-latency.md` · ADR 0003: Venue-authoritative cash snapshots for BUY latency](adr/0003-venue-cash-authority-for-latency.md#adr-0003-venue-authoritative-cash-snapshots-for-buy-latency) | Opt-in venue snapshots, pending spend, implementation and acceptance checks |
| Leader 挂单期限 | [`@docs/LEADER_ORDER_EXPIRY.md` · 按 Leader 配置挂单期限](LEADER_ORDER_EXPIRY.md#按-leader-配置挂单期限) | 固定 200 秒或至市场结束、GTD 期限和恢复 |
| Leader 金额分档（已部署、未启用） | [`@docs/LEADER_NOTIONAL_TIERS.md` · 按 Leader 成交金额分档的跟单配置](LEADER_NOTIONAL_TIERS.md#按-leader-成交金额分档的跟单配置) | 混合档位配置及 47.238.228.42（已停用）的历史金额分布 |
| 市场名额与 GTD 可用性 | [`@docs/MARKET_ENTRY_LIFECYCLE.md` · 市场入场名额与 GTD 可用性](MARKET_ENTRY_LIFECYCLE.md#市场入场名额与-gtd-可用性) | 无成交释放、BUY/SELL 分离及缓存最小量预判 |
| 交易证据与执行链路重规划 | [交易证据与执行链路重规划](TRADE_EVIDENCE_PLAN.md) | 已确认 ADR、全链路审计、证据合同、taker delay/GTD 时效建议与待实施步骤 |
| Execution feedback | [`@docs/EXECUTION_FEEDBACK.md` · 执行回报与结算落盘（EXEC-09）](EXECUTION_FEEDBACK.md#执行回报与结算落盘exec-09) | A/B 状态与事务、C 认证回报与补查、D 零成交续接与等待、E 派发与并发、双单计时、飞书待结算通知 |
| 离线延迟压测 | [`@docs/EXECUTION_LATENCY_BENCHMARK.md` · 测量范围](EXECUTION_LATENCY_BENCHMARK.md#测量范围) | EXEC-09 F 的模拟网络矩阵、预热、计时口径与结果 |
| Shared funds and strategy versions | [`@docs/SHARED_FUNDING.md` · Shared funding module](SHARED_FUNDING.md#shared-funding-module) | Module contract, evidence requirements and deferred activation |
| Signal ingestion | [`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds) | WS/REST groups, receipt members, execution claims and durable planning |
| Pending signal research | [`@docs/PENDING_SIGNAL_DESIGN.md` · Pending 优先信号：设计与只读验证](PENDING_SIGNAL_DESIGN.md#pending-优先信号设计与只读验证), [`@docs/PENDING_SIGNAL_LONG_REPORT.md` · Pending 信号只读比较与减少歧义方案](PENDING_SIGNAL_LONG_REPORT.md#pending-信号只读比较与减少歧义方案) | Proposed decoding/dedup/failure boundaries, complete-group association and read-only evidence; not executable policy |
| Operations | [`@docs/OPERATIONS.md` · Operations](OPERATIONS.md#operations), [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](OPS_PANEL.md#跟单操作面板使用说明) | Operator commands and configuration |
| Web 面板 | [`@docs/WEB_PANEL_DESIGN.md` · Web 面板设计](WEB_PANEL_DESIGN.md#web-面板设计) | OPS-11：W1 只读看板、W2 配置编辑与 Leader 名单管理（CONFIG-02）的用法、提权与部署；W3 离线回测为设计稿 |
| Deployment boundary | [`@docs/SERVER_DEPLOYMENT.md` · Server deployment](SERVER_DEPLOYMENT.md#server-deployment), [`@docs/LIVE_PROGRESSION_RUNBOOK.md` · Persistent execution and optional live-progression runbook](LIVE_PROGRESSION_RUNBOOK.md#persistent-execution-and-optional-live-progression-runbook) | Build, installation, runtime configuration and startup procedures |
| Deployment preflight example | [`@docs/DEPLOYMENT_PREPARATION.md` · Deployment preparation — Activity WS pool](DEPLOYMENT_PREPARATION.md#deployment-preparation--activity-ws-pool) | 2026-10-25 preflight, migration checklist and rollback procedure |
| NEX 撮合引擎切换 | [`@docs/NEX_MIGRATION.md` · NEX 撮合引擎切换准备（EXEC-37）](NEX_MIGRATION.md#nex-撮合引擎切换准备exec-37) | 2026-12-14 切换时间表、影响引擎的规则、受影响代码与处理、待核实项 |
| Venue integration | [`@docs/INTL_CLOB_SDK_BOUNDARY.md` · Polymarket Intl CLOB SDK boundary](INTL_CLOB_SDK_BOUNDARY.md#polymarket-intl-clob-sdk-boundary), [`@docs/VENDORED_DEPENDENCIES.md` · Vendored dependencies](VENDORED_DEPENDENCIES.md#vendored-dependencies) | Adapter/dependency constraints |
| Read-only observations | [`@docs/BOOK_OBSERVATION.md` · Order-book observations (diagnostic only)](BOOK_OBSERVATION.md#order-book-observations-diagnostic-only) | Book sampling |
| Research | [`@docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md` · Polymarket public outcome, trade, and PnL research](POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md#polymarket-public-outcome-trade-and-pnl-research) | Public interfaces, evidence collection and P&L interpretation |
| On-chain signal decision | [`@docs/adr/0005-exchange-v3-fill-signals.md` · ADR 0005: Exchange V3 fills as executable signals for V2 markets](adr/0005-exchange-v3-fill-signals.md#adr-0005-exchange-v3-fills-as-executable-signals-for-v2-markets) | Why V2-market fills come from Exchange V3 logs; scope, dedup and boundaries |
| V2 position source decision | [`@docs/adr/0006-v2-position-manager-balances.md` · ADR 0006: PositionManager balances as the strict position for V2 markets](adr/0006-v2-position-manager-balances.md#adr-0006-positionmanager-balances-as-the-strict-position-for-v2-markets) | Why V2-market strict positions read the PositionManager on chain; routing, strictness and boundaries |
| Configuration decision | [`@docs/adr/0001-trading-config-apply-is-declarative.md` · Trading Config apply disables any Leader left out of it](adr/0001-trading-config-apply-is-declarative.md#trading-config-apply-disables-any-leader-left-out-of-it) | Rationale for declarative apply; current behavior belongs in the panel topic |

## Where code belongs

Use this module map with the implementation and tests when selecting a change location.

```text
src/bin/                   CLI/service entry points and wiring
src/copytrading/
  ingest/                  WS/REST ingestion and canonicalization
  plan.rs                  Durable event-to-intent planning
  execute.rs, prepare.rs   Execution decisions and envelope preparation
  orchestrate/             Order lifecycle orchestration
  persistent.rs, db.rs     Durable state and database support
  runner*.rs, gate.rs      Scheduling, dispatch and runtime admission
  funds.rs, reconcile.rs  Funding admission and recovery/reconciliation
  ops/                     Operator interface
src/venue/                 Venue API boundary and adapters
migrations/                Versioned database changes
```

For a new signal source, trace ingestion into the canonical durable event and
planner; do not create an independent execution path. For sizing/order changes,
trace the decision, persisted intent and envelope preparation together. Receipt
and recovery changes must preserve transaction ownership and replay safety.
Venue protocol details belong at the adapter boundary, while CLI/UI code calls
the relevant engine/operator APIs. Record module-boundary problems in the affected task.

## Historical evidence and material to consult selectively

Keep these at their existing paths for now. Their old "live", "pending" or
"unsubmitted" wording is time-bound; use PLAN and RELEASES for current records.

- Phase evidence: [`@docs/PHASE_0_STATUS.md` · Phase 0 status](PHASE_0_STATUS.md#phase-0-status),
  [`@docs/PHASE_0_GHOST_REPORT.md` · Phase 0 GHOST verification report](PHASE_0_GHOST_REPORT.md#phase-0-ghost-verification-report), [`@docs/PHASE_0_5_CANARY_REPORT.md` · Phase 0.5 CLOB submission-safety canary](PHASE_0_5_CANARY_REPORT.md#phase-05-clob-submission-safety-canary),
  [`@docs/PHASE_7_VERIFICATION.md` · Phase 7: end-to-end verification](PHASE_7_VERIFICATION.md#phase-7-end-to-end-verification).
- Design history: [`@docs/LIVE_EXECUTION_HANDOFF.md` · Live execution handoff spec](LIVE_EXECUTION_HANDOFF.md#live-execution-handoff-spec),
  [`@docs/DRADIS_REFERENCE_BASELINE.md` · DRADIS reference baseline](DRADIS_REFERENCE_BASELINE.md#dradis-reference-baseline),
  [`@docs/archive/ops-panel-implementation.md` · Historical panel implementation plan](archive/ops-panel-implementation.md#historical-panel-implementation-plan).
  Remaining panel/deployment checks are tracked in PLAN.
- Superseded alternative: [`@docs/BLOCK_ANCHORED_COLLATERAL.md` · Block-anchored collateral snapshot and spend coverage](BLOCK_ANCHORED_COLLATERAL.md#block-anchored-collateral-snapshot-and-spend-coverage).
- [`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](archive/concurrency-review-history.md#concurrent-runner-review-evidence) preserves
  findings and retractions; permanent shadow-spend rules there were superseded.
- Diagnoses and handoffs: [`@docs/canary-production-drift-diagnosis.md` · Canary/production BUY-path drift diagnosis](canary-production-drift-diagnosis.md#canaryproduction-buy-path-drift-diagnosis),
  [`@docs/fixed-shares-sizing-handoff.md` · Fixed-shares BUY sizing, and same-market balancing: handoff](fixed-shares-sizing-handoff.md#fixed-shares-buy-sizing-and-same-market-balancing-handoff),
  [`@docs/fixed-shares-overfill-and-price-floor.md` · Fixed-shares BUYs can fill far above their target: one fix, one retracted](fixed-shares-overfill-and-price-floor.md#fixed-shares-buys-can-fill-far-above-their-target-one-fix-one-retracted),
  [`@docs/leader2-strategy-redesign-handoff.md` · Leader 2 strategy redesign: proportional sizing, no per-direction cap, maker-only execution](leader2-strategy-redesign-handoff.md#leader-2-strategy-redesign-proportional-sizing-no-per-direction-cap-maker-only-execution),
  [`@docs/gtd-market-end-lookup-bug.md` · Post-only GTD maker retry: end_date_iso does not mean what the code assumes](gtd-market-end-lookup-bug.md#post-only-gtd-maker-retry-end_date_iso-does-not-mean-what-the-code-assumes),
  [`@docs/gtd-maker-expiry-too-short.md` · GTD maker fallback is now 100% non-functional: GTD_MAKER_EXPIRY violates the venue's real minimum](gtd-maker-expiry-too-short.md#gtd-maker-fallback-is-now-100-non-functional-gtd_maker_expiry-violates-the-venues-real-minimum),
  [`@docs/maker-only-wrong-market-identifier-bug.md` · maker_only path calls market_spec_for_gtd with token_id instead of condition_id](maker-only-wrong-market-identifier-bug.md#maker_only-path-calls-market_spec_for_gtd-with-token_id-instead-of-condition_id),
  [`@docs/maker-only-post-only-crosses-book-bug.md` · maker-only GTD orders always cross the book at exact best_ask, halting the whole service](maker-only-post-only-crosses-book-bug.md#maker-only-gtd-orders-always-cross-the-book-at-exact-best_ask-halting-the-whole-service),
  [`@docs/poll-resting-gtd-404-permanently-blocks-startup.md` · poll_resting_gtd's unhandled 404 permanently blocks service startup, with no existing recovery path](poll-resting-gtd-404-permanently-blocks-startup.md#poll_resting_gtds-unhandled-404-permanently-blocks-service-startup-with-no-existing-recovery-path),
  [`@docs/size-ratio-maker-only-share-scale-bug.md` · size_ratio sizing produces 4-decimal share counts that every maker-only GTD order rejects](size-ratio-maker-only-share-scale-bug.md#size_ratio-sizing-produces-4-decimal-share-counts-that-every-maker-only-gtd-order-rejects).
- Signal-rate observation: [`@docs/LEADER2_RECENT_ACTIVITY_2026-11-02.md` · Leader2 最近成交频率 — 2026-11-02](LEADER2_RECENT_ACTIVITY_2026-11-02.md#leader2-最近成交频率--2026-11-02)
  (seven-day Activity trade counts behind the PERF-08 planning/dispatch work).

## Maintenance conventions

- **One home per fact:** PLAN holds tasks/owners and links; PRs hold change details
  and verification; topic docs describe current behavior; ADRs explain owner
  tradeoffs with lasting constraints/high reversal cost; RELEASES records actual
  deployments/configuration changes and links durable evidence where available.
- **Release archive:** `RELEASES.md` holds the current month. When the first entry of
  a new month is added, move the previous month's entries unchanged to
  `docs/releases/<YYYY-MM>.md` and fix incoming references.
- **Server status:** each server's current release and runtime state lives only in
  the status table of `@docs/OPERATIONS.md` — “服务器与命令目标”. Update that row in
  the same commit as the RELEASES entry; other documents link the table instead of
  restating versions, pause state or dates.
- **During development:** the coordinator updates PLAN on assignment, substantial
  blocking/unblocking, merge or cancellation. Agents isolate work in a separate worktree when needed
  and keep routine progress in commits/PRs. Coordinate overlapping edits before integration.
- **With a behavior change:** update the affected topic in the same PR. Link relevant PRs and ADRs.
- **At a decision:** put the question and ADR link in PLAN if owner input is needed.
  Record the outcome and rationale in the ADR and link it from the affected topic.
  When a settled decision is replaced, retain its path, mark it superseded and
  link its replacement. Current policy remains in the topic, not in a growing
  series of routine ADRs.
- **At completion:** keep durable explanations in the topic, evidence in the PR
  or a selected archive file, and remove completed PLAN rows at iteration end.
  No continuous activity log or accumulating test-count history in PLAN.
- **When retiring a document:** extract still-valid knowledge, fix incoming links,
  then remove duplicates/obsolete drafts; Git retains history. Move material to
  `docs/archive/` only when its observations or reasoning remain useful. Add a
  short historical notice and successor link, not a lengthy retirement narrative.
  Existing historical files need not all move at once. No redirect shell by default.
- **Verification:** run `python3 tools/check_docs.py` (also a CI step); it fails on
  broken local links, anchors, `@path` references and `@path — “heading”` references,
  and lists documents nothing links to. Check that removed pages have no active
  references. Use the Rust checks in `@AGENTS.md` — “测试” for Rust logic changes.
