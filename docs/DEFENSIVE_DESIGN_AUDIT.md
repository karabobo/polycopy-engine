# 过重主动防御审计

2026-12-15 基于 `main` `965b197` 对 `src/` 非测试代码（约 5.5 万行）的只读审计。
本文件只记录发现与裁剪建议，未改动任何代码。行号对应上述基线提交。

## 总体判断

“过重主动防御”不是零散问题，而是三条结构性来源：

1. **故障域放大**：单个 intent 的局部错误会被升级为账户级熔断、进程停机并等待人工 `resume`。
2. **每次事故追加一套机制**：新 case 类型、新表、新运维子命令，旧机制不退休，累积为
   54 张表、48 个迁移、22 个运维子命令。
3. **缺少瞬时/确定性错误区分**：只读查询一报错就判“不确定”，没有有限重试缓冲。

## 清单

| ID | 主题 | 位置 | 风险 | 优先级 |
|---|---|---|---|---|
| A1 | 单笔错误触发全账户熔断停机 | `src/copytrading/runner.rs` | 高 | P0 |
| A2 | 严格查询失败无瞬时/确定性分类 | `src/copytrading/orchestrate/settle.rs`、`gtd_poll.rs` | 中 | P0 |
| A3 | 启动阻断依赖巨型精确形状 SQL | `src/copytrading/persistent/fuse.rs` | 中 | P1 |
| A4 | 事故专用运维子命令与遗留修复模块 | `src/bin/persistent_control.rs`、`persistent/operator_cases.rs`、`persistent/stranded_cases.rs`（已删除） | 低-中 | P1 |
| A5 | 多套并行准入状态 | `gate.rs`、`funding_activation.rs`、`funding_health.rs`、`shared_funding`、`venue_cash_cache`（`funding_activation`、`funding_health`、`shared_funding` 已随资金权威收敛退役；`gate.rs` 与 `venue_cash_cache` 保留） | 低 | P2 |
| A6 | 表、迁移与对账类型线性增长 | `migrations/`、`reconcile.rs` | 低 | P2 |
| A7 | 退役功能残留 | `Cargo.toml`、`src/copytrading/mod.rs` | 低 | P2 |
| A8 | 多层重复校验 | `execute/admission.rs`、`execute/pricing.rs`、prepare/submit/venue | 中 | P2 |

## 详细发现

### A1 单笔错误触发全账户熔断停机（P0，风险高）

- `runner.rs:1307-1320`：`Blocked`、`NeedsReconcile`、`Uncertain` 均调用 `open_runtime_fuse`、
  `latch_breaker` 并设置 `StopReason::FuseOpen`。
- `runner.rs:1348-1395`：任何未单独列出的 `OrchestrateError` 同样开熔断并停止；
  `runner.rs` 内共有 6 处 `open_runtime_fuse` 调用。
- 影响：一个 intent 的局部错误（校验失败、数据库错误、协议细节错误）即可让整个账户停服，
  需要人工 `persistent_control resume`。历史上多次生产熔断（EXEC-15/19/29 等）均属此类。
- 建议：先定义错误分类矩阵——只有“资金状态不确定”才开账户熔断；局部错误拒绝该 intent
  或只隔离该 token，继续调度其他 token。需补故障注入与恢复回归测试（当前 53 处测试引用
  fuse 相关符号）。
- **2026-12-15 已执行**：`OrchestrateOutcome` 新增 `AccountFundsUncertain(&'static str)`，
  并加 `FaultDomain { Account, Token }` 与 `OrchestrateOutcome::fault_domain()`；
  `sizing_failure_outcome()` 把 `strict collateral balance query failed` /
  `strict collateral allowance query failed` 归为账户级，其余 sizing 失败
  （token position、策略快照、状态竞争）保持 token 级。runner 的 `handle_outcome`：
  `Blocked`/`NeedsReconcile` 只记录 `RunnerEvent::Blocked`，不再 `open_runtime_fuse`、
  `latch_breaker` 或停止；`AccountFundsUncertain`、`Uncertain`、非预算类
  `Persistent` 错误与其他 `OrchestrateError` 仍熔断。`gtd_poll_requires_fuse` 改为仅
  账户域返回 true；`RetryPreparation` 新增 `Outcome(OrchestrateOutcome)`，重试准备阶段的
  sizing 失败不再伪装成 `ExecuteError::Database`。回归测试：`orchestrate/tests.rs` 的
  故障域与映射单测，`tests/concurrent_execution.rs` 的
  `runner_isolates_a_token_scoped_sizing_failure_without_latching_the_account_fuse`
  （token 级失败后其他 token 下一轮继续成交，无熔断）与
  `runner_latches_the_account_fuse_when_collateral_truth_is_unknown`
  （账户级抵押品查询失败仍熔断且零提交）。
- **2026-12-22 更新**：分类改由类型承载，不再比较文案。`SizingOutcome::AccountFundsUnknown`
  对应账户级，`InsufficientCollateral` 决定“等待前序订单释放资金”还是拒绝；新单、恢复与
  GTD 回退共用 `orchestrate/refusal.rs`；GTD 回退资金不足时仍直接拒绝，不等待。`sizing_failure_outcome()` 与 `RetryPreparation` 已移除，
  写入数据库的原因文案不变。

### A2 严格查询失败无瞬时/确定性分类（P0，风险中）

- `orchestrate/settle.rs:45-58`、`70-83`：`query_delayed_fak`、`order_for_receipt` 任何 `Err`
  都立刻写 `strict_query_failure` 对账事项并返回 `NeedsReconcile`。
- `orchestrate/gtd_poll.rs:275` 附近的 GTD 查单有 `GtdLookupRetry` 窗口与过期余量，
  与上述即时升级的标准不一致。
- 影响：一次超时或 5xx 即可触发对账事项与账户熔断。
- 建议：只读查询加有限重试/退避；仅确定性失败或超过时限才开 case，并统一 GTD 与 FAK 口径。
- **2026-12-15 已执行**：新增 `src/copytrading/query_retry.rs`（`RETRY_DELAYS =
  [100ms, 250ms]`，共 3 次尝试，仅 `execute` feature）。接入点全部是只读严格查询：
  `orchestrate/settle.rs` 的 `query_delayed_fak`、`order_for_receipt`、
  `query_prepared_envelope`；`orchestrate/delayed_fak.rs` 的 `recover_delayed_fak`；
  `reconcile.rs` 的 `recover_lost_submission_response`（仅对
  `TradeHistoryRecoveryError::Query(_)` 重试，本地校验错误不重试）。写与提交不重试；
  预算耗尽后仍按原逻辑开 `strict_query_failure` / `NeedsReconcile`。GTD 查单沿用既有
  `GtdLookupRetry` 过期余量窗口，本次未改动。回归测试：`query_retry` 预算单测与
  `orchestrate/recovery_tests.rs` 的 3 个 `a_transient_*` 测试（前两次瞬时失败、第三次
  成功，不升级对账、不重复提交）。

### A3 启动阻断依赖巨型精确形状 SQL（P1，风险中）

- `persistent/fuse.rs:117-170`：`assert_startup_clear` 用嵌套 `EXISTS` 加精确 `detail`
  字符串匹配来豁免 delayed-FAK 隔离事项；其他任何未结事项与非终态尝试都会以退出码 23
  阻断启动。
- 影响：每新增一种“可自动恢复”的 case 形状都要改这段 SQL，否则阻断启动。
- 建议：在 `reconciliation_cases` 上增加显式的“是否阻断启动/是否可自动恢复”分类列，
  SQL 只查标志。
- **2026-12-15 已执行**：新增迁移 `0052_reconciliation_case_auto_recoverable.sql`，为
  `reconciliation_cases` 增加 `auto_recoverable INTEGER NOT NULL DEFAULT 0 CHECK (0/1)`；
  迁移同时按旧精确形状回填已有未结隔离事项（避免部署后旧库新阻断启动）。新增
  `reconcile::open_auto_recoverable_attempt_case`，仅 `isolate_token`（FAK/GTD 代币隔离）
  使用并置 `auto_recoverable = 1`；通用 `open_superseded_attempt_case` 与其他所有
  `open_reconciliation_case` 保持默认 0。`assert_startup_clear` 不再匹配 case_type、
  detail 或 order_type 文本：未结事项仅在 `auto_recoverable = 1` 且仍关联该意图最新
  accepted 尝试、意图仍 `in_progress` 时豁免；`submitting`/`uncertain` 尝试检查保留。
  回归测试：`persistent/tests.rs` 的
  `auto_recoverable_isolation_case_does_not_block_startup_but_blocking_cases_do`（标志而非
  文本决定豁免、通用路径同文本仍阻断、普通未结事项阻断、非 accepted 尝试阻断）、
  `db.rs` 的 `auto_recoverable_migration_backfills_only_existing_auto_recoverable_isolation_cases`
  （旧 schema 49 升级回填）与 `feedback_tests.rs` 对 `isolate_token` 写入标记的断言。

### A4 事故专用运维子命令与遗留修复模块（P1，风险低-中）

- `bin/persistent_control.rs:37` 的 usage 列出 22 个子命令，其中大量是一次事故产物：
  `resolve-dust-lot-sell`、`resolve-no-virtual-lot-sell`、`resolve-reserved-sell`、
  `resolve-expired-sizing-race`、`requeue-gtd-ws-terminal`、`mark-attempt-gtd-uncertain`、
  `restore-stranded-gtd`、`resolve-exhausted-fak-no-match`、
  `resolve-exhausted-maker-only-crossing`、`reconcile-gtd-chain-historical-fill` 等。
- `persistent/operator_cases.rs`（709 行）承载这些一次性判定；`persistent/stranded_cases.rs`
  （514 行）开头自述修复的是 `open_superseded_attempt_case` 存在之前产生的遗留状态，
  正常流程已不会再产生。
- 建议：先退役明确的一次性命令与 `stranded_cases`，再把剩余收敛为通用
  `case resolve <id>` 工具。只影响运维路径，不触及下单主链路。
- **2026-12-15 已执行第一步**：退役 8 个一次性命令（`resolve-exhausted-fak-no-match`、
  `resolve-exhausted-maker-only-crossing`、`resolve-no-virtual-lot-sell`、
  `resolve-dust-lot-sell`、`resolve-reserved-sell`、`resolve-expired-sizing-race`、
  `requeue-gtd-ws-terminal`、`restore-stranded-gtd`），删除 `stranded_cases.rs`、
  `restore_stranded_gtd.rs` 与对应库函数、测试及 `OPERATIONS.md` 说明；运维子命令由
  22 个减至 14 个（另保留未列入 usage 的 `dump-trades`）。剩余 `resolve-*` 只保留
  `resolve-isolated-fak`。
- **2026-12-15 已执行第二步**：再退役 4 个命令——`cancel-overdue-pre-submit`（runner 的
  `sweep_expired_never_submitted_unowned` 已自动清扫过期未提交意图）、
  `release-definitive-rejection`（`submit.rs` 对确定性拒绝自动释放）、
  `mark-attempt-gtd-uncertain`（只修复已修复的 poll-resting-gtd-404 启动死锁）、
  `reconcile-gtd-chain-historical-fill`（发布记录注明仅用于 intent 723 / attempt 537
  一次）。删除 `gtd_chain_historical_fill.rs`、`mark_attempt_gtd_uncertain.rs`、
  对应库函数 `resolve_chain_proven_gtd_historical_fill` / `release_definitive_rejection` /
  `cancel_overdue_pre_submit_intent` 及测试；`dump-trades` 补入 usage。运维命令现为
  11 个（init-config、reconfigure、status、pause、resume、dump-trades、
  resolve-isolated-fak、reconcile-uncertain、reconcile-gtd-chain-no-fill、reconcile-fill、
  reconcile-preflight），均为当前流程仍会产生状态的通用/证据型命令。

### A5 多套并行准入状态（P2，风险低）

- `gate.rs` 三个原子位（feed 准入、熔断、停止请求），另有 `funding_activation.rs`、
  `funding_health.rs`（30 秒 lease）、`shared_funding` 提交屏障、`venue_cash_cache`。
- 每套各有独立的关闭/恢复规则，出问题时难以一眼判断是谁关闭了准入。
- 建议：运行时逻辑可暂不动，先增加只读 `admission_status` 汇总供 `status` 与面板展示。
- **2026-12-15 已执行**：新增 `src/copytrading/admission_status.rs`（`execute` 特性），
  只读汇总 5 个闸门（当时；同日资金权威收敛后 `shared_funding` 退役，现为 4 个）——
  `persistent_fuse`、`shared_funding`（reconcile / maintenance /
  health lease 过期 / 未知 gate 值，未登记为 `NotApplicable`）、`reconciliation`
  （复用 `persistent::fuse::blocking_recovery_counts`，与 `assert_startup_clear`
  同一谓词，另单独计数 `auto_recoverable_cases`）、`venue_cash_cache`（cold / stale /
  非法设置，未启用为 `NotApplicable`）、`runtime_gate`（仅进程内可见的
  `SupervisorGate`，跨进程读为 `NotObserved`）。运行时逻辑未改，闸门仍各自关闭/恢复。
  `persistent_control status` 在原输出后追加 `admission: open (...)` 或
  `admission: closed (...)` 一行（含各关闭闸门原因），有自动恢复中的异常单时再报数量；
  `ops_panel` 总览页“安全状态”框新增“新单准入”一行，关闭时逐行列出闸门中文名与原因。
  测试：`admission_status` 6 项（空账户、保险丝、共享资金四种状态、对账阻断与
  auto-recoverable 计数、余额缓存 cold/stale/ready、运行期闸门）+ 面板渲染 1 项。
- **2026-12-15 资金权威收敛**：生产从未登记共享资金（登记数 0），交易所余额是唯一
  权威。整条 `shared_funding` 账本及其配套退役：`shared_funding*`、`funding_activation`、
  `funding_health`、`funding_history`、`funding_retention_plan`、`venue/funding_evidence`、
  `orchestrate/post_only_repricing`（`post_only_gtd_v1` 改价替换依赖共享资金 hold，见 [`@docs/adr/0002-post-only-replacement-evidence.md` · 0002: Post-only replacement evidence and retained cash obligations](adr/0002-post-only-replacement-evidence.md#0002-post-only-replacement-evidence-and-retained-cash-obligations)）与
  `funding_control` 二进制全部删除；提交/回执/准入/定额/名额/启动只走
  `venue_cash_cache` 一条资金权威路径（未启用账户严格直读交易所）。新增迁移
  退役表暂保留，删除这 10 张表的 `0053_drop_shared_funding.sql` 放在后续分支/发布
  （`codex/drop-shared-funding-tables`），待新版稳定后再执行。注意本发布同时应用
  0049/0050，schema 由 48 升至 50；旧二进制 `8c6d727` 只内嵌到 0048，sqlx 会因
  `VersionMissing` 拒绝启动，因此升级后无法二进制回滚，升级前备份是唯一回退点
  （详见 `docs/OPERATIONS.md` “Shared funding (retired 2026-12-15)”）。  `admission_status` 汇总由 5 个闸门
  减为 4 个（`persistent_fuse`、`reconciliation`、`venue_cash_cache`、`runtime_gate`），
  面板与 `OPERATIONS.md` 同步；`docs/SHARED_FUNDING.md` 删除。改动 82 个文件，
  +488 / -13672（净删除约 1.3 万行）。
- **2026-12-15 审查修复（子代理复审）**：
  - 文档修正：升级同时应用 0049/0050，schema 由 48 升至 50；旧二进制 `8c6d727`
    只内嵌到 0048，sqlx 会因 `VersionMissing` 拒绝启动，升级后无法二进制回滚，
    升级前备份是唯一回退点（`OPERATIONS.md` 同步修正）。
  - `post_only_gtd_v1` 退役：`ExecutionStrategy` 仅保留 `fak_first_v1`，配置解析拒绝
    退役名称；规划期直接拒绝（`execution strategy post_only_gtd_v1 is retired`）；
    存量快照在定额/准入前拒绝并释放，已在途订单按既有查单/到期流程收尾。删除该策略的
    专属测试与 `uses_direct_post_only` 分支。
  - 现金缓存 worker 拆分刷新与确认两个独立循环（`tokio::join!`）：慢确认不再阻塞快照；
    唤醒信号按账户分发（`request_refresh(account_id)`），多账户/并发测试不再互相抢唤醒；
    确认后由刷新循环按 `refresh_interval_ms` 合并补快照；未确认/未覆盖支出与失败请求
    使用指数退避（上限 30 s），新事件唤醒立即重置；状态查询错误不再被静默当作空闲。
  - `fuse.rs` 说明 0050 回填与旧二进制不可运行于新 schema 的关系（无需兼容旧文本形状）。
- **2026-12-15 现金缓存新鲜度收紧**：`venue_cash_cache` worker 由“固定 2 秒轮询”
  改为按需刷新——启动、准入发现 cold/stale、提交收到交易所回复、回执落盘/确认成交时
  通过 `request_refresh()` 唤醒；快照请求按 `refresh_interval_ms` 合并（默认 1 s），
  最大快照年龄默认由 10 s 降到 2 s；仅在仍有未确认在途支出时按间隔继续轮询确认，
  空闲账户不再产生场地请求；确认成功后立即补一份快照以退役已覆盖支出。`cash_may_be_released`
  的等待分支与 `mark_submitting` 的准入关闭分支也触发刷新。
- **2026-12-15 异步执行流水线兼容核对**：CLOB 异步流水线下 `post_order` 响应不再带
  `transactionsHashes`、撮合单返回 `tradeIDs`。引擎提交已使用 SDK 的
  `post_order_ack_with_timing`（不轮询成交、不等待 30 s 回填），`feedback_from_post_response`
  只依赖状态与金额，不读取交易哈希；回执入账与 `venue_cash_pending_spends` 退役依赖
  认证成交历史（精确订单 ID + `CONFIRMED` 状态），与交易哈希无关。补充回归测试
  `matched_async_response_with_trade_ids_and_no_hashes_is_complete_feedback`。

### A6 表、迁移与对账类型线性增长（P2，风险低）

- `migrations/` 48 个迁移、54 张表；`open_reconciliation_case` 调用点 28 处；
  case 类型至少包括 `blocked_recovery`、`strict_query_failure`、`unknown_submission`、
  `balance_drift`、`local_submission_failure` 等。
- 建议：先做只读盘点（无引用表、无写入列、各 case_type 的触发与解决路径），再决定合并。
- **2026-12-15 盘点结果（表级）**：54 张表中，迁移 0008/0011 的 `*_new` 是重建表的临时名，
  已 `RENAME` 为正式表，不算孤立。真正无任何非测试源码引用的表有 3 张：
  `market_order_locks`（迁移 0015）、`intent_wait_observations`（0023）、
  `runner_events_log`（0025），均无后续迁移或代码读写；候选退役表（需先确认生产库是否
  有历史数据依赖）。低频表（1–2 处引用）：`order_feedback_events`、
  `user_order_cancellations`、`signal_group_claims`、`signal_group_members`、
  `user_stream_health`、`intent_book_snapshots`。
- **2026-12-15 盘点结果（case 类型）**：源码写入的 case_type 为 `unknown_submission`、
  `strict_query_failure`、`blocked_recovery`、`local_submission_failure`、`balance_drift`；
  `ops/stats.rs` 的 `case_type_zh` 只映射前四类，`balance_drift` 落入 `other` 未翻译。
  **2026-12-15 已补**：`case_type_zh` 增加 `balance_drift` → “余额或持仓不一致”。
  3 张孤立表经确认无源码、测试、工具或部署脚本读写（`runner_events_log` 的写入方已在
  `96ffa7d` 移除），新增迁移 `0051_drop_unused_tables.sql` 以 `DROP TABLE IF EXISTS`
  删除；部署前仍应按运维流程备份数据库。

### A7 退役功能残留（P2，风险低）

- `Cargo.toml:43-48` 保留 `copy_run` feature，`copy_persistent` 的 `required-features`
  仍为 `["copy_run"]`，而 README 已说明 `copy_run` runner 在 OPS-07 退役；
  代码中只有 `src/copytrading/mod.rs:37` 一处 cfg 与 `metadata_cache_tests.rs` 等
  8 个测试文件（1 个单元测试模块 + 7 个 `tests/*.rs` 集成测试）的 `cfg(feature = "copy_run")` 引用它。
- 另有 4 个诊断二进制：`book_sampler`、`lock_probe`、`ingest_observe`、
  `ingest_latency_report`，可评估保留价值。
- 建议：feature 改名或去掉这层间接；评估诊断二进制去留。
- **2026-12-15 已执行**：feature 由 `copy_run` 改名为 `persistent`（`Cargo.toml`、
  `copy_persistent` 的 `required-features`、`src/copytrading/mod.rs`、
  `metadata_cache_tests.rs` 与 7 个集成测试的 `cfg`、CI 独立特性矩阵同步；改后
  `*.rs` 与 `Cargo.toml` 中已无 `copy_run` 引用）。4 个诊断二进制
  仍被 `deploy/upload-linux-release.py`、systemd 单元和发布校验引用，本轮保留。

### A8 多层重复校验（P2，风险中）

- `execute/admission.rs:160-336` 的 `reverify_admission` 在定量后重查准入、余额与预留；
  `execute/pricing.rs:164` 的 `defensively_cap_below_one` 被 sizing 多处调用；
  prepare、submit 与 venue 适配层各有一层校验。
- 建议：列一张“校验矩阵”（哪层查什么、为何不可省），删除真正重复的，保留签名前那层。
- **2026-12-15 校验矩阵**（从上到下，越靠后越接近签名/网络边界）：

| 层 | 位置 | 查什么 | 结论 |
| --- | --- | --- | --- |
| 定量 | `execute/sizing.rs` 的 `size_sell` / `buy_limit_price` | 策略绝对价格带 `clamp_to_policy_band`（要求 `min>0`、`max>min`、`max<1`，钳制后必在 `(0,1)`）；SELL 最小数量 `MIN_ORDER_QTY`；数量为正 | 保留，是持久化决策与签名前唯一的绝对价格护栏 |
| 定量（已删） | `execute/pricing.rs` 的 `defensively_cap_below_one` | 价格 `>=1` / `<=0` | **删除**：两处调用都紧跟 `clamp_to_policy_band`，合法价格带下结果必在 `(0,1)`，检查不可达；`clamp_to_policy_band` 内不可达的 `clamped <= 0` 分支一并移除 |
| 准入重验 | `execute/admission.rs` 的 `reverify_admission`（`persist_decision` 写事务内） | BUY 重读现金缓存/抵押品快照并核对 `principal+fee <= available`；同市场对冲数量重算；SELL 重算 lot 与同 token 其他预留 | 保留：与定量不在同一把锁下，是决策落库的线性化点 |
| 签名前 | `prepare.rs` 的 `construction_amount`（`prepare()` 内） | 固定份额 BUY：`qty*price` 为正、至多两位小数且等于 `buy_budget`；普通 BUY：预算为正且至多两位小数；SELL 份额由 sizing 保证为正 | 保留：构建并签名订单前的最后一道本地校验 |
| maker-only GTD | `orchestrate/maker_only.rs` 的 `prepare_maker_only_envelope` | `maker_price` 在 `(0,1)`；GTD 成本不超过已持久化预算；盘口新鲜度；策略底价 | 保留：GTD 价格由最优卖价重算，不经过 `clamp_to_policy_band` |
| 提交标记（网络边界前最后一道） | `persistent/submit_budget.rs` 的 `reserve_budget_and_mark_submitting` | 运行期 `SupervisorGate`、熔断、写锁内截止时间、意图状态、单笔/Leader/账户预算、现金缓存 `submit_admitted_with_conn`、前序依赖 `submission_predecessors` | 保留：锁等待后、POST 前唯一还能看到真实准入状态的位置 |
| 提交前预检 | `orchestrate/submit.rs` 的 `submit_prepared_with_book` | 截止时间（新鲜时钟）、GTD 订单 ID 校验 | 保留：为不查截止时间的 marker 与 GTD 提供统一预检；写锁内的截止时间检查仍是权威判定 |
| venue 适配 | `venue/intl_clob_exec.rs` 的 `submit_feedback` | 从持久化 JSON 重建 `SignedOrder`（失败即本地错误） | 保留：只重建不重算价格/数量，不重复 sizing 校验 |

- **2026-12-15 已执行**：删除 `defensively_cap_below_one` 及 sizing 两处不可达调用；简化
  `clamp_to_policy_band`（合法价格带下 `min <= clamped <= max`，结果必在 `(0,1)`）；合并
  `admission.rs` 内两对重复查询——`active_token_reservation` 并入
  `sum_other_active_reservations_with_conn`（`sum_other_active_reservations` 改为取连接后调用），
  `load_same_market_lot_quantities` 改为取连接后调用
  `same_market_lot_quantities_with_conn`。新增回归测试
  `policy_price_band_is_the_single_absolute_rail_and_rejects_unsafe_bands`（`execute_tests.rs`）。

## 建议推进顺序

1. **A4 + A6**：低风险纯清理，立即减少代码与心智负担。A4 两步与 A6 表级/case 级盘点已完成，A7 feature 改名已同步。
2. **A1 + A2**：核心问题，改动资金路径，需先定错误分类矩阵并补故障注入回归。两项已按上述故障域与有界重试方案执行并补回归测试。
3. **A3**：已以 `auto_recoverable` 显式列与迁移回填完成；`assert_startup_clear` 不再匹配精确形状文本。
4. **A5**：已以只读 `admission_status` 汇总接入 `persistent_control status` 与面板；随后资金权威收敛为 `venue_cash_cache` 一条，`shared_funding` 整条退役（见 A5 末段）。
5. **A8**：已列出校验矩阵，删除不可达的重复价格护栏并合并重复查询函数；其余层各有独立边界，保留。

## 验证范围

- 审计阶段为只读：静态阅读与关键词统计。A4（两步，12 个命令）、A6（迁移
  `0051_drop_unused_tables.sql` 与 `case_type_zh` 补映射）、A7（feature 改名 `persistent`）、
  A1（按故障域收敛熔断）、A2（只读严格查询有界重试）、A3（迁移
  `0052_reconciliation_case_auto_recoverable.sql` 与显式启动豁免标记）、A5（只读
  `admission_status` 汇总接入 `status` 与面板）、A8（校验矩阵与删除不可达重复校验/合并
  重复查询）已改代码与配置（2026-12-15）。改动后已在本地 Rust 1.100.1（macOS arm64）验证：
  `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features --locked -- -D warnings`、
  `cargo test --all-features --locked`（27 个测试目标、1015 项通过、0 失败、1 项忽略）、
  无默认特性与 6 个独立 feature 的
  `cargo check --no-default-features --all-targets --locked` 全部通过；
  `python3 tools/check_docs.py` 60 个文件 0 error / 0 unlinked，
  `python3 -m unittest tools/test_check_docs.py` 11 项通过。clippy 发现的 3 处
  删除测试后的死代码（`FillProof::fixture`、`HIST_ORDER_HASH`、`HIST_FUNDER`）已清理。
- 统计口径：基线审计时非测试 `src/**/*.rs` 约 5.5 万行、全量测试 1153 项、`fuse` 相关测试引用 53 处；
  2026-12-15 资金权威收敛与缓存收紧后全量测试 1015 项。
  上述行号均对应基线提交 `965b197`，A4/A6/A7/A1/A2/A3/A5/A8 改动后部分行号已偏移。
