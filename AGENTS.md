# polycopy-engine：代理工作指南

默认用中文清晰、简洁地沟通。本文件适用于整个仓库，子目录规则按其作用范围补充。

## 接手顺序与事实来源

1. 先读本机存在的 `/Users/karabobo/.codex/memories/CURRENT_WORKSPACES.md`，再核对实际工作目录、分支、HEAD 和已有修改；保留未提交数据及备份。
2. 当前工作见 `@PLAN.md` — “Current work”，主题与文档维护约定见 `@docs/README.md` — “Documentation navigation”，部署记录见 `@RELEASES.md` — “Production releases”。恢复记录、旧任务和发布记录不等于当前生产验证或新的操作授权。
3. 按任务指定基线开发；整合远端更新前比较提交差异，保留已有工作。主分支是已集成源码，生产版本以发布记录和实际核验为准。
4. 按任务阅读文档索引的现行主题；历史证据仅用于其记录的版本。领域术语见 `@CONTEXT.md` — “Language”。
5. PLAN 记录任务、负责人和重要阻塞/完成状态；常规进度与验证放在提交或 PR 中，行为说明与变更同步更新到主题文档。长期决策沿用 ADR，日常实现选择无需新增 ADR；本仓库沿用 PLAN 与 docs，无需新建 specs 工作流。

资金与并发变更先读 `@docs/SHARED_FUNDING.md` — “Scope”、`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “Goal and scope” 和 `@docs/CONCURRENT_EXECUTION.md` — “What the runner is”；保留当前按配置选择的资金与调度模式。

## 项目与代码导航

这是独立的 Polymarket 跟单执行引擎：一个部署对应一个 Account，可跟随多个 Leader；使用 Rust 2021、Tokio、SQLx/SQLite、`rust_decimal` 和本地 vendored 官方 CLOB SDK。

执行主线：Activity WS/REST → 规范事件与持久化规划队列 → intent/策略快照 → 定量与预留 → 持久化签名信封 → 提交/查询恢复 → confirmed receipt 与 Position Lot。

| 路径 | 职责与修改入口 |
| --- | --- |
| `src/bin/` | 程序入口；`copy_persistent` 管生命周期，`copy_run` 为有界执行，`persistent_control` 为状态/恢复工具 |
| `src/copytrading/ingest/` | WS、REST 回填、规范化、来源观测及持久化入队 |
| `src/copytrading/setup.rs`、`plan.rs` | 声明式配置、Leader 激活、策略快照与 intent 规划 |
| `src/copytrading/execute.rs`、`prepare.rs`、`orchestrate/`、`reconcile.rs` | 定量、信封准备、执行状态机、回执结算及不确定提交恢复 |
| `src/copytrading/runner.rs`、`registry.rs`、`funds.rs`、`persistent.rs` | 并发调度、资源所有权、资金准入、预算与熔断 |
| `src/venue/` | 交易所中立契约、严格查询、签名/哈希、真实 CLOB 适配与链上证据 |
| `src/engine_lock.rs`、`src/copytrading/db.rs`、`migrations/` | 单引擎锁、数据库访问和版本化迁移 |
| `src/copytrading/ops/`、`dashboard.rs`、`control_tower.rs` | 运维面板、只读展示和追溯；操作权限见 `@AGENTS.md` 的“安全与操作权限（Security / Permissions）”章节 |
| `tests/`、源码内测试模块 | Rust 集成测试和单元测试；`tests/common/` 提供合成 venue 与测试工具 |
| `tools/notify/`、`tools/verify_gtd_chain_fill.py` | 飞书通知和只读链上成交证据工具 |
| `deploy/`、`.github/workflows/ci.yml` | 部署/备份/离线操作工具、systemd 单元和 CI |

`venue` 中立类型与执行契约不依赖上层 `copytrading`；真实适配器实现该契约。新增模块、导入或二进制时同步检查 feature gate 和 `required-features`。

## 环境与构建（Build）

从仓库根目录执行。CI 使用 Rust stable 和 Clippy；工具链要求以 `@Cargo.toml`、`@Cargo.lock` 和 `@.github/workflows/ci.yml` 为准。先检查 `rustc --version`、`cargo --version`、`python3 --version`；缺少工具时如实报告，按任务范围补齐环境。

```sh
# 全功能编译
cargo build --all-features --locked
# 发布构建
cargo build --release --all-features --locked
```

默认 features 为空；只跑默认测试不能覆盖业务。`db` 启用存储，`ingest` 启用信号源，`intl_clob` 启用交易所读取，`execute` 启用执行适配，`copy_run` 组合执行和摄取；终端工具另有 `dashboard`、`ops_panel`。完整定义以 `Cargo.toml` 为准。

`deploy/bootstrap-rust-toolchain.sh` 用于服务器工具链安装，会通过 SSH 修改远端环境。

## 测试（Test）

代码缺陷先写回归测试，确认修复前失败、修复后通过；测试和修复是否分开提交按任务需要决定。涉及资金流转的路径先补故障注入和重放测试。测试使用合成标识、临时数据库和 mock/fake venue，不访问真实交易所或发送通知。

```sh
# Rust 完整门禁
cargo test --all-features --locked
# 定位单个回归；Rust 逻辑变更后运行完整门禁
cargo test --all-features --locked <test_name>
# Python 离线测试
python3 -m unittest tools/notify/test_notify.py
python3 -m unittest deploy/test_set_lane_count.py
python3 -m unittest discover -s tools -p 'test_verify_gtd_chain_fill.py'
# 备份脚本离线验证：只操作临时目录，不连接服务器
bash deploy/test_backup_db.sh
```

按改动选择验证：Rust 逻辑变更运行完整 Rust 门禁；通知、运维工具、链上证据或备份逻辑运行对应离线测试；纯文档修改检查内容、链接与差异即可。修改 feature 边界时，额外检查默认和受影响的 feature 组合，例如 `cargo check --locked`、`cargo check --locked --features ingest`；只通过 all-features 无法证明独立组合可编译。

## 格式与静态检查（Lint / Code Style）

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
```

沿用现有模块、错误类型与测试组织，格式由 rustfmt 处理。金额、价格、数量沿用 `rust_decimal::Decimal` 或已有精确表示；不要引入浮点资金计算。依赖变更审查 `Cargo.toml` 与 `Cargo.lock`，常规构建和测试使用 `--locked`。

CI 当前包含 Rust 构建/测试/Clippy、通知和 lane-count Python 测试、凭证扫描、systemd 语法/凭证策略及蓝图检查；具体命令见 `@.github/workflows/ci.yml`。

## Financial-Correctness Gates

Preserve these financial invariants; dated canary observations apply to the tested construction:

- **One engine:** Phase 0 repaired the upstream `Fill.filled` defect and
  established a single active engine process.
- **Repeated envelopes:** Phase 0.5 proved the real CLOB behavior of a repeated
  identical signed envelope using a deliberately tiny canary order. Any new
  order form needs its own owner-approved canary before it is used.
- **Uncertain submissions:** an order submission that may have crossed the
  network boundary is uncertain, not failed. Query it first. Without proven
  lookup and idempotency behavior, move the account/token to `needs_reconcile`
  rather than retrying.
- **Accounting:** only confirmed `filled_qty` changes virtual lots. Receipt
  accounting, reservation release and intent finalization must be idempotent
  and atomic. Reservations record actual spend, including taker fees, once
  known.
- **Token queries:** a token-query error is never a zero position. It blocks
  further work for that account/token until reconciliation.
- **No-fill decisions:** a missing match in authenticated trade history is not
  proof of no fill. A GTD no-fill or historical fill correction needs
  independent chain evidence (see the `persistent_control` chain commands).
  Exception approved by the owner: direct post-only replacement may use an
  authenticated exact-order cancel acknowledgement followed by a fresh terminal
  order/filled-quantity query. This authorizes replacement only, not release of
  old cash obligations; see [`@docs/adr/0002-post-only-replacement-evidence.md` · 0002: Post-only replacement evidence and retained cash obligations](docs/adr/0002-post-only-replacement-evidence.md#0002-post-only-replacement-evidence-and-retained-cash-obligations).

## Architecture Boundaries

- **Leader events:** Activity WS and Activity REST backfill create canonical
  leader events. On-chain data is confirmation/audit only and must not create a
  second executable event.
- **Ledger:** the durable database ledger is the input to execution. In-memory
  channels are wakeups only.
- **Serialization:** execution serializes by `(account_id, token_id)`, not by
  leader. Leader identity is used for attribution and policy.
- **Schedule:** persist the shard algorithm/version/lane count. Do not change
  the schedule while non-terminal work exists.
- **Positions:** use a dedicated strict copy-execution API. Do not silently fall
  back to a generic position method that can omit unregistered tokens.
- **Decisions:** persist every order decision's quantity, price, tick rule, TIF
  and deadline before preparing a signed order. Do not execute stale events.
- **Hot path:** the leader-signal-to-submit path is latency-sensitive. Do not
  add network calls to it; use the warmed metadata caches, and say in your
  report if you could not avoid one.

## 安全与操作权限（Security / Permissions）

- 本地阅读、修改、离线验证及生产只读诊断可按任务直接进行。生产服务、配置、数据库、部署和真实交易操作按用户明确授权的范围执行；已有授权无需重复确认。交易暂停、熔断和 unresolved gate 按各自恢复流程处理，部署不自动恢复交易。
- 获准生产写入后遵循 `@docs/OPERATIONS.md`：数据库写入前备份；离线修改使用已审查的事务化 operator 并持有引擎锁；完成后核验和报告结果。禁止手改生产数据库文件或用旧备份覆盖之后的交易。
- 私钥、API 凭证和可重放签名材料不进入 Git、日志或交付文本；运行数据库及含真实账户信息的配置不提交。systemd 凭证沿用 `LoadCredential` 与现有非 root 服务配置。
- 测试和示例使用合成账户、订单、交易及 token 标识；诊断报告按需要脱敏。保留已有原始数据及备份。
- SDK 修改或升级时，在 `@docs/VENDORED_DEPENDENCIES.md` 记录补丁及原因，并运行受影响的引擎和 SDK 测试。保留价格、数量和状态等执行关键字段的严格校验；现有空 fee 字段兼容补丁不作为放宽其他字段的依据。

## Git 工作流与交付

- 优先使用合适的当前工作区；需要隔离已有工作或并行任务时再建 worktree。基于任务指定提交开发；新分支默认使用 `codex/` 前缀。
- 可推送自己的 feature 分支；推送 `main` 或 `release/*`、合并及删除远端引用按用户明确要求执行。未经明确授权不强推或改写远端历史。
- 修复或新增工作项时同步更新 `PLAN.md`；实际发布或生产配置操作才按事实更新 `RELEASES.md`。保持变更聚焦，避免顺带改写历史报告和用户数据。
- 交付报告列出：变更与行为影响、分支/提交（未提交则明确）、实际执行的检查与结果、未验证范围；涉及资金流、迁移、vendor 或热路径网络调用时逐项说明影响。
- 环境缺失、网络或平台限制导致检查未运行时，明确报告阻碍；区分编译、离线行为测试和实盘验证的结论。

文档引用写明仓库根目录相对路径及实际章节名，例如 `@docs/OPERATIONS.md` — “Backups”；可点击链接定位到对应章节锚点。

维护本文件时，对照 `@Cargo.toml`、`@.github/workflows/ci.yml`、`@src/bin/` 和 `@docs/OPERATIONS.md` 核验命令与链接；更新规则应保留仍有效的本地约束。[编写参考](https://yeasy.gitbook.io/agentic_ai_guide/di-wu-bu-fen-fu-lu/12_appendix/12.3_agents_md)提供结构建议。
