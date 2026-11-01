# polycopy-engine：代理工作指南

本文件适用于整个仓库；子目录存在 `AGENTS.md` 时，同时遵守其适用规则。默认用中文清晰、简洁地沟通。

## 接手顺序与事实来源

1. 涉及本项目、服务器或恢复工作，先读本机存在的 `/Users/karabobo/.codex/memories/CURRENT_WORKSPACES.md`。索引只提供线索；以当前 `pwd`、Git 根目录和实际文件确认工作区。
2. 检查 `git status --short`、当前分支和 HEAD，保留已有修改、未跟踪文件、恢复引用及原始备份。
3. 阅读 [`@docs/STATUS.md` · Work status](docs/STATUS.md#work-status) 和 [`@RELEASES.md` · Production releases](RELEASES.md#production-releases)，区分当前源码、历史验证和生产状态。恢复成功不等于环境可运行；文档中的旧授权、主机地址和部署结论须按本轮任务核实。
4. 需要选择开发基线时，比较本地 HEAD、远端引用和任务指定提交，说明会影响任务的差异；保留停放的工作。
5. 按下表阅读任务相关文档，再修改代码。文档和实现冲突时指出差异并核实，不把过时阶段说明直接当作执行计划。

| 任务 | 必读入口 |
| --- | --- |
| 功能、资金与状态机 | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Polycopy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#polycopy-engine-blueprint)、[`@CONTEXT.md` · Polycopy Engine](CONTEXT.md#polycopy-engine) |
| WS/REST 信号、去重、回填 | [`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](docs/DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds) |
| 调度、锁、资金准入、GTD 轮询 | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes)，结合 `@docs/STATUS.md` 的“Current funding decision (2026-10-16)”章节 |
| Trading Config、Leader 与别名变更 | [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明)、[`@docs/adr/0001-trading-config-apply-is-declarative.md` · Trading Config apply disables any Leader left out of it](docs/adr/0001-trading-config-apply-is-declarative.md#trading-config-apply-disables-any-leader-left-out-of-it) |
| SDK、严格查询、依赖升级 | [`@docs/INTL_CLOB_SDK_BOUNDARY.md` · Polymarket Intl CLOB SDK boundary](docs/INTL_CLOB_SDK_BOUNDARY.md#polymarket-intl-clob-sdk-boundary)、[`@docs/VENDORED_DEPENDENCIES.md` · Vendored dependencies](docs/VENDORED_DEPENDENCIES.md#vendored-dependencies) |
| 服务、数据库、部署、备份恢复 | [`@docs/OPERATIONS.md` · Operations](docs/OPERATIONS.md#operations)、[`@docs/SERVER_DEPLOYMENT.md` · Server deployment](docs/SERVER_DEPLOYMENT.md#server-deployment)，先核实授权范围 |
| 盘口采样与观测 | [`@docs/BOOK_OBSERVATION.md` · Order-book observations (diagnostic only)](docs/BOOK_OBSERVATION.md#order-book-observations-diagnostic-only) |
| 历史阶段证据与有界验证 | [`@docs/PHASE_7_VERIFICATION.md` · Phase 7: end-to-end verification](docs/PHASE_7_VERIFICATION.md#phase-7-end-to-end-verification)、[`@docs/LIVE_PROGRESSION_RUNBOOK.md` · Persistent execution and optional live-progression runbook](docs/LIVE_PROGRESSION_RUNBOOK.md#persistent-execution-and-optional-live-progression-runbook) |

`docs/LIVE_EXECUTION_HANDOFF.md` 等阶段交接、历史报告和 bug 文档用于理解背景；当前待办见 `@docs/STATUS.md`。项目文档沿用 `docs/`，无需另建 `specs/` 工作流；临时分析放在交付说明中，需要长期维护的结论按任务写入文档索引对应的文件。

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

## 资金正确性与架构约束

- **单引擎与串行化：** 每个数据库只有一个活动引擎进程；内部多 lane 不等于多进程。执行按 `(account_id, token_id)` 跨 Leader 串行；intent 所有权及同 Leader/market 的 lot 保护各自保留。锁顺序为 ownership → token → market；单 SQLite 连接下的锁与连接等待协议见 `@docs/CONCURRENT_EXECUTION.md` 的“Ownership and serialization”章节。
- **持久化是执行依据：** 内存通道只作唤醒。WS 和 REST 通过共享边界生成同一规范事件，链上数据只确认/审计，不创建第二份可执行信号。重放不重复下单，不刷新旧事件的决策期限；无法解析的 outcome 不猜测为有效值。
- **固定调度：** 持久化 shard 算法、版本和 lane 数；存在非终态工作时不能切换调度，也不能把旧 shard 折叠到新 lane。
- **决策先落盘：** 数量、价格、tick 规则、TIF、deadline 在签名前持久化；拒绝过期信号。保持已持久化信封的身份和内容。新订单形式投入实盘前，需要用户专门授权的 canary 验证。
- **不确定提交先查询：** 可能跨过网络边界的请求属于 uncertain；禁止按失败直接重提。无法证明查单与幂等行为时进入 `needs_reconcile` 并阻断相关账户/token。
- **严格读取：** token 查询错误不等于零仓位，交易历史错误不等于空历史；使用专用严格仓位 API，不回退到可能遗漏未注册 token 的通用查询。认证历史中无匹配不是无成交证明；GTD 无成交判定和历史成交修正需要独立链上证据及现有 operator 流程。
- **原子记账：** 只有 confirmed `filled_qty` 改变虚拟 lot；回执记账、预留释放及 intent 终结保持原子、幂等。实际支出已知后计入 taker fee。并发准入在同一事务内重新核算受其他 lane 影响的状态；拒绝不能安全满足的固定量决策，不静默缩量。
- **资金模型：** 保留严格 venue 余额/allowance、活跃预留、滚动预算和熔断。当前执行不使用永久 shadow-spend/retirement，历史行保留；设计变更时核对 `@docs/STATUS.md` 的“Current funding decision (2026-10-16)”章节。
- **策略与配置：** 单笔本金上限、Leader/Account 滚动预算和 fuse 由运行时配置管理。Trading Config 是完整声明：遗漏的 Leader/alias 被禁用；禁用不删除历史、Position Lot 或 reconciliation case。
- **热路径：** 信号到提交路径使用预热元数据缓存；避免新增网络调用，无法避免时在交付说明中明确原因和延迟影响。
- **迁移：** 通过新增、版本化、增量迁移修改 schema，保留历史迁移。面板展示连接和 notifier 只读且不迁移，配置流程调用的 `copy_config_apply` 会持锁迁移并写库；发布包含迁移时必须明确说明，让部署按手册完成备份和启动顺序。

## 安全与操作权限（Security / Permissions）

- 本地阅读、修改、离线验证及生产只读诊断可按任务直接进行。生产服务、配置、数据库、部署和真实交易操作按用户明确授权的范围执行；已有授权无需重复确认。交易暂停、熔断和 unresolved gate 按各自恢复流程处理，部署不自动恢复交易。
- 获准生产写入后遵循 `@docs/OPERATIONS.md`：数据库写入前备份；离线修改使用已审查的事务化 operator 并持有引擎锁；完成后核验和报告结果。禁止手改生产数据库文件或用旧备份覆盖之后的交易。
- 私钥、API 凭证和可重放签名材料不进入 Git、日志或交付文本；运行数据库及含真实账户信息的配置不提交。systemd 凭证沿用 `LoadCredential` 与现有非 root 服务配置。
- 测试和示例使用合成账户、订单、交易及 token 标识；诊断报告按需要脱敏。保留已有原始数据及备份。
- SDK 修改或升级时，在 `@docs/VENDORED_DEPENDENCIES.md` 记录补丁及原因，并运行受影响的引擎和 SDK 测试。保留价格、数量和状态等执行关键字段的严格校验；现有空 fee 字段兼容补丁不作为放宽其他字段的依据。

## Git 工作流与交付

- 优先使用合适的当前工作区；需要隔离已有工作或并行任务时再建 worktree。基于任务指定提交开发；新分支默认使用 `codex/` 前缀。
- 可推送自己的 feature 分支；推送 `main` 或 `release/*`、合并及删除远端引用按用户明确要求执行。未经明确授权不强推或改写远端历史。
- 修复或新增工作项时同步更新 `docs/STATUS.md`；实际发布或生产配置操作才按事实更新 `RELEASES.md`。保持变更聚焦，避免顺带改写历史报告和用户数据。
- 交付报告列出：变更与行为影响、分支/提交（未提交则明确）、实际执行的检查与结果、未验证范围；涉及资金流、迁移、vendor 或热路径网络调用时逐项说明影响。
- 环境缺失、网络或平台限制导致检查未运行时，明确报告阻碍；区分编译、离线行为测试和实盘验证的结论。

文档引用写明仓库根目录相对路径及实际章节名，例如 `@docs/OPERATIONS.md` — “Backups”；可点击链接定位到对应章节锚点。

维护本文件时，对照 `@Cargo.toml`、`@.github/workflows/ci.yml`、`@src/bin/` 和 `@docs/OPERATIONS.md` 核验命令与链接；更新规则应保留仍有效的本地约束。[编写参考](https://yeasy.gitbook.io/agentic_ai_guide/di-wu-bu-fen-fu-lu/12_appendix/12.3_agents_md)提供结构建议。
