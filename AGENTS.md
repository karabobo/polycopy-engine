# polycopy-engine：代理工作指南

默认用中文清晰、简洁地沟通。本文件适用于整个仓库，子目录规则按其作用范围补充。

## 接手顺序与事实来源

1. 本机有 `/Users/karabobo/.codex/memories/CURRENT_WORKSPACES.md` 时先读它（没有则跳过）；核对实际工作目录、分支、HEAD 和已有修改；保留未提交数据及备份。
2. 当前工作见 `@PLAN.md` — “Current work”，主题与文档维护约定见 `@docs/README.md` — “Documentation navigation”，部署记录见 `@RELEASES.md` — “Production releases”，各服务器当前状态见 `@docs/OPERATIONS.md` — “服务器与命令目标”。
3. 按任务指定基线开发；整合远端更新前比较提交差异，保留已有工作。
4. 按任务阅读文档索引对应的主题。领域术语见 `@CONTEXT.md` — “Language”。
5. PLAN 记录任务、负责人和重要阻塞/完成状态；常规进度与验证放在提交或 PR 中，行为说明与变更同步更新到主题文档。长期决策沿用 ADR；项目工作按 PLAN 与 docs 组织。

资金与并发变更先读 `@docs/SHARED_FUNDING.md` — “Scope”、`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “Goal and scope” 和 `@docs/CONCURRENT_EXECUTION.md` — “What the runner is”；保留当前按配置选择的资金与调度模式。

## 项目与代码导航

这是独立的 Polymarket 跟单执行引擎：一个部署对应一个账户，可跟随多名交易者；使用 Rust 2021、Tokio、SQLx/SQLite、`rust_decimal` 和仓库内保存的官方 CLOB SDK 源码。

执行主线：Activity WebSocket／REST 数据源 → 规范事件与持久化规划队列 → 交易意图与策略快照 → 定量与预留 → 持久化签名订单 → 提交与查询恢复 → 已确认成交回执与持仓批次。

| 路径 | 职责与修改入口 |
| --- | --- |
| `src/bin/` | 程序入口；`copy_persistent` 管生命周期，`persistent_control` 为状态/恢复工具 |
| `src/copytrading/ingest/` | WS、REST 回填、规范化、来源观测及持久化入队 |
| `src/copytrading/setup.rs`、`plan.rs` | 声明式配置、跟随对象激活、策略快照与交易意图规划 |
| `src/copytrading/execute.rs`、`prepare.rs`、`orchestrate/`、`reconcile.rs` | 定量、信封准备、执行状态机、回执结算及不确定提交恢复 |
| `src/copytrading/runner.rs`、`registry.rs`、`funds.rs`、`persistent.rs` | 并发调度、资源所有权、资金准入、预算与熔断 |
| `src/venue/` | 交易所中立契约、严格查询、签名/哈希、真实 CLOB 适配与链上证据 |
| `src/engine_lock.rs`、`src/copytrading/db.rs`、`migrations/` | 单引擎锁、数据库访问和版本化迁移 |
| `src/copytrading/ops/`、`control_tower.rs` | 运维面板、只读展示和追溯；操作权限见 `@AGENTS.md` 的“安全与操作权限”章节 |
| `tests/`、源码内测试模块 | Rust 集成测试和单元测试；`tests/common/` 提供模拟交易所与测试工具 |
| `tools/notify/`、`tools/verify_gtd_chain_fill.py` | 飞书通知和只读链上成交证据工具 |
| `deploy/`、`.github/workflows/ci.yml` | 部署/备份/离线操作工具、systemd 单元和 CI |

`venue` 中的交易所中立类型与执行契约不依赖上层 `copytrading`；真实适配器实现该契约。新增模块、导入或可执行程序时，同步检查功能开关与 `required-features`。

## 环境与构建

从仓库根目录执行。持续集成使用 Rust 稳定版和 Clippy；工具链要求以 `@Cargo.toml`、`@Cargo.lock` 和 `@.github/workflows/ci.yml` 为准。先检查 `rustc --version`、`cargo --version`、`python3 --version`；缺少工具时如实报告，按任务范围补齐环境。

```sh
# 全功能编译
cargo build --all-features --locked
# 发布构建
cargo build --release --all-features --locked
```

默认不启用可选功能；只跑默认测试不能覆盖业务。`db` 启用存储，`ingest` 启用信号源，`intl_clob` 启用交易所读取，`execute` 启用执行适配，`copy_run` 组合执行和摄取；终端面板使用 `ops_panel`。完整定义以 `Cargo.toml` 为准。

生产发布在本地构建 Linux 程序，服务器只接收并校验产物、切换版本及运行服务。具体流程见 `@docs/OPERATIONS.md` — “Local Linux artifact upload (FUND-10)”。`deploy/bootstrap-rust-toolchain.sh` 和 `deploy/remote-release.sh` 保留为旧远程构建工具，不用于当前发布流程。

## 测试

代码缺陷先写回归测试，确认修复前失败、修复后通过；测试和修复是否分开提交按任务需要决定。涉及资金流转的路径先补故障注入和重放测试。测试使用合成标识、临时数据库和模拟交易所，不访问真实交易所或发送通知。

```sh
# Rust 完整门禁
cargo test --all-features --locked
# 定位单个回归；Rust 逻辑变更后运行完整门禁
cargo test --all-features --locked <test_name>
# Python 离线测试
python3 -m unittest tools/notify/test_notify.py
python3 -m unittest deploy/test_set_lane_count.py
python3 -m unittest discover -s tools -p 'test_verify_gtd_chain_fill.py'
# 文档链接与引用检查（离线）
python3 tools/check_docs.py
python3 -m unittest tools/test_check_docs.py
# 备份脚本离线验证：只操作临时目录，不连接服务器
bash deploy/test_backup_db.sh
```

按改动选择验证：Rust 逻辑变更运行完整 Rust 门禁；通知、运维工具、链上证据或备份逻辑运行对应离线测试；纯文档修改检查内容与差异，并运行 `python3 tools/check_docs.py`。修改功能开关边界时，额外检查默认和受影响的功能组合，例如 `cargo check --locked`、`cargo check --locked --features ingest`；只通过全功能构建无法证明独立组合可编译。

## 格式与静态检查

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
```

沿用现有模块、错误类型与测试组织，格式由 rustfmt 处理。金额、价格、数量沿用 `rust_decimal::Decimal` 或已有精确表示；不要引入浮点资金计算。依赖变更审查 `Cargo.toml` 与 `Cargo.lock`，常规构建和测试使用 `--locked`。

持续集成目前检查 Rust 格式、独立功能组合、库组件调用环、全功能构建、测试和 Clippy 静态分析，运行通知及执行通道数量调整的 Python 测试，并检查凭证泄露、systemd 单元语法、服务凭证策略、蓝图文件及文档链接与引用；具体命令见 `@.github/workflows/ci.yml`。

## 资金正确性约束

- **单引擎：** 同一执行数据库由一个活动引擎进程持锁使用。
- **签名订单：** 每次提交尝试只生成并持久化一份签名订单，恢复时沿用该尝试的订单身份和内容。
- **不确定提交：** 请求可能已跨过网络边界时，将其视为状态不确定，先查单，不能按失败直接重提。无法证明查单和幂等行为时，将相关账户或代币置于 `needs_reconcile`。
- **记账：** 只有已确认的 `filled_qty` 才改变虚拟持仓批次。回执记账、预留释放和交易意图终结必须保持原子性和幂等性；实际支出已知后，预留记录计入吃单手续费。
- **代币查询：** 查询失败不能解释为零持仓；相关账户或代币的新任务须等待对账。
- **无成交与撤单替换：** GTD 成交、无成交判定和资金保留的证据要求见 `@docs/SHARED_FUNDING.md` — “GTD matched exposure and confirmed settlement”；直接挂单替换的证据要求见 `@docs/adr/0002-post-only-replacement-evidence.md` — “0002: Post-only replacement evidence and retained cash obligations”。订单替换与释放资金分别处理。

## 架构约束

- **跟随对象事件：** Activity WebSocket 和 REST 回填生成规范事件。唯一例外：V2 市场的 Exchange V3 `OrderFilled` 日志（maker 为跟随地址）作为可选的实时信号来源，与 Activity 共用同一信号分组身份，同一笔成交只有一个执行名额，见 `@docs/adr/0005-exchange-v3-fill-signals.md` — “ADR 0005: Exchange V3 fills as executable signals for V2 markets”。其余链上数据只用于确认和审计，不另建第二份可执行事件；成交确认、资金和恢复仍以交易所证据为准。
- **持久化账本：** 数据库账本是交易决策的输入；内存通道只负责唤醒。
- **串行化：** 按 `(account_id, token_id)` 串行执行，而非按跟随对象串行。跟随对象身份用于归属和策略判断。
- **调度：** 持久化分片算法、版本和执行通道数量；存在非终态任务时不能切换调度方案。
- **仓位：** 使用专用的严格仓位查询接口，显式返回查询失败。V2 市场的持仓存放在 PositionManager，CLOB 余额接口看不到，因此严格查询改读链上 `balanceOf`，见 `@docs/adr/0006-v2-position-manager-balances.md` — “ADR 0006: PositionManager balances as the strict position for V2 markets”。
- **决策：** 在签名前持久化数量、价格、价格步长规则、订单有效方式和截止时间；不执行过期事件。
- **关键路径：** 从跟随信号到提交订单的路径对延迟敏感，应使用预热的元数据缓存。无法避免新增网络调用时，在交付说明中明确原因和影响。

## 安全与操作权限

- 本地阅读、修改、离线验证及生产只读诊断可按任务直接进行。生产服务、配置、数据库、部署和真实交易操作按用户明确授权的范围执行；已有授权无需重复确认。已授权的部署或配置变更在核验通过后恢复变更前的运行状态，不另行确认，见 `@docs/OPERATIONS.md` — “Deploy a release”；变更前已暂停、熔断或有未决对账的，保持暂停，按各自恢复流程处理，恢复交易需用户单独授权。
- 获准生产写入后遵循 `@docs/OPERATIONS.md`：数据库写入前备份；离线修改使用已审查的事务化运维工具并持有引擎锁；完成后核验和报告结果。禁止手改生产数据库文件或用旧备份覆盖之后的交易。
- 私钥、API 凭证和可重放签名材料不进入 Git、日志或交付文本；运行数据库及含真实账户信息的配置不提交。systemd 凭证沿用 `LoadCredential` 与现有非 root 服务配置。
- 测试和示例使用合成账户、订单、交易及 token 标识；诊断报告按需要脱敏。保留已有原始数据及备份。
- SDK 修改或升级时，在 `@docs/VENDORED_DEPENDENCIES.md` 记录补丁及原因，并运行受影响的引擎和 SDK 测试。价格、数量和状态等执行关键字段使用严格校验。

## Git 工作流与交付

- 优先使用合适的当前工作区；需要隔离已有工作或并行任务时再建独立工作树。基于任务指定提交开发；新分支默认使用 `codex/` 前缀。
- 可推送自己的 feature 分支。自己开的 PR 在 `gh pr checks` 全部通过后可直接合并；不用 `gh pr merge --auto`，仓库没有分支保护，`--auto` 会在检查完成前立即合入。涉及资金流、迁移或执行关键路径的代码 PR，合并前向用户报告并等确认。推送 `main` 或 `release/*`、删除远端引用按用户明确要求执行。未经明确授权不强推或改写远端历史。
- 修复或新增工作项时同步更新 `PLAN.md`；实际发布或生产配置操作才按事实更新 `RELEASES.md`。保持变更聚焦，避免顺带改写历史报告和用户数据。
- 交付报告列出：变更与行为影响、分支/提交（未提交则明确）、实际执行的检查与结果、未验证范围；涉及资金流、迁移、第三方源码或关键路径网络调用时逐项说明影响。
- 环境缺失、网络或平台限制导致检查未运行时，明确报告阻碍；区分编译、离线行为测试和实盘验证的结论。

文档引用写明仓库根目录相对路径及实际章节名，例如 `@docs/OPERATIONS.md` — “Backups”；可点击链接定位到对应章节锚点。

维护本文件时，对照 `@Cargo.toml`、`@.github/workflows/ci.yml`、`@src/bin/` 和 `@docs/OPERATIONS.md` 核验命令与链接；[编写参考](https://yeasy.gitbook.io/agentic_ai_guide/di-wu-bu-fen-fu-lu/12_appendix/12.3_agents_md)提供结构建议。
