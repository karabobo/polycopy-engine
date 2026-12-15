# polycopy-engine：代理工作指南

默认用中文清晰、简洁地沟通。本文件只保留跨任务通用的约束，具体主题查 [`docs/README.md`](docs/README.md)。

## 接手顺序

1. 先看 `git status`、当前分支和 [`PLAN.md`](PLAN.md) 的 Current work，保留已有未提交修改。
2. 领域术语见 [`CONTEXT.md`](CONTEXT.md)。
3. 按任务在 [`docs/README.md`](docs/README.md) 找主题文档；部署记录见 [`RELEASES.md`](RELEASES.md)，运维入口见 `@docs/OPERATIONS.md`。
4. 行为变更同步更新对应主题文档；`PLAN.md` 里完成的任务行及时移除，避免状态表堆积。


## 项目与代码导航

独立的 Polymarket 跟单执行引擎：一个部署对应一个账户，可跟随多名交易者。使用 Rust 2021、Tokio、SQLx/SQLite、`rust_decimal`，并内嵌官方 CLOB SDK 源码（`vendor/`）。

执行主线：Activity WS／REST → 规范事件与持久化规划队列 → 交易意图与策略快照 → 定量与预留 → 持久化签名订单 → 提交与查询恢复 → 确认成交回执与持仓批次。

| 路径 | 职责 |
| --- | --- |
| `src/bin/` | 程序入口；`copy_persistent` 管生命周期，`persistent_control` 为状态/恢复工具 |
| `src/copytrading/ingest/` | WS、REST 回填、规范化、来源观测与持久化入队 |
| `src/copytrading/setup.rs`、`plan.rs` | 声明式配置、跟随对象激活、策略快照与交易意图规划 |
| `src/copytrading/execute.rs`、`prepare.rs`、`orchestrate/`、`reconcile.rs` | 定量、信封准备、执行状态机、回执结算与不确定提交恢复 |
| `src/copytrading/runner.rs`、`registry.rs`、`funds.rs`、`persistent.rs` | 并发调度、资源所有权、资金准入、预算与熔断 |
| `src/venue/` | 交易所中立契约、严格查询、签名/哈希、真实 CLOB 适配与链上证据 |
| `src/engine_lock.rs`、`src/copytrading/db.rs`、`migrations/` | 单引擎锁、数据库访问与版本化迁移 |
| `src/copytrading/ops/`、`control_tower.rs` | 运维面板与只读追溯 |
| `tests/` | 集成测试；`tests/common/` 提供模拟交易所与测试工具 |
| `tools/` | 文档引用检查、模块依赖分析、执行链离线分析与通知/链上证据脚本 |
| `deploy/`、`.github/workflows/ci.yml` | 部署工具、systemd 单元与 CI |

## 构建与测试

工具链与门禁以 `Cargo.toml`、`Cargo.lock` 和 `.github/workflows/ci.yml` 为准。功能开关默认全关，按需加 `--features`，全功能用 `--all-features`。

```sh
cargo test --all-features --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo fmt --all -- --check
cargo build --release --all-features --locked
python3 tools/check_docs.py
python3 -m unittest tools/test_check_docs.py
```

功能开关改动时额外验证独立组合，只跑全功能构建无法证明各组合可编译：

```sh
cargo check --no-default-features --all-targets --locked
cargo check --no-default-features --features <feature> --all-targets --locked
```

生产发布在本地构建 Linux 程序，服务器只接收、校验产物并切换版本，流程见 `@docs/OPERATIONS.md` — “Local Linux artifact upload (FUND-10)”。

测试按改动范围选择：改到哪条路径就测哪条路径，资金与恢复路径优先补回归测试。测试使用合成标识、临时数据库和模拟交易所，不访问真实交易所或发送通知。纯文档改动至少运行 `check_docs.py`。

## 资金正确性底线

- **单引擎**：同一执行数据库只由一个活动引擎进程持锁使用。
- **签名订单**：每次提交尝试只生成并持久化一份签名订单，恢复时沿用同一份。
- **不确定提交**：请求可能已跨过网络边界时视为状态不确定，先查单，不能按失败直接重提；证明不了就进 `needs_reconcile`。
- **记账**：只有已确认的 `filled_qty` 才改变虚拟持仓批次；回执记账、预留释放与意图终结必须原子且幂等。
- **代币查询**：查询失败不等于零持仓，相关账户或代币的新任务等待对账。
- **无成交与撤单替换**：GTD 成交、无成交判定与资金保留的证据要求见 `@docs/SHARED_FUNDING.md` — “GTD matched exposure and confirmed settlement”；直接挂单替换的证据要求见 `@docs/adr/0002-post-only-replacement-evidence.md` — “0002: Post-only replacement evidence and retained cash obligations”。订单替换与释放资金分别处理。
- **金额表示**：金额、价格、数量使用 `rust_decimal::Decimal` 或已有精确表示，不引入浮点资金计算。

## 架构边界

- `venue` 不向上依赖 `copytrading`；交易所协议细节留在适配器边界。
- 跟随事件只来自 Activity WS 与 REST 回填的规范事件；唯一例外是 V2 市场的 Exchange V3 `OrderFilled`（maker 为跟随地址），与 Activity 共用信号分组身份，同一笔成交只有一个执行名额，见 `@docs/adr/0005-exchange-v3-fill-signals.md`。其余链上数据只用于确认和审计。
- 仓位使用严格查询并显式返回失败；V2 市场持仓在 PositionManager，改读链上 `balanceOf`，见 `@docs/adr/0006-v2-position-manager-balances.md`。
- 按 `(account_id, token_id)` 串行执行；跟随对象身份只用于归属和策略判断。
- 数据库账本是决策输入；内存通道只负责唤醒。
- 从跟随信号到提交的关键路径对延迟敏感，新增同步网络调用需说明原因。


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
