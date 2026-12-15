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
- 跟随事件只来自 Activity WS 与 REST 回填的规范事件；链上数据只用于确认和审计。
- 按 `(account_id, token_id)` 串行执行；跟随对象身份只用于归属和策略判断。
- 数据库账本是决策输入；内存通道只负责唤醒。
- 从跟随信号到提交的关键路径对延迟敏感，新增同步网络调用需说明原因。

## 安全与操作权限

- 本地阅读、修改、离线测试和生产只读诊断可直接进行。
- 生产服务、配置、数据库、部署和真实交易操作，按用户明确授权的范围执行；数据库写入前先备份，优先使用事务化运维工具。禁止手改生产数据库文件或用旧备份覆盖之后的交易；部署不自动恢复交易，暂停与熔断按各自恢复流程处理。
- 私钥、API 凭证和可重放签名材料不进入 Git、日志或交付文本。

## Git 工作流与交付

- 新分支默认 `codex/` 前缀；推送 `main`、`release/*`、合并或删除远端引用需用户明确要求；不强推或改写远端历史。
- 交付说明写清：改了什么与行为影响、分支/提交、实际跑过的检查与结果、未验证范围。
