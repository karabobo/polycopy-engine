# Web 面板设计

状态：设计稿（OPS-11），未实现。现行终端面板见 [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](OPS_PANEL.md#跟单操作面板使用说明)。

## 目标与范围

把面板从终端（ratatui）扩展为浏览器页面，解决四件事：

1. 直观地追踪每个 Leader（跟随地址）的跟单情况：收到什么信号、为什么跟或不跟、下了什么单、成交多少、持仓多少。
2. 直观地修改配置，修改前能看到校验结果和改动清单。
3. 回放历史信号，对比不同交易参数下的结果（回测）。
4. 维护多套参数方案，比较后再应用其中一套。

不做的事：

- 不在浏览器里下单、撤单、签名，也不手工记账。对账和结案继续使用 `persistent_control`，并按 [`@docs/OPERATIONS.md` · Operations](OPERATIONS.md#operations) 执行。
- 不替换终端面板。两者共用 `src/copytrading/ops/` 的查询与校验，终端面板保留为服务器上的应急入口。
- 不进入跟单关键路径，不增加信号到提交之间的网络调用。

## 分阶段计划

| 阶段 | 内容 | 写入能力 | 依赖 |
|---|---|---|---|
| W1 只读看板 | 总览、Leader 跟单追踪、单笔链路追溯、持仓与预算 | 无 | 只读 SQLite 连接 |
| W2 配置编辑 | 浏览器编辑统一配置 → 数据库副本试运行 → 改动清单 → 确认后走现有应用流程 | 有，复用终端面板的应用步骤 | W1、认证 |
| W3 回测与参数方案 | 离线回放历史信号，对比多套参数；方案可导出为统一配置草稿，交给 W2 应用 | 不写生产数据库 | W1；行情历史数据 |

每个阶段单独成 PR，前一阶段在生产稳定运行后再开始下一阶段。

## 进程与部署边界

- 新增可执行程序 `web_panel`，放在独立的 feature `web_panel` 后面（依赖 `db`，W2 起依赖 `ops_panel` 的配置与校验模块）。默认构建和 `copy_persistent` 不链接任何 Web 依赖。
- 独立的 systemd 单元，使用非 root 用户。数据库以只读方式打开（`mode=ro`），不获取引擎锁，引擎是否在运行都不影响它。
- 只监听 `127.0.0.1`，通过 `ssh -L` 隧道访问。不开放公网端口，也不做反向代理暴露。
- 依赖选型：`axum` 加 `tokio`（已在用）、服务端模板（`askama` 或 `maud`），前端交互用 htmx，图表用一份随程序打包的静态 JS，不依赖外部 CDN。新增依赖时同步审查 `Cargo.toml`、`Cargo.lock`，并在 CI 的功能组合检查里加入 `--features web_panel`。
- 发布：随现有本地 Linux 产物流程打包，见 [`@docs/OPERATIONS.md` · Local Linux artifact upload (FUND-10)](OPERATIONS.md#local-linux-artifact-upload-fund-10)。

## W1 只读看板

### 页面

**总览**：与终端面板第 1 页一致，复用 `ops::stats`、`ops::checks` 和 `ops::services`：
- 服务状态，读取 `systemctl show`（只读）；
- 熔断状态（`persistent_execution_fuse`）、未结对账事项（`reconciliation_cases`）；
- 滚动预算占用（`stats::account_budget`）、最近 24 小时的结果统计（`stats::outcomes_since`）；
- 配置一致性检查结果。

**Leader 列表**：每个 Leader 一行：
- 启用状态、生效时间、最近一次信号时间；
- 24 小时 / 7 天的信号数、跟单数、成交数、拒绝数；
- 当前持仓代币数。

**Leader 详情（跟单追踪）**：按时间倒序的信号流，每条信号展开为一条链路：

```text
leader_events（Leader 的成交：方向、价格、份数、发生/观测时间、来源 WS/REST）
  └─ copy_intents（状态、rejection_reason、计划份数/价格/金额、执行方式、策略快照哈希）
       └─ order_attempts（尝试序号、状态、交易所状态、请求/成交份数、失败原因）
            └─ 成交成员与结算（user_trade_members、shared_funding_receipts）
  → position_lots（该 Leader 在该代币上的当前虚拟持仓）
```

- 筛选：时间范围、方向、意图状态（只看拒绝 / 只看成交 / 只看未决）。
- 拒绝原因按 `rejection_reason` 分组计数，用来回答“为什么这个地址很多单没跟上”。
- 延迟：信号发生时间 → 观测时间 → 意图创建 → 提交开始（`submission_started_at`），只展示已有字段，不新增埋点。

**单笔追溯**：输入意图 ID 或尝试 ID，复用 `control_tower::trace_attempt`。

**持仓与资金**：按 Leader 和代币列出 `position_lots`、预算预留（`persistent_budget_reservations`）及 venue cash 缓存状态（启用时）。

### 数据访问

- 查询函数优先复用 `control_tower` 和 `ops::stats`。新增的查询放在 `src/copytrading/ops/` 下的新模块，终端面板也能调用；HTTP 层只负责序列化和渲染。
- 现有 `control_tower::leader_intents` 一次返回全部历史，W1 需要补带分页和时间范围的版本，避免账本增长后页面变慢（参考 PERF-09 的思路）。
- 金额、价格、份数一律保持数据库中的精确文本或 `Decimal`，渲染时只做格式化，不转浮点；图表数据在服务端序列化为字符串，前端只用于绘图，不用于计算。
- 时间：数据库存 UTC，页面按服务器本地时区（北京时间）展示，与终端面板一致。

### 不能展示的内容

- `order_attempts.envelope_json` 含可重放的签名订单，**任何页面和接口都不返回此字段**。查询层使用显式列清单，禁止 `SELECT *`，并加测试断言响应中不出现 `signature` 等字段。
- 私钥、API 凭证、`credentials/` 下的文件：只显示“存在/缺失”。
- 账户钱包地址和 Leader 地址默认脱敏显示（前 6 位 + 后 4 位），与 `tools/audit_pnl_health.py` 的口径一致。

## W2 配置编辑

配置的唯一来源仍是 `/etc/polycopy-engine/trading-config.json`，应用是声明式的，见 [`@docs/adr/0001-trading-config-apply-is-declarative.md` · Trading Config apply disables any Leader left out of it](adr/0001-trading-config-apply-is-declarative.md#trading-config-apply-disables-any-leader-left-out-of-it)。Web 端只是换了一个编辑器：

1. 从数据库当前实际配置生成表单，复用 `live_config::export_unified_json`。
2. 表单按 Leader、账户、运行参数分组，每个字段附中文说明；当前模式下不生效的字段置灰，与终端面板第 3 页一致。
3. 提交后在数据库副本上试运行（`edit::dry_run`），展示 `edit::describe_changes` 的改动清单，并对停用 Leader、改变允许运行的 Leader 等高风险改动高亮。
4. 二次确认后，按 [`@docs/OPS_PANEL.md` · 修改配置](OPS_PANEL.md#修改配置) 中“按 y 之后”的同一组步骤执行：备份 → 停服务（只改显示名时跳过）→ 写配置 → `copy_config_apply` → 生成 env 并 `persistent_control reconfigure` → 复查一致性 → 询问是否启动。
5. 应用后**不自动启动交易**，由操作者在页面上明确点击启动；熔断未清时启动按钮给出与终端面板相同的后果提示。

实现要求：

- 把终端面板 `src/bin/ops_panel.rs` 里的应用步骤抽到 `ops` 模块中的一个函数，终端和 Web 共用，避免两套写入逻辑。
- 写操作需要提权（写 `/etc`、管理 systemd、写数据库）。Web 进程本身不以 root 运行：通过一个只接受固定动作的受限通道（例如 `sudoers` 中精确限定的命令）执行，不接受任意参数。具体方案在 W2 开始前单独评审。
- 认证：除 SSH 隧道外，再加一层本地口令或一次性令牌；所有写操作记录操作者、时间、改动摘要，写入审计日志。
- 并发保护：同一时间只允许一个应用流程；表单提交时携带生成时的配置哈希，配置已被别人改过则拒绝。

## W3 回测与参数方案

### 原则

- 回测是离线计算，不在生产引擎进程里运行，不写生产数据库。输入是生产数据库的只读副本（或 `edit::snapshot_database` 的快照）加上公开行情数据。
- 回测复用引擎的定量与准入逻辑（`execute.rs` 的份数/价格计算、Leader 策略快照），不另写一套“近似策略”，否则回测结论无法迁移到实盘。需要把这些纯计算函数确认为无 I/O，必要时先做一次小重构。

### 回放模型（分两级）

1. **信号级回放（先做）**：输入历史 `leader_events`，用候选参数重新计算“会不会跟、跟多少份、限价多少”，成交按以下保守规则估算：
   - 实际已成交的历史意图：用真实成交价和成交份数作为基准；
   - 新参数下才会下的单：用 Leader 成交价加配置的滑点作为上限价，按“成交 / 未成交”两种情形分别给出区间，不假设一定成交。
   - 结算：按 CLOB 市场结果判输赢，口径沿用 OBS-02 修正后的 `leader-history`（不用 `/v2/positions` 的幸存者样本）。
2. **盘口级回放（后做）**：需要历史盘口。目前只有 `book_sampler` 的采样，覆盖率不足以支撑逐笔撮合模拟。先评估采样覆盖率，再决定是否扩大采样或接入外部数据。

### 输出

- 每套参数：跟单笔数、估算成交笔数、投入本金、已结算盈亏、未结算持仓、最大占用预算、按拒绝原因的分布。
- 与实际执行结果并排对比（同一时间窗口）。
- 全部金额用 `Decimal` 计算。

### 参数方案

- 参数方案是统一配置 JSON 的草稿，存放在 Web 面板自己的数据目录（不是执行数据库），带名称、备注和创建时间。
- 方案可以直接拿来回测；选定后导出为统一配置，进入 W2 的试运行和确认流程。回测结果不能绕过 W2 直接生效。
- 现有 `tools/audit_pnl_health.py` 的 `leader-history` 子命令可作为 W3 的数据参考和交叉核对，W3 稳定后再决定是否收编。

## 测试与验收

- 查询层：用合成账本（`tests/common/` 和临时 SQLite）测试每个页面的查询，包括分页、空数据和未决状态。
- 安全：测试断言响应中不含 `envelope_json`、签名或凭证字段；未认证请求不能访问 W2 的写接口。
- 构建：`cargo check --locked --features web_panel` 单独通过，默认构建不引入 Web 依赖。
- W1 验收：在一台服务器上以只读方式运行一周，对比页面数字与 `persistent_control status`、终端面板一致，并确认对引擎延迟没有可测的影响（只读连接、WAL 模式）。
- W2 验收：在测试机上完整走一遍“修改 → 试运行 → 应用 → 回滚”，再在生产按授权执行，结果记录到 RELEASES。
- W3 验收：对一个已有实际成交的时间窗口，用生产参数回放，结果应能还原实际跟单笔数，成交金额的偏差在可解释的范围内。

## 待决问题

1. W2 的提权通道采用哪种方式（受限 sudoers 命令 / 独立的特权辅助进程），在 W2 开始前评审。
2. 多服务器部署时，是每台服务器各跑一个 Web 面板，还是做一个汇总页通过隧道读取多台；W1 先按单机实现。
3. 盘口级回测所需的历史盘口数据来源。
4. 与 CONFIG-02（Leader 名单的新增、停用、归档、恢复）合并设计：W2 的 Leader 管理页面可作为 CONFIG-02 的界面。
