# Web 面板设计

状态：W1 只读看板已实现（OPS-11，待合并、未部署）；W2、W3 为设计稿。现行终端面板见 [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](OPS_PANEL.md#跟单操作面板使用说明)。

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
| W2 配置编辑 | 浏览器编辑统一配置 → 数据库副本试运行 → 改动清单 → 确认后走现有应用流程；含 Leader 名单管理（CONFIG-02） | 有，经 `ops_apply` 复用终端面板的应用步骤 | W1、认证 |
| W3 回测与参数方案 | 离线回放历史信号，对比多套参数；方案可导出为统一配置草稿，交给 W2 应用 | 不写生产数据库 | W1；行情历史数据 |

每个阶段单独成 PR，前一阶段在生产稳定运行后再开始下一阶段。

## 进程与部署边界

- 可执行程序 `web_panel`，放在独立的 feature `web_panel` 后面（依赖 `ops_panel`，复用其查询、配置读取与一致性检查）。默认构建和 `copy_persistent` 不链接任何 Web 依赖。
- 每台执行服务器各跑一个实例，只读本机数据库；没有跨服务器汇总页。
- 独立的 systemd 单元，使用非 root 用户。数据库以只读方式打开（`mode=ro`），不获取引擎锁，引擎是否在运行都不影响它。
- 只监听 `127.0.0.1`，通过 `ssh -L` 隧道访问。不开放公网端口，也不做反向代理暴露。
- 依赖：只新增 `axum`（关闭默认功能，仅 `http1`、`tokio`、`query`；`hyper`、`tower` 等已随 `reqwest` 在依赖树中）。W1 不用模板库和前端框架：页面由 `src/copytrading/ops/web.rs` 的纯函数生成，所有动态值经 HTML 转义，页面不含脚本，响应头的内容安全策略禁止脚本与外部资源。CI 的功能组合检查已加入 `web_panel`。W3 需要图表时再评估随程序打包的静态 JS。
- 发布：随现有本地 Linux 产物流程打包，见 [`@docs/OPERATIONS.md` · Local Linux artifact upload (FUND-10)](OPERATIONS.md#local-linux-artifact-upload-fund-10)。

## W1 只读看板

### 使用方法（已实现）

代码：查询在 `src/copytrading/ops/tracking.rs`，页面在 `src/copytrading/ops/web.rs`，HTTP 服务在 `src/bin/web_panel.rs`，systemd 单元为 `deploy/systemd/polycopy-engine-web-panel.service`（静态单元，部署脚本不安装、不启用，由操作者决定是否启动）。

```sh
# 服务器上（root）安装并启动单元
install -m 0644 /opt/polycopy-engine/current/deploy/systemd/polycopy-engine-web-panel.service /etc/systemd/system/
systemctl daemon-reload && systemctl start polycopy-engine-web-panel
# 本机建立隧道后打开 http://127.0.0.1:8787
ssh -N -L 8787:127.0.0.1:8787 <服务器别名>
```

- 路由：`/` 总览、`/leaders` 列表、`/leaders/{id}?filter=all|filled|rejected|cancelled|open&before=<事件 id>` 跟单链路（每页 50 条）、`/positions` 持仓、`/trace?intent=&attempt=` 与 `/intents/{id}` 单笔追溯、`/healthz`。
- 单元以 `polycopy-engine` 用户运行，`ReadOnlyPaths=/var/lib/polycopy-engine` 在内核层面禁止写库，另有只读 SQLite 连接；`NoNewPrivileges=yes`。
- `/etc/polycopy-engine` 保持仅 root 可读：`persistent-public.env` 和 `trading-config.json` 通过 `LoadCredential` 在启动时复制给服务。改配置后需重启本单元，Leader 显示名和一致性检查才会更新；账本数据始终是实时的。
- 程序拒绝监听非回环地址，并拒绝 `Host` 不是 `127.0.0.1`、`localhost`、`::1` 的请求（防 DNS 重绑定）。
- 服务的版本号读自 `/proc/<pid>/exe`；以非 root 运行时，root 进程的版本显示为“—”。凭证文件存在性检查需要 root，网页版不做（显示为未检查）。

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
- 认证：除 SSH 隧道外，再加一层本地口令或一次性令牌；所有写操作记录操作者、时间、改动摘要，写入审计日志。
- 并发保护：同一时间只允许一个应用流程；表单提交时携带生成时的配置哈希，配置已被别人改过则拒绝。

### 提权方式（已决定：sudoers + 专用一次性命令）

写操作需要 root（写 `/etc`、管理 systemd、持引擎锁写数据库）。Web 进程不以 root 运行，也不常驻一个特权辅助进程；改为新增一个一次性命令 `ops_apply`，sudoers 只放行它的几个固定子命令：

```text
polycopy-web ALL=(root) NOPASSWD: /opt/polycopy-engine/current/target/release/ops_apply apply-staged
polycopy-web ALL=(root) NOPASSWD: /opt/polycopy-engine/current/target/release/ops_apply rollback
polycopy-web ALL=(root) NOPASSWD: /opt/polycopy-engine/current/target/release/ops_apply service start
polycopy-web ALL=(root) NOPASSWD: /opt/polycopy-engine/current/target/release/ops_apply service stop
polycopy-web ALL=(root) NOPASSWD: /opt/polycopy-engine/current/target/release/ops_apply service restart
```

- `ops_apply` 调用从 `ops_panel.rs` 抽出的共享应用函数；终端面板改为调用同一函数，只保留一份写入逻辑和回滚逻辑。
- 配置内容不经命令行参数传递。Web 进程把草稿及其哈希写入固定暂存目录；`ops_apply` 读取后**自行重新试运行**（`edit::dry_run`），核对草稿哈希和“生成表单时的配置哈希”，不信任 Web 进程的校验结果。
- 文件锁保证同一时间只有一个应用流程；审计记录写入 journald，sudo 日志另有一份。
- 进度逐行输出到 stdout，Web 进程读取后实时展示。
- 代价：`web_panel` 的 systemd 单元不能启用 `NoNewPrivileges=true`（否则无法 sudo），其余加固项照常启用。
- 前提：`/opt/polycopy-engine/current` 链接和各发布目录只有 root 可写，否则可借替换程序提权。W2 上线前核对发布脚本设置的属主和权限。
- 不逐条放行 `systemctl`、`cp` 等通用命令：那样需要参数通配，容易被利用，且步骤编排和回滚会落到 Web 进程里，形成第二套写入逻辑。
- 以后若需要开放到本机以外、多人使用或必须启用 `NoNewPrivileges`，改为 systemd 按需拉起的特权服务调用同一个 `ops_apply`，命令本身不变。

### Leader 名单管理（并入 CONFIG-02）

W2 的 Leader 页面同时交付 CONFIG-02：新增、编辑、停用、归档、恢复。背景见 [`@PLAN.md` · Mutable leader roster](../PLAN.md#mutable-leader-roster)。所有操作都只是生成新的统一配置草稿，经同一个试运行 → 改动清单 → `ops_apply` 流程生效，不另开写库路径。

现状（实现前需用测试再确认）：

- `label` 是 Leader 的不可变身份，事件、意图、持仓批次都按 `leader_id` 归属；改名只改 `display_name`。
- 配置中省略的 Leader 和地址会被停用而不是删除（ADR 0001）。
- 停用后，信号源不再订阅该 Leader 的地址（`ingest/runtime.rs`、`address_resolver.rs` 只取启用的 Leader），规划器跳过该 Leader 的事件（`plan.rs`）。已规划或在途的意图、未结订单和对账事项照常完成；已有持仓保留，但**之后的 SELL 也不再跟随**。

操作语义：

| 操作 | 效果 | 页面上的保护 |
|---|---|---|
| 新增 | 新 `label`、地址、策略；设置新的 `activation_at`，只跟随此后的事件 | 地址已属于其他 Leader（含已停用、已归档）时拒绝；不允许复用旧 `label` 给新交易者 |
| 编辑 | 改策略、显示名、增删地址 | 列出受影响的参数；地址冲突同上 |
| 停用 | `enabled=false`，行为同上述现状 | 确认框列出该 Leader 的持仓代币数和份数、未终结意图数、未结对账事项数，并明确说明“停用后不再跟随卖出” |
| 归档 | 停用并从活动名单隐藏，历史页面仍可查看 | 有未终结意图或未结对账事项时拒绝；有持仓时允许，但需二次确认 |
| 恢复 | 归档 → 停用状态，需再单独启用 | 启用时重设 `activation_at`，不补跟停用期间的事件；需确认 REST 回填游标不会把停用期间的历史成交当作新信号 |

数据与配置：

- 新增迁移给 `leader_config` 加 `archived_at`（可空）。统一配置中 Leader 增加 `archived: true` 标记；导出时带上已归档的 Leader，保证“导出 → 编辑 → 应用”这样一轮往返不会意外启用或丢失归档状态。
- 停用和归档都不平仓、不释放预留、不撤在途订单；资金义务和恢复流程保持不变。
- “只跟卖出不跟买入”的退出模式是另一项扩展，不在本次范围内。

回归测试（实现前先写）：停用/恢复、地址冲突、归档的配置往返、停用后在途意图照常完成、恢复后不补跟历史事件、重启后状态保持。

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

## 已定决策

2026-12-02 用户确认：

1. W2 提权采用 sudoers 放行专用一次性命令 `ops_apply` 的固定子命令，见 [W2 · 提权方式](#提权方式已决定sudoers--专用一次性命令)。
2. 每台服务器各跑一个 Web 面板，读本机数据库，不做跨服务器汇总页。
3. CONFIG-02 并入 W2，见 [W2 · Leader 名单管理](#leader-名单管理并入-config-02)。

## 待决问题

1. 盘口级回测所需的历史盘口数据来源。
2. 恢复 Leader 时 REST 回填游标的处理方式，实现前读 `activity_rest_cursors` 相关代码后确定。
