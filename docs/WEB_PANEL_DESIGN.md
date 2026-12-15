# Web 面板设计

状态：W1 只读看板与 W2 配置编辑（含 CONFIG-02）已实现（OPS-11，待合并、未部署）；W3 为设计稿。现行终端面板见 [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](OPS_PANEL.md#跟单操作面板使用说明)。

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
| W2 配置编辑 | 浏览器编辑统一配置 → 数据库副本试运行 → 改动清单 → 确认后走现有应用流程；含 Leader 名单管理（CONFIG-02） | 有，经 systemd 套接字拉起的 root `ops_apply` 执行终端面板的同一套应用步骤 | W1、认证 |
| W3 回测与参数方案 | 离线回放历史信号，对比多套参数；方案可导出为统一配置草稿，交给 W2 应用 | 不写生产数据库 | W1；行情历史数据 |

每个阶段单独成 PR，前一阶段在生产稳定运行后再开始下一阶段。

## 进程与部署边界

- 可执行程序 `web_panel`，放在独立的 feature `web_panel` 后面（依赖 `ops_panel`，复用其查询、配置读取与一致性检查）。默认构建和 `copy_persistent` 不链接任何 Web 依赖。
- 每台执行服务器各跑一个实例，只读本机数据库；没有跨服务器汇总页。
- 独立的 systemd 单元，使用非 root 用户。数据库以只读方式打开（`mode=ro`），不获取引擎锁，引擎是否在运行都不影响它。
- 只监听 `127.0.0.1`，通过 `ssh -L` 隧道访问。不开放公网端口，也不做反向代理暴露。
- 依赖：只新增 `axum`（关闭默认功能，仅 `http1`、`tokio`、`query`、`form`；`hyper`、`tower` 等已随 `reqwest` 在依赖树中）。W1 不用模板库和前端框架：页面由 `src/copytrading/ops/web.rs` 的纯函数生成，所有动态值经 HTML 转义，页面不含脚本，响应头的内容安全策略禁止脚本与外部资源。CI 的功能组合检查已加入 `web_panel`。W3 需要图表时再评估随程序打包的静态 JS。
- 发布：随现有本地 Linux 产物流程打包，见 [`@docs/OPERATIONS.md` · Local Linux artifact upload (FUND-10)](OPERATIONS.md#local-linux-artifact-upload-fund-10)。

## W1 只读看板

### 使用方法（已实现）

代码：查询在 `src/copytrading/ops/tracking.rs`，页面在 `src/copytrading/ops/web.rs`，HTTP 服务在 `src/bin/web_panel.rs`，systemd 单元为 `deploy/systemd/polycopy-engine-web-panel.service`（静态单元，部署脚本不安装、不启用，由操作者决定是否启动）。

发布目录只有程序文件，没有 `deploy/`。单元文件要从本地已发布提交的检出复制到服务器，安装步骤见下文“部署步骤（W2）”。

```sh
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

配置的唯一来源仍是 `/etc/polycopy-engine/trading-config.json`，应用是声明式的，见 [`@docs/adr/0001-trading-config-apply-is-declarative.md` · Trading Config apply disables any Leader left out of it](adr/0001-trading-config-apply-is-declarative.md#trading-config-apply-disables-any-leader-left-out-of-it)。Web 端只是换了一个编辑器，写入仍由终端面板同一套步骤完成。

### 流程（已实现）

1. 登录后打开 `/config`：面板先经 `ops_apply show-config` 刷新服务器上的公开配置副本，再按数据库实际配置生成 trading-config.json 内容（`apply::base_export`），连同这份“起点”一起放进表单。
2. 编辑后点“试运行”：面板用只读连接把数据库复制到自己的私有 `/tmp`，在副本上完整执行 `copy_config_apply` 和 `reconfigure`（`apply::prepare` → `edit::dry_run`），列出中文改动清单（`apply::preview_lines`）。起点与当前数据库导出不一致时拒绝，提示重新载入。
3. 点“应用”：草稿和起点写入面板自己的暂存目录 `/var/lib/polycopy-engine-web/staged/`，然后经套接字请求 `ops_apply apply-staged`。
4. `ops_apply`（root）不信任暂存内容：不跟随链接、限制大小（256 KiB）、核对起点与当前数据库导出完全一致、在最新数据库上重新试运行，然后执行 `apply::apply`：备份配置与数据库 → 需要时停止交易服务 → 写配置 → `copy_config_apply` → 生成 env → `persistent_control reconfigure` → 复查三处一致。**不会自动启动交易服务。**
5. 进度逐行回传到 `/jobs` 页面（每 2 秒刷新）。操作在后台进行，关掉浏览器不会中断。中途失败（退出码 4）时交易服务保持停止，页面提供“回滚”；成功后页面提供“启动交易服务”（另有确认页，熔断或异常单未清时给出提示）。
6. 回滚（`ops_apply rollback`）先停止交易服务，再按上一次应用归档的“修改前配置”恢复配置、env 和运行参数，完成后保持停止。

终端面板改为调用同一个 `copytrading::ops::apply` 模块，两边只有一份写入和回滚逻辑。

### 提权方式（已实现：systemd 套接字激活）

最初决定用 sudoers 放行 `ops_apply`。实现时发现 sudo 出来的进程会继承 web 面板单元的沙箱（`ProtectSystem=strict` 使 `/etc` 只读、`CapabilityBoundingSet=` 去掉全部特权能力、`ReadOnlyPaths`），即使是 root 也写不了配置、读不了数据库；要用 sudo 就得拿掉 web 面板的全部加固。2026-12-02 改为 systemd 原生的套接字激活（用户同意，选择标准是“更原生、不影响交易性能”）：

- `polycopy-engine-ops-apply.socket` 监听 `/run/polycopy-engine-ops-apply.sock`，属主 `polycopy-engine`、权限 0600，只有面板的服务用户能连接。平时没有任何进程运行，只是 systemd 持有一个监听套接字。
- 每个连接由 systemd 拉起一个 `polycopy-engine-ops-apply@.service` 实例（root、不在 web 面板的沙箱里），执行 `ops_apply --stdin`：读一行命令，进度写回同一连接，最后一行 `exit<TAB>退出码`，用完即退出。
- 只接受固定命令：`apply-staged`、`rollback`、`show-config`、`service start|stop|restart`；超过 64 字节或带多余参数一律拒绝。不接受路径和值，环境变量由单元决定，面板无法改变 `ops_apply` 读写的位置。
- 文件锁保证同一时间只有一个操作；`ops_apply` 把每次应用的归档目录记录在 `/var/lib/polycopy-engine-ops/last-apply.json`（root 0600），供回滚使用。
- web 面板单元保留全部加固（含 `NoNewPrivileges=yes`），只多了自己的 `StateDirectory` 和对套接字的写权限。
- 对交易性能没有影响：两个单元只在操作者点击时运行，不触碰交易进程和下单关键路径。

### 登录与防护（已实现）

- 口令：`/etc/polycopy-engine/credentials/web-panel-token`（root 0600，至少 16 个字符），经 `LoadCredential` 交给面板。缺少或过短时面板只读，配置仍可在终端面板修改。
- 会话：登录后发放随机会话 Cookie（`HttpOnly`、`SameSite=Strict`，8 小时），保存在面板内存中，重启面板即失效。
- 每个表单带会话专属 CSRF 令牌；所有非 GET 请求再检查 `Origin` / `Sec-Fetch-Site`，跨站请求返回 403。
- 登录失败延迟 1 秒；登录、每次应用、名单操作、服务操作和作业结果都写入 journald（`web_panel audit:`）。

### Leader 名单管理（CONFIG-02，已实现）

`/config` 页的名单表列出每个 Leader 的状态、持仓代币数、未完成意图和未结异常单，每行提供停用 / 启用 / 归档 / 取消归档，另有“新增 Leader（从模板）”。每个按钮只生成一份草稿，照常试运行、确认后经 `ops_apply` 生效，不另开写库路径。背景见 [`@PLAN.md` · Mutable leader roster](../PLAN.md#mutable-leader-roster)。

| 操作 | 效果 | 保护 |
|---|---|---|
| 新增 | 在名单末尾添加停用状态的模板（参数复制自第一个 Leader），在编辑器里填 label、地址后试运行；新 Leader 的 `activation_at` 为应用时刻 | 地址已是其他 Leader 的启用地址（含已停用、已归档、配置里省略的 Leader）时拒绝；同一配置里两个 Leader 用同一地址也拒绝 |
| 编辑 | 在编辑器里改策略、显示名、增删地址 | 地址冲突同上 |
| 停用 | `enabled=false`：不再订阅地址、不再规划新事件，已规划和在途的意图、未结订单和对账照常完成；持仓保留，**之后的卖出也不再跟随** | 改动清单标红并给出持仓数；名单表显示持仓与未完成工作 |
| 启用（含重新启用） | `activation_at` 重设为应用时刻：只跟随此后的成交，REST 回填不会补进停用期间的历史成交 | 已归档的 Leader 要先取消归档 |
| 归档 | `archived_at` 记录时间并强制停用；历史、持仓和统计页面照常可见 | 有未完成意图（pending / in_progress / needs_reconcile）或未结异常单时拒绝，提示先停用、等工作结束再归档 |
| 取消归档 | 清空 `archived_at`，仍为停用，需要另外启用 | — |

数据与配置：

- 迁移 `0049_leader_archive.sql` 给 `leader_config` 加可空的 `archived_at`。统一配置的 Leader 增加 `archived` 字段，只有为 true 时才导出，未归档的配置导出结果与以前完全一致；导出 → 编辑 → 应用的往返保留归档状态。
- 面板读配置时兼容尚未迁移的数据库（新版本已部署、引擎尚未重启时）；试运行的数据库副本会像 `copy_config_apply` 一样先迁移。
- 停用和归档都不平仓、不释放预留、不撤在途订单；资金义务和恢复流程不变。
- “只跟卖出不跟买入”的退出模式是另一项扩展，不在本次范围内。
- 重新启用时重设 `activation_at` 同样适用于终端面板和手工 `copy_config_apply`。

### 部署步骤（W2）

需用户授权后在目标服务器执行（root）：

```sh
# 本地：在已发布提交的检出中，把三个单元传到服务器临时目录
tar -C deploy/systemd -cf - polycopy-engine-ops-apply.socket polycopy-engine-ops-apply@.service \
  polycopy-engine-web-panel.service | ssh "$TARGET_HOST" 'd=$(mktemp -d) && tar -C "$d" -xf - && echo "$d"'
# 服务器（root）：$d 是上一步输出的目录
umask 077; test -s /etc/polycopy-engine/credentials/web-panel-token || \
  openssl rand -hex 24 > /etc/polycopy-engine/credentials/web-panel-token
install -m 0644 "$d"/polycopy-engine-ops-apply.socket "$d"/polycopy-engine-ops-apply@.service \
  "$d"/polycopy-engine-web-panel.service /etc/systemd/system/
systemctl daemon-reload
systemctl start polycopy-engine-ops-apply.socket polycopy-engine-web-panel
```

登录令牌只在服务器上生成和读取，不要输出到日志或聊天里。需要登录时，由操作者在服务器上用 root 查看该文件。

单元的启动条件是 `persistent-public.env` 存在，不绑定账本文件名，因为账本路径由该文件中的 `POLYCOPY_DB_PATH` 决定。8.220.180.39 首次部署时，单元还按默认账本名 `polycopy.sqlite` 判断，所以被 systemd 跳过；当时用 drop-in `polycopy-engine-web-panel.service.d/20-ledger-condition.conf` 改为同样的条件。单元修正发布后，可以删掉这个 drop-in。

三个单元都没有 `[Install]` 段，与其他单元一致：服务器重启后需要操作者再次启动。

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
- W2 验收：已在本机用合成数据库和模拟的 `ops_apply` 套接字走通“登录 → 编辑/名单操作 → 试运行 → 应用 → 进度 → 服务操作”，并验证 CSRF、跨站请求和非法命令被拒绝；真实的 `ops_apply`（root、systemd 套接字）尚未在服务器上运行。上线时在一台服务器上完整走一遍“修改 → 试运行 → 应用 → 回滚”，结果记录到 RELEASES。
- W3 验收：对一个已有实际成交的时间窗口，用生产参数回放，结果应能还原实际跟单笔数，成交金额的偏差在可解释的范围内。

## 已定决策

2026-12-02 用户确认：

1. W2 提权最初定为 sudoers；实现时发现与 web 面板的 systemd 加固冲突，同日改为 systemd 套接字激活拉起 root 的 `ops_apply`，见 [W2 · 提权方式](#提权方式已实现systemd-套接字激活)。
2. 每台服务器各跑一个 Web 面板，读本机数据库，不做跨服务器汇总页。
3. CONFIG-02 并入 W2，见 [W2 · Leader 名单管理](#leader-名单管理config-02已实现)。

## 待决问题

1. 盘口级回测所需的历史盘口数据来源。

已解决：恢复 Leader 时的 REST 回填。回填起点取“游标水位减重叠”与 `activation_at` 中较晚者（`ingest/backfill.rs`），实时与回填事件都拒绝早于 `activation_at` 的成交（`ingest/apply.rs`）；重新启用时把 `activation_at` 设为当时，即可跳过停用期间的成交。
