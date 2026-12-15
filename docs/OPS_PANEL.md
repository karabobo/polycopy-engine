# 跟单操作面板使用说明

面板运行在执行服务器上,需要 root 权限:

```sh
ssh -t <服务器别名> /opt/polycopy-engine/current/target/release/ops_panel
```

浏览器只读版本（Leader 跟单链路、单笔追溯、持仓）见 [`@docs/WEB_PANEL_DESIGN.md` · 使用方法（已实现）](WEB_PANEL_DESIGN.md#使用方法已实现)；修改配置和启停服务仍在本终端面板中进行。

面板的查询使用只读数据库连接，不会下单、签名或撤单。应用配置时会调用操作工具写库和管理服务，执行权限遵循 [`@AGENTS.md` · polycopy-engine：代理工作指南](../AGENTS.md#polycopy-engine代理工作指南) 和 [`@docs/OPERATIONS.md` · Operations](OPERATIONS.md#operations)。私钥文件只检查是否存在,面板本身从不读取它的内容。

## 三个页面(按 1 / 2 / 3 切换,q 退出)

**1 总览**
- 三个服务(交易服务、盘口采样、飞书通知)的状态、运行版本和启动时间。
- 保险丝、待处理的异常单、新单准入汇总、配置检查结果、磁盘空间、最新一条 leader 信号的时间。面板里的时间都是服务器本地时间(北京时间);数据库里存的是 UTC,面板已自动换算。
- “新单准入”一行显示开放或已关闭;关闭时逐行列出是哪个闸门(保险丝、异常单、余额缓存)及原因,自动恢复中的异常单只报数量、不阻断启动。
- 窗口较窄时,服务表格会自动隐藏"说明"列,状态和启动时间始终完整显示。
- 账户额度:按配置的 `runtime.budget_window_seconds` 显示窗口内已占用的额度和上限，复用引擎的 `rolling_reserved_total`。统计窗口内仍为 `reserved` 的预算记录；窗口长度不是固定 24 小时。用到 80% 变黄、90% 变红,并显示最早的占用什么时候开始释放。
- 最近 24 小时的跟单情况:收到的信号、成交、挂单没成交、超时取消、被拒。
- ↑↓ 选择服务;s 启动,t 停止,r 重启。每个操作都要按 y 确认,并会先列出后果,例如"保险丝未清,启动后会立即退出"。

**2 日志**
- 实时查看所选服务的日志。←→ 切换服务。
- 每行只显示时间和内容,主机名、进程号等前缀已省略;今天的日志只显示时:分:秒,更早的会带上日期。放不下的长行会自动换行。
- i 只看重要内容(成交、拒单、熔断、报错),空格暂停,↑↓ / PgUp / PgDn 往前翻,End 回到最新。

**3 配置**
- 列出每个 leader 当前生效的全部参数,每项附中文说明。灰色表示该参数在当前模式下不起作用,例如设置了跟单比例后,"固定下单份数"就不生效。
- 账户与运行参数。
- 一致性检查:数据库、`persistent-public.env` 和运行参数这三处必须一致。显示红色时,交易服务启动会失败。
- e 修改配置(见 `@docs/OPS_PANEL.md` — “修改配置”)。

## 修改配置

所有设置只在 `/etc/polycopy-engine/trading-config.json` 这一个文件里改。运行预算和轮询参数写在 `runtime` 段；执行策略及 `max_inflight_orders` 写在 `account` 段。leader 的显示名写在 `display_name`。`persistent-public.env` 和数据库里的运行参数都由面板自动生成,不要手改。私钥仍单独放在 `credentials/copy-secrets.env`。

在配置页按 e:
1. 面板按数据库当前的实际配置重新生成一份待编辑的文件,并用 `VISUAL` / `EDITOR` 指定的编辑器打开（默认 nano）。服务器上原来那份即使过时也不影响。
2. 改好后保存并退出编辑器。
3. 面板在**数据库副本**上把改动完整试运行一遍。字段名拼错、数值超出范围、会导致启动失败的组合,都会在这一步被拦下,此时服务和数据**没有任何改动**。
4. 用中文逐项列出改动。停用 leader、改变允许运行的 leader 这类需要特别注意的改动,会用黄色或红色标出。
5. 按 y 应用,e 继续编辑,n 放弃。

按 y 之后依次执行:
1. 备份:修改前的配置和 env 存到 `/etc/polycopy-engine/archive/<时间>/`,数据库备份到 `/var/lib/polycopy-engine/backups/`。
2. 停止交易服务。如果只改了显示名,这一步和后面的写库、同步都会跳过,服务不中断。
3. 写入新的 trading-config.json,再用 `copy_config_apply` 写进数据库。
4. 重新生成 `persistent-public.env`,并执行 `persistent_control reconfigure` 同步运行参数。
5. 复查三处是否一致。
6. 问你是否启动交易服务:y 启动,n 暂不启动。

重新启用一个停用的 leader 时,它的生效时间会重设为应用时刻:只跟随此后的成交,不会补进停用期间的历史成交。leader 也可以在配置里标记 `"archived": true` 归档(必须同时停用,且没有未完成的意图和异常单),详见 [`@docs/WEB_PANEL_DESIGN.md` · Leader 名单管理（CONFIG-02，已实现）](WEB_PANEL_DESIGN.md#leader-名单管理config-02已实现)。

如果中途出错,交易服务会保持停止,这时可以按 r 回滚:恢复到修改前数据库里的真实配置,然后再决定是否启动。

## 飞书通知

通知程序是一个独立的小程序,只读数据库,并且以较低的 CPU 和磁盘优先级运行,不会拖慢交易服务的处理和下单。卡片分这几种:

| 卡片 | 含义 |
|---|---|
| Leader 出手(实时) | WS 观察到 leader 成交，进入跟单评估，仍受时效、额度等校验 |
| Leader 出手(REST 信号,参与跟单) | 账本已有执行队列或跟单意图；参与跟单流程，实际成交看后续回执。不会被合并进“仅记录”汇总 |
| Leader 出手(REST 仅记录) | 当前账本尚无执行队列或跟单意图，不据此断言已经过期或永远不跟。此类记录一次超过 3 笔会合并汇总；后续产生任务时另发跟单结果 |
| FAK 吃单跟单成交 | 直接吃单成交,显示实付均价(常比限价低) |
| 开始挂单 | maker 挂单已上盘口,显示挂单价和到期时间 |
| 挂单成交 / 挂单部分成交 | 挂单被对手成交,按成交份数 × 挂单价计花费 |
| 挂单到期取消(未成交) | 到期没人成交,已自动撤销,没有买入 |
| 未跟上 · 具体原因 | 区分 Leader/账户滚动额度不足、单笔本金超限、可用资金不足、市场最小股数/金额、同方向已有跟单、信号过期、下单超时等。额度原因按当次拒绝记录显示需要、剩余、缺口和占用；缺失的数值不猜测 |
| 账户额度即将用满 / 已恢复 | 配置的账户滚动窗口占用达到 90% 时提醒一次，回落到 80% 以下再报恢复。账户额度拒绝也发单笔原因卡片，恢复时报累计跳过数；不因一笔大单放不下就把未达到 90% 的账户写成“即将用满” |
| 引擎已停止 / 已恢复运行 | 交易服务停了或重新起来 |

leader 名称显示 `trading-config.json` 里的 `display_name`,没有设置时显示数据库名称。

跟单结果卡片带市场、方向、信号来源（WS、REST 或两者均观察到）及市场链接。未知拒绝原因保留原文。通知保持只读，仍受现有每分钟发送上限约束；不会修改交易参数，也不保证交易一定成交。

## 维护入口

修改面板功能时，从对应模块开始，避免把配置应用逻辑放进 UI：

| 模块 | 职责与需要保留的行为 |
|---|---|
| `src/copytrading/ops/live_config.rs` | 从账本导出配置；导出后回灌应保持 `Unchanged` |
| `src/copytrading/ops/edit.rs` | 字段校验、数据库副本试运行、差异和应用流程；写回配置保留文件权限及属主 |
| `src/copytrading/ops/env_file.rs`、`checks.rs` | 生成环境配置与检查运行参数一致性 |
| `src/copytrading/ops/labels.rs`、`stats.rs` | 参数效果说明与只读统计；预算窗口读取配置 |
| `src/copytrading/ops/services.rs`、`ui.rs` | 服务查询/操作接口与界面交互 |
| `src/bin/ops_panel.rs` | 入口和交互流程编排 |

比例模式的单笔上限说明已有实现与回归覆盖，不再作为一条待发布计划重复维护。
旧实施过程保存在[`@docs/archive/ops-panel-implementation.md` · Historical panel implementation plan](archive/ops-panel-implementation.md#historical-panel-implementation-plan)；部署事实见
[`@RELEASES.md` · Production releases](../RELEASES.md#production-releases)，尚未核实的旧待办见 [`@PLAN.md` · Current work](../PLAN.md#current-work)。

## Related decision

[`@docs/adr/0001-trading-config-apply-is-declarative.md` · Trading Config apply disables any Leader left out of it](adr/0001-trading-config-apply-is-declarative.md#trading-config-apply-disables-any-leader-left-out-of-it) explains why omitted leaders are disabled.

### Bounded in-flight execution (PERF-03)

Set `max_inflight_orders` in the `account` block, not `runtime`. Positive integers
are accepted; missing/null declaratively clears a previous setting. The preview
shows old/new capacity (including return to legacy lanes), and the account view
shows the stored value. Changes apply at the next engine start and do not alter
shard mapping. Migration 0035 is additive. The option has effect only with an
enabled venue cash cache. Existing cash limits and gates remain authoritative.

## FUND-10 venue cash configuration

The optional `account.venue_cash_cache` block round-trips through the unified
configuration and its change preview. `enabled` defaults to false; refresh
interval defaults to 1 second and maximum snapshot age to 2 seconds. Refresh is
on-demand (startup, stale admission, submit reply, confirmed receipt), coalesced
to at most one snapshot per refresh interval. Refresh and confirmation run
independently; a slow trade-history query does not delay a snapshot, and
confirmation retries back off up to 30 seconds while nothing is confirmed. Enable it through configuration apply and restart to load the new setting. Existing caps, budgets and fuse
remain unchanged. Runtime cache diagnostics in the separate panel process are
not included in this release; local process identity must not be interpreted
as the engine's health.

## 按 Leader 成交金额分档

每名 Leader 可通过 `policy.buy_notional_tiers` 分别配置 BUY 档位，每档选择固定 USDC 本金、
跟随比例或跳过；面板“金额分档”字段显示区间和定量方式，修改预览会列出档位变化。
JSON 格式、金额单位、上限及快照规则见 `@docs/LEADER_NOTIONAL_TIERS.md` — “配置格式”。
8.220.180.39 的 9807 已使用单档固定金额配置。

## 按 Leader 设置执行方式

每名 Leader 的 `policy.execution_strategy` 可以覆盖账户默认方式：

- `fak_first_v1`：FAK优先，BUY明确无成交后沿用GTD后备流程；期限由该Leader的 `gtd_duration_seconds` 决定。
- `post_only_gtd_v1` 已退役：其改价替换随共享资金账本移除，配置解析会拒绝该值
  （`execution strategy post_only_gtd_v1 is retired; use fak_first_v1`）。已有携带该快照的
  意图在定额前拒绝并释放，已在途订单按既有查单/到期流程收尾。

- `fak_only_v1`：BUY 只发一次 FAK，明确无成交即拒绝该意图并释放预留，不挂 GTD；SELL 与 `fak_first_v1` 相同。只能按 Leader 设置，账户级设置会被配置校验拒绝（迁移 0050）。
- 缺省或 `null`：沿用账户的 `execution_strategy`；账户也未指定时沿用原 `maker_only` 行为。

明确设置的执行方式优先于 `maker_only`，BUY和SELL都按选定方式执行。FAK优先的SELL仍使用原FAK退出流程，没有新增SELL后备单。新配置只作用于之后规划的信号；已有意图及签名订单使用原策略快照。面板可显示、编辑、预览及导出该设置，清空后恢复继承账户方式。

该设置不改变定量、容差、预算、挂单期限或仓位归属，不新增关键路径网络调用。迁移0046仅增加可空的Leader策略字段。

## 按 Leader 首笔金额过滤

每名 Leader 的 `policy.min_first_buy_notional_usdc`（USDC，正数，缺省或 `null` 为不启用）用于只跟大额首笔：

- 只有该 Leader 在某个代币上的第一笔 BUY 可以被跟，并且这笔的 `size × price` 不低于设定值。
- 首笔金额不够时整个代币不再跟：之后同一代币的加仓即使更大也拒绝，原因为 `leader buy is not the leader's first buy on this token`；首笔不足的原因为 `leader first buy notional below policy minimum`。
- “首笔”按本账本 `leader_events` 中该 Leader 所有地址的 BUY 判断（含只用于审计、未规划的事件），按 `occurred_at` 再按事件编号排序。启用前已有的买入、或尚未入库的更早成交不计入；回填晚到的更早成交不会撤回已规划的信号，该代币仍受一次入场名额限制。
- 被过滤的 BUY 在占用市场入场名额前拒绝，不占名额。SELL 不受影响。
- 跟单数量仍由原有定量（例如 `max_order_shares`）决定，金额分档仍可同时使用。

过滤只在规划时生效，已规划的意图不受之后修改影响；判断只读本地数据库（迁移 0047 增加 `leader_events(leader_id, token_id, side)` 索引），不增加关键路径网络调用。面板“首笔金额过滤”字段显示当前值，可编辑、预览和导出。依据：leader-new 9.5 个月历史中，只跟首笔且首笔 ≥2000 USDC 的市场收益明显高于全部跟随或“首笔不足、等下一笔达标再跟”。
