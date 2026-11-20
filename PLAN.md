# Current work

Iteration: consolidate panel documentation and remove obsolete project-origin text.
Repository records migrated on 2026-10-23.
项目采用多服务器独立部署。各服务器当前版本与运行状态只在
`@docs/OPERATIONS.md` — “服务器与命令目标” 的状态表维护，部署经过见 `@RELEASES.md` — “Production releases”。

The coordinator assigns tasks here. Update the corresponding row on assignment,
substantive blocking/unblocking, merge completion or cancellation; keep ongoing
progress and verification in the PR. IDs stay stable; avoid reordering others'
rows. Empty PR/ADR cells mean no link has been established, not missing paperwork.
At iteration end remove completed rows once durable knowledge and evidence have
homes; Git/PR history retains the work. Unassigned follow-ups are not commitments.

| ID | Task / completion evidence | State | Owner | Branch / PR | Relevant reference / ADR |
|---|---|---|---|---|---|
| EXEC-25 | DELAYED FAK 取消回报缺少累计量时按认证历史自动判零 | 2026-11-18 起 9807 的 DELAYED FAK 收到不带累计量的 CANCELLATION、精确查单失败，每笔 45 分钟后隔离代币；人工预演并结案的 53 笔全部为零成交。修复：查单不可用且提交满 30 分钟时，完整认证历史中无该订单哈希的任何成交即为零成交（复制层仍以用户通道成员校验）；有确认成交仍走隔离与人工路径。待合并部署 | Claude | `codex/fak-history-zero` | `@docs/EXECUTION_FEEDBACK.md` — “FAK 首次提交与后备挂单时效” |
| EXEC-24 | 迟到证明的零成交 FAK 不得续接为新 GTD | 2026-11-20 生产：DELAYED 9807 FAK 的取消回报缺少累计量，45 分钟后逐个隔离代币；用户批准后 `resolve-isolated-fak --apply` 结案 53 笔零成交，但每笔都记录了尚无 `gtd_expires_at` 的续接，`deadline_open` 视为永不过期，恢复会按旧限价补下 140 秒 GTD。引擎保持暂停；修复为续接只能在最近 FAK 提交后的 Leader GTD 时长内开始，超时由过期清扫关闭并释放预留。取消回报缺少累计量导致的隔离本身尚未修复 | Claude | `codex/bound-fak-continuation-window` | `@docs/EXECUTION_FEEDBACK.md` — “FAK 首次提交与后备挂单时效” |
| CONFIG-08 | leader-new 只跟大额首笔并改每单 100 份 | 新增 Leader 策略字段 `min_first_buy_notional_usdc`（迁移 0047）：只跟该 Leader 在代币上的第一笔 BUY，且首笔金额不低于设定值；SELL 不受影响，被过滤的 BUY 不占入场名额。依据为 leader-new 历史回测（只跟首笔 ≥2000 USDC 优于全部跟随）。代码待合并；生产配置已定：阈值 2000、每单 100 份、账户与 leader-new 单笔上限均 100 USDC、leader-new 滚动预算 1000 USDC/600 秒、账户 24 小时熔断 3000 USDC，待合并部署后应用 | Claude | `codex/first-buy-notional-filter` | `@docs/OPS_PANEL.md` — “按 Leader 首笔金额过滤” |
| 撤单报文留存 | 2026-11-20 18:43 CST 已部署 1438d4c 并恢复跟单，保存本账户订单撤单原文及接收时间。 | Codex | `codex/archive-cancellation-json` | [撤单原文](docs/EXECUTION_FEEDBACK.md#撤单原文) |
| EXEC-22 | 重复 SELL 被前单预留占用时误报 balance_drift，恢复阿里云菲律宾 | 2026-11-18 只读诊断：intent 559/attempt 184 已预留 10.20 份，intent 560 紧接着零可卖量被误熔断（case 11）；认证历史证实 184 已卖出 10.20 份。6d3d767 已于 2026-11-18 17:00:55 CST 部署并恢复；case 11 的 intent 560 已拒绝且未重放，184 按认证历史结算 SELL 10.20 份、余量 0.004041，一条结算事件，未结事项/熔断均为 0；两个 Leader 配置、地址、旧快照和签名不变。完整串行 1183 项 Rust 测试、严格 Clippy 通过。已观察 1 次，频率估计 3、严重度 8（24） | Codex | `codex/deploy-fak-deadline` | `@docs/OPERATIONS.md` — “Other `persistent_control` commands” |
| EXEC-23 | 首次提交时效与零成交后备 GTD 生命周期分离 | 用户 2026-11-18 采纳；保留生产 `42add41` 的终态/隔离、本金精度和递减复查，整合已验证修复 `353c115` 的首次提交时效、BUY/SELL GTD 续接及无额外查询的本地终态应用。6d3d767 已部署并于 2026-11-18 17:00:55 CST 恢复，两个 Leader 配置保留；完整串行 1183 项 Rust 测试通过、1 项原有性能测试忽略，严格 Clippy 与文档检查通过；全仓格式仍有差异。新自然 FAK→GTD 样本待验证。 | Codex | `codex/deploy-fak-deadline` | `@docs/EXECUTION_FEEDBACK.md` — “FAK 首次提交与后备挂单时效” |
| EXEC-15 | 过期清扫与定量竞态把普通过期变成熔断 | 2026-11-16 04:49 CST（`a1963d2`）：SELL intent 166 与 DELAYED BUY 165 同 token，排队 2.76 秒后才开始定量；每轮派发的过期清扫不看所有权，在定量中途把它按过期取消，定量写入 0 行即报 `intent state changed during sizing`，开 case 4（`balance_drift`）并熔断。修复：清扫先取得意图所有权，跳过正在执行的意图；定量遇到已按过期取消时返回 Expired；新增 `resolve-expired-sizing-race` 关闭遗留事项。待部署 | Claude | `codex/fak-delayed-terminal` | `@docs/OPERATIONS.md` — “Other `persistent_control` commands” |
| EVIDENCE-02 | FAK DELAYED 终态只用交易所证据，无终态只隔离代币 | 用户 2026-11-16 决定：认证 WS CANCELLATION（与已确认成员合计一致）作 FAK 终态；45 分钟无终态只隔离该 token、不熔断。实现：订单事件按方向限价而非等于策略限价校验（此前 DELAYED 回报整批被拒，03:47/03:57/04:12/04:33 各一次）；用户通道终态优先；删除自动链上恢复；隔离事项随终态自动关闭。2d95ea0 部署后 05:33 CST GTD intent 158 查单 404 再次熔断（case 5，已有 matched=0 取消回报），GTD 路径按同一规则补齐并新增 `requeue-gtd-ws-terminal` | Claude | `codex/fak-delayed-terminal` | `@docs/EXECUTION_FEEDBACK.md` — “终态证据与延迟缺口” |
| EVIDENCE-03 | 人工结案隔离的 FAK（intent 159/160/165） | 用户 2026-11-16 要求手动结案三条隔离事项（case 7/8/9）。159/160 的回报在 EVIDENCE-02 前被拒收、不会重放；165 已确认 5.434775 份、全部吃满无余量可撤，均等不到 CANCELLATION。新增 `resolve-isolated-fak`：完整不过滤认证成交历史与已确认 WS 成员逐笔一致才按延迟 FAK 原路径结单；默认只预演。2026-11-16 12:33–12:35 CST 已在生产执行：159/160 零成交、意图按过期取消；165 按 5.434775 份结单；未结事项 0，引擎仍为 `d997231`（RELEASES） | Claude | `codex/resolve-isolated-fak` | `@docs/OPERATIONS.md` — “Other `persistent_control` commands” |
| SETTLE-03 | 有效认证 CONFIRMED 回报直接增量入账，不等待 REST | a1963d2 已于 04:39 部署阿里云菲律宾并恢复运行，两个 Leader 配置不变；1146 Rust 测试通过、1 项原有性能测试忽略，Clippy 通过。自然 CONFIRMED 样本延迟待验证。已观察确认后额外等待 1.7/5.2 秒，频率估计 10、严重度 5（50） | Codex | `codex/fix-fak-confirmed-settlement` | `@docs/EXECUTION_FEEDBACK.md` — “确认回报直接入账” |
| EVIDENCE-01 | 交易所证据优先，重规划成交确认、结算及执行链路 | 审计与规划完成，待实施；ADR 已更新；3秒只限首次信号为推荐方案，待采纳。DELAYED 35–42 的终态缺失已核实，失败原因未确认 | Codex | `codex/fix-fak-confirmed-settlement` | [交易证据与执行链路重规划](docs/TRADE_EVIDENCE_PLAN.md) |
| SETTLE-02 | 9807 两笔已确认 FAK 未结算入账 | c638296 已部署；31/32 于 03:53 均正确结算，每笔一条 settlement 事件，无重下单。精度故障频率 10、严重度 8（80）。新 ADR 与后续全链路重规划另见 EVIDENCE-01 | Codex | `codex/fix-fak-confirmed-settlement` | `@docs/EXECUTION_FEEDBACK.md` — “认证实时回报（阶段 C）” |
| CONFIG-07 | 按Leader覆盖执行方式；9807改FAK优先、无成交后GTD140秒，保留leader-new | 已完成；0d75884已部署阿里云菲律宾并恢复跟单，配置与账本核验通过；两笔自然FAK已确认成交并完成入账 | Codex | `codex/leader-execution-strategy` | `@docs/OPS_PANEL.md` — “按 Leader 设置执行方式” |
| EXEC-10 | 用户通道回报解析失败导致 taker delay 期间 FAK 无结果 | PR #48 已部署（`1088ea3`）。部署后日志定位到 `size_matched` 格式与非 order/trade 条目仍引起重连，PR #50 修复（空数量按缺失、科学计数法、跳过非用户事件、诊断带值形态），已于 2026-11-06 10:11 CST 部署（`14e4a96`）。同时按用户要求，账户改为 `post_only_gtd_v1`，新订单不再走 FAK，不受 taker delay 影响。边界：订单取消／`size_matched=0` 只触发补查，不构成无成交证据；Leader 5 的 FAK 全部落入 taker delay，未成交时 35 分钟结案并占用市场名额。是否采用 WS 取消作零成交证据待用户决定（改用 post-only 后优先级降低） | Claude | [PR #48](https://github.com/karabobo/polycopy-engine/pull/48)、[PR #50](https://github.com/karabobo/polycopy-engine/pull/50) | `@docs/EXECUTION_FEEDBACK.md` — “认证实时回报（阶段 C）” |
| EXEC-11 | maker 成交价带浮点尾数导致用户通道整批拒收 | 2026-11-06 attempt 34 分两笔成交，交易所给第二笔报的 maker 价格为 `0.6400000496551656`，高于限价 0.64，`enqueue` 拒绝整批并重连；成交由 REST 结算，资金未受影响。PR #53 修复（差额不足 0.000001 的按签名限价入库），2026-11-07 03:29 CST 部署（`173f90d`）；2026-11-07 attempt 53 分 3 笔 maker 成交未再拒收，已验证 | Claude | [PR #53](https://github.com/karabobo/polycopy-engine/pull/53) | `@docs/EXECUTION_FEEDBACK.md` — “认证实时回报（阶段 C）” |
| EXEC-13 | 卖出零头仓位触发熔断 | 2026-11-14 21:36 CST：intent 42 卖出 50 份实际成交 49.995295，账本剩 0.004705 份；leader-new 再次卖出时（intent 44）按两位小数取整为 0，被当成余额对不上（`balance_drift`），开 case 1 并熔断，停约 8 小时，期间每小时提醒正常。修复：持仓小于 0.01 份时只拒绝该信号、不开对账事项；新增 `resolve-dust-lot-sell` 关闭此类事项（不改持仓、不重放）。PR #67 合并，2026-11-15 06:24 CST 部署 `158912f`，case 1 已关闭并恢复交易 | Claude | [PR #67](https://github.com/karabobo/polycopy-engine/pull/67) | `@docs/OPERATIONS.md` — “Other `persistent_control` commands” |
| EXEC-14 | 开赛撤单的 GTD 查单 404 触发熔断 | 2026-11-16 01:10 CST intent 101 在 Dota 2 市场开赛前挂 GTD（1800 秒），01:15 开赛被交易所撤单、成交 0；约 15 分钟后查单持续 404，到期加 5 分钟后（01:46:41）开 case 2 熔断，停约 35 分钟。已用 `reconcile-uncertain 23` 与 `reconcile-gtd-chain-no-fill 23` 证明零成交、关闭 case 2/3，02:21:58 CST 恢复。修复：开赛前的 GTD 到期时间截断到开赛前 30 秒，过近则不下单；非终态查单状态变化时记录交易所原始状态。后续：查单 404 时只隔离该代币并自动链上核验（未开始） | Claude | `codex/gtd-game-start` | `@docs/LEADER_ORDER_EXPIRY.md` — “体育市场开赛” |
| EXEC-16 | 确认成员直接入账的审查修复 | 审查 `2d95ea0` 发现：`apply_confirmed` 一个意图报错即中断整轮，后台 worker 的 `?` 使同一轮的 REST 修复全部跳过并每 250 ms 重复；已记完账的 attempt 每轮仍加 token/market 锁并开 `BEGIN IMMEDIATE`。修复：逐意图处理、整轮后报告首个错误，worker 不再因此跳过修复且同一错误只记一次；加锁前只读预检有无未入账的确认份数。回归测试修复前失败、修复后通过 | Claude | `codex/delayed-plus-kickoff` | `@docs/EXECUTION_FEEDBACK.md` |
| EXEC-17 | 隔离事项阻止重启 | `2d95ea0` 的延迟 FAK 隔离事项（`unknown_submission`，仅隔离该 token）被启动检查 `assert_startup_clear` 当作未结恢复状态，任何重启都以退出码 23 阻断整个账户（2026-11-16 部署 `d0f6654` 时 case 7/8/9 触发）。修复：启动检查与 `resume` 精确豁免仍处于已受理 FAK、意图 `in_progress` 的隔离事项；其他事项照常阻断。回归测试覆盖各变体（含 NULL 说明）。已于 2026-11-16 10:33 CST 部署 8.220.180.39 | Claude | `codex/delayed-plus-kickoff` | `@docs/EXECUTION_FEEDBACK.md` |
| EXEC-18 | post-only 改价判定不可追溯 | 2026-11-17 intent 241 post-only GTD（0.48）30 分钟未成交且未改价：改价只在 5 秒决策截止前进行，窗口内 3 次轮询的盘口与跳过原因均未记录，无法判定。新增 `reprice_eval` 日志：仅在决策截止前每次评估记一行（旧价、盘口、候选价、结果/跳过原因），不改变任何决策；是否放宽改价窗口属策略决定，待负责人确认。已于 2026-11-17 02:38 CST 部署 8.220.180.39（`696f884`）。首个实盘样本显示 `admission closed`：账户未加入共享资金，改价从不可用（含 intent 241）；跳过原因已细分为具体准入检查（`3f117e6` 已部署） | Claude | main | `@docs/SHARED_FUNDING.md` |
| EXEC-19 | 确认本金舍入误差触发熔断 | 2026-11-17 03:15:56 CST 生产熔断停机（退出码 21）：intent 255 预算 5 USDC 的 FAK BUY 确认成交 0.73 × 6.849316，逐成员按 6 位还原本金为 5.000001，超出签名预算 1 微单位，`apply_confirmed` 报 `confirmed principal exceeds signed budget`。交易所精确订单成交记录一致（1 笔吃单 0.73 × 6.849316），实际扣款受签名 maker 金额 5 USDC 约束。修复：超出不超过“已确认成员数 × 0.000001 USDC”按签名预算入账，更大超出仍报错。回归测试修复前失败、修复后通过。已于 2026-11-17 10:41 CST 部署 8.220.180.39（`3f117e6`）并经用户批准恢复 | Claude | main | `@docs/EXECUTION_FEEDBACK.md` |
| EXEC-20 | FAK 终态回执未套用本金舍入规则 | 2026-11-17 `resolve-isolated-fak 79` 结案 case 10 时，按成员重建的 FAK 终态回执（`fak_receipt`，WS 撤单终态与运维历史结案共用）把 intent 255 本金记为 5.000001，现金水位与待覆盖支出多记 1 微单位（方向保守）；该路径也不拒绝超出签名预算的本金。修复：抽出 `bounded_buy_principal`，直接入账与两种 FAK 终态共用 EXEC-19 规则，更大超出报错。回归测试修复前失败、修复后通过。已于 2026-11-17 17:17 CST 部署 8.220.180.39（`2c5ae22`） | Claude | main | `@docs/EXECUTION_FEEDBACK.md` |
| EXEC-21 | 已结案尝试被每分钟复查 | 2026-11-17 生产：用户回报修复器每 60 秒把最近 24 小时结案的全部尝试（28 个）各查一次 REST，10 分钟 280 次，与在途 GTD 轮询共用查询许可，请求量随成交数增长。按用户决定改为递减：周期扫描对已结案尝试按结案时长 5 分钟内每次、1 小时内每 5 分钟、6 小时内每 15 分钟、之后每小时；未决尝试、启动/重连/解析错误补查和新回报不变。回归测试覆盖各档与缺口补查。已于 2026-11-17 18:20 CST 部署 8.220.180.39（`42add41`），补查查询由每 10 分钟约 288 次降至个位数 | Claude | main | `@docs/EXECUTION_FEEDBACK.md` |
| EXEC-12 | 小额 maker 成员价格尾数超出固定容差导致用户通道整批拒收 | 2026-11-08 attempt 178（0.54 买单 GTD）的 0.273914 份成员报价 `0.5400016063435969`，差额超过 EXEC-11 的固定 0.000001，`enqueue` 两次拒收整批并重连（旧账本 rejected_events 2→4）；8 笔成交均由 REST 结算，记账 49.967831 份，资金未受影响。修复：容差改为价格差×成交量不足 0.000001 USDC；拒收原因写入日志。PR #62 合并，2026-11-14 18:47 CST 部署（`9755e05`）；待自然样本验证 | Claude | [PR #62](https://github.com/karabobo/polycopy-engine/pull/62) | `@docs/EXECUTION_FEEDBACK.md` — “认证实时回报（阶段 C）” |
| OPS-04 | 系统自动升级重启服务后引擎停机，告警只发一次 | 2026-11-14 06:22 CST unattended-upgrades 升级 `libc6` 并重启引擎；启动时派生 API 凭证遇网络错误退出 22，22 在 `RestartPreventExitStatus` 中，未重试，停机约 12 小时（18:46 CST 部署时发现）；通知服务 06:22:07 发过一次停机告警，之后未重复。PR #64 合并；引擎部分（启动时连不上交易所退出 25 并由 systemd 重试）2026-11-14 19:47 CST 随 `f16f5f7` 部署。服务器端通知修改移入仓库（PR #66），通知服务 2026-11-14 20:03 CST 更新到 `9e1812c`，每小时停机提醒已上线；自动升级是否重启引擎待所有者决定 | Claude | [PR #64](https://github.com/karabobo/polycopy-engine/pull/64) | `@docs/OPERATIONS.md` — “服务器与命令目标” |
| SETTLE-01 | 已完整确认的 GTD 分笔 maker 成交仍触发结算熔断 | 2026-11-07 attempt 53 分 3 笔成交，用户通道和认证历史均为 Confirmed，但 REST 结算核验（`verify_order_trades`）到期 +5 分钟仍未判为确认，熔断停机；同类熔断此前已出现两次。已用 `reconcile-fill 53` 对账恢复。根因：成交历史 `after` 过滤为严格整秒（只返回 `match_time > after`，生产探针已证实），而窗口起点是订单 `created_at - 1s`，到达即成交的订单其成员成交会被排除。修复为 `created_at - 60s`，`dump-trades` 增加精确 GTD 结算分类输出；2026-11-07 17:52 CST 部署（`f6bc3bf`）；至 2026-11-08 21:45 CST，15 张提交后约 2 秒内成交的 GTD（含 attempt 54、57、58、145）全部正常结算，无结算熔断，已验证 | Claude | [PR #56](https://github.com/karabobo/polycopy-engine/pull/56) | `@docs/SHARED_FUNDING.md` — “GTD matched exposure and confirmed settlement” |
| EXEC-09 | 执行回报与结算拆分 A–F、双单计时及飞书通知 | PR #43 已合并 main，随 `eea1579` 部署至 8.220.180.39（引擎未启动）。待办：G 阶段；生产 300ms 延迟未验证 | Codex | `codex/execution-feedback-pipeline` | `@docs/EXECUTION_FEEDBACK.md` — “本轮实现范围” |
| EXEC-07 | 延迟 FAK 自动对账闭环 | 已随 PR #42 部署。待 8.220.180.39 恢复交易后用自然样本验证：延迟 FAK 自动对账（EXEC-05/07）与无成交名额释放（EXEC-08） | Codex | `codex/fix-delayed-reconciliation` | `@docs/SHARED_FUNDING.md` — “延迟 FAK 证据闭环（EXEC-07）” |
| EXEC-06 | 8.220.180.39 全链路复查：信号→FAK→GTD→对账与市场去重 | 排查完成，优先级 1–3 由 EXEC-07/08 交付。待办：同步/异步结算口径统一 | Codex | `codex/audit-order-lifecycle` | `@docs/ORDER_LIFECYCLE_AUDIT_2026_11_03.md` — “已确认的问题与影响” |
| CONFIG-06 | leader1 改用固定滑点并修复买入限价向上取整越界 | 47.238.228.42 已设 abs=0.02、bps=0；BUY 严格上限修复已在 main（f5c14f8）。该服务器暂停停机，修复未部署 | Codex | `codex/fix-strict-price-tolerance` | `@RELEASES.md` — “47.238.228.42 leader1 滑点调整为 2 美分 — 2026-11-03 03:35 CST”；`@docs/SHARED_FUNDING.md` — “买入滑点上限与价格步长” |
| OPS-10 | 8.220.180.39 熔断停机排查及漏记成交对账 | 已完成：两笔漏记成交已补记；`eea1579` 已部署，2026-11-06 01:10 CST 恢复交易 | Claude | [PR #44](https://github.com/karabobo/polycopy-engine/pull/44) | `@RELEASES.md` — “8.220.180.39 两笔漏记成交的人工对账 — 2026-11-05 23:32 CST” |
| CONFIG-05 | 8.220.180.39 双 Leader 跟单规则 | 已被取代：2026-11-13 02:06 CST 切换到 leader-new 专用新账本，Leader 4 停止跟随（见 RELEASES 同日条目）；双 Leader 观察项不再适用 | Codex | [PR #41](https://github.com/karabobo/polycopy-engine/pull/41) | `@docs/SHARED_FUNDING.md` — “FUND-12 修复行为” |
| FUND-09 | RPC-based background cash refresh | Parked by owner direction; prior work remains on its independent branch, not integrated into FUND-10. No deployment/activation | Codex | `codex/funding-background-refresh` | [`@docs/adr/0003-venue-cash-authority-for-latency.md` · ADR 0003: Venue-authoritative cash snapshots for BUY latency](docs/adr/0003-venue-cash-authority-for-latency.md#adr-0003-venue-authoritative-cash-snapshots-for-buy-latency) |
| PERF-07 | 补充分段计时并部署至 47.238.228.42，观察首次提交长尾与 FAK 转 GTD 延迟 | 分段计时随 b33f988 安装于 47.238.228.42。待办：核验 PERF-08 规划与派发改进的自然提交计时及延迟改善 | Codex | [PR #36](https://github.com/karabobo/polycopy-engine/pull/36) / [PR #37](https://github.com/karabobo/polycopy-engine/pull/37) | `@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “分段计时与观测部署（PERF-07）”；`@RELEASES.md` — “47.238.228.42 PERF-08 部署（保留调查暂停） — 2026-11-03 01:20 CST” |
| PERF-04 | Existing BUY sample: FAK outcome/fallback cost and submit-tail correlations | Read-only analysis; 56 BUY denominator to be checked per intent. Unknown fees/fill timestamps/request overlap stay unknown. No strategy changes | Codex | | [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · Separate B: existing sample analysis (Codex, read-only)](docs/VENUE_CASH_CACHE_IMPLEMENTATION.md#separate-b-existing-sample-analysis-codex-read-only) |

| FUND-06 | Remove synchronous BUY balance reads (~220 ms observed); reuse local reservations and implement a bounded cash cutover | PR #30 已合并；代码已安装但未启用（共享资金未登记）。旧账本启用尝试 PR #32 已于 2026-11-05 关闭，目前无启用计划 | Codex | `codex/funding-cash-cutover` / [PR #30](https://github.com/karabobo/polycopy-engine/pull/30) | [BUY latency cutover plan](docs/SHARED_FUNDING.md#buy-latency-cash-cutover-implemented-not-activated) |
| OPS-01 | Decide rollback procedure for migration 0023; verify binary/schema compatibility rather than assuming a symlink rollback | Owner decision needed | Owner; implementation unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| EXEC-01 | Verify current proportional SELL implementation/review/release status before scheduling remaining work | Needs verification | Unassigned | `fix/proportional-sell` (legacy record) | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) |
| EXEC-02 | Decide whether the share-capped FAK canary is still needed; execution requires owner authorization | Owner decision needed | Owner | | [`@docs/PHASE_0_5_CANARY_REPORT.md` · Phase 0.5 CLOB submission-safety canary](docs/PHASE_0_5_CANARY_REPORT.md#phase-05-clob-submission-safety-canary) |
| TEST-01 | Close reliability evidence gaps: real process kill/restart, end-to-end startup and operator command coverage | Backlog | Unassigned | | [`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](docs/archive/concurrency-review-history.md#concurrent-runner-review-evidence) |
| PERF-01 | Measure live three-lane overlap/latency and tick_wait p90/p95 when an authorized observation window exists | Blocked on observation window | Unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes), [`@RELEASES.md` · Production releases](RELEASES.md#production-releases) |
| PERF-03 | Separate ordered decisions/reservations/accounting from bounded in-flight network requests; attribute results by durable order identity | PR #31 已合并；`max_inflight_orders = NULL`，增强调度未启用。实盘延迟、进程中止与 HTTP 峰值未验证 | Codex final review / mcode initial implementation | `codex/perf03-mcode-implement` / [PR #31](https://github.com/karabobo/polycopy-engine/pull/31) (FUND-06 merged first; main integration CI passed) | [`@docs/PERF_03_IMPLEMENTATION.md` · PERF-03 bounded independent execution: mechanical handoff](docs/PERF_03_IMPLEMENTATION.md#perf-03-bounded-independent-execution-mechanical-handoff), [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| FUND-01 | Measure venue balance-read lag and refusal/uncertain rates; do not infer block-bound settlement consistency | Backlog | Unassigned | | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](docs/CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) |
| FUND-05 | Implement complete-history bootstrap and segmented reconciliation without skipping obligations or relaxing evidence | PR #24 已合并；共享资金未登记，实际账户 dry run 未做 | Codex | `codex/funding-history` | [`@docs/SHARED_FUNDING.md` · Complete-history bootstrap and segmented reconciliation](docs/SHARED_FUNDING.md#complete-history-bootstrap-and-segmented-reconciliation) |
| REVIEW-01 | Obtain full review report and triage remaining Medium/Low items beyond M1/M2/M5 | Blocked on review report | Unassigned | | |
| RESEARCH-01 | Review leader 2/3/4 sizing, slippage, fees, latency, SELL following and P&L over an identified settings/window | Backlog | Unassigned | | [`@docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md` · Polymarket public outcome, trade, and PnL research](docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md#polymarket-public-outcome-trade-and-pnl-research) |
| INGEST-01 | Assess conflicting valid outcome indices between feeds and historical unsupported-index rows; sentinel rejection does not resolve or replay them | Backlog | Unassigned | | [`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](docs/DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds), [`@RELEASES.md` · Production releases](RELEASES.md#production-releases) |
| DOC-03 | 服务器状态单一维护处、文档引用检查及 PLAN/RELEASES 精简 | 已完成：状态只在 OPERATIONS 状态表维护；`tools/check_docs.py` 接入 CI（PR #45）。PLAN 移除已完成行；RELEASES 按月归档至 `docs/releases/`；未链接文档已归位 | Claude | [PR #45](https://github.com/karabobo/polycopy-engine/pull/45)、`codex/docs-plan-releases-trim` | `@docs/README.md` — “Maintenance conventions” |
| DOC-02 | Consolidate panel behavior/history, retain unresolved actions and remove obsolete identity text | Ready for review | Documentation agent | `docs/topic-consolidation` / [PR #11](https://github.com/karabobo/polycopy-engine/pull/11) | [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明), [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) |
| OPS-02 | Establish evidence for the panel apply/rollback workflow on the target host; local tests do not prove production use | Needs verification; any writes require owner scope | Unassigned | | [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明) |
| OPS-03 | Assess pre-build disk checks and release-retention policy; current deploy script preserves old releases, so automatic deletion needs a separate decision | Backlog | Unassigned | | [`@docs/OPERATIONS.md` · Operations](docs/OPERATIONS.md#operations) |
| CONFIG-02 | Make the operational leader/address roster easy to add, edit, disable, archive and restore while retaining ledger identity/history | Planning only, requested 2026-10-29. Existing config apply already supports membership changes; assess panel/archive UX and pending-work semantics before implementation. Independent of FUND-06/PERF-03 | Unassigned | | [`@PLAN.md` · Mutable leader roster](#mutable-leader-roster), [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明), [`@docs/adr/0001-trading-config-apply-is-declarative.md` · Trading Config apply disables any Leader left out of it](docs/adr/0001-trading-config-apply-is-declarative.md#trading-config-apply-disables-any-leader-left-out-of-it) |
| CONFIG-01 | Identify whether the old local trading-config copy still exists and is used before proposing removal; verify old leader-setting requests against current intent | Needs verification | Unassigned | | [`@docs/archive/ops-panel-implementation.md` · Historical panel implementation plan](docs/archive/ops-panel-implementation.md#historical-panel-implementation-plan) |

2026-11-05 精简：移除了已完成且已有归宿的任务行（发布见 RELEASES，变更与验证见各 PR，
行为见主题文档），以及已完成的 FUND-06／PERF-03 实施顺序与切片（现见
`@docs/PERF_03_IMPLEMENTATION.md` — “PERF-03 bounded independent execution: mechanical handoff”）。
精简前的完整内容见 `79e73f3:PLAN.md`。
Previously listed WS/REST, venue-funding and notification implementation rows
are not carried forward as pending releases: deployment/integration history
supersedes those stale entries. Detailed old review narratives remain in the
[`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](docs/archive/concurrency-review-history.md#concurrent-runner-review-evidence) where useful;
other former status text remains in Git history at `4f714e5:docs/STATUS.md`.

RESEARCH-01 includes the old small-trade analysis before changing minimum trade
size. Archived setting requests require current verification. DOC-01 was merged
in [PR #10](https://github.com/karabobo/polycopy-engine/pull/10).

## Mutable leader roster

Requested 2026-10-29; plan only. Here "roster" means the configured leaders and
wallet aliases, not deletion of the execution database. Clarify a different
roster/database target before implementing if the owner means another store.

Current behavior already permits adding leaders, changing policies/display names,
and adding/removing enabled wallet aliases through Trading Config. Omitted
leaders and aliases are disabled rather than physically deleted (ADR 0001).
Leader identity is referenced by events, intents and position lots; retaining
those rows does not require keeping the leader on the active operational list.

Proposed scope:
- Reuse the existing config-apply and panel preview workflow for membership
  changes. Present add, disable, archive/remove-from-active-list and restore as
  clear operations. Keep archived entries available in history and avoid
  unintentionally reactivating them when exporting/reapplying configuration.
- Preserve stable leader IDs and historical wallet attribution. Change display
  names independently; do not repurpose an old leader identity for a new trader.
- Specify what happens to already planned work and existing positions when a
  leader is disabled: new-entry admission, pending/unsubmitted intents, accepted
  orders, recovery and later SELL following must have explicit semantics. Keep
  outstanding order recovery and cash obligations intact. Do not silently assume
  disabling a leader means flattening its positions or releasing its reservations.
- Validate disable/restore, alias changes/conflicts, configuration round trips,
  historical attribution and restart behavior with regression tests before code
  changes. This is separate from shared-funding activation and not a prerequisite
  for the BUY latency work.

Initial effort assessment: ordinary membership/policy changes are already
supported and low effort; a clear archive/restore panel workflow is small to
medium scope, subject to configuration round-trip behavior. Live hot reload and
new exit-only behavior are separate medium-scope extensions, not implied here.
Physical deletion of referenced leader/history rows is a larger data-lifecycle
change and is not needed to make the roster adjustable; it is outside this plan.
