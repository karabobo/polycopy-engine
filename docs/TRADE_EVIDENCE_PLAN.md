# 交易证据与执行链路重规划

日期：2026-11-16。状态：代码与阿里云菲律宾生产只读审计完成；以下是待实施方案。基线为已部署 `c638296`，schema 46；本轮规划不代表以下流程已上线。SETTLE-03 已实现并于 04:39 部署其中“有效 WS CONFIRMED 直接增量入账”，见 [确认回报直接入账](EXECUTION_FEEDBACK.md#确认回报直接入账)；EVIDENCE-02（`codex/fak-delayed-terminal`，待部署）实现了 FAK 用户通道终态、订单事件限价口径、移除自动链上恢复及无终态只隔离代币，见 [终态证据与延迟缺口](EXECUTION_FEEDBACK.md#终态证据与延迟缺口)；其余条目仍待实施。

## 目标与已确认决定

以交易所证据完成跟单、成交确认、持仓入账和资金覆盖。链上不作为优先路径、自动兜底或执行前置条件；仅保留用户明确要求的审计工具。正式决策见 [ADR 0003](adr/0003-venue-cash-authority-for-latency.md#2026-11-16-补充决定交易所证据优先不自动走链上核对)。

保留账户现有资金/调度模式、9807 固定本金 5 USDC、绝对容差 0.005、GTD 140 秒、允许重复入场及原仓位归属；leader-new 原配置保留。不回放旧信号、不重签旧订单、不新建第二份账本或调度系统。

**时效推荐方案（待用户采纳）**：3 秒只限制首次信号准入/首次提交；订单被受理进入 taker delay 后继续跟踪原单，明确零成交终态可续接同意图的 GTD，140 秒按后备单成功挂出后的实际有效挂单时间计算。保持原本金和价格容差，不因延迟追价或扩大数量。该建议改变当前“FAK 和 GTD 共用 3 秒截止”的语义，不能作为已获准部署的新配置；用户未采纳前保持生产现状。

## 已核实的现状与问题

| 环节 | 已检查的代码与行为 | 结论 |
| --- | --- | --- |
| 信号与去重 | [ingest/groups.rs](../src/copytrading/ingest/groups.rs) 的 `event_key`、`record`、`confirm`；[group_worker.rs](../src/copytrading/ingest/group_worker.rs) | Activity WS/REST 为主；仍有 RPC 回执释放额外信号槽位的逻辑。目标服务器未配置 `POLYCOPY_SIGNAL_RPC_URLS`，该 worker 未启用；其他部署未在本轮检查。 |
| 决策与签名 | [plan.rs](../src/copytrading/plan.rs)、[execute.rs](../src/copytrading/execute.rs)、[prepare.rs](../src/copytrading/prepare.rs)、仓库内 SDK `order_builder.rs` | 策略快照、签名哈希和提交边界已持久化。FAK BUY 的策略限价如 0.724，SDK 可按真实 tick 截为 0.72；不得将策略上限直接当作签名订单展示价做相等校验。 |
| 提交结果 | [intl_clob_exec.rs](../src/venue/intl_clob_exec.rs) 的 `feedback_from_post_response`；[feedback.rs](../src/copytrading/feedback.rs) | HTTP 业务响应已区分 MATCHED、DELAYED、明确拒绝；但部分响应信息被压缩，`accepted` 主状态不能代表成交与否。 |
| 实时回报 | [user_stream.rs](../src/venue/user_stream.rs)、[user_feedback.rs](../src/copytrading/user_feedback.rs) 的 `enqueue`、`apply_pending` | CONFIRMED 成员已落盘，但只触发严格 REST 补查；订单事件要求价格等于 envelope.price，并要求 matched≤original，存在同类精度口径风险。日志已观察到身份冲突拒收，尚不能唯一归因至某一字段或订单。 |
| 补查与恢复 | `query_delayed_fak`、`recover_delayed_fak`、[delayed_fak.rs](../src/venue/delayed_fak.rs)、[runner 轮询](../src/copytrading/orchestrate/delayed_fak.rs) | WS 补查与 runner 的证据路径不同。订单 404 时仍需 30 分钟窗口及链上核对；本次两笔确认成交因此延后，违背新 ADR。错误常被折成继续等待，主表没有可直接解释的缺失证据。 |
| 持仓记账 | `finalize_receipt_transaction`、`record_confirmed_receipt` | 已有事务化增量入账、`receipt_json` 和 `accounted_filled_qty`；应复用。WS 成员、执行状态、订单终态和入账结果需有明确职责，不用一个 pending/accepted 掩盖不同阶段。 |
| 资金覆盖 | [venue_cash_cache/worker.rs](../src/copytrading/venue_cash_cache/worker.rs)、[venue_cash_cache.rs](../src/copytrading/venue_cash_cache.rs) | 当前账户已启用交易所现金缓存、未加入 shared funding。确认成交后的新鲜余额覆盖已有支出，不需要链上；旧 shared funding 自动 RPC 激活路径仍需从正常默认入口隔离。 |
| 后备单与调度 | [continuation.rs](../src/copytrading/orchestrate/continuation.rs)、`registry`、`runner` | 明确零成交可续接，已有正成交不追加 GTD；目前续接必须仍在最初 3 秒截止内，因此 DELAYED 后常无机会续接。所有权、token/market 串行化和查询许可可继续复用。 |
| 运维和通知 | `persistent_control dump-trades`、[notify.py](../tools/notify/notify.py) | 诊断因 RPC 环境变量会自动扫描链上；通知按 attempt.status=accepted 统称“FAK 已受理”，没有读取已存在的 delayed/matched 区别。通知成交数量实际读取 accounted_filled_qty，并非空的 filled_qty。 |

本次实际故障：两笔 FAK BUY 的 `original_size` 精度低于实际成交，及逐笔本金的小数尾数，均已在 `c638296` 修复并实盘核验。已观察 2/2，频率 10、严重度 8，分数 80。自动链上恢复造成的等待也已由这两笔实际复现，频率 10、严重度 7，分数 70。其他表内风险只按已证代码行为列出，不虚构发生频率。

### 生产样本

- attempt 31/32 在 03:19:43 成交，分别为 6.944442 份／4.999998 USDC、10.204082 份／5 USDC；在 03:53:47、03:53:22 完成旧恢复流程入账。每笔恰好一份订单、一条 settlement 证据事件、一个正确累计记账量；原签名和策略快照未变。
- 截至 04:05，只读核对到 8 笔提交时返回 DELAYED（35–42）：全部无用户成交回报，精确订单查询 404，按资产过滤及未过滤的认证成交历史均为 0 笔。当前样本没有 DELAYED 最终成交的证据，也没有可直接判定零成交的完整终态回报；不能称为全部已正式失败，更不能一直包装成普通“等待撮合”。
- 用户通道曾报 `user feedback conflicts with signed order identity`。需用脱敏失败字段与回报重放定位；不能仅凭这一条日志声称这 8 笔都因身份校验丢失取消事件。

## 证据合同

交易所本身在链上完成结算，与本引擎是否自行调用 RPC 核对是两回事。引擎接受交易所认证的最终成交状态，不额外要求自己重验区块。

| 证据 | 可以推进的事实 | 允许的后续操作 | 不能据此做的事 |
| --- | --- | --- | --- |
| Leader Activity WS/REST | 有效跟单信号及原始价格/数量 | 在信号窗口内规划、定量、预留、签名 | 将 Leader 成交当成本账户成交 |
| 签名信封与提交边界记录 | 本次尝试的精确订单身份、实际参数、可能已发送 | 按相同身份查原单 | 改盐、改签名、重新提交另一单来试探结果 |
| HTTP 成功 + DELAYED/accepted | 已受理或延迟撮合 | 继续订阅和查原单；显示具体状态 | 宣告成交、零成交、补挂或释放全部预留 |
| HTTP MATCHED / WS MATCHED、MINED | 已撮合量和待确认成员 | 保留资金义务；按既有调度允许不依赖未确认仓位的后继操作 | 增加可卖虚拟仓位、报“确认成交” |
| 精确成员的认证 CONFIRMED（WS 或 REST） | 该成员的真实成交份数、本金与费用 | 同一事务幂等记入确认增量；WS 正常路径无需等待另一份 REST 批准 | 在其他成员未明时结束整个订单或释放未知余量 |
| 明确执行终态 + 全部已知成交成员覆盖 | 整个订单执行已结束、确认累计量完整 | 结束订单；已确认部分不再重复记账；释放有证据的未成交责任 | 用列表价格限制 FAK BUY 实收份数 |
| 明确拒绝且无成交，或精确终态取消/到期 + 累计 0 + 已知回报/完整历史不冲突 | 零成交 | 同意图后备 GTD 或结案释放；仍受策略限制 | 用 404、空历史、计时器、一个 FAILED 成员代替零成交证据 |
| 确认后的新鲜认证余额与 allowance、完整量覆盖 | 已确认支出已由余额体现 | 覆盖该笔 pending spend；后续买入按真实可用余额准入 | 提前虚增现金、将 SELL 收入再加一次 |
| 严格交易所 token 仓位查询 | 实际可卖份数 | SELL 取该 Leader 的确认可用仓位与账户严格可用量的较小者 | 查询失败当成 0，或卖掉别的 Leader 仓位 |

CONFIRMED 逐笔入账与“整单结束”分开。GTD 可部分成交继续挂单；FAK 若已确认若干成员而末态/其他成员不明，先记已确认部分，保留未知义务。后续补查只提交新确认增量，不能重记已有部分。

## 目标执行链路

```mermaid
flowchart TD
  S[Leader 信号] --> P[有效期检查、策略快照、资金预留]
  P --> E[持久化实际签名订单及提交边界]
  E --> R{交易所业务返回}
  R -->|DELAYED 或仅受理| W[持续收取认证回报和补查原单]
  R -->|MATCHED| M[已撮合，保留义务]
  W --> M
  M --> C[逐成员 CONFIRMED]
  C --> A[事务记确认增量、仓位和支出]
  A --> B[确认后的新鲜余额覆盖支出]
  R -->|明确无成交拒绝| Z[核验零成交]
  W -->|明确零成交终态| Z
  Z --> G[同意图 GTD 后备或结束]
  W -->|缺失或矛盾| Q[保存具体原因，交易所补查或相关订单对账]
```

### FAK、taker delay 与 GTD

1. 初次提交保留完整业务状态及可用的 matched 数量/实际本金；DELAYED 不归类成一般请求成功。普通错误不靠宽泛字符串推断“零成交”。
2. 已受理的 FAK 进入 delay 后继续原身份跟踪。超出 3 秒不把在途单视为未提交，也不撤销已有资金责任。
3. 任何正成交不追加 GTD，保留现有“部分成交也不补余额”的政策；有 Confirmed 成员先记账。
4. **明确零成交后才续接**。推荐首次信号与后备生命周期分开；新意图仍走 3 秒，GTD 期限独立。若用户选择保持旧截止语义，超过 3 秒只结案，不补 GTD。
5. 后备单仍是同意图的独立签名尝试，保留总本金 5 USDC、原 Leader 价格边界 0.005、当前市场可交易条件和原仓位归属。接受后的迟到成交会阻止新的冲突续接。
6. 404/空成交历史长期存在时显示“延迟订单结果不可查，缺少终态”，不默认为还在正常撮合，也不计时转零成交。先验证真实延迟后取消/拒绝回报的可获得性；若交易所不提供可用终态，明确报告这个能力缺口，不承诺所有 DELAYED 都能自动转 GTD。

### GTD、SELL、重启与失败

- GTD：确认成员按增量入账，订单继续挂；取消/到期后用交易所终态核对剩余责任。订单消失不阻止已确认部分入账，但未知余量不能直接释放。自动替换须有精确撤单终态，保持原价/总目标/预算。
- SELL：只使用可归属的确认仓位和严格可卖量；余额查询失败是查询失败。卖出 Confirmed 减仓，现金增加来自后续余额快照，不能本地额外加钱。
- 丢响应/重启：沿用原信封和提交标记；恢复收件箱、确认成员与记账水位，先查原单。已确认事实保持单调，旧 accepted、失败补查或迟到 MATCHED 不能覆盖确认事实。
- 成员 FAILED 与其他成员 CONFIRMED 并存时，保留真实确认部分并标出未完成部分；同一成员身份/数量冲突明确报出缺失字段或冲突类型。HTTP/分页失败不变成空历史。
- 网络读取不持数据库写事务；应用阶段沿用 intent 所有权、token/market 锁、共享查询许可。保留当前资金与调度选择，不借重规划新增并发限制、冷却或固定等待。

## 匹配与字段口径

- 本账户订单以 `(account_id, attempt_id, expected_order_id)` 绑定；成交以现有 `user_trade_members` 的订单归属与 `trade_id` 去重。maker 读取自己的 maker member，不能借 taker 的价格、方向和 token。
- 分开保存/解释策略允许上限、实际 SDK tick、实际签名金额/份数及可归因的订单展示价。`UserEvent::Order` 不再直接把策略上限当作签名展示价；精度处理先在准备阶段统一，不能靠放宽身份校验掩盖参数漂移。
- BUY 金额与实收份数单位分开。已部署修复取消 BUY 对 rounded original_size 的错误上限；SELL 份数上限保留。逐笔实际本金按 6 位 collateral 精度，优先使用交易所明确金额，费用沿用市场规则。
- `order_execution_state` 描述撮合/确认进展，`accounted_filled_qty` 是累计已记账量，`receipt_json` 是结算记录。空的旧 `filled_qty` 本身不是漏记；当前通知已读取 accounted。所有面板明确字段含义，不凭 accepted/空字段作最终判断。
- 复用 `user_feedback_inbox`、`user_trade_members`、`order_feedback_events`、现有原子记账事务；不新建总证据库、第二个队列或平行状态机。需要扩展终态/覆盖标识时在现有结构中最小增量实现。

## 自动链上入口整改清单

| 入口 | 现状 | 规划 |
| --- | --- | --- |
| `IntlClobCopyAdapter::recover_delayed_fak` → `delayed_fak::recover_chain` | 当前目标服务器启用；404 后自动等待并调用 RPC | WS 与 runner 使用同一交易所证据判定；删除自动链上依赖、30 分钟成熟门槛和与之绑定的扫描等待。未知不伪造零成交。 |
| `persistent_control dump-trades` | 存在 RPC 配置就自动做链上缺席扫描 | 默认仅交易所诊断；链上工具必须明确选择审计命令或显式选项，环境变量不触发。 |
| `ingest/group_worker` → `groups::confirm` | RPC 可补充可执行信号槽；目标服务器未启用 | 移出自动交易信号链；先核实交易所接口逐笔粒度与 WS/REST 去重契约，保留分批与重复入场语义。 |
| `copy_persistent` shared-funding 激活/续租 | 旧 RPC 资金模式仍存在；目标账户未加入 | 不因 RPC 配置自动启用或成为当前缓存模式的准入门槛；旧工具保持明确人工审计属性。若别的账户仍实际采用旧模式，先清点再单独迁移，不能静默切换资金权威。 |
| `reconcile-gtd-chain-no-fill`、`funding_control`、`verify_gtd_chain_fill.py` | 显式链上操作工具 | 保留为用户明确要求时的独立审计入口；不在默认排障步骤或自动恢复中调用。 |

**信号粒度待验证**：锁定 SDK 的 Data API `Activity`/`Trade` 结构没有账户认证成交那样的稳定 `trade_id`，不能假设 Leader 公共 Activity 能直接使用本账户用户通道的 ID。先离线重放真实脱敏 WS/REST 多行、聚合与重复快照，核实可区分粒度。不能用“每个 tx 只跟一次”悄悄替换用户的分批跟单，也不能改用链上补槽。接口粒度若不足，列明具体差异后再决定替代方案，不把该子问题捆绑到 FAK 结算修复。

## 实施顺序与验收

| 步骤 | 主要入口 | 必须交付的行为 |
| --- | --- | --- |
| 1. 证据归一与诊断 | `prepare`、`intl_clob_exec`、`user_stream`、`user_feedback` | 分开策略上限/实际签名参数，保留提交业务状态和终态所需字段；重放精度案例和 DELAYED 后取消/拒绝回报，定位拒收原因。先确定当前 8 笔的结果缺失点。 |
| 2. 统一确认判定与增量记账 | `delayed_fak`、`user_feedback::repair_one`、`execute` | 正常 WS Confirmed 与 REST 恢复走同一判定/事务；确认成员可增量入账；整单终态与资金责任单独判定，订单 404 不再强制链上。 |
| 3. 订单生命周期与后备 | `orchestrate/continuation`、`plan`、`runner` | 按选定的 3 秒语义处理 delay 与 GTD；已撮合/已确认不补挂，明确零成交才续接；重启和提交未知不重签重提。 |
| 4. 资金覆盖与通知 | `venue_cash_cache/worker`、`ops`、`tools/notify` | 复用确认后余额覆盖；通知明确 delayed / matched待确认 / 确认成交 / 零成交 / 查询失败及具体原因。确认事件与通知水位幂等，故障不假报成功。 |
| 5. 移除其余自动链上依赖 | 上表列出的运行与诊断入口 | 正常运行、补查、重启和默认诊断均无需 RPC；信号粒度单独验证，不减少已允许的跟单行为。 |
| 6. 集成核验与发布 | 原部署、备份和运维工具 | 全路径回归与必要 Rust 门禁；生产备份、持锁切换、明确恢复，保持两名 Leader 配置。新自然样本证实 WS/REST 直接入账；此次旧单已结案，不重写历史。 |

必要场景：MATCHED→CONFIRMED；DELAYED→MATCHED→CONFIRMED；DELAYED→明确零成交；DELAYED→404+空历史；Confirmed 后订单404；WS断线但REST完整；REST失败但认证WS Confirmed齐全；部分确认/成员失败/同成员冲突；BUY 数量高于展示 original_size；签名前后tick精度不一致；重复/乱序回报；进程在入账提交前后崩溃；GTD部分成交到期；SELL严格查询失败；已确认支出由因果上较新的余额覆盖；无RPC环境与RPC不可达时正常路径仍可完成。使用模拟交易所和临时数据库，复用现有故障注入与重放用例，不发人为实盘测试单。

完成标准：确认成员不因订单接口404而失去入账机会；每份真实成交只记一次；未明责任不被错误释放；3秒与GTD生命周期按选定语义执行；不再用“已受理”掩盖已知业务状态；自动链路无链上依赖。交易所确实不给终态的能力缺口必须可见，不能通过伪造零成交换取后备下单。

## 外部契约与核验范围

[官方订单生命周期](https://docs.polymarket.com/concepts/order-lifecycle)区分撮合与最终成交，FAK 取消未成交余量；[官方认证回报](https://docs.polymarket.com/trading/realtime-order-updates)提供逐订单与逐成交成员的生命周期字段。以上支持证据语义，不代表本项目已升级官方统一 SDK。

实际实施仍以仓库锁定 Rust SDK 0.7.0、现有 USDC 契约、实际生产响应及回归样本为准；官方新文档的统一 SDK/pUSD 与字段命名不能直接搬进当前部署。未在本轮升级协议、SDK 或其他服务器，未证明所有 DELAYED 的最终失败原因。新增规划尚未实现；`c638296` 仅包含已上线的两项精度修复和诊断改进。
