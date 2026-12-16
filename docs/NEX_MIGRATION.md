# NEX 撮合引擎切换准备（EXEC-37）

Polymarket 计划于 2026-12-14 把 CLOB 撮合引擎换成 NEX。本文只整理与本引擎有关的规则、受影响的代码和处理方式，以及尚待核实的问题。规则以官方文档为准，链接附在每条后面；官方文档仍在更新，实施和核对时以链接页面的最新内容为准。2026-12-09 首次整理。

## 范围

- **会变：** 撮合与 WebSocket 服务、成交回报语义、订单与成交查询的部分规则。
- **不变：** 接口地址和路由、订单签名与 EIP-712 域、交易合约、Rust SDK `polymarket_client_sdk_v2`（官方仍支持）。NEX 沿用同一套 CLOB 路由和数据格式（[NEX overview](https://docs.polymarket.com/nex/overview)，[Start trading](https://docs.polymarket.com/nex/start-trading)）。
- **另一件事：** Polymarket Protocol V2（PositionManager / Exchange V3）的新市场从 2026-12-01 起陆续上线，与 NEX 无关，引擎已在 EXEC-31 中支持（[changelog](https://docs.polymarket.com/changelog) 2026-12-01 条目）。

## 时间表

| 时间 | 事件 | 来源 |
|---|---|---|
| 2026-12-14 06:00–08:00 UTC（北京时间 14:00–16:00） | 停盘切换。恢复后约 5 分钟只允许平仓 | 时间来自第三方报道（引用官方人员 X 帖子），官方文档只写日期：[polymarketguides](https://polymarketguides.com/news/polymarket-nex-exchange-goes-live-december-14.html)、[The Defiant](https://thedefiant.io/news/defi/polymarket-sets-dec-14-switch-to-nex-trading-engine)、[NEX overview](https://docs.polymarket.com/nex/overview) |
| 2026-12-14 | 三项订单／成交查询变化生效；盘口推送加 `epoch`、`seq` | [changelog](https://docs.polymarket.com/changelog) |
| 2026-12-18 15:00–16:00 UTC | 维护窗口；加密货币市场的 taker 延迟由 150 ms 降为 100 ms | [changelog](https://docs.polymarket.com/changelog) |
| 2026-12-29 15:00–16:00 UTC | 维护窗口；盘口消息 `hash` 改为空串；pUSD 只接受最大额度授权 | [changelog](https://docs.polymarket.com/changelog) |

停盘和受限模式下，下单返回 HTTP 503（暂停、只撤单或只挂单模式），引擎重启期间返回 425（[Error codes](https://docs.polymarket.com/resources/error-codes)，[Matching engine](https://docs.polymarket.com/trading/matching-engine)）。官方没有说明停盘时已有挂单是保留还是取消。

## 影响引擎的规则

### R1：`associate_trades` 不能再用来追踪成交（必须改）

- **规则：** 订单查询的 `associate_trades` 已标为废弃，可能缺省。字段缺省、为 null 或为空，都不代表订单没有成交。累计成交用 `size_matched`；逐笔成交查 `GET /data/trades`，按 `taker_order_id` 或 `maker_orders[].order_id` 匹配订单编号（[Get single order](https://docs.polymarket.com/api-reference/trade/get-single-order-by-id.md)，[User channel](https://docs.polymarket.com/api-reference/wss/user.md)，[changelog](https://docs.polymarket.com/changelog)）。
- **受影响代码：**
  - `src/venue/gtd_settlement.rs` 的 `verify_order_trades`：要求成交记录与 `associate_trades` 逐条对上。字段为空而有成交时判为 `Unverified`，GTD 成交无法确认（leader 2 全部用 GTD）。
  - `src/venue/delayed_fak.rs` 的 `settled_receipt`：`size_matched > 0` 而字段为空时一直返回“未定”，延迟 FAK 无法结算。
  - `src/venue/funding_evidence/cutover.rs`：共享资金切换的证据要求非空关联。生产未启用共享资金，暂不改，启用前另行处理。
  - `src/venue/intl_clob_exec.rs`：只用于诊断输出，不影响记账。
- **处理（已实现）：** 成交成员只按订单编号匹配（`taker_order_id` 或 `maker_orders[].order_id`）。数量以匹配到的成交合计等于订单的 `size_matched` 为准，成交查询窗口漏掉的成交会使合计不等，仍判为无法核实。`associate_trades` 非空时仍作额外核对：它列出的成交必须都能匹配到；为空时不作要求。

### R2：`FAILED` 不再是最终状态（必须改）

- **规则：** NEX 的成交从 `MATCHED` 直接变为 `CONFIRMED` 或 `FAILED`。只有 `CONFIRMED` 是最终状态：`FAILED` 之后仍可能变为 `CONFIRMED`，`CONFIRMED` 也可能带新的 `transaction_hash` 再次出现（[NEX trading reference](https://docs.polymarket.com/nex/trading-reference)）。
- **受影响代码：** `src/venue/gtd_settlement.rs`（`Failed` 直接判失败）、`src/copytrading/user_feedback.rs`（先失败后确认记为冲突）、`src/copytrading/feedback/evidence.rs`（GTD 成员出现失败即不成立）、`src/copytrading/venue_cash_cache/worker.rs`、`src/copytrading/orchestrate/gtd_poll.rs`、`src/venue/user_stream.rs` 的状态映射。
- **处理（已实现）：** `FAILED` 视为“未定”，与 `MATCHED` 相同，不再作为失败或冲突的证据。只有 `CONFIRMED` 计入已确认成交；同一成交先后见到 `CONFIRMED` 和 `FAILED`，不论顺序都按确认处理（事件可能乱序，见 R4）。只见 `FAILED` 的成交不入账，并触发重新查单；长期停在 `FAILED` 由已有的等待期限兜底，期满转入对账，不会自动记账或释放资金。另外修改了 `src/copytrading/user_feedback/confirmed.rs`、`src/copytrading/feedback/confirmed_members.rs` 中“确认且失败即冲突”的判断。

### R3：同一成交编号可能包含多笔成交（需核实并兼容）

- **规则：** `POST /order` 回复的 `tradeIDs` 按结算组给出，每组一个编号，不是每笔成交一个。与多个 maker 的成交可以共用一个编号，各 maker 的成交分别列在 `maker_orders` 中（[NEX trading reference](https://docs.polymarket.com/nex/trading-reference)）。
- **受影响代码：** `verify_order_trades` 要求一个成交编号里我方订单恰好出现一次。
- **处理：** 暂不改，保持保守。官方没有给出这种情况下的实际数据结构，按猜测合并有记错数量的风险；现在遇到时判为“无法核实”，进入等待与对账，不会自动记账或释放资金。切换后第一次遇到时按实际数据决定是否支持。

### R4：事件可能乱序（核实现有处理）

- **规则：** `CONFIRMED` 或 `FAILED` 可能先于 `MATCHED` 到达；用户频道事件可能先于 `POST /order` 的回复到达。成交按成交编号去重，`CONFIRMED`／`FAILED` 之后再来的 `MATCHED` 应忽略（[NEX trading reference](https://docs.polymarket.com/nex/trading-reference)）。
- **现状：** `user_trade_members` 的状态标志用 `MAX` 合并，迟到的 `MATCHED` 不会覆盖已确认状态。用户回报先于提交回复到达时，由回报收件箱按尝试编号关联。实施时补一个乱序回放测试确认。

### R5：订单状态（保持保守处理）

- **规则：** 订单查询的状态包括 `LIVE`、`MATCHED`、`CANCELED`、`INVALID`（被交易所移除）、`CANCELED_MARKET_RESOLVED`（市场结算时撤销未成交部分，已成交部分不受影响）（[Get single order](https://docs.polymarket.com/api-reference/trade/get-single-order-by-id.md)）。未成交的 FAK 会收到状态为 `CANCELED` 的 `CANCELLATION` 事件；GTD 剩余数量低于最小下单量时也会被撤销并收到事件（[NEX trading reference](https://docs.polymarket.com/nex/trading-reference)）。
- **处理：** SDK 把未列出的状态解析为 `Unknown`，引擎不会据此记账，而是转入等待或对账。这样做是安全的，这次不改；如果实际频繁出现，再按需要补映射。

### R6：成交状态的写法（需核实）

- **规则：** 成交查询文档列出的状态带前缀，如 `TRADE_STATUS_CONFIRMED`；用户频道文档用 `CONFIRMED`。成交状态里仍列有 `MINED`、`RETRYING`，但 NEX 交易参考页说没有 `MINED`（[Get trades](https://docs.polymarket.com/api-reference/trade/get-trades.md)，[User channel](https://docs.polymarket.com/api-reference/wss/user.md)，[NEX trading reference](https://docs.polymarket.com/nex/trading-reference)）。
- **处理（已实现）：** 生产目前收到的是不带前缀的写法。为防切换后改变，`src/venue/intl_clob.rs` 把 `TRADE_STATUS_` 前缀的值映射到同名状态，未知值仍为 `Unknown`。`MINED` 不再出现不影响逻辑。

### R7：查询接口变化（不受影响）

- `GET /data/orders` 按 `asset_id` 过滤时必须同时给 `market`；`GET /orders` 和 `GET /v1/trade/open-orders` 不再支持 `asset_id`、`token_id` 过滤（[changelog](https://docs.polymarket.com/changelog)）。
- 引擎只用 `GET /data/order/{id}` 和不带资产过滤的 `GET /data/trades`，不受影响。

### R8：推送和数据格式（不受影响）

- 盘口推送（`/ws/market`）的 `book` 和 `price_changes[]` 新增 `epoch`（字符串）和 `seq`（整数）；`hash` 在 2026-12-29 后为空串（[Market feed sequencing](https://docs.polymarket.com/nex/market-feed-sequencing)）。SDK 不拒绝未知字段，引擎也不使用 `hash`。
- 盘口数量最多 6 位小数（[NEX trading reference](https://docs.polymarket.com/nex/trading-reference)），引擎用 `Decimal` 解析，不受影响。
- `POST /order` 的回复不再带 `transactionsHashes`。引擎按 `makingAmount`、`takingAmount` 计算成交，不依赖它。

### R9：停盘期间的提交

- 503 被归为“提交结果不确定”，按规定先查单。停盘期间可能产生多笔待对账的尝试。
- **处理：** 运维上，2026-12-14 13:50（北京时间）前暂停引擎，16:10 后核验再恢复。恢复前检查待对账事项和在途尝试都为 0。

### 其他

- 2026-12-29 起 pUSD 只接受最大额度授权。2026-12-03 只读核对时，代理钱包对 Exchange V2、NegRisk V2 和 Exchange V3 的 pUSD 授权都是最大额度（见 PLAN EXEC-31）。
- NEX 新增的拒单原因（余额不足、账户冻结、挂单数量上限等）返回 HTTP 400，引擎按“明确拒绝”处理，不会重复提交。

## 并行处理

NEX 下回报更多、可能乱序，并行执行与回报处理的调整见 `@docs/NEX_PARALLELISM.md` — “放宽的限制”。

## 待核实

| 问题 | 核实方法 |
|---|---|
| 停盘时已有挂单是否被取消 | 停盘前暂停引擎时已没有在途挂单；恢复后核对账户无遗留挂单 |
| 成交查询的状态是否改成带前缀的写法 | 切换后用只读命令查一笔成交 |
| GTD 被多笔成交时 `maker_orders` 的实际结构 | 切换后第一笔 GTD 多笔成交时核对；或在测试环境验证 |
| `associate_trades` 在 NEX 上是缺省、为空还是仍有值 | 切换后查一笔已成交订单 |

NEX 测试环境（`https://nex.preprod.defi.euw2.polymarket.sh`）需要向官方申请接入，只支持 EOA 或 Deposit Wallet，不支持本账户使用的代理钱包，所以无法用生产账户的配置验证（[Connect](https://docs.polymarket.com/nex/connect)，[Start trading](https://docs.polymarket.com/nex/start-trading)）。
