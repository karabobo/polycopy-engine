# 按 Leader 成交金额分档的跟单配置

## 当前状态

功能已在 main。曾部署至 47.238.228.42（`a4204ee`，schema 39，金额分档未启用）；该服务器已于 2026-12-05 停用。
当时的部署与备份见 `@docs/releases/2026-11.md` — “47.238.228.42 金额分档功能部署（配置未启用） — 2026-11-02 06:24 CST”。
本主题针对每个 Leader 独立设置金额档位，不要求不同服务器或 Leader 共用同一组阈值。

## 47.238.228.42 的记录分析

数据窗口：2026-10-31 05:56 至 2026-11-02 01:11 CST，共 85 个 BUY 意图。
按 `leader_config.id` 升序匿名为 L1／L2；不合并其他服务器的数据。
金额按规范化 Leader 事件的 `size × price` 使用 Decimal 计算，不代表原始委托单的总金额。
每个 BUY 意图只计一次；提交次数与信号数分开统计。

| 项目 | L1 | L2 |
| --- | --- | --- |
| 当前跟单方式 | `size_ratio=1` | 固定 10 份 |
| BUY 信号数 | 10 | 75 |
| 有提交／有成交信号数 | 9／4 | 27／27 |
| Leader 成交额中位数 | 10.78 USDC | 37.25 USDC |
| Leader 成交额范围 | 1.00–329.80 USDC | 0.78–357500.00 USDC |
| 现有单笔金额上限 | 100 USDC | 100 USDC |

候选十倍档位的覆盖情况：

| Leader 成交额（USDC） | L1 信号／有成交 | L2 信号／有成交 |
| --- | --- | --- |
| ＜10 | 5／3 | 25／10 |
| 10–＜100 | 4／1 | 15／3 |
| 100–＜1000 | 1／0 | 11／3 |
| 1000–＜10000 | 0／0 | 15／7 |
| ≥10000 | 0／0 | 9／4 |

L2 的 27 次已提交 BUY，其计划跟单金额为 2.90–8.00 USDC，中位数 4.40 USDC。
固定 10 份使不同规模的 Leader 信号获得相近的跟单份额；这正是金额分档要改变的定量方式。
L1 只有 10 个 BUY 信号，且没有 1000 USDC 以上样本，不宜照搬 L2 的金额分布解释其行为。

49 个未提交 BUY 的原因：40 个因可用抵押资金不足，9 个因当时的同方向重复下单限制。
其中 L1 资金不足 1 个，L2 资金不足 39 个；9 个同方向限制均属于 L2 的旧配置快照，
当前已允许重复方向。这不是 40 个滚动预算超限，也不等于已经证明钱包现金耗尽。
若将所有 ＜10 USDC 信号设为不跟，将筛掉 30／85 个 BUY 信号及 13／31 个已有成交信号；
该数据描述筛选强度，不提供各档收益结论。

以上跟单金额统计为计划本金，不将计划金额或委托上限称作实际支出；未做逐档收益比较。

## 配置设计

- 每名 Leader 可选择是否启用金额分档，并独立设置阈值及各档跟单量。
- 阈值使用 Leader 事件成交额，采用左闭右开区间；最大阈值以上归入最高档。
- 每档独立选择固定 USDC 金额、跟随比例或跳过；同一名 Leader 可以混用这些方式。
- 首版作用于 BUY 定量；SELL 先沿用现有退出逻辑，不按新的 BUY 档位推算平仓量。
- 新增金额阈值配置，不复用现有 `min_leader_trade_size`，该字段的单位仍是份数。
- 金额分档不与 `balance_within_market` 同时启用，避免两种目标定量规则冲突。
- 档位及定量参数随意图策略快照固定；FAK 转 GTD、重试和恢复沿用已确定的目标。
- 档位目标继续经过现有价格、费用、金额上限和可用资金校验。选档本身不发起网络请求；
  比例档复用现有比例定量的元数据读取与缓存策略。

## 实现影响

配置输入、校验及持久化：`@src/copytrading/setup.rs` 与新迁移。
规划及不可变快照：`@src/copytrading/plan.rs`。
BUY 定量、固定目标与后备订单：`@src/copytrading/execute.rs`、`@src/copytrading/orchestrate/mod.rs`。
配置导出、预览及面板：`@src/copytrading/ops/live_config.rs`、`@docs/OPS_PANEL.md` — “跟单操作面板使用说明”。
验证需覆盖金额边界、各档定量、未启用时的兼容行为、预算与手续费、快照恢复及 FAK 转 GTD 固定目标。

## 配置格式

配置位于每名 Leader 的 `policy.buy_notional_tiers`。下例演示格式，尚未应用到服务器：

```json
{
  "max_order_notional": "100",
  "buy_notional_tiers": [
    {"min_leader_notional_usdc": "0", "sizing": {"mode": "skip"}},
    {"min_leader_notional_usdc": "10", "sizing": {"mode": "fixed_usdc", "amount_usdc": "3"}},
    {"min_leader_notional_usdc": "100", "sizing": {"mode": "ratio", "ratio": "0.03"}},
    {"min_leader_notional_usdc": "1000", "sizing": {"mode": "fixed_usdc", "amount_usdc": "30"}},
    {"min_leader_notional_usdc": "10000", "sizing": {"mode": "ratio", "ratio": "0.003"}}
  ]
}
```

阈值必须非负且严格递增；低于第一档时不跟，最后一档没有上界。
固定金额是 BUY 目标本金，要求整分、至少 1 USDC，且不超过该 Leader 的 `max_order_notional`；
手续费另外计入资金准入。实际成交可以少于目标本金，不以委托金额充当实际支出。
GTD 限价单的份数向下截断为两位小数，成本不超过原目标本金。
比例沿用现有 `size_ratio` 语义：Leader 成交份数乘以比例，再由现有价格及预算规则定量；
比例范围为 `(0, 1]`，仍受单笔金额上限约束。

启用分档后，BUY 使用命中的档位，不使用原 `size_ratio`／`max_order_shares` 目标；
SELL 仍使用其原有配置，不按 BUY 新档位重新推算。移除该字段或设为 `null` 恢复原模式；
空列表和一个档位混填两种定量方式均报配置错误。

命中的档位序号、Leader 事件成交额和定量方式保存在 `selected_buy_tier` 策略快照中。
未启用分档的历史快照保持兼容；迁移 0039 仅新增可空的 `leader_policy.buy_notional_tiers_json`。
面板能显示档位与定量方式，修改预览在数据库副本中验证，导出后可原样重新应用。
47.238.228.42 已执行迁移 0039，所有档位字段为 `NULL`，未填入新的实盘档位。

## 验证与交付

完整 Rust 测试 955 项通过，严格 Clippy、默认及独立 ingest 编译通过。
固定金额的 3 项资金回归先复现失败后通过；额外覆盖费用预留、金额边界、
BUY／SELL 区分、快照不随配置修改、面板导出与只读预览、schema 38 副本升级。
新模块已用 rustfmt 处理，既有文件只格式化新增代码段；全仓既有格式差异未顺带重排。
依赖及锁文件未改；已部署程序，未设定或应用真实账户的档位参数。

## 固定金额与 FAK 后备单

所有成交信号均按同一金额跟单时，可使用覆盖全部金额的单档配置，例如：

```json
"buy_notional_tiers": [
  {"min_leader_notional_usdc": "0", "sizing": {"mode": "fixed_usdc", "amount_usdc": "5"}}
]
```

同时将 `max_order_notional` 设为 `5`，`size_ratio` 与 `max_order_shares` 留空。
FAK 使用 5 USDC 本金预算；转 GTD 时使用已持久化的目标份数向下取两位小数，
成本不超过原本金预算。手续费按既有资金预留规则另计。
挂单期限见 `@docs/LEADER_ORDER_EXPIRY.md` — “配置”。
