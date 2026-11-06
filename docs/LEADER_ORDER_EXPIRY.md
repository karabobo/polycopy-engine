# 按 Leader 配置挂单期限

## 配置

Leader 的 `policy.gtd_expiry_mode` 可设为 `market_close`，新 GTD 挂单保留到市场计划结束时间。
也可设置 `policy.gtd_duration_seconds`，例如 `3600` 表示实际挂单一小时。它与
`market_close` 互斥；缺省或 `null` 时，原有模式保持。自定义期限至少 140 秒，
以保留交易所签名时限与 20 秒发送余量。

两项均缺省、`null` 或仅设置 `fixed_200s` 时，沿用原签名到期时间 200 秒。
首笔 FAK 的下单、定量、价格及重试次数不变。配置只作用于新意图，旧订单保留原签名和到期时间。

## 市场时间

采用 Gamma `/markets?condition_ids=...` 返回的精确 `endDate`，必须唯一匹配 condition 与 CLOB market slug，
并确认 `closed=false`、`acceptingOrders=true`。5／15 分钟 updown 市场另外核对 slug 的窗口起点与长度。
不用 CLOB 的日期占位字段推算，不把无法确认的关闭时间替换为更晚时间。

[官方 GTD 规则](https://docs.polymarket.com/trading/place-orders)说明，订单实际提前 60 秒过期，
签名到期时间须至少在未来 180 秒；因此签名使用市场结束时间加 60 秒。
新挂单保留原有 20 秒发送余量：距市场结束不足 140 秒时不再创建 GTD 后备单。
市场提前关闭、人工撤单或已成交可使挂单更早结束。

## 执行与恢复

选择模式固化在意图策略快照中，已签名的订单按持久化到期时间恢复；资金预留、成交记账及对账流程不变。
迁移 0040 新增可空的 `leader_policy.gtd_expiry_mode`，0041 新增可空的
`leader_policy.gtd_duration_seconds`；现有配置不变。自定义期限采用准备 GTD 时的时间加
配置秒数，再加交易所提前过期的 60 秒偏移；一小时配置的签名到期时间因此约为 3660 秒后。
已准备或签名订单在恢复时读取原到期时间，不重新延长。自定义期限复用既有市场元数据
读取，不增加网络调用。
新模式在 GTD 准备阶段增加一次 Gamma HTTP 读取（5 秒超时），日志记为 `gtd_market_close_fetch`；
查询失败则不创建该后备订单。现阶段未加独立预热缓存，可能增加准备延迟。

## 47.238.228.42 应用状态

2026-11-02 17:05 CST，`be849ee`／schema 40 已安装，leader1 启用 `market_close`，其他 Leader 保持默认。
23:38 CST 完成结算对账后恢复运行，挂单期限配置未变。原配置操作与验证见 `@RELEASES.md` — “47.238.228.42 leader1 挂单至市场结束 — 2026-11-02 17:05 CST”。

## 8.220.180.39 应用状态

2026-11-03 03:37 CST，`8e1543a`／schema 41 上的两名指定 Leader 已开启跟单，均为
`gtd_duration_seconds=3600`、FAK 优先和 0.02 USDC 绝对价差。
原 Leader 固定 5 USDC 本金预算；新增跟随对象按成交份数 10% 定量，单笔本金上限 5 USDC。
配置、资金缓存及运行核验见 `@RELEASES.md` — “8.220.180.39 添加 10% 跟随对象并开启跟单 — 2026-11-03 03:37 CST”。

2026-11-06 10:11 CST 起账户改为 `post_only_gtd_v1`（不再 FAK 优先），Leader 4 的 `gtd_duration_seconds` 改为 180，Leader 5 改为 1800；绝对价差不变。
见 `@RELEASES.md` — “8.220.180.39 部署 `14e4a96` 并切换为 post-only GTD — 2026-11-06 10:11 CST”。
