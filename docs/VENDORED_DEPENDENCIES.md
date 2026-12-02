# Vendored dependencies

## `polymarket_client_sdk_v2`

This repository vendors the official `polymarket_client_sdk_v2` 0.7.0 source
at upstream commit `222143d321eba97d5711a848265eb9aab3bc7ff4`.  It is an
archive-only source import: the upstream Git history is not carried here.

The local patch is on `TradeResponse.fee_rate_bps` and the nested
`MakerOrder.fee_rate_bps`: it deserializes an empty-string response as zero.
The live CLOB has returned that malformed value for optional fee metadata. It
is not used for position, receipt, or reconciliation accounting in this
engine.

`price`, `size`, order identifiers, status, and timestamps remain strict.  A
malformed value in any of those fields must still fail the trade-history query,
which leaves the account/token reconciliation-blocked rather than inventing a
zero position or fill.

The vendored SDK has a regression test proving the narrow empty-fee case.  Any
SDK upgrade must re-audit this patch and rerun the engine plus vendored-SDK test
suites.

## 提交链路分段计时（PERF-07）

本地新增 `Client::post_order_with_timing`，原 `post_order` 委托同一实现。
它返回原有结果和独立的计时结构，记录构建／认证、发送至响应头、响应体读取与解码、
类型解码、成交信息补查次数、查询耗时及原有轮询休眠耗时。
HTTP 错误与反序列化失败保留已观察到的阶段；未发生的阶段为 `None`。

此补丁不改变请求体、响应语义、成交补查条件、250ms 轮询间隔及 30 秒轮询窗口，
不增加任何网络请求，不记录请求、响应、认证头或交易标识。
新增模拟交易所测试校验 POST 与补查分离且请求次数、成交哈希和结果保持一致；
已有 SDK 提交及查询测试继续覆盖原 API。

## Data API v2 activity pages（OPS-09）

旧 `/activity` 已返回 410。新增 SDK `data::Client::activity_page` 读取 `/v2/activity`，保留同一窗口和过滤条件、发送不透明 cursor，不发送 offset；验证 data/pagination 封装及 has_more/next_cursor 一致性。Activity 增加 v2 snake_case 与 token_id 反序列化别名，沿用严格 Decimal、地址和交易字段类型。原 SDK activity 接口保留，执行引擎回填改用新接口。

引擎依然先暂存再提交完整窗口，失败或超时不推进完成游标、不刷新原信号有效期。宽窗口仍按页数拆分，同一秒内通过 cursor 翻页，重复 cursor 报错。没有改动 CLOB 下单接口或交易策略。验证包括引擎 REST/WS 去重、跨页时效、取消/重放、v2 字段与游标边界，以及 SDK data 测试。

## 执行受理与结算查询分离（EXEC-09）

新增 `Client::post_order_ack_with_timing`，使用相同签名、认证与 POST，仅返回下单响应，不同步轮询成交哈希。引擎使用此入口，将 MATCHED 保留为待结算执行证据，由后台严格查询确认。原 `post_order` / `post_order_with_timing` 保持原有补查行为。

`HttpRequestTiming` 新增 HTTP 客户端 `execute` 调用与返回的单调时刻，用于跨任务的双单计时；不是 DNS/TLS 或 socket 首字节计时。缺失返回值保持 None，不记录请求头或响应正文。

模拟服务器回归验证受理入口只发生一次 POST、零次结算 GET；原 SDK CLOB 测试与 HTTP 响应头/响应体分段测试一起运行。A/B 补丁没有新增依赖，也没有新增交易关键路径网络请求。

## 认证用户回报类型（EXEC-09 C）

SDK `clob::ws::types::response` 补充 `TradeMessageStatus::MatchedNotBroadcasted`，并为 maker 成员新增可选 `side`，保留旧消息可反序列化。引擎转换层要求 maker 方向存在，结合该成员自己的 token 与 price 验证互补代币成交；缺失时补查，不从 taker 方向推断。未知状态仍由引擎拒绝。另修正仅启用 ws、不启用 tracing 时的未使用变量警告。

`execute` 启用 SDK `ws` 及引擎已有 `tokio-tungstenite` 依赖；锁文件新增 backoff 0.4.0、instant 0.1.13 和 SDK 所需 tokio-tungstenite/tungstenite 0.29.0。引擎 socket 仍使用已有 0.24 版本，复用 SDK 认证和消息类型，不运行 SDK 后台连接任务。没有改动签名、下单响应或资金字段兼容规则。

SDK clob/ws 库测试 132 项通过；引擎另用本机模拟 socket 验证鉴权、心跳和重接，合成消息验证缺字段及 maker 身份。运行方式和补查范围见 `@docs/EXECUTION_FEEDBACK.md` — “认证实时回报（阶段 C）”。

## 市场协议版本（EXEC-30）

2026-12-02 Polymarket 开始上线新一代 V2 市场（`/clob-markets/{condition}` 返回 `"v":"v2"`）。这类市场按 Exchange V3 的持仓订单结算，用 0.7.0 的旧交易合约签名会被交易所以 `invalid POLY_PROXY signature` 拒绝。

本地补丁：`ClobMarketInfoResponse` 新增可选字段 `version`（JSON 字段 `v`，缺失时为 `None`）；`clob_market_info` 按 token 缓存版本（未返回版本时缓存为空字符串，只查一次）；新增 `Client::market_version(token)`，命中缓存时不发请求，否则沿用 `ensure_market_info_cached` 的同一次 `/clob-markets` 读取。签名、下单和资金字段都没有改动。

引擎在签名前检查版本（`copytrading::prepare::ensure_supported_market`）：`v1` 或未返回版本时照旧，其他版本作为准备阶段错误，在提交前拒绝该意图，不消耗重试次数，也不熔断。正常情况下，构建订单时已经预热了市场信息，这次检查不增加网络请求，由 `v2_markets_are_refused_before_signing_without_extra_requests` 验证。

官方 SDK 0.8.0 起通过 `OrderBuilder::position_id` 支持 Exchange V3 持仓订单，但 0.9.1 仍不解析 `v` 字段。支持 V2 市场时一并升级 SDK 并保留本补丁，见 PLAN 的 EXEC-31。验证：仓库内 SDK 的 clob/ws 库测试 132 项通过，引擎全量测试通过。

