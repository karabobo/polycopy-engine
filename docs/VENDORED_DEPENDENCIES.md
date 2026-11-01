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
