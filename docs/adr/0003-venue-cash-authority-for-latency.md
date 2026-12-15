# ADR 0003: Venue-authoritative cash snapshots for BUY latency

Status: original decision accepted 2026-10-30; updated by the owner 2026-11-16.
The additional decision below is accepted; remaining implementation is tracked separately.
部署与启用状态见 `@docs/releases/2026-11.md` — “47.238.228.42 部署状态核对 — 2026-11-02 04:27 CST”。

## Decision

Remove dual Polygon RPC and full historical order proofs from the prerequisites
for removing each BUY's synchronous collateral lookup. Implement an opt-in venue
cash cache using authenticated CLOB snapshots, durable pending spend/covered
watermarks and existing account-wide reservation transactions. Preserve token and
market serialization, original prices/shares and all existing independent gates.

Use confirmed exact-order trade evidence followed by a causally later fresh venue
snapshot as the operational authority for retiring covered spend. This accepts
venue freshness and final funds-check trust, consistent with the former venue
funding model; it is not an independently verified proof that two API endpoints
are linearizable. A local request sequence orders client requests only.

No timer alone, missing history, mere MATCHED/MINED state or cache-update ack can
retire a pending deduction. Do not add SELL proceeds on top of a balance snapshot.
Persist request issuance, confirmation/coverage and replay watermarks across restarts.
Manual activity is reflected by later snapshots, with a documented observation gap.

## 2026-11-16 补充决定：交易所证据优先，不自动走链上核对

任何情况下，设计、实现与故障排查均不得优先采用链上核对。信号接收、成交确认、持仓入账、资金覆盖、撤单后续接及重启恢复，先使用交易所的认证订单/成交回报、完整成交历史、余额与严格仓位查询。上述自动执行链路不把链上扫描、RPC 可用性、区块确认数或等待链上窗口作为前置条件或默认兜底。

- 已认证且精确对应本引擎签名订单的 `CONFIRMED` 成交是可入账证据；`MATCHED`、`MINED`、`DELAYED`、单纯 HTTP 成功不是确认成交。逐笔成交是否可记账、整个订单是否结束、现金义务是否已覆盖分别判断。
- 订单查询 404、超时或暂时无记录，先用交易所成交明细和持久化回报恢复；不能据此推导零成交，也不能据此自动改走链上。
- 只有交易所明确提供零成交终态或确定的未成交拒绝，且不与已知成交相冲突，才允许相应释放或后备单；证据不足则保留真实义务、标出具体缺失项，通过交易所补查处理。
- 链上工具只保留为用户明确要求的审计工具；审计结果不自动提交交易、释放资金、改账或生成额外可执行信号。仅存在 RPC 环境变量不构成审计授权。
- 沿用单引擎、签名订单不可重建、确认增量幂等入账及原有配置选择的资金/调度模式；不新建第二套证据账本。异常与未知不能伪装成未成交。

2026-12-03 起，ADR 0005 收窄“不生成额外可执行信号”一条：V2 市场的 Exchange V3 `OrderFilled` 日志（maker 为跟随地址）可作为信号来源，与 Activity 共用同一信号分组身份，见 [ADR 0005](0005-exchange-v3-fill-signals.md#adr-0005-exchange-v3-fills-as-executable-signals-for-v2-markets)。成交确认、资金覆盖与恢复仍按本补充以交易所证据为准。同日 ADR 0006 再加一处窄例外：V2 市场代币的严格仓位查询读 PositionManager 链上余额，因为 CLOB 余额接口看不到这类持仓，见 [ADR 0006](0006-v2-position-manager-balances.md#adr-0006-positionmanager-balances-as-the-strict-position-for-v2-markets)。

本补充覆盖既有文档中与其冲突的自动链上核对要求，包括 FAK 订单不可查后的链上恢复、信号分组的链上补充执行名额，以及 ADR 0002 的旧链上资金覆盖依赖；ADR 0002 的精确撤单、原价/总量/预算约束仍保留。旧实现尚存之处是待整改项，不代表本决定已完整上线。审计和实施规划见 [交易证据与执行链路重规划](../TRADE_EVIDENCE_PLAN.md)。

## Boundaries and consequences

Existing chain audit and historical correction tools require explicit operator
selection. ADR 0002 retains its cancellation/target constraints; automatic chain
prerequisites are superseded by the 2026-11-16 decision above. Normal cash activation/restart does not sweep all
historic orders. Unknown submissions and currently outstanding obligations remain
preserved. Previously completed historical attempts are separated by an explicit
cutover/replay watermark, not silently rewritten or declared independently audited.

FUND-09 RPC background-refresh work is parked. FUND-06 stays available for already
enrolled accounts; no automatic conversion or production enablement is authorized.
FUND-10 may not coexist with a second funding authority for the same account.
PERF-03 unbinding, same-token overlap and strategy changes are separate decisions.

No live latency improvement is claimed until separately authorized deployment and
measurement. See [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · FUND-10: CLOB cash snapshots off the BUY hot path](../VENUE_CASH_CACHE_IMPLEMENTATION.md#fund-10-clob-cash-snapshots-off-the-buy-hot-path).
