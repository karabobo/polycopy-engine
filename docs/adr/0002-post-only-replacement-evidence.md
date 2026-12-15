# 0002: Post-only replacement evidence and retained cash obligations

Status: accepted by the owner, 2026-10-25. Superseded in practice on 2026-12-15: the
shared-funding ledger and the `post_only_gtd_v1` replacement loop were retired with
it (see `@docs/DEFENSIVE_DESIGN_AUDIT.md` — “过重主动防御审计”). Implementation is
not deployment authorization.

2026-11-16：下文旧链上资金覆盖依赖已由 [ADR 0003 的补充决定](0003-venue-cash-authority-for-latency.md#2026-11-16-补充决定交易所证据优先不自动走链上核对) 取代；精确撤单、总目标、价格及预算约束保留。实现差异见 [重规划](../TRADE_EVIDENCE_PLAN.md)。

For direct post-only orders, an authenticated cancellation acknowledgement naming
exactly the signed order, followed by a fresh query of that same order showing
terminal status and its final cumulative matched quantity, may authorize a new
order for the remaining original target. A timeout, missing acknowledgement,
wrong identity, live status or regressing quantity cannot authorize replacement.
Authenticated history absence alone remains insufficient.

This is deliberately separate from chain settlement and cash availability.
Canceled orders retain their remaining funding obligations until the existing
independent chain reconciliation covers them. New orders need additional available
funds; confirmed fills debit once, and SELL proceeds are not immediately reusable.
No signed original limit, total target, original budget or decision deadline is
relaxed. FAK-first fallback behavior is unchanged.

The first bounded implementation uses the explicit post_only_gtd_v1 strategy and
an enrolled, healthy shared funding account. Its durable lifecycle has at most
three cancellation/replacement cycles, at least two seconds apart. Initial and
replacement prices use the opposite book side minus/plus a tick inside the
original limit. The original signed expiry is never extended. When safe evidence,
quantity precision, venue minimum, available funds or remaining lifetime is
insufficient, it stops rather than relaxing a constraint.
