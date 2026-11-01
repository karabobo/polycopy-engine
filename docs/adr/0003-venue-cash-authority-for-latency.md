# ADR 0003: Venue-authoritative cash snapshots for BUY latency

Status: decision accepted 2026-10-30; implemented.
部署与启用状态见 `@RELEASES.md` — “47.238.228.42 部署状态核对 — 2026-11-02 04:27 CST”。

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

## Boundaries and consequences

Existing chain audit and no-fill/historical correction tools remain exceptional
paths; ADR 0002 is unchanged. Normal cash activation/restart does not sweep all
historic orders. Unknown submissions and currently outstanding obligations remain
preserved. Previously completed historical attempts are separated by an explicit
cutover/replay watermark, not silently rewritten or declared independently audited.

FUND-09 RPC background-refresh work is parked. FUND-06 stays available for already
enrolled accounts; no automatic conversion or production enablement is authorized.
FUND-10 may not coexist with a second funding authority for the same account.
PERF-03 unbinding, same-token overlap and strategy changes are separate decisions.

No live latency improvement is claimed until separately authorized deployment and
measurement. See [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · FUND-10: CLOB cash snapshots off the BUY hot path](../VENUE_CASH_CACHE_IMPLEMENTATION.md#fund-10-clob-cash-snapshots-off-the-buy-hot-path).
