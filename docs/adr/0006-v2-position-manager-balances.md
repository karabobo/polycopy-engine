# ADR 0006: PositionManager balances as the strict position for V2 markets

Status: accepted by the owner 2026-12-03 (EXEC-31 phase 2). Code is on branch
`codex/exec31-v2-position`. Production enablement is a separate, explicitly
authorized configuration change.

## Context

ADR 0003's 2026-11-16 supplement says strict position queries come from the
exchange first, and chain reads are audit-only.

On 2026-12-03 the read-only `persistent_control venue-probe` showed that the
CLOB `balance-allowance` endpoint (`asset_type=CONDITIONAL`) cannot serve as the
strict position source for Polymarket V2 markets:

- For a token that does not exist (`12345`), every market-metadata read returned 404, but `balance-allowance` returned balance 0 **without an error**. A zero from this endpoint therefore does not prove the endpoint knows the asset.
- Its allowance map lists the V1/V2 CTF exchanges and the neg-risk adapter, and never Exchange V3. V2 positions are held in the PositionManager ERC-1155 (`0x006F54F7f9A22e0000CC2AB60031000000ae9fEF`), not in the Conditional Tokens contract.
- `ExchangeV3.POSITION_MANAGER()` returns that address on both production RPC endpoints.

If V2 positions read as zero, every SELL sizing would cap at zero: no oversell, but positions we hold could never be sold. Worse, a strict query that silently returns zero breaks the project rule that a failed position read is never interpreted as zero.

The alternatives were rejected:

- Data API positions are an indexed, lagging view, not a strict read.
- Buying a small V2 position first to see whether the CLOB counts it risks a position that cannot be sold.

## Decision

For a V2-market token only, the strict position query reads the PositionManager on chain:

- **Call:** ERC-1155 `balanceOf(owner, positionId)` (`0x00fdd58e`) at `latest`, six decimals.
- **Owner:** the CLOB funder for proxy/safe accounts, otherwise the signer address. This is the account the CLOB holds positions for.
- **Routing** inside `IntlClobReadAdapter::position_for_token_strict`:
  - A token whose top byte is not module 1 (binary) or 2 (neg-risk) is a V1 conditional token and goes straight to the CLOB, unchanged. No new lookup.
  - A V2-shaped token (V1 hash IDs also land here about 2/256 of the time) asks the cached CLOB market version. `v1` or absent goes to the CLOB as before. `v2` goes to the PositionManager. Any other version, or a failed version lookup, is an error.
- **Endpoints:** `POLYCOPY_POSITION_RPCS`, 1–3 distinct HTTPS URLs, tried cyclically from the last successful endpoint (initially the first configured endpoint) with a 2-second timeout each. The first valid answer wins.

Strictness, all errors and never zero:

- unset `POLYCOPY_POSITION_RPCS` for a V2 token (no CLOB fallback);
- an endpoint whose `eth_chainId` is not Polygon (checked once per endpoint);
- an `eth_call` result that is not exactly one 32-byte word. A call to an address without code returns `0x`;
- transport, HTTP or JSON-RPC errors on every endpoint;
- a value that does not fit the decimal range.

Callers keep their existing handling. SELL sizing turns the error into `needs_reconcile`, as for any failed strict read.

## Boundaries

- **Position reads only.** Fill confirmation, receipts, cash coverage, fund release and recovery stay exchange-evidence-first under ADR 0003. This source only answers how many shares of a V2 position the account holds.
- **Latency.** A V2 SELL pays one `eth_call` (and, on a cold cache, one market-version lookup) instead of one CLOB call. The V1 path is unchanged.
- **Freshness.** `latest` from a load-balanced provider can trail by a block, the same staleness class as the CLOB balance. A stale low value sells less, the safe direction. A stale high value right after our own SELL is covered by the existing subtraction of other active reservations.
- **Endpoint URLs** may embed keys. Errors and `Debug` output name endpoints by index only.

## Consequences

- ADR 0003's "chain reads are audit-only" rule gains a second, narrow exception: the V2 strict position read. The first is ADR 0005's signal source.
- AGENTS.md's position-query bullet names this exception.
- `persistent_control venue-probe` prints the engine's strict position per token and whether the V2 source is configured.
- Enabling it in production means setting `POLYCOPY_POSITION_RPCS` and restarting. It may use the same endpoints as `POLYCOPY_CHAIN_SIGNAL_RPCS`. Without it, V2 positions stay unreadable, which is harmless while `V2MarketPolicy::Refuse` is hardcoded.
