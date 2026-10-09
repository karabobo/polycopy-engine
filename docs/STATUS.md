# Work status

Single list of open, waiting and recently closed work. Update it in the same commit that opens or closes an item. Keep real identifiers (addresses, order or transaction hashes, token ids) out of this file.

Hand-off specifications live with the owner's reviewer; the file name is given where one exists.

## In progress

| Item | Owner | Branch | Notes |
|---|---|---|---|
| Ratio FAK priced on the market tick (0.001) instead of whole cents | Codex | `fix/fak-ratio-market-tick` | Spec `fak-ratio-market-tick-pricing.md`. Review of f88949a found a blocker: the FAK→GTD fallback is rejected by under a cent when the leader price is on-tick (shrink the GTD shares instead). Also requested: on a tick-cache miss, a bounded 500 ms lookup before rejecting. |
| Per-order cap: one editable limit | Codex | — | Spec `raise-persistent-order-notional-ceiling.md`. Removes the hidden 10 USDC code constant: `runtime.max_order_notional_usdc` becomes the only per-order limit, bounded by the account rolling budget, with a panel warning when a cap more than doubles. |

## Waiting for an owner decision

| Item | Notes |
|---|---|
| Replace GitHub `main` with the local release line | The repository has been private since 2026-10-10. The current GitHub `main` is the old scrubbed public mirror and shares no history with local branches. |
| Leader 3 settings after the market-tick release | Planned: `min_price` 0.001, `price_tolerance_abs` 0, `price_tolerance_bps` 1000. Apply only after the market-tick release is live. |
| Leader 4 per-order cap 100 | Needs the editable per-order cap release first. Then raise the account cap and the leader cap together. |

## Follow-ups (not started)

| Item | Notes |
|---|---|
| Sells use the policy tick | SELL limit prices still round to the policy tick (0.01) on 0.001-tick markets. |
| Panel: show the account per-order cap and explain the limit | Reviewer's own work on the ops panel. It falls away if the editable-cap change lands with a clear validation message. |
| Leader 2/3/4 trade-by-trade review | After several days on the current settings: sizing vs 20 %, slippage vs the leader, fees, latency, sell following, P&L. |

## Recently closed

| Item | Release |
|---|---|
| Ratio FAK over-sizing at penny prices (budget at leader + tolerance) | 23211e6 |
| Taker fees missing from reservations and budgets | 23211e6 |
| Capped FAK orders rejected once fees were counted | 23211e6 |
| Operator recovery of a fee-bearing FAK BUY failed | 23211e6 |
| A crossed fallback GTD was retried as a second FAK (intent 1283) | 9e6e4a1 |
| `deploy/backup-db.sh` failed silently (no `sqlite3` on the host) | 9e6e4a1 |
| Maker-only fills far below the leader price lose money: price floor | c253e2a |
| GTD recovery could finalise before expiry | 43acbf4 |
| Historical wrong no-fill (intent 723) | 43acbf4, repaired 2026-10-07 |
| A finalised partial fill held collateral headroom | 43acbf4 |
