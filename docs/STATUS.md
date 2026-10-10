# Work status

Single list of open, waiting and recently closed work. Update it in the same commit that opens or closes an item. Keep real identifiers (addresses, order or transaction hashes, token ids) out of this file.

Hand-off specifications live with the owner's reviewer; the file name is given where one exists.

## In progress

| Item | Owner | Branch | Notes |
|---|---|---|---|
| Reliability review H1–H4, M1/M2/M5 | Reviewer | `fix/review-reliability` | Seven fixes committed; full tests and clippy pass locally. Not merged or deployed. H2 tests replay crash-left state, not actual kill points; H3 tests identity matching, not end-to-end startup. These validation gaps remain open. |

## Waiting for an owner decision

| Item | Notes |
|---|---|
| Leader 3 settings after the market-tick release | Planned: `min_price` 0.001, `price_tolerance_abs` 0, `price_tolerance_bps` 1000. Apply after `release/market-tick` is deployed. |
| Leader 4 per-order cap 100 | After `release/per-order-cap` is deployed, raise the account cap and the leader cap together in the panel. |

## Follow-ups (not started)

| Item | Notes |
|---|---|
| Sells use the policy tick | SELL limit prices still round to the policy tick (0.01) on 0.001-tick markets. |
| Leader 2/3/4 trade-by-trade review | After several days on the current settings: sizing vs 20 %, slippage vs the leader, fees, latency, sell following, P&L. |

## Recently closed

| Item | Release |
|---|---|
| Ratio FAK priced on the market tick (sub-cent markets); fallback GTD shrinks to the FAK budget; bounded cold-tick lookup | `release/market-tick` |
| Hidden 10 USDC per-order constant; the account per-order cap is now the only, editable limit (bounded by the rolling budget, with a panel warning when it more than doubles) | `release/per-order-cap` |
| CI systemd unit check red since 2026-09-29 (missing placeholders, unresolved default targets) | `release/per-order-cap` |
| GitHub `main` replaced with the local release line; repository private | 2026-10-10 |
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
