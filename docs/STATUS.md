# Work status

Single list of open, waiting and recently closed work. Update it in the same commit that opens or closes an item. Keep real identifiers (addresses, order or transaction hashes, token ids) out of this file.

Hand-off specifications live with the owner's reviewer; the file name is given where one exists.

## In progress

| Item | Owner | Branch | Notes |
|---|---|---|---|
| — | | | |

## Waiting for an owner decision

| Item | Notes |
|---|---|
| Proportional SELL following | `fix/proportional-sell`: SELL follows event shares × persisted size_ratio, capped by attributed lot and strict available balance. Maker-only applies to BUY; new and resumed SELL decisions use FAK. Awaiting review/release. |
| Run the share-capped FAK canary | Tool ships in `release/sell-canary`. Procedure in `docs/PHASE_0_5_CANARY_REPORT.md` (≤ 5 USDC, owner runs it from their own shell). |

## Follow-ups (not started)

| Item | Notes |
|---|---|
| Remaining code-review items (Medium/Low beyond M1, M2, M5) | Triaged once the full review report is available. |
| Runner drain: loop wiring untested | The tests cover the decision functions only; reverting the loop to `immediate_retry` passes every test. Cover it when the startup/loop extraction (H3 gaps) lands. |
| Re-measure `tick_wait` after `release/runner-drain` | Compare p90/p95 from the `timing:` lines with the baseline in `RELEASES.md` after 1–2 days. |
| Reliability batch test gaps | H2 replays crash-left state rather than real kill points; H3 has no end-to-end startup test; H4 is not a full command matrix. |
| Leader 2/3/4 trade-by-trade review | After several days on the current settings: sizing vs 20 %, slippage vs the leader, fees, latency, sell following, P&L. |

## Recently closed

| Item | Release |
|---|---|
| Queued hot work waited a full tick between intents (`tick_wait` p95 2.1 s) | `release/runner-drain` |
| Code-review reliability batch: fresh deadline at the submit marker, crash-left `submitting` recovery, credential/account binding at startup, `persistent_control` lock-before-migrate and migration-free pause, GTD zero-fill releases its reservation, SELL sizing ignores BUY reservations, filled-with-zero opens a case | `release/reliability` |
| Leader 3 market-tick settings; leader 4 per-order cap 100 | panel, 2026-10-10 |
| Sells priced on the market tick (sub-cent sells no longer lifted above the bids once `min_price` is 0.001) | `release/sell-canary` |
| CI credential-policy step could never pass (book sampler) | `release/sell-canary` |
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
