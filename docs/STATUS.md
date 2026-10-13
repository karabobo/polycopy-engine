# Work status

Single list of open, waiting and recently closed work. Update it in the same commit that opens or closes an item. Keep real identifiers (addresses, order or transaction hashes, token ids) out of this file.

Hand-off specifications live with the owner's reviewer; the file name is given where one exists.

## In progress

| Item | Owner | Branch | Notes |
|---|---|---|---|
| Concurrent execution, first phase | reviewer | `codex/concurrent-execution` | Lane dispatcher, atomic funding admission, GTD fetch/apply split and the observability they need, built on `efa7047`. Design, protocol and residual risks: `docs/CONCURRENT_EXECUTION.md`. **Concurrency stays disabled**: `execution_schedule.lane_count` is still 1 and enabling it is an owner decision after review. |
| First-phase review: six P1s | reviewer | `abfb065`, `cf7fb21` | The first review returned six P1s and a do-not-merge verdict. All six are addressed; each has a named regression test, and five of the six were confirmed to fail with their fix reverted. P1-6's specific failure mode (a leaked write transaction poisoning the pool) could **not** be reproduced: SQLx resets a SQLite connection when it returns one to the pool. The transaction is now a real `Transaction` anyway, so rollback is explicit and covers cancellation. Awaiting re-review. |
| Second-phase review: four P1s | reviewer | this branch, off `75ac2a1` | The re-review returned four P1s on top of the first phase, plus a request to retract the P1-6 framing. All four are addressed; each has a named regression test, and the fix for each was confirmed to fail with the fix reverted. P2-1 binds `next_read_sequence` to the persisted `last_applied_read_seq` watermark so a restart cannot issue sequences below the persisted floor. P2-2 makes the scheduler's timer arm a real `select!` participant, so an idle lane can pick up mid-drain signals instead of waiting on the slow lane. P2-3 adds a per-attempt `last_polled_at` cooldown on the GTD poll queue so perpetually resting intents cannot starve the rest. P2-4 binds spend retirement to `created_at <= observed_at` of the snapshot, so a spend committed after the figure was read cannot be retired by an unrelated decrease. The P1-6 regression test now only guards the ledger invariant (failed admission leaves no decision, no reservation, and the pool is immediately usable again); the original "leaked transaction poisons the pool" claim is retracted, as the driver-level symptom could not be reproduced. |
| Third-phase review: three P1s | reviewer | this branch, off `263c5d3` | The third review returned three more P1s. Public history now orders tests before fixes so a third party can reproduce the red→green transition from `git log`. P2-5 captures `observed_at` *before* the venue read in `size_and_reserve`/`reverify_admission` and threads it through `record_snapshot_and_read_collateral`; the previous signature generated the timestamp inside the apply transaction, so any spend committed during the read window satisfied `created_at <= observed_at` and was incorrectly retired by a drop the read had nothing to do with. P2-6 drops the cooldown filter from `list_runnable_intents_by_phase`'s poll bucket -- every intent with an accepted GTD attempt is in `polls` regardless of cooldown, with the cooldown only sorting; previously a freshly-polled resting GTD re-entered the hot queue and re-issued its lookup through `walk_existing_attempt`, doubling the per-round query budget. P2-7 adds the supervision timer as a permanent `select!` arm in `complete_next` (independent of `has_idle_lane`) and calls `supervise()` directly when it fires; previously a WS drop while every lane was busy could not reach the gate until the next completion. The P2-5 test is a real read-window race (spend committed between read start and apply), not the 2099-future-date comparator case the previous P2-4 test used. |
| Fourth-phase review: two P1s | reviewer | this branch, off `9fdd631` | The fourth review returned two more P1s. Public history continues to show red→green. P1-1 removes `retire_unproven_with_decrease` from the snapshot path: a balance observation is not proof a specific spend caused the drop (the venue API gives one number and the simplest alternative explanation is an external transfer the engine never sees directly), so every observed decrease is now recorded as `unattributed_decrease_usdc` and the spend stays held until an explicit per-spend confirmation -- the venue's order receipt or a matching row in its trade history -- lands through `restore_reservation_and_finalize_recovered_fill`. The previously load-bearing `created_at <= observed_at` filter is removed; `record_snapshot_and_read_collateral`'s `observed_at` parameter is removed too. Two pre-existing tests are rewritten to assert the new model. P1-2 converts the open-fuse error in `supervise()` from a runner-fatal `?` propagation into a stop reason: the breaker is re-latched, `state.stop` is set, and the function returns `Ok(None)` so the outer loop's existing in-flight draining logic processes every dispatched task to its outcome before the runner returns (via `Self::finish`, which signals the fuse-driven stop as `Err(Persistent(FuseOpen))`). The pre-fix failure mode was an order past the admission gate losing its submit reply because the process exited before the receipt came back. |

## Waiting for an owner decision

| Item | Notes |
|---|---|
| Approve enabling multi-lane execution | Requires a re-review verdict on `codex/concurrent-execution` after the six P1 fixes. Before switching `lane_count`, the account must be drained of non-terminal intents, and the owner must accept the residual risk in `docs/CONCURRENT_EXECUTION.md`: unproven collateral spend stays held until the venue is *observed* to fall by that amount, so a venue that lags blocks admission rather than overcommitting. Note the same-market guard is now unconditional: two intents for one Leader in one market serialize even on different shards. That is correct, but it means distinct-market throughput is what `lane_count` buys. |
| Rollback plan for migration 0023 | The added funding tables are unknown to the older binary. Rolling back means deploying the previous binary *and* deciding what to do with `account_funds_state` / `unproven_collateral_spends`; switching the symlink alone is not a rollback. Until this is settled, the safe rollback target is this release running with `lane_count = 1`. |
| Proportional SELL following | `fix/proportional-sell`: SELL follows event shares × persisted size_ratio, capped by attributed lot and strict available balance. Maker-only applies to BUY; new and resumed SELL decisions use FAK. Awaiting review/release. |
| Run the share-capped FAK canary | Tool ships in `release/sell-canary`. Procedure in `docs/PHASE_0_5_CANARY_REPORT.md` (≤ 5 USDC, owner runs it from their own shell). |

## Follow-ups (not started)

| Item | Notes |
|---|---|
| Remaining code-review items (Medium/Low beyond M1, M2, M5) | Triaged once the full review report is available. |
| Re-measure `tick_wait` after `release/runner-drain` | Compare p90/p95 from the `timing:` lines with the baseline in `RELEASES.md` after 1–2 days. |
| Reliability batch test gaps | H2 replays crash-left state rather than real kill points; H3 has no end-to-end startup test; H4 is not a full command matrix. The concurrency work added crash-left and replay tests but still not a real process kill/restart. |
| Confirm the venue's balance-read lag in the field | Unproven collateral spend is released only when an observed decrease can be attributed to it. On a venue that never converges, admission blocks rather than overcommits -- the safe direction, but it means a live run should confirm the venue does reflect spend. No canary has been run for this branch; nothing has been deployed. |
| Leader 2/3/4 trade-by-trade review | After several days on the current settings: sizing vs 20 %, slippage vs the leader, fees, latency, sell following, P&L. |

## Recently closed

| Item | Release |
|---|---|
| Second-phase review: four P1s (read-sequence watermark, idle-lane timer, GTD poll rotation, spend attribution) | `codex/concurrent-execution`, this branch |
| Third-phase review: three P1s (observed_at race, GTD hot-queue leak, WS supervision in busy-all-lanes) | `codex/concurrent-execution`, this branch |
| Fourth-phase review: two P1s (per-spend confirmation for retirement, fuse-open bounded finalization) | `codex/concurrent-execution`, this branch |
| Runner drain: loop wiring untested | `codex/concurrent-execution` — the loop moved to `copytrading::runner` and `tests/concurrent_execution.rs` drives it, drain decision and lost wakeup included. |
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
