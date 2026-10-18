# Production releases

Newest first. Times are Asia/Shanghai (CST).

**Deploy steps**, run by the owner:
1. `deploy/remote-release.sh <commit>` builds on the server and switches `current`.
2. Then `systemctl restart polycopy-engine-persistent`.
3. If the notifier changed: `deploy/install-notify-unit.sh`, then restart `polycopy-engine-notify`.

**Releases with a migration:** take a backup first with `deploy/backup-db.sh <label>`. The engine applies the migration when it starts; the panel and the notifier open the database read-only and never migrate.

Each release commit is tagged locally as `prod-YYYYMMDD-<short-hash>`.

## 0ecd736 — 2026-10-18 18:37 (`main`, PR #2)

- **Owner-authorized merge and deployment:** deployed merged commit `0ecd7368bc9b75729cab4f0606c1e6df10f8cae4`. PR and merged-main CI passed every job; the reviewed code passed 666 locked all-features tests, all-target Clippy with warnings denied, and independent dual review.
- **Dual feeds:** fresh Activity REST signals can execute through the canonical WS ledger and planner, with per-alias polling, durable completion cursors, queue-based planning, replay protection and preserved decision deadlines. Either healthy feed can admit work; financial fuses remain independent. Protocol and limitations: `docs/DUAL_ACTIVITY_EXECUTION.md`.
- **Migration:** **0026**, applied by the new `persistent_control reconfigure` while the engine was stopped. Existing migration checksums 0001–0025 matched before cutover. Migration did not enqueue historical audit rows.
- **Backup:** paused submissions and let the old engine exit, then stopped the unit and took the integrity-checked schema-25 backup `/var/lib/polycopy-engine/backups/polycopy-20261018T103655Z-pre-0026-0ecd736.sqlite`. Previous config and public environment are archived root-only under `/var/lib/polycopy-engine/backups/deploy-dual-feed-20261018T103702Z`.
- **Configuration:** owner-approved `runtime.backfill_every_seconds` changed from **600 to 2 seconds per enabled alias**. Unified JSON, public environment and database agree. Account and leader policy, budgets, sizing, order forms and the persisted single-lane schedule are unchanged. Before restart, all 22 other existing tables matched the stopped-engine backup exactly.
- **Cutover:** remote optimized build completed in 9 min 41 s; all required binaries and the embedded release commit were verified. Only the deployment pause was cleared. New engine started at **18:37:35 CST**.
- **Verification:** executable path matches the release; exactly one engine process, active/running and zero automatic restarts. WS connected; both enabled aliases completed REST polls and their durable cursors advanced at the configured cadence. Integrity OK, schema 26, queue drained, no open cases, uncertain attempts, fuse rows or DB-busy events. Notifier and book sampler remained active without restart. No fresh post-deploy order or fill was observed during the startup checks, so live execution latency and real-fill behavior remain unproven.
- **Rollback:** preserve the previous release and schema-25/config backups. This release adds a migration; switching the symlink alone is not a rollback. Any restore must account for post-deploy activity before replacing live state.

## 3401090 — 2026-10-18 05:33 (`main`, PR #1)

- **Owner-authorized deployment:** deployed merged commit `340109077a6620a9263c80b346f53241af3adf24` after its complete CI gate passed. The local locked all-features test suite passed 646 tests; all-target Clippy with warnings denied passed.
- **Execution:** deploys the extracted lane dispatcher, token/market serialization, transactional funding admission and GTD polling changes. The persisted shard algorithm/version and `lane_count = 1` are unchanged; this deployment does not enable multiple lanes.
- **Funding:** uses venue balance/allowance minus other active BUY reservations. Permanent shadow-spend deductions and the retirement worker are removed; venue settlement visibility remains a documented limitation.
- **Migration:** **0023–0025**, applied successfully at startup. Existing migrations 0001–0022 matched their recorded checksums before deployment.
- **Backup:** engine stopped before `pre-0023-0025-3401090`; integrity-checked schema-22 backup: `/var/lib/polycopy-engine/backups/polycopy-20261017T213342Z-pre-0023-0025-3401090.sqlite`.
- **Cutover:** paused new submissions with the old control binary, verified no uncertain/submitting attempts, stopped the engine, backed up, cleared the deployment pause and started the new binary at 05:33:55 CST. Remote release build took 9 min 26 s; all required binaries and the embedded commit were verified.
- **Verification:** running executable matches the deployed release; service active/running with no automatic restarts; WS connected; no open reconciliation cases, uncertain submissions or fuse rows; database integrity OK. Trading config and public environment file hashes are unchanged. Startup health does not establish a new live fill or production latency improvement.
- **Sidecars:** notifier and book sampler unchanged; neither required reinstallation or restart.
- **Rollback:** this release adds migrations; switching the symlink alone is not a rollback. Preserve the schema-22 backup and previous release, and reconcile any post-deploy activity before restoring older state.

## 854e5f0 — 2026-10-10 23:36 (`release/runner-drain`)

- **Runner drains queued hot work:** after a round that executed a hot intent, the runner starts the next round at once if other work is queued and the executed intent has left the queue.
  - Execution stays strictly serial, one intent per round.
  - Every round still re-checks the fuse and the WS gate, and reads collateral fresh.
  - Back-to-back rounds are capped at 20.
  - Accepted-GTD polls keep a one-per-tick cadence while the queue drains.
  - Baseline before this release: `tick_wait` p90 1111 ms, p95 2129 ms, max 4271 ms (7 days, 175 BUY intents).
- **Docs:** `docs/OPERATIONS.md` lists the owner's production commands.
- **Migration:** none.

## 5b15319 — 2026-10-10 17:48 (`release/reliability`)

- **Reliability batch (review H1–H4, M1, M2, M5):**
  - the decision deadline is re-checked with a fresh clock just before every submit marker;
  - a crash-left `submitting` attempt is recoverable through `persistent_control reconcile-uncertain`, query-first and never resubmitted;
  - startup refuses when the credential's signer, funder or signature type differ from the DB account;
  - `persistent_control` takes the engine lock before migrating, and `status` and `dump-trades` open read-only;
  - `pause` and `resume` work without migrating.
- **GTD zero fill:** a venue-confirmed cancelled or expired GTD with zero matched releases its budget reservation at once. A filled-class status with zero matched opens an `unknown_submission` case instead.
- **SELL sizing:** subtracts only in-flight SELL reservations.
- **Operational change:** `persistent_control status` no longer migrates. Every command other than `status`, `dump-trades`, `pause` and `resume` needs the engine stopped.
- **Migration:** none.
- **Deploy note:** the first restart's ssh was dropped before it ran, so it was repeated.

## 81a19b8 — 2026-10-10 17:10 (`release/sell-canary`)

- **Sells on the market tick:** sells are priced on the market tick through the same bounded resolver as ratio buys. A sub-cent sell is no longer lifted above the bids once the leader's `min_price` is 0.001.
- **Canary:** `canary_probe` gains `POLYCOPY_CANARY_BUY_FORM=usdc|shares` (share-capped FAK experiment). Worst-case spend is hard-capped at 5 USDC, and the duplicate submission is refused for the shares form.
- **CI:** the credential-policy step names the book sampler as the one credential-free unit.
- **Migration:** none.
- **Deploy note:** the ssh session dropped mid-build. The detached `cargo build` still finished. The binaries were verified (all ten required, plus the embedded commit), and `current` was switched by hand with the script's own `ln`/`mv`.

## d2a1e60 — 2026-10-10 05:00 (`release/market-tick`)

- **Ratio FAK buys on the market tick:** prices follow the venue's market tick (0.001 on `btc-updown-5m`), not whole cents. Only the USDC budget is cent-rounded, and the order always uses the USDC-budget form.
- **Price band floor:** `min_price` may go down to 0.001.
- **Fallback GTD:** shrinks its shares to fit the original FAK budget (for example, a capped 84 @ 0.63 rests 15.87 sh).
- **Cold tick cache:** a lookup bounded to 500 ms before rejecting.
- **Migration:** none.

## 0ce6279 — 2026-10-10 03:59 (`release/per-order-cap`)

- **Per-order cap:** the hidden 10 USDC code constant is removed. `runtime.max_order_notional_usdc` is the only per-order limit, bounded by the account rolling budget. The panel warns when any per-order cap more than doubles in one edit.
- **Docs:** current-state `AGENTS.md`, `RELEASES.md`, `docs/STATUS.md`.
- **CI:** the isolated systemd unit check passes again (placeholders for `book_sampler` and `python3`, host target units copied into the isolated root).
- **Migration:** none.

## 23211e6 — 2026-10-09 12:55 (`release/fak-ratio-fees`)

- **Ratio FAK sizing:** the budget is computed at the leader's price, not at leader + tolerance. At penny prices this stops 2–4× over-sizing.
- **Taker fees:** reserved before submit at the worst case; reservations are finalised at actual principal + fee.
- **Caps:** per-order caps bound the principal only (owner option B). The collateral check and the rolling budgets include fees.
- **Recovery:**
  - operator recovery of a FAK BUY uses the real USDC principal;
  - query-first recovery of a FAK BUY without a known principal opens a case.
- **Notify:** Chinese text for the taker-fee rejection.
- **Migration:** **0022** `taker_fee_reservations` (nullable columns on `copy_intents`), with a backup beforehand (`pre-0022`).

## 9e6e4a1 — 2026-10-08 15:24 (`release/fak-fallback-retry`)

- **FAK-first fallback GTD:** priced from the live book (`min(leader, best_ask − tick)`). A crossed fallback is retried as a GTD, never as a second FAK (intent 1283).
- **Backup script:** `deploy/backup-db.sh` uses Python's sqlite3 backup and fails loudly.
- **Notify:** Chinese text for the fallback rejection reasons.
- **Migration:** none.

## c253e2a — 2026-10-08 ~01:45 (`release/maker-price-floor`)

- **Maker price floor:** per-leader `maker_floor_below_leader` / `maker_floor_mode` (shadow or enforce), for maker-only leaders.
- **Panel and notify:** the panel shows the floor and requires an explicit mode; Feishu shows the floor rejection in Chinese.
- **Migration:** **0021** `maker_price_floor`. It was applied by `persistent_control status` before the panel was opened; the panel cannot migrate.

**Config after deploy:**
- 01:58: leader 2 ratio 0.2, floor 0.015 `enforce`.
- 02:02: owner pause fuse cleared, trading resumed.
- 02:19: leader 3 enabled.
- 02:28: leader 4 added (ratio 0.2, FAK-first, sells followed).
- 11:50: leader 4 rolling budget 100 / 10 min.
- 12:25: leader 4 signal age and decision window 5 s.

## 43acbf4 — 2026-10-07 ~03:55 (`release/gtd-recovery-723`)

- **GTD recovered fills:** require expiry + 30 min before recovery may finalise.
- **New command:** `persistent_control reconcile-gtd-chain-historical-fill`, which repairs a wrong historical no-fill from two-RPC chain evidence. It was used once, for intent 723 / attempt 537 (case 12).
- **Partial fills:** a finalised partial fill no longer holds collateral headroom.
- **Migration:** none.

## d75cd44 — 2026-10-02 (`release/order-latency-2`)

- **Latency round 2:** cached maker markets, book read overlapped with sizing, immediate crossing retry.

## da69e1d — 2026-10-01 21:29 (`release/order-latency`)

- **Latency round 1:** wake-up on ingest, hot path first, one balance snapshot, warmed metadata.

## ac74276 — 2026-09-30 (`release/ratio-fak`)

- **Ratio sizing on the FAK path.**

## 101d6cb — 2026-09-30 (`release/account-budget-notify`)

- **Budget exhaustion:** an exhausted account budget skips signals instead of halting the engine.
- **Ops panel and notifier:** the panel budget line and the Feishu notifier.

## Book sampler: c0cd23d — 2026-09-26 22:43

- **Separate unit:** `polycopy-engine-book-sampler` still runs from this release directory. Keep it when pruning old releases.
- **Migration:** **0020** `intent_book_snapshots`.
