# Production releases

Newest first. Times are Asia/Shanghai (CST).

**Deploy steps**, performed within the authorization defined in [`@AGENTS.md` · polycopy-engine：代理工作指南](AGENTS.md#polycopy-engine代理工作指南):
1. `deploy/remote-release.sh <commit>` builds on the server and switches `current`.
2. If startup is authorized and recovery gates are clear, run `systemctl restart polycopy-engine-persistent`; otherwise preserve the stopped/paused state.
3. If the notifier changed: `deploy/install-notify-unit.sh`, then restart `polycopy-engine-notify`.

**Releases with a migration:** take a backup first with `deploy/backup-db.sh <label>`. The engine applies migrations at startup; `copy_config_apply` also migrates before configuration writes. The panel display connection and notifier are read-only and do not migrate.

Each release commit is tagged locally as `prod-YYYYMMDD-<short-hash>`.

## 9d39bc7 — 2026-10-31 03:53 CST (paused cache warmup verified; trading not resumed)

- Owner authorized PR/CI/merge and controlled deployment while retaining the
  paused fuse. PR #35 merged as `9d39bc759d9631cabc4accfcf7ab4b1cbef47f83`;
  all CI gates passed, including the real child-process startup test on Linux.
  Local validation: 935 tests, strict Clippy and release compilation passed.
- Built the exact merge commit locally for Linux x86_64/glibc 2.35. Uploaded
  13 binaries and retained COMMIT/SHA256SUMS; all remote checksums and safe
  lock_probe execution passed. Release copy_persistent contains no debug-host
  override string. No server compilation or new migration.
- Pre-deploy backup: `polycopy-20261030T194614Z-pre-fund10-paused-startup.sqlite`,
  schema 38, integrity ok. Cache configuration remains enabled, refresh 2s,
  maximum age 10s. No strategy, leader, runtime-limit or fuse changes.
- Atomically switched current and started persistent. Executable resolves to
  this release, service active, same PID throughout checks, zero restarts.
  Startup logs explicitly confirm cache warmup while ingestion/execution wait
  for explicit resume.
- Four samples from 03:52:24 through 03:52:54 CST: applied snapshot sequence
  advanced 10 -> 15 -> 19 -> 24. Observed snapshot ages 352–1646 ms; balance and
  allowance present, process session present, last failure empty. Fuse stayed
  paused, intent/attempt counters unchanged, no pending spends or open cases.
  Financial/config tables compared against backup with no row differences;
  SQLite quick_check passed.
- Notifier and book sampler remain stopped. No trading resume, PERF-03
  activation or measured BUY latency benefit. Cache is operational in paused
  warmup; the next separately authorized step is trading resume and observation.

## 834ae93 — 2026-10-31 03:25 CST (FUND-10 staged; trading remains paused)

- Owner approved controlled deployment/cache validation without trading resume.
  Built reviewed main `834ae93a202c685f4db9bc213914f730c996cf2c` locally with
  locked all-feature Linux x86_64/glibc 2.35 settings; no server compilation.
- Uploaded all 13 binaries with retained COMMIT/SHA256SUMS; server checksums and
  the no-argument lock_probe execution passed. Atomically switched current.
- Pre-migration backup: `polycopy-20261030T192232Z-pre-fund10-0038.sqlite`,
  schema 33, integrity ok. Rehearsed config apply on an isolated copy first:
  no differences in original table columns. Applied additive migrations
  0034–0038 and enabled venue cash cache (2s refresh, 10s maximum age) using
  copy_config_apply with the engine lock. Original leaders, policies, runtime
  limits and fuse retained. No shared-funding enrollment or RPC activation.
- **Startup validation blocked:** the existing `ensure_fuse_clear` call in
  copy_persistent precedes cache worker initialization. Starting with the
  operator fuse paused exits before creating any cache state. The worker-level
  paused-fuse test does not validate this startup path. No fuse was cleared.
- Persistent service remains stopped; notifier and book sampler were not
  started. Cache is configured but not initialized, healthy or operational.
  No trading was resumed and no latency benefit was measured. Next work is a
  separately reviewed startup path that permits cache warmup while admission
  remains paused, not removal of the financial safety gate.
- Local protected preparation files and apply logs remain in the server's
  `fund10-preflight-20261031` directory under the ledger directory. No credentials
  or order artifacts were added to Git. Do not restore the old schema backup
  over subsequent trading; no database rollback was performed here.

## e47e223 — 2026-10-26 14:13 (`main` through PR #28; trading resumed)

- **Authorization and source:** owner explicitly authorized deployment and
  trading resume. Deployed reviewed main
  `e47e2234fb94b76c8433474e877dc0d0dea48e4d`; its CI passed before deployment.
  PR #28 validation included 812 all-feature Rust tests, strict Clippy and the
  standalone ingest check. This operation changed no application code.
- **Installed scope:** shared-funding support and operator tools, FAK fallback
  pricing, optional direct post-only replacement, durable signal-group claims,
  three independent Activity WS connections, immediate runner wakeups and wait
  diagnostics. Installation does not activate every optional path: the account
  remains unenrolled in shared funding, its strategy override remains NULL, and
  existing per-leader strategy/risk settings and venue-balance reads remain in
  use. Signal and funding RPC settings remain unset; extra signal-group members
  stay unconfirmed and pending execution is not enabled.
- **Build/install:** the reviewed remote-release script built the exact commit
  with locked all-feature release settings in 14m 07s. Required Linux ELF
  binaries, source/build provenance and the canary binary's embedded commit were
  checked; the canary was not run. Both `current` and the live engine executable
  resolve to the exact release directory. Local tag: `prod-20261026-e47e223`.
- **Backup and migration:** before starting, the stopped database passed integrity
  checks and had no unfinished attempts, pending/in-progress intents, open cases
  or fuse. A consistent mode-0600 backup remains at
  `/var/lib/polycopy-engine/backups/polycopy-20261026T055733Z-pre-main-e47e223.sqlite`;
  configuration/unit backups are in the root-only
  `/var/lib/polycopy-engine/backups/pre-main-e47e223-config` directory.
  Startup applied additive migrations 0027–0033, upgrading schema 26 to 33;
  migration failures remain zero and the live database quick check returned OK.
- **Resume and observation:** service started at 14:13:30 CST. Through 14:20 CST,
  one engine process, zero automatic restarts, no open reconciliation cases or
  fuse, no duplicate event intents or group claims, and no queue drops or
  aggregate WS gaps were observed. One WS connection hit its no-data deadline
  and reconnected while the other two stayed connected. REST received three
  HTTP 429 responses, then recovered: both enabled leader cursors reached
  14:20:55 CST. These upstream interruptions remain observation findings rather
  than a claim of uninterrupted per-connection delivery.
- **Preserved configuration:** public environment, trading configuration and
  service-unit checksums match the backups. Original account, leader policy and
  schedule fields match the database backup; persisted lane count remains 3.
  Notifier and sampler remained running without a restart. No financial gate
  was cleared, no manual/canary order was placed and no old obligation was
  skipped.
- **Evidence boundary and rollback:** 81 historical catch-up intents were
  rejected for exceeding signal-age policy without new order attempts. No new
  live fill or execution timing sample was observed during this window, so
  live-fill correctness and latency gains are not newly demonstrated. The old
  release is retained; an old-binary rollback after these migrations requires
  the documented database recovery procedure, preserving any post-backup
  financial activity rather than blindly restoring the old snapshot.

## a877a79 — 2026-10-24 11:55 (`main`, PR #13)

- **Authorization and baseline:** owner authorized deployment after PR #13
  merged. Live checks found the previous `a2e908b` engine already running with
  admission allowed; the earlier paused-installation record was historical.
- **Change:** application-layer account identity verification now consumes the
  authenticated venue identity; the venue no longer depends on the application
  ledger. Signed-envelope imports use the venue contract. Call order, signature
  mapping, order forms, financial accounting and runtime configuration are
  unchanged. No added hot-path network call or vendor semantic change.
- **Build/install:** native Linux all-features locked release build completed
  in 9m 45s. Required ELF binaries and the embedded release commit were verified.
  `current` and the running engine executable both resolve to `a877a79`.
  Local release tag: `prod-20261024-a877a79`.
- **Cutover:** no nonterminal intents, unfinished attempts, open cases or fuse
  existed before stopping the old engine or during the stopped-state recheck.
  The new engine started at 11:55:48 CST. No fuse was cleared or manually created,
  no recovery record was rewritten, and no test/canary order was submitted.
- **Verification:** 672 local Rust tests, all-target Clippy, independent dual
  review and pre/post-merge CI passed before deployment. The new process passed
  startup identity binding, connected WS and advanced both REST cursors. One
  engine process, no automatic restart, no open cases or queue backlog were
  observed. This validates startup and feed progress, not new live-fill behavior.
- **Preserved state:** trading-config and public-environment checksums match;
  lane count remains 3 and schema remains 26. Notifier script checksum and
  notifier/sampler processes are unchanged. Previous release is retained.
- **Migration/backup:** no migration. Two consistent, integrity-checked mode-0600
  backups labeled `pre-architecture-a877a79` and `pre-architecture-cutover` remain
  in the private backup directory on the host.

## a2e908b — 2026-10-20 15:52 (trading remains paused)

- **Source:** PR #8 merged the reviewed unresolved-outcome guard and previously
  approved operations tooling. Every PR CI job and the post-merge main CI
  passed. The archived main commit has the same source tree as the reviewed
  and tested feature head; test/fix history was preserved.
- **Fix:** reject unsupported outcome indices at the shared WS/REST boundary
  before durable event/queue writes. Valid canonical keys, price precision,
  sizing, policy and order forms are unchanged. No new runtime network call.
- **Build/install:** native Linux all-features locked release build completed
  in 10m 09s; ten required ELF binaries were verified before atomically switching
  `current`. The compiled guard and embedded commit were checked. Local release
  tag: `prod-20261020-a2e908b`.
- **Pause preserved:** deployment was explicitly authorized, resuming was not.
  The engine service was not started or restarted, and its existing pause
  reason was retained. The newly installed read-only `persistent_control status`
  confirmed it is paused. No live submission or canary was attempted.
- **State checks:** fingerprints of every database table matched before/after
  installation. The trading-configuration and notifier-script checksums also
  matched; notifier and sampler kept their existing processes. No unfinished
  attempts, queue backlog or open cases. Persisted lane count stays 3.
- **Verification boundary:** local 670 Rust tests, 43 Python tests, all-target
  Clippy, dual independent review and Linux CI passed. This is verified paused
  installation, not evidence of post-deploy live fills. Existing duplicate fills
  and holdings are unchanged; legitimate-index conflicts remain outside this
  specific sentinel fix.
- **Migration/backup:** no migration, schema remains 26. Consistent,
  integrity-checked mode-0600 backup labeled `pre-outcome-guard-release` retained.

## Operations only: duplicate-signal pause — 2026-10-20 15:23

- **Owner action:** explicitly requested pausing and repairing duplicate WS/REST
  signals. `persistent_control pause` closed admission and the runner exited
  with the expected fuse status 21. No unfinished attempts or open cases
  remained; the fuse is retained and trading stays paused.
- **Cause:** outcome index 999 on some REST observations split the canonical
  identity from the same fill's valid WS index. Source code now rejects
  unresolved/unsupported indices before any event/queue write. The red-first
  regression demonstrated the additional submit on the old code and no extra
  submit with the guard. Local verification: 670 Rust tests, 43 Python tests,
  all-target Clippy, and two independent reviews pass.
- **At the pause:** the installed binary was still `10fc66e`; the repair had not
  yet been installed, pushed or merged. No automatic resume is authorized. Persisted
  lane count remains 3; no policy, reservation, receipt or lot was rewritten,
  and no corrective sale was submitted.
- **Backup:** a consistent, integrity-checked mode-0600 schema-26 snapshot
  labeled `duplicate-signal-paused` is retained on the production host.

## Configuration only: three lanes — 2026-10-20 14:57

- **Authorization:** the owner explicitly approved production database/service
  operations for this switch and requested three lanes. The existing `10fc66e`
  binary was not replaced; this is one engine with three internal lanes, not
  three processes. Shard algorithm/version remain `hash_mod_lane_count` / 1.
- **Change:** persisted `execution_schedule.lane_count` 1 → 3. Shares, pricing,
  policy/budgets and the trading-configuration file were unchanged. No schema
  migration. Notifier and sampler processes were not restarted.
- **Procedure:** made a consistent pre-pause backup, administratively paused
  admission, waited for runner exit, stopped the service, and rechecked that
  all intents/attempts were terminal with no queue or open cases. Only that
  operation's administrative pause was resumed. The reviewed offline operator
  took the engine lock, created an integrity-checked mode-0600 backup, then
  updated the schedule in one transaction. Fingerprints of every other table
  were identical before restart; neither lots nor financial history changed.
- **Verification:** engine restarted at 14:57:38 CST, active/running with one
  process and no automatic restart. Binary and trading-config checksums matched
  their pre-switch values. WS connected, both REST cursors advanced, and there
  were no new open cases, fuse or queue backlog. The initial window had no new
  order, so this proves activation/startup, not measured live three-lane overlap
  or a latency gain.
- **Local gate:** 16 offline operator tests (including live-lock/symlink-lock
  rejection, unresolved work, WAL-backed financial-table preservation, failed
  backup publication, rollback and replay), 27 notifier tests, all 668 locked
  all-features Rust tests and all-target Clippy pass. Two independent reviewers
  approved the corrected operator. No new dependency, vendor or execution-path
  code change.
- **Recovery:** backups labeled `pre-three-lanes` and `pre-three-lanes-locked`
  retained on the host. To return to one lane, drain again and use the operator
  with expected count 3 and target 1; never restore a backup over later trades.

## Notifier only: 405c532 — 2026-10-19 02:02 (`codex/notify-execution-reasons`)

- **REST participation:** cards use durable queue/intent evidence instead of treating every REST event as audit-only. Currently record-only observations can still be summarized; participating signals stay individual. This does not promise execution or infer expiry from missing work.
- **Copy refusal details:** distinguish leader/account rolling limits, single-order principal caps, collateral shortages, market minimum shares/value, same-direction duplicates and stale signals. Recorded limit amounts show required, remaining and shortfall; individual account-budget refusals are no longer intentionally suppressed. Existing global sending cap remains.
- **Context:** outcome cards include market, direction, WS/REST provenance and market links. Safe REST Activity Debug parsing and field-level fallback preserve metadata when WS fields are missing. Unknown reasons and unavailable amounts are not guessed.
- **Verification:** 27 Python tests, 668 locked all-features Rust tests, all-target Clippy, dual independent final review and PR #6 CI pass. Local final Rust verification bypassed the system proxy for loopback mock servers. Read-only production previews recovered market metadata for 50 recent events and 15 outcomes; no test messages were sent.
- **Deployment:** only the notifier script and its identical unit were installed, then `polycopy-engine-notify` was restarted. Script checksums match. Existing notification cursor was retained. The trading engine remains on `10fc66e`, with the same process and configuration; no database migration. Previous notifier script retained as `notify.py.before-405c532`. Component tag: `prod-notify-20261019-405c532`.

## 10fc66e — 2026-10-18 23:42 (`codex/gtd-pool-progress`)

- **GTD database progress:** bounded poll workers run independently of scheduler database waits. An abort-on-drop guard cancels pending poll workers when the scheduler exits. Replaces deployed `0ecd736`; the source tree matches merge `acf6edb` (PR #4).
- **Verification:** 668 locked all-features tests, all-target Clippy with warnings denied, independent dual review and PR CI passed. Native Linux release build completed in 9m 38s; the running executable resolves to this release.
- **Recovery before resuming:** the initial restart encountered an expired GTD whose live order endpoint returned 404. Complete unfiltered authenticated history identified confirmed maker fills for all four crash-left GTDs. Existing operator commands accounted each exact order, finalized its attempt and closed its case; no order was resubmitted. All four intents are completed, with no open cases or uncertain submissions before the fuse was resumed and the engine restarted at 23:42.
- **Backup:** consistent, integrity-checked `pre-gtd-pool-fix` backup before deployment and recovery.
- **Migration:** none; existing schema version 26 retained. Trading configuration checksum and lane count (1) unchanged. Notifier and book sampler were not restarted.

## 854e5f0 — 2026-10-10 23:36 (`release/runner-drain`)

- **Runner drains queued hot work:** after a round that executed a hot intent, the runner starts the next round at once if other work is queued and the executed intent has left the queue.
  - Execution stays strictly serial, one intent per round.
  - Every round still re-checks the fuse and the WS gate, and reads collateral fresh.
  - Back-to-back rounds are capped at 20.
  - Accepted-GTD polls keep a one-per-tick cadence while the queue drains.
  - Baseline before this release: `tick_wait` p90 1111 ms, p95 2129 ms, max 4271 ms (7 days, 175 BUY intents).
- **Docs:** `@docs/OPERATIONS.md` — “Operations” lists the owner's production commands.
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
- **Docs:** current-state `AGENTS.md`, `RELEASES.md`, `docs/STATUS.md` (historical path; current work is in [`@PLAN.md` · Current work](PLAN.md#current-work)).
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
