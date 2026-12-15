# Deployment preparation — Activity WS pool

Prepared 2026-10-25 (Asia/Shanghai). PR #27 merged at `0e7ac64ded5e4f67a37994309e80c7fad19ee004`.
The subsequent PLAN/preparation commit changes documentation only; deploy the
verified final main revision, recording that exact revision in RELEASES.

## Read-only preflight

The designated server still points to release `a877a79`. The trading service is
`inactive/dead`, MainPID 0. Database schema is 26 and SQLite quick_check returned
`ok`. There are no pending/in-progress intents, unfinished attempts, unresolved
recovery cases or account-fuse records. One historical partially-filled intent
is terminal; all order attempts are finalized or rejected. This local-ledger
check is not a venue-wide open-order or balance reconciliation.

The server is x86_64, with approximately 16 GiB free disk, 1.6 GiB total memory,
0.9 GiB available memory and 2 GiB unused swap at observation time. The Rust
launcher exists. Check toolchain/build concurrency and available space again before building. No release binary was built or transferred during preparation.

The inspected public service environment had no Activity connection-count
setting, no signal RPC list and no funding RPC list. Credential files were not
read. Final rollout must also check any service drop-ins/other environment
sources without exposing secrets. (The shared-funding ledger and its funding
RPC settings were retired on 2026-12-15; `venue_cash_cache` is the only
funding authority. See `@docs/OPERATIONS.md` — “Shared funding (retired 2026-12-15)”.)

## Candidate behavior and remaining activation prerequisites

- This WS PR itself adds no migration, but moving from the installed release to
  main adds migrations **0027–0033** (funding, strategies, replacement obligations,
  historical reconciliation and signal groups). Back up before any migrator runs.
- With no override, the new supervised Activity runtime opens three connections.
  A deployment may explicitly select 1–3 through
  `POLYCOPY_ACTIVITY_WS_CONNECTIONS`; do not alter financial policy for this.
- Pending execution is not implemented or enabled by this release.
- Shared funding was never enrolled on the schema-26 server and was retired on
  2026-12-15. No funding RPC provider, history bootstrap or adoption step is
  required; the optional `venue_cash_cache` block is the single funding
  authority. See `@docs/OPERATIONS.md` — “Shared funding (retired 2026-12-15)”.
- Additional Activity member confirmation needs independent HTTPS signal RPCs
  via `POLYCOPY_SIGNAL_RPC_URLS`. Without it, existing first-credit ingestion and
  WS redundancy can operate, but extra member rights stay unconfirmed.

## Planned installation, keeping trading stopped

1. Recheck stopped service, current release, ledger safety state and storage.
   Record the final main revision and confirm its CI is green.
2. Make a new integrity-checked, private schema-26 backup with the reviewed
   `deploy/backup-db.sh` before any migration. Existing backups are not a fresh
   rollback point. No new backup was made in this preparation step.
3. Build/verify the Linux release with bounded build resource usage. Verify the
   embedded commit and required executables, including `ingest_latency_report`,
   before switching the installed release.
   `deploy/remote-release.sh` combines remote build and the `current` symlink
   switch: it is an installation action, not a read-only preparation command.
4. Keep the trading service stopped. Do not follow the generic restart command
   until the startup conditions in `@docs/OPERATIONS.md` — “Deploy a release”
   are met. The engine and writable operator tools can apply migrations.
5. Validate the selected environment and any migration/activation using the corresponding operator workflow. Keep configuration changes (execution strategy, venue cash cache freshness) distinct from binary installation. Do not automatically change strategy,
   clear a gate or place a canary order.
6. Record installation in RELEASES only after it actually occurs. At startup, verify one engine process, migration status, 3 separate WS
   identities (or the configured count), reconnect isolation, group claims,
   queue/database gap counters and unchanged financial gates.

## Rollback boundary

Before migrations and with no subsequent data changes, the old release remains
available. After migrations, do not assume the old binary can run against the
new schema. Restore the verified pre-migration database only when no subsequent
financial activity or ledger changes would be lost; otherwise use reviewed
recovery that preserves all later obligations. Never overwrite later fills to
make an old executable start. See [`@docs/OPERATIONS.md` · Operations](OPERATIONS.md#operations).
