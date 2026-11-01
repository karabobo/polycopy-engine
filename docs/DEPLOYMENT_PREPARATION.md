# Deployment preparation — Activity WS pool

Prepared 2026-10-25 (Asia/Shanghai). This is a preparation record, not a deployment
or trading-resume record. PR #27 merged at `0e7ac64ded5e4f67a37994309e80c7fad19ee004`.
The subsequent PLAN/preparation commit changes documentation only; deploy the
verified final main revision, recording that exact revision when authorized.

## Read-only preflight

The designated server still points to release `a877a79`. The trading service is
`inactive/dead`, MainPID 0. Database schema is 26 and SQLite quick_check returned
`ok`. There are no pending/in-progress intents, unfinished attempts, unresolved
recovery cases or account-fuse records. One historical partially-filled intent
is terminal; all order attempts are finalized or rejected. This local-ledger
check is not a venue-wide open-order or balance reconciliation.

The server is x86_64, with approximately 16 GiB free disk, 1.6 GiB total memory,
0.9 GiB available memory and 2 GiB unused swap at observation time. The Rust
launcher exists. These are snapshots, not a guarantee that an unconstrained
release build will fit; check toolchain/build concurrency and space again before
building. No release binary was built or transferred during preparation.

The inspected public service environment has no Activity connection-count
setting, no signal RPC list and no funding RPC list. Credential files were not
read. Final rollout must also check any service drop-ins/other environment
sources without exposing secrets.

## Candidate behavior and remaining activation prerequisites

- This WS PR itself adds no migration, but moving from the installed release to
  main adds migrations **0027–0033** (funding, strategies, replacement obligations,
  historical reconciliation and signal groups). Back up before any migrator runs.
- With no override, the new supervised Activity runtime opens three connections.
  A deployment may explicitly select 1–3 through
  `POLYCOPY_ACTIVITY_WS_CONNECTIONS`; do not alter financial policy for this.
- Pending execution is not implemented or enabled by this release.
- Shared funding has not been enrolled on the schema-26 server. Installing the
  release does not activate it. Its separate activation needs correct account/
  collateral/history binding, independent configured funding RPC providers,
  complete-history dry-run evidence and explicitly authorized adoption. Do not
  skip history or release obligations to pass reconciliation.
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
   embedded commit and required executables, including `funding_control` and
   `ingest_latency_report`, before switching the installed release.
   `deploy/remote-release.sh` combines remote build and the `current` symlink
   switch: it is an installation action, not a read-only preparation command.
4. Keep the trading service stopped. Do not follow the generic restart command
   until resuming trading is separately authorized. Installing files alone does
   not migrate the database; starting the engine or running a writable operator
   tool can migrate it and must stay within its authorization.
5. Validate the selected environment and any migration/activation on the proper
   authorized path. Keep funding enrollment/adoption and strategy changes
   distinct from binary installation. Do not automatically change strategy,
   clear a gate or place a canary order.
6. Record installation in RELEASES only after it actually occurs. For a later
   authorized start, verify one engine process, migration status, 3 separate WS
   identities (or the configured count), reconnect isolation, group claims,
   queue/database gap counters and unchanged financial gates. A healthy socket
   alone is not proof of correct live execution.

## Rollback boundary

Before migrations and with no subsequent data changes, the old release remains
available. After migrations, do not assume the old binary can run against the
new schema. Restore the verified pre-migration database only when no subsequent
financial activity or ledger changes would be lost; otherwise use reviewed
recovery that preserves all later obligations. Never overwrite later fills to
make an old executable start. See [`@docs/OPERATIONS.md` · Operations](OPERATIONS.md#operations).
