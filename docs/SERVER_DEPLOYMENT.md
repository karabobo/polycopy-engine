# Server deployment

## Purpose and scope

Production execution runs on the designated execution server. Local development
uses offline tests; read-only diagnosis and production operations follow
[`@AGENTS.md` · 安全与操作权限（Security / Permissions）](../AGENTS.md#安全与操作权限security--permissions). Persistent execution starts according to its
explicit runtime configuration and the authorized operation; Phase 0.5 and GHOST
are optional diagnostics, not startup prerequisites.

The repository contains a bounded copy-execution binary, including a real
`submit_exact_envelope` adapter. It refuses to write unless its runtime
configuration is present, and the systemd unit is static. Do not create an
automatic timer for copy execution.

## Layout and ownership

Production paths on the execution server's local block storage:

```text
/opt/polycopy-engine/
  releases/<immutable-git-commit>/   source archive and verified binaries
  current -> releases/<commit>       atomically selected release
/etc/polycopy-engine/                root-only configuration; never in Git
/var/lib/polycopy-engine/             future SQLite database and lock file
/var/log/polycopy-engine/             future non-secret operational logs
```

The database must never be stored on NFS, SMB, a shared folder, or another
host. Only one copy-engine process may use it; the database-side `EngineLock`
is an additional guard, not a substitute for one systemd owner.

Runtime services run as the fixed unprivileged `polycopy-engine` system
account. Only `/var/lib/polycopy-engine` and `/var/log/polycopy-engine` are
owned by that account. `/etc/polycopy-engine` and its credential sources stay
`root:root` mode `0700`/`0600`: PID 1 reads them and supplies a per-service
private credential through `LoadCredential`, so the runtime process never
needs read access to the source secrets.

## Release procedure

The execution server needs an isolated Rust stable toolchain once, before its
first source build. On Ubuntu 24.04, the distribution owns `/usr/bin/rustup`
and its proxy launchers; the script verifies that the resolved Cargo binary is
under the project-owned toolchain and keeps its build cache there rather than
under root's home directory. It also forces Cargo and every build script to use
that same resolved `rustc`, rather than an unrelated compiler that may appear
earlier in root's `PATH`:

```sh
deploy/bootstrap-rust-toolchain.sh
```

It installs no service and does not receive source code, credentials, database
files, or runtime data. The toolchain setup is separate from a release so a
failed compiler download cannot change `current`.

From a clean local Git worktree, set the SSH host alias only in the invoking
shell and run:

```sh
deploy/remote-release.sh
```

The release script refuses a dirty worktree, exports exactly one committed
source tree with `git archive`, creates a new immutable remote directory, and
builds all features remotely. It never copies `.git`, credentials, databases,
runtime evidence, or artifacts. It does not start, restart, enable, or install
a service. A failed build remains non-current for diagnosis; do not delete it
until the cause has been recorded.

The `current` symlink is changed only after the remote build succeeds. It does
not start, restart, enable, or reload a unit, so changing it cannot send an
order.

## Read-only GHOST unit

After one remote release has built successfully, install the intentionally
disabled unit:

```sh
deploy/install-ghost-unit.sh
```

This only installs `polycopy-engine-ghost.service`, reloads systemd metadata,
and creates root-only empty configuration/state directories. It refuses to
overwrite a pre-existing unit. It never creates a configuration or credential
file and never starts or enables the unit.

Before a manual GHOST run, create the following two files on the server within
the authorized configuration task, each with root-only mode `0600`. Do not paste any private key, L2
secret, passphrase, signed order, or full wallet address into chat, Git, shell
history, or deployment logs.

`/etc/polycopy-engine/ghost-public.env` contains only non-secret runtime
settings: signature type, optional funder address, timestamp, collateral, and
expected token balances. It is loaded with `EnvironmentFile`.

`/etc/polycopy-engine/credentials/ghost-secrets.env` contains only the signing
key plus an optional complete set of existing L2 fields. It is supplied via
systemd `LoadCredential`, so the process reads the service-private credential
file through `CREDENTIALS_DIRECTORY`; none of its values become systemd
environment variables. The GHOST process rejects snapshot or other runtime
values in this credential file. Leaving the three L2 values out keeps the
derive-only existing-credential path.

Run GHOST manually only after the snapshot is ready:

```sh
systemctl start polycopy-engine-ghost.service
systemctl status --no-pager polycopy-engine-ghost.service
journalctl -u polycopy-engine-ghost.service --since '-10 min' --no-pager
```

The unit has no `[Install]` section and therefore its systemd state is
`static`, not enabled. A passing GHOST check is evidence only of a matching
read-only snapshot; it never authorizes trading.

## Disabled execution and GHOST operations

After a release, `deploy/install-production-units.sh` may install the static
copy unit and the disabled GHOST timer. It refuses to replace an existing unit,
never creates either configuration file, never creates credentials, and never
starts or enables anything. See
[`@docs/LIVE_PROGRESSION_RUNBOOK.md` · Persistent execution and optional live-progression runbook](LIVE_PROGRESSION_RUNBOOK.md#persistent-execution-and-optional-live-progression-runbook) for runtime configuration and diagnostics.

The copy unit reads public, non-secret bounds from
`/etc/polycopy-engine/copy-public.env` and signing/L2 material only through
`LoadCredential=polycopy-copy-secrets`. In its bounded-progression mode it
requires exactly one enabled leader, exactly one attempted order per process,
and a per-order maximum no greater than 5 USDC. Schedule mismatches and open
reconciliation cases block execution. A connected WS or a recently successful
REST supervisor can admit ledger work; one failed source does not stop its
healthy sibling. If neither source is healthy, admission pauses. See
`@docs/DUAL_ACTIVITY_EXECUTION.md` — “Availability and rollout”.

The persistent runner is a separate static unit,
`polycopy-engine-persistent.service`, using
`/etc/polycopy-engine/persistent-public.env`. Its database runtime configuration must be initialized before startup;
see `@docs/LIVE_PROGRESSION_RUNBOOK.md` — “Persistent runtime configuration”. The service is restartable only
for transient crashes; systemd is configured not to restart after lock,
configuration, fuse, recovery, or rolling-budget safe-stop exit codes.

All deployment scripts are hard-locked to the SSH alias
`aliyun-8-220-180-39` and use key-only, strict-host-key SSH options. Supplying
a different `POLYCOPY_DEPLOY_HOST` is rejected.

## Phase 0.5 signing dry run

The server also supports one manually started, static canary unit. Its default
path authenticates, constructs an FAK order, signs it twice, and records the
locally precomputed order ID. It makes no `POST /order` call. Install it after
a release with:

```sh
deploy/install-canary-unit.sh
```

Create `/etc/polycopy-engine/canary-public.env` as root with mode `0600`. It
contains only the wallet mode, funder, one currently tradable outcome token,
FAK fields, an artifact directory, and a unique label. Do not set either
`POLYCOPY_CANARY_CONFIRM_SUBMIT` or
`POLYCOPY_CANARY_CONFIRM_DUPLICATE` for a dry run. The existing root-only
`ghost-secrets.env` is loaded as a service-private systemd credential; the
canary process accepts only signing/L2 fields from it.

Run and inspect the dry run:

```sh
systemctl start polycopy-engine-canary.service
systemctl status --no-pager polycopy-engine-canary.service
journalctl -u polycopy-engine-canary.service --since '-10 min' --no-pager
```

Success must explicitly include `DRY RUN: no order was submitted to
Polymarket.` plus a byte-identical-signature result and an expected order ID.
The unit has no `[Install]` section, so it cannot be enabled as a timer. A
successful signing dry run is optional diagnostic evidence; it does not alter
persistent-service configuration.

## Evidence, backups, and operation

Keep production canary artifacts and the SQLite database in protected runtime
storage with access restricted to the required operator and service accounts.
Retain backups separately as needed. Before each migration or release promotion,
make a timestamped, SQLite-consistent backup using SQLite's `.backup` command; verify
the copied database opens and run an integrity check before relying on it.
Do not copy a live WAL database with a plain file copy.

Canary artifacts, GHOST records, verified SQLite backups, and historical replay
results are retained as operational evidence and diagnostics. They are not
prerequisites for persistent-service startup.

Any query failure, uncertain submission, balance mismatch, or unresolved
reconciliation case freezes the affected account/token. It is never repaired
by restarting a service or by automatic resubmission.
