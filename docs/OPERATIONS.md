# Operations

Production commands; authorization and pause handling follow
[`@AGENTS.md` · 安全与操作权限（Security / Permissions）](../AGENTS.md#安全与操作权限security--permissions).

The deploy scripts accept only the approved ssh alias `aliyun-8-220-180-39`.
- Run local commands from a checkout of the release being deployed.
- Server commands are shown as `ssh aliyun-8-220-180-39 '…'`. When already logged in to the host, run the quoted part only.
- Login is key-only; password authentication is disabled.

## Layout

| Item | Path |
|---|---|
| Releases | `/opt/polycopy-engine/releases/<full-commit>`; `current` points at the live one |
| Binaries | `/opt/polycopy-engine/current/target/release/` |
| Public environment | `/etc/polycopy-engine/persistent-public.env` |
| Credentials | `/etc/polycopy-engine/credentials/` (systemd `LoadCredential`, root-only) |
| Database | `/var/lib/polycopy-engine/polycopy.sqlite` |
| Backups | `/var/lib/polycopy-engine/backups/` |

**Services:**
- `polycopy-engine-persistent`: the trading engine.
- `polycopy-engine-notify`: Feishu alerts.
- `polycopy-engine-book-sampler`: read-only, credential-free.

All run as the `polycopy-engine` user.

## Ops panel

```bash
ssh -t aliyun-8-220-180-39 /opt/polycopy-engine/current/target/release/ops_panel
```

| Page | Keys |
|---|---|
| Any | `1` overview, `2` logs, `3` config, `Tab` next page, `q` quit |
| Overview | `↑↓` select a service; `s` start, `t` stop, `r` restart (each asks for confirmation) |
| Logs | `←→` switch service, `i` important only, `Space` pause, `↑↓` / `PgUp` / `PgDn` scroll, `End` follow |
| Config | `↑↓` select a leader; `e` opens `$EDITOR` |

After `e`, the panel asks you to:
1. save and close the editor, which leads to a preview;
2. press `y` to apply, `e` to edit again, or `n` to discard;
3. press `y` if it asks to restart the engine.

The panel display connection is read-only. Applying configuration invokes
`copy_config_apply`, which takes the engine lock, applies pending migrations
and writes configuration; follow `@docs/OPS_PANEL.md` — “修改配置”.

## Service state and logs

```bash
ssh aliyun-8-220-180-39 'systemctl status polycopy-engine-persistent polycopy-engine-notify --no-pager'
```
```bash
ssh -t aliyun-8-220-180-39 'journalctl -fu polycopy-engine-persistent'
```
```bash
ssh aliyun-8-220-180-39 systemctl restart polycopy-engine-persistent
```

The engine reconnects the activity websocket after 60 s without a message. The `reconnecting in 3s` lines that follow are normal.

## Change execution lane count

This changes concurrency inside one engine, not the number of engine processes.
It does not change shares, prices, budgets, or the shard algorithm/version.

1. Confirm that the requested target lane count is within the authorized task. Verify the
   installed engine reads `execution_schedule.lane_count` at startup.
2. Make a backup before any administrative fuse change. Use `pause` from [`@docs/OPERATIONS.md` · Fuse: status, pause, resume](#fuse-status-pause-resume) to
   close admission and let in-flight work finish. Check that the engine exits;
   stop its service before continuing. Do not force a hung submission into a
   terminal state.
3. Inspect all accounts for non-terminal intents, unfinished attempts, queued
   events and open cases. If any remain, reconcile/drain under the old schedule
   and defer the switch. Only undo the administrative pause created for this
   operation; do not clear a pre-existing or newly raised financial fuse.
4. Run the reviewed `deploy/set_lane_count.py` as the engine service user, using
   the exact canonical database path configured for the engine and a new backup
   path inside the existing private backup directory. Example arguments:
   `--database <database> --backup <new-backup> --expected-lanes 1 --lanes 3`.
   The operator takes the engine lock, rejects live/unresolved work, creates an
   integrity-checked mode-0600 SQLite backup, and atomically updates only the
   schedule's count/timestamp. It never migrates or submits an order. A mismatch
   or error refuses the change; inspect the exit status before restarting.
5. Restart the same engine service. Verify the single process, unchanged binary
   and trading configuration, persisted target count, ingestion progress and
   absence of startup/reconciliation errors. Record the change in `@RELEASES.md` — “Production releases”.

To revert the count, repeat this procedure with the current count as
`--expected-lanes` and the old count as `--lanes`. Never restore a whole backup
over trades made since the switch, or rewrite the schedule while work remains.

Offline verification: `python3 -m unittest deploy/test_set_lane_count.py`.

## Fuse: status, pause, resume

These commands run as the service user with the production environment.
- They work while the engine runs.
- They never migrate.
- `pause` and `resume` require a reason; the rest of the command line is used as the reason.

```bash
ssh aliyun-8-220-180-39 'systemd-run --wait --pipe -q -p User=polycopy-engine -p EnvironmentFile=/etc/polycopy-engine/persistent-public.env /opt/polycopy-engine/current/target/release/persistent_control status'
```
```bash
ssh aliyun-8-220-180-39 'systemd-run --wait --pipe -q -p User=polycopy-engine -p EnvironmentFile=/etc/polycopy-engine/persistent-public.env /opt/polycopy-engine/current/target/release/persistent_control pause manual stop'
```
```bash
ssh aliyun-8-220-180-39 'systemd-run --wait --pipe -q -p User=polycopy-engine -p EnvironmentFile=/etc/polycopy-engine/persistent-public.env /opt/polycopy-engine/current/target/release/persistent_control resume manual resume'
```

`status` prints either `running-allowed` or `paused` with the time, actor and reason.

## Other `persistent_control` commands

The `reconcile-*`, `resolve-*`, `cancel-overdue-pre-submit`, `release-definitive-rejection`, `mark-attempt-gtd-uncertain`, `reconfigure` and `init-config` commands work differently from the fuse commands:
- they take the engine lock, so **stop the engine first**;
- they migrate the database before running;
- the authenticated ones check that the credential matches the database account.

Choose the command for the diagnosed state and authorized operation, and verify
its arguments and evidence requirements before writing. A crash-left
`submitting` attempt is recovered with `reconcile-uncertain <attempt-id>`. That
command queries the venue first and never resubmits.

## Deploy a release

1. **Releases with a migration:** take a backup first (see [`@docs/OPERATIONS.md` · Backups](#backups)).
2. **Build and switch `current`:** about 9–10 minutes. The script prints the release path when it finishes.
   ```bash
   deploy/remote-release.sh <commit>
   ```
3. **Restart the engine if startup is authorized and recovery gates are clear.**
   Otherwise retain the stopped/paused state. When restarting:
   ```bash
   ssh aliyun-8-220-180-39 systemctl restart polycopy-engine-persistent
   ```
   Then confirm that the running binary is the new release:
   ```bash
   ssh aliyun-8-220-180-39 'readlink /proc/$(systemctl show -p MainPID --value polycopy-engine-persistent)/exe'
   ```
4. **If `tools/notify` or the notify unit changed:**
   ```bash
   deploy/install-notify-unit.sh
   ```
   ```bash
   ssh aliyun-8-220-180-39 systemctl restart polycopy-engine-notify
   ```
5. **Record the release:** add it to `@RELEASES.md` — “Production releases” and tag it `prod-YYYYMMDD-<short-hash>`.

**If ssh drops during the build:**
- The server-side `cargo build` usually finishes anyway.
- Verify the binaries in the new release directory before switching `current` by hand:
  ```bash
  ln -s /opt/polycopy-engine/releases/<full> /opt/polycopy-engine/current.new && mv -Tf /opt/polycopy-engine/current.new /opt/polycopy-engine/current
  ```
- Restart only if startup is included in the authorized operation and recovery gates are clear.

**Rollback:** first verify that the previous binary supports the current schema.
For a compatible schema, switch `current` to the previous release and restart
within the authorized scope. A migration requires a recovery plan that preserves
subsequent trades; do not overwrite newer ledger data with a pre-release backup.

## Backups

```bash
deploy/backup-db.sh pre-0023
```

- Makes a consistent online copy without stopping anything.
- The label must match `[a-z0-9-]{1,40}`.
- The copy is integrity-checked and stored root-only in the backup directory.

## Releases on disk

```bash
ssh aliyun-8-220-180-39 'readlink /opt/polycopy-engine/current; ls /opt/polycopy-engine/releases/; df -h /'
```

**Keep:**
- `current`;
- the previous release, for rollback;
- `c0cd23d`, which the book sampler runs from.

Remove an old release by its full directory name:
```bash
ssh aliyun-8-220-180-39 'rm -rf /opt/polycopy-engine/releases/<full-commit>'
```

## ssh connection drops

`Connection closed by … port 22` before a command runs means the host dropped the connection under `MaxStartups`, caused by scanner traffic. The command did not run: retry it.
