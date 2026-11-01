# Persistent execution and optional live-progression runbook

This runbook describes persistent execution configuration and optional
diagnostics. Operation permissions follow [`@AGENTS.md` · 安全与操作权限（Security / Permissions）](../AGENTS.md#安全与操作权限security--permissions), and
current day-to-day commands are in [`@docs/OPERATIONS.md` · Operations](OPERATIONS.md#operations). Phase 0.5
canary and GHOST evidence are optional diagnostics.

## Optional diagnostics and operational hygiene

1. A Phase 0.5 real matched canary can prove whether
   `GET /data/trades.taker_order_id` equals the persisted precomputed ID.
2. A current commit review, remote build, and verified SQLite `.backup` are
   recommended before a release change.
3. A 12-hour GHOST timer window can identify mismatches and run gaps.
4. The signing key should be a new server-local credential, not a key ever pasted in
   chat. The credential file is root-owned mode `0600`; it contains only
   `POLYCOPY_CLOB_PRIVATE_KEY` and optional complete L2 fields.

## Persistent production-test mode

`copy_persistent` is the always-on runner; `copy_run` is a bounded diagnostic
runner, not a substitute daemon.

The unified `/etc/polycopy-engine/trading-config.json` defines the Leader set,
policies and `runtime` settings. For normal changes, use `@docs/OPS_PANEL.md` — “修改配置”. The panel regenerates
`persistent-public.env` and synchronizes database runtime state; edit the unified
configuration through that workflow rather than independently changing its
generated outputs.

Per-order caps, rolling-budget amounts/windows and polling intervals are
configuration values, not fixed 1-USDC/24-hour production settings. Activity WS
and REST both admit canonical executable events. REST defaults to two seconds
per alias; explicit configured intervals are preserved. Source health and
catch-up behavior are defined in `@docs/DUAL_ACTIVITY_EXECUTION.md` — “REST polling and progress” and “Availability and rollout”.

Bounded-run variables from `copy-public.env` do not initialize persistent runtime
state. The standalone bootstrap commands in `@docs/LIVE_PROGRESSION_RUNBOOK.md` — “Database configuration” apply account/Leader configuration; runtime initialization is described in “Persistent runtime configuration”.

## Database configuration

With `polycopy-engine-persistent.service` stopped, use
`copy_config_apply` for both a fresh database and later safe configuration
reconciliation. It replaces the former `copy_setup` and `copy_policy_setup`
tools. The command is derive-only with respect to CLOB authentication: it
derives the existing signer address but cannot prepare, sign, submit, cancel,
or modify a venue order. It takes the engine lock, so it refuses to run while
either execution runner owns the database.

Store a root-owned, non-secret JSON file outside Git, for example
`/etc/polycopy-engine/trading-config.json`:

```json
{
  "account": {
    "label": "controlled-test-account",
    "signature_type": "gnosis_safe",
    "funder_address": "0x<funded-safe-address>"
  },
  "leaders": [
    {
      "label": "leader-one",
      "enabled": true,
      "addresses": ["0x<leader-address>"],
      "policy": {
        "max_signal_age_seconds": 3,
        "decision_window_seconds": 3,
        "price_tolerance_bps": 0,
        "tick_size": "0.01",
        "min_price": "0.01",
        "max_price": "0.99",
        "max_order_notional": "1",
        "min_leader_trade_size": "0"
      }
    }
  ]
}
```

For standalone bootstrap, run `copy_config_apply` as `polycopy-engine`, matching
the persistent service and subsequent `init-config`. Supply the protected signer
and root-owned JSON through systemd credentials; the process creates the
database and lock under the service identity. Do not source the
private-key file into an interactive shell. The invocation needs the database
path, the JSON path, and an explicit maximum configuration ceiling:

```sh
systemd-run --wait --collect --pipe \
  --unit=polycopy-engine-config-apply \
  --property='User=polycopy-engine' \
  --property='UMask=0077' \
  --property='EnvironmentFile=/etc/polycopy-engine/persistent-public.env' \
  --property='LoadCredential=polycopy-copy-secrets:/etc/polycopy-engine/credentials/copy-secrets.env' \
  --property='LoadCredential=polycopy-trading-config:/etc/polycopy-engine/trading-config.json' \
  --setenv=POLYCOPY_CONFIG_MAX_NOTIONAL_CEILING=1 \
  /bin/sh -c 'export POLYCOPY_SETUP_CONFIG="$CREDENTIALS_DIRECTORY/polycopy-trading-config"; exec /opt/polycopy-engine/current/target/release/copy_config_apply'
```

The command prints `CONFIG_APPLIED:` followed by an auditable summary. It may
add or disable leader aliases and update leader policy. Once activity exists,
it refuses to change the account's `funder_address` or `signature_type`; add a
new account instead. It never deletes historical configuration or ledger rows.

The file is the complete leader set, not a patch: leaving an existing leader
out disables that leader (and preserves its historical lots and ledger rows).
Keep every leader that should remain active in the JSON every time it is
reapplied.

`POLYCOPY_PERSISTENT_MAX_ORDER_NOTIONAL` remains an independent runtime gate:
it must be positive and no greater than the account rolling budget
(`POLYCOPY_PERSISTENT_ROLLING_BUDGET_USDC`). A runnable intent whose
persisted leader-policy snapshot is above this cap fails closed. The example uses a 1-USDC ceiling for illustration; use the ceiling from the
approved configuration when initializing an account.

## Read-only terminal dashboard

Build with `--features dashboard` (or `--all-features`) and run through a
credential-protected systemd scope. It reads the SQLite ledger and makes only
strict collateral/allowance reads; it cannot prepare, submit, cancel, or alter
an order. The log-file tail is optional because the persistent service normally
writes to journald:

```sh
systemd-run --wait --collect --pipe --pty \
  --unit=polycopy-engine-dashboard \
  --property='EnvironmentFile=/etc/polycopy-engine/persistent-public.env' \
  --property='LoadCredential=polycopy-copy-secrets:/etc/polycopy-engine/credentials/copy-secrets.env' \
  /opt/polycopy-engine/current/target/release/copy_dashboard
```

To include an append-only operator log file, additionally set
`POLYCOPY_DASHBOARD_LOG_PATH=/path/to/log`. Press `q` or `Esc` to exit; use
`journalctl -u polycopy-engine-persistent.service -f` for the service journal.

## Persistent runtime configuration

After `copy_config_apply` succeeds on a fresh database, verify that the database,
engine lock and any SQLite WAL/SHM files are writable by `polycopy-engine`, then
initialize the database-owned persistent
runtime configuration once, using exactly the values in
`persistent-public.env`:

```sh
systemd-run --wait --collect --pipe \
  --property=User=polycopy-engine \
  --property=EnvironmentFile=/etc/polycopy-engine/persistent-public.env \
  /opt/polycopy-engine/current/target/release/persistent_control init-config
```

For later Leader-set or budget changes, follow `@docs/OPS_PANEL.md` — “修改配置”. The panel backs up state, stops the engine when needed, applies the
Trading Config, generates the public environment and invokes
`persistent_control reconfigure` before checking consistency.

`reconfigure` takes the engine lock, verifies that the enabled leader set
exactly matches the requested IDs, refuses unresolved reconciliation or
uncertain submissions, and refuses a lower budget when existing rolling
reservations already exceed it. It is the only supported way to alter the
database-owned persistent runtime configuration; never edit SQLite directly.

The runner startup then requires the runtime file to exactly match that
database row. It refuses to start on config drift, an open account fuse, an
unresolved reconciliation case, or any `submitting`/`uncertain` attempt. Before
each order submit, it atomically reserves the persisted `planned_notional_usdc`
and marks the attempt `submitting`. A definitive rejection releases that
reservation; an uncertain submission remains counted against the account
configured rolling-turnover budget until it is reconciled or its
timestamp ages out. This is a turnover limit, not a
position/exposure limit; per-leader budgets are the normal short-window
throughput controls.

Operator controls:

```sh
/opt/polycopy-engine/current/target/release/persistent_control status
/opt/polycopy-engine/current/target/release/persistent_control pause "operator reason"
/opt/polycopy-engine/current/target/release/persistent_control resume "operator reason"
```

`resume` is manual and refuses while account-wide reconciliation or uncertain
submission state remains. The static service uses exit code `20` for lock
collision, `21` for fuse-open safe stop, `22` for config refusal, `23` for
unresolved recovery state, and `24` for malformed budget state/budget refusal;
systemd does not restart on those codes.

### Uncertain submission with no exact trade-history match

Do not edit `order_attempts` or the SQLite database directly. With the
persistent service stopped, first inspect the one attempt through the strict
authenticated trade-history path:

```sh
/opt/polycopy-engine/current/target/release/persistent_control reconcile-uncertain <attempt-id>
```

This command takes the engine lock and submits no order. A strict-query error
or a recovered venue order ID leaves the attempt blocked; neither is proof of
no fill. When the fresh lookup reports no exact prepared-envelope match, it
opens an auditable `unknown_submission` case and moves the intent to
`needs_reconcile`; it does not terminate the attempt, release its reservation,
or resume the fuse. Only then may an account holder record a human no-fill
decision, with a specific reason:

```sh
/opt/polycopy-engine/current/target/release/persistent_control reconcile-uncertain <attempt-id> --confirm-no-fill "reviewed authenticated history at <UTC timestamp>"
```

`--confirm-no-fill` is **not available for GTD**. For a GTD that remains
uncertain after expiry, use `reconcile-gtd-chain-no-fill <attempt-id>` only
after its signed expiry plus **30 minutes**. Configure
`POLYCOPY_GTD_CHAIN_RPCS` with at least two distinct HTTPS Polygon RPC URLs
(separated by commas; keep credential-bearing URLs out of shell history and
logs). This Rust command derives the scan range from the persisted submission
and expiry timestamps, scans both V2 contracts in 100-block pages, requires
independent nodes to agree, checks non-hash `OrderFilled` controls, rechecks
unfiltered authenticated CLOB history, and closes the linked cases and releases
the reservation in one guarded transaction. A query failure or evidence
mismatch does **not** authorize no-fill. A `strict_query_failure`-only attempt
must first run `reconcile-uncertain <attempt-id>` to create the required linked
`unknown_submission` case. The command does not clear the fuse or restart the
service. Review its result and other open cases before a separate `resume`.

For non-GTD attempts, the confirmation reruns the strict lookup and then atomically requires the
same attempt to still be `uncertain`, its intent to still be
`needs_reconcile`, one linked open `unknown_submission` case, and one reserved
persistent budget row. It records the reason on the attempt, intent, case, and
the distinct `released_operator_no_fill` budget state. It never submits or
retries an order. Review `persistent_control status` and all remaining cases
before a separate explicit `resume`.

### Proven pre-submission allowance failure

When an intent fails before any `order_attempt` exists, do not resume the
fuse directly. Run the static `polycopy-engine-persistent-reconcile.service`.
It receives the same service-private credential, performs fresh strict
collateral and allowance reads, requires usable collateral of at least the
configured per-order cap, and closes exactly one matching pre-submission case.
It cannot construct, submit, retry, or recover an order and does not resume
the fuse. The stale signal is recorded as rejected and is never replayed.

Only after that unit succeeds may the operator use the explicit `resume`
control and start the persistent service.
