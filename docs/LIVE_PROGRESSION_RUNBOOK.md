# Persistent runtime reference

Use [OPERATIONS](OPERATIONS.md) for service/release commands and
[OPS_PANEL](OPS_PANEL.md) to edit unified `trading-config.json`. This reference
covers initialization, dashboard access and recovery. Diagnostic setup and
observation procedures live in [DIAGNOSTICS](DIAGNOSTICS.md).

## Configuration model

`copy_persistent` runs the persistent engine. The panel exports the current
ledger configuration, previews edits on a database copy and applies confirmed
changes through `copy_config_apply` and `persistent_control reconfigure`.
`persistent-public.env` is generated from the unified configuration; per-order
limits, rolling budgets and window lengths are configured values.

Configuration application reconciles the complete leader set. Omitted leaders
are disabled while lots and ledger history remain. The rationale is recorded in
[ADR 0001](adr/0001-trading-config-apply-is-declarative.md). Once activity exists,
changing the account's funder or signature type requires a new account.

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

After `copy_config_apply` succeeds, initialize the database-owned persistent
runtime configuration once, using exactly the values in
`persistent-public.env`:

```sh
/opt/polycopy-engine/current/target/release/persistent_control init-config
```

For later leader-set or budget changes, use the panel apply flow described in
[OPS_PANEL](OPS_PANEL.md). Its runtime synchronization step calls:

```sh
/opt/polycopy-engine/current/target/release/persistent_control reconfigure
```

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
timestamp ages out. This is a rolling turnover limit, not a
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
