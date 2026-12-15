# polycopy-engine

A Polymarket copy-execution engine that turns eligible leader trades into
bounded orders, with a durable SQLite ledger, strict venue queries, and
query-first recovery.

Start with [`@AGENTS.md` · polycopy-engine：代理工作指南](AGENTS.md#polycopy-engine代理工作指南),
[`@docs/README.md` · Documentation navigation](docs/README.md#documentation-navigation),
[`@PLAN.md` · Current work](PLAN.md#current-work) and
[`@RELEASES.md` · Production releases](RELEASES.md#production-releases).
Domain terms live in [`@CONTEXT.md` · Polycopy Engine](CONTEXT.md#polycopy-engine).

## Runtime overview

One deployment serves one account and may follow multiple leaders. The
execution path is:

Activity WS / REST backfill → canonical leader events → durable intent
planning with a frozen configuration snapshot → sizing and reservation →
persisted signed order envelope → submission and query-first recovery →
confirmed receipt applied to `position_lots`.

Key runtime properties:

- **Single funding authority:** `venue_cash_cache` owns venue cash snapshots,
  pending spends, and admission. The former shared-funding ledger was retired
  on 2026-12-15; see
  [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · FUND-10: CLOB cash snapshots off the BUY hot path](docs/VENUE_CASH_CACHE_IMPLEMENTATION.md#fund-10-clob-cash-snapshots-off-the-buy-hot-path).
- **Execution strategy:** `fak_first_v1` (FAK, then a post-only GTD fallback)
  and `fak_only_v1` (a BUY is a single FAK; set per leader, EXEC-35) are
  supported. The
  `post_only_gtd_v1` strategy was retired on 2026-12-15: configuration
  parsing, planning, and persisted intents refuse it. See
  [`@docs/DEFENSIVE_DESIGN_AUDIT.md` · 过重主动防御审计](docs/DEFENSIVE_DESIGN_AUDIT.md#过重主动防御审计).
- **Polymarket V2 markets and NEX:** V2 markets sign Exchange V3 position
  orders and read positions from PositionManager (`@docs/adr/0006-v2-position-manager-balances.md`);
  fills settle under the NEX trade semantics (`@docs/NEX_MIGRATION.md`).
- **Single engine:** a cross-process database lock (`EngineLock`) prevents two
  engine instances from sharing one database and sending concurrently.
- **Signed envelopes:** each attempt persists exactly one signed envelope and
  recovery reuses it; an uncertain submission is queried first and never
  resubmitted directly.
- **Accounting:** only confirmed `filled_qty` changes virtual lots; receipt
  accounting, reservation release, and intent finalization are atomic and
  idempotent. Query failures never mean zero balance or zero position.
- **Exact arithmetic:** prices, sizes, and amounts use `rust_decimal::Decimal`
  or other exact representations, never floating point.

Module ownership and dependency rules are in
[`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](docs/COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint)
and `@AGENTS.md` — “项目与代码导航”.

## Programs and features

Features are off by default; build with `--features` or `--all-features`:

| Feature | Scope |
|---|---|
| `db` | SQLite pool, migrations, planning, control tower |
| `ingest` | Activity WS, REST backfill, normalization, address resolver (implies `db`) |
| `intl_clob` | Polymarket CLOB SDK adapter: strict balances, trade history, order submission |
| `execute` | Sizing, envelope preparation, submission, recovery, reconciliation (implies `db` and `intl_clob`) |
| `persistent` | `copy_persistent` runner (implies `execute` and `ingest`) |
| `ops_panel` | Operator TUI; reuses the runtime config parser and has no order capability (implies `execute`) |

| Binary | Required features | Role |
|---|---|---|
| `copy_persistent` | `persistent` | Main runtime: ingestion, planning, execution, reconciliation, lifecycle |
| `persistent_control` | `execute` | Status, fuse/pause/resume, recovery and inspection commands |
| `copy_config_apply` | `execute` | Declarative configuration apply |
| `ops_panel` | `ops_panel` | Interactive operator panel for status, config, and logs |
| `book_sampler` | `execute` | Diagnostic order-book sampling |
| `ingest_observe` | `ingest` | Read-only ingestion observation |
| `ingest_latency_report` | `ingest` | Ingestion latency reporting |
| `lock_probe` | none | Engine-lock diagnostic |

## Local checks

Run the complete local gate with:

```sh
cargo test --all-features --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo fmt --all -- --check
cargo build --release --all-features --locked
python3 tools/check_docs.py
python3 -m unittest tools/test_check_docs.py
```

When feature gates change, also check the standalone combinations:

```sh
cargo check --no-default-features --all-targets --locked
cargo check --no-default-features --features <feature> --all-targets --locked
```

Tests use synthetic identifiers, temporary databases, and fake venues; they
never contact a real exchange or send notifications.

## CLOB credentials

Operator tools that authenticate to the CLOB (`persistent_control`) use the
signing key to derive an **existing** CLOB L2 credential; a failed derivation
does not create one. They read these local process-environment variables,
never a committed file:

```text
POLYCOPY_CLOB_PRIVATE_KEY=[signing key]
POLYCOPY_CLOB_SIGNATURE_TYPE=eoa|proxy|gnosis_safe|poly1271
POLYCOPY_CLOB_FUNDER=[optional for proxy/gnosis_safe; required for poly1271]
```

If the existing API credential was created with a non-default nonce, set
`POLYCOPY_CLOB_L2_NONCE=[u32]`. Alternatively, provide all three existing L2
credential variables (`POLYCOPY_CLOB_L2_API_KEY`,
`POLYCOPY_CLOB_L2_API_SECRET`, and `POLYCOPY_CLOB_L2_API_PASSPHRASE`) to skip
derivation. Partial credentials are rejected, and a nonce cannot be combined
with supplied credentials.

The derive-only request uses the signing EOA and optional nonce. `funder` and
`signature_type` configure the subsequently authenticated CLOB client; they do
not cause a different L2 credential to be created or selected.

For Proxy or Gnosis Safe wallets, explicitly set `POLYCOPY_CLOB_FUNDER` to the
funded address shown in Polymarket. A real balance check must prove the
configured wallet mode selects the intended funded account; validate venue
behavior with a small, operator-approved live order before relying on
`poly1271`. See
[`@docs/INTL_CLOB_SDK_BOUNDARY.md` · Polymarket Intl CLOB SDK boundary](docs/INTL_CLOB_SDK_BOUNDARY.md#polymarket-intl-clob-sdk-boundary)
for the adapter boundary.

## Database and migrations

The `db` feature opens a pooled SQLite connection and applies every migration
under `migrations/` through sqlx's built-in migrator (`_sqlx_migrations`
ledger). Connections use foreign keys, WAL journal mode, a 5-second busy
timeout, and `synchronous=FULL`. The database file must live on local block
storage, not NFS/SMB; this is a single-host, single-writer deployment.

Schema groups include:

- `accounts`, `leader_config`, `leader_wallet_aliases` — copied account and
  enabled leader aliases; a partial unique index prevents the same address from
  being enabled under two leaders.
- `leader_events`, `leader_event_observations` — canonical immutable
  leader-trade ledger keyed by `canonical_event_key`.
- `copy_intents`, `order_attempts`, `position_lots`, `reconciliation_cases`,
  `execution_schedule` — planning, execution, virtual lots, and reconciliation.
- `venue_cash_cache_state`, `venue_cash_pending_spends`,
  `venue_cash_receipt_watermarks` — cash snapshots, pending spends, and receipt
  watermarks for `venue_cash_cache`.

All decimal quantities are stored as exact text, never `REAL`. The current
release applies migrations 0049 and 0050 (schema 48 → 50); an older binary
embeds only up to 0048 and refuses to start on the new schema, so the
pre-upgrade backup is the only rollback point. See `@docs/OPERATIONS.md` —
“Shared funding (retired 2026-12-15)” for the schema and rollback note.

## Deployment and operations

- [`@docs/SERVER_DEPLOYMENT.md` · Server deployment](docs/SERVER_DEPLOYMENT.md#server-deployment) —
  host layout, release procedure, default-disabled systemd units, and secret
  boundary.
- [`@docs/LIVE_PROGRESSION_RUNBOOK.md` · Persistent execution and optional live-progression runbook](docs/LIVE_PROGRESSION_RUNBOOK.md#persistent-execution-and-optional-live-progression-runbook) —
  runtime configuration and startup procedures.
- [`@docs/OPERATIONS.md` · Operations](docs/OPERATIONS.md#operations) —
  operator commands, server targets, backups, releases on disk, and the
  current release state.
- [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](docs/OPS_PANEL.md#跟单操作面板使用说明) —
  panel pages, configuration editing, and notifications.

Deployment scripts do not start or enable a copy-trading service; enabling and
pausing are explicit operator actions.

## Documentation and history

Current topic documentation is indexed in
[`@docs/README.md` · Documentation navigation](docs/README.md#documentation-navigation).
Phase evidence, superseded alternatives, diagnoses, and handoffs are indexed in
[`@docs/archive/README.md` · Historical archive index](docs/archive/README.md#historical-archive-index).

Phase 0 is closed (2026-08-30); Phase 0.5 canary and GHOST records are retained
as historical evidence and do not block persistent execution. The Phase 0.5
`canary_probe` and the `copy_run` / GHOST tools were retired in EXEC-02 and
OPS-07 respectively; their history remains in Git and in
[`@docs/PHASE_0_STATUS.md` · Phase 0 status](docs/PHASE_0_STATUS.md#phase-0-status),
[`@docs/PHASE_0_5_CANARY_REPORT.md` · Phase 0.5 CLOB submission-safety canary](docs/PHASE_0_5_CANARY_REPORT.md#phase-05-clob-submission-safety-canary),
and
[`@docs/PHASE_7_VERIFICATION.md` · Phase 7: end-to-end verification](docs/PHASE_7_VERIFICATION.md#phase-7-end-to-end-verification).
