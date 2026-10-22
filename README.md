# polycopy-engine

A Polymarket copy-execution engine that turns eligible leader trades into
bounded orders, with a durable ledger and query-first recovery.

## Start here

- Development: [agent workflow](AGENTS.md), [current tasks](PLAN.md),
  [documentation and code map](docs/README.md).
- Behavior: [execution blueprint](docs/COPY_ENGINE_BLUEPRINT.md),
  [domain terms](CONTEXT.md).
- Operations: [operator commands](docs/OPERATIONS.md),
  [configuration panel](docs/OPS_PANEL.md), [deployment records](RELEASES.md).

## Execution flow

Activity WS and REST feed the same canonical event ledger and durable planning
queue. Planning records accepted or rejected intents with their policy snapshot.
Execution serializes work by account and token, persists the order decision and
signed envelope, and applies confirmed receipts to attributed position lots.
Uncertain submissions enter query-first reconciliation.

[Dual-source ingestion](docs/DUAL_ACTIVITY_EXECUTION.md) explains event identity,
replay and freshness. [Concurrent execution](docs/CONCURRENT_EXECUTION.md)
explains lanes and scheduling. The configuration panel and Control Tower expose
operational state; configuration changes use the existing operator tools.

## Local development

```sh
cargo test --all-features --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo build --release --all-features --locked
```

Feature declarations and binary targets live in [Cargo.toml](Cargo.toml).
The [code map](docs/README.md#where-code-belongs) identifies module responsibilities
and common change locations. Versioned schema changes live in [migrations](migrations/).

## Runtime and diagnostics

`copy_persistent` runs the persistent engine. Use the [operations guide](docs/OPERATIONS.md)
for service and recovery commands and the [panel guide](docs/OPS_PANEL.md) for
configuration. [Server deployment](docs/SERVER_DEPLOYMENT.md) describes packaging,
credentials and storage; the [runtime reference](docs/LIVE_PROGRESSION_RUNBOOK.md)
covers initialization, dashboard and reconciliation details.

[GHOST and canary diagnostics](docs/DIAGNOSTICS.md) have their own setup and
evidence procedures. Historical phase reports remain accessible through the
[document index](docs/README.md#historical-evidence-and-material-to-consult-selectively).
