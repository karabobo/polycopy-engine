# polycopy-engine

`polycopy-engine` is a standalone Polymarket copy-execution engine. It is not a
DRADIS fork, not PolyHermes, and not part of the `pm-robot` wallet-research
pipeline. DRADIS may be read as a reference for selected venue concepts, but its
source and history must not be copied into this repository without an explicit
decision.

## Start here

Read [PLAN.md](PLAN.md) for current work, [docs/README.md](docs/README.md) for
relevant references and maintenance conventions, and [RELEASES.md](RELEASES.md)
for recorded deployments. Inspect the actual branch/worktrees before starting;
a release record is not a live health check.

- Use [CONTEXT.md](CONTEXT.md) for domain terms and the
  [blueprint](docs/COPY_ENGINE_BLUEPRINT.md) for implementation intent.
  The navigation distinguishes current references from historical evidence.
- Work in an independent worktree. The coordinator records task ownership in
  PLAN; agents keep implementation progress and verification in commits/PRs.
  Coordinate overlapping scope before integrating changes. PLAN is an overview,
  not a cross-worktree lock.
- Update PLAN at assignment, substantive blocking/unblocking, merge completion
  or cancellation. Update affected topic docs in the implementation PR.
- ADRs record owner decisions with lasting constraints or high reversal cost.
  Ordinary implementation choices belong in PRs; current rules belong in topic
  docs. Link relevant decisions from the task and affected topic.
- Main represents reviewed, integrated work; RELEASES records actual deployments.
  Follow the task's explicit base; agree on the base when integration work and a
  production hotfix require different versions. A branch ahead of main is normal.
- Use PLAN as the authored work overview; this repository does not use `specs/`
  or generated planning/report trees. Put routine test output in PRs or handoffs;
  retain selected durable evidence only when it supports a concrete decision.
- **Risk limits:** they are configuration, not code constants. They live in the
  unified `trading-config.json` (runtime and per-leader policy) and are edited
  through the ops panel (`docs/OPS_PANEL.md`). They are:
  - the per-order principal cap;
  - the per-leader and account rolling budgets;
  - the fuse.


## Agent Workflow (mandatory)

- **Pushing:** the GitHub repository is private.
  - You may push **your own feature branch** (`git push -u origin <branch>`).
  - You may push reviewed changes to `main` when the owner requests it.
  - **Never push to any `release/*` branch.**
  - **Never force-push** (`--force`, `--force-with-lease`, `+refspec`).
  - **Never delete remote branches or tags.**
  - The owner's reviewer merges reviewed branches into a release branch. Agents
    merge or deploy only when separately authorized by the owner.
- **Work in a new git worktree on a new branch** off the commit named in your
  task (normally the deployed release in `RELEASES.md`). Never edit the main
  checkout; it may hold parked work.
- **Report the commit hash and branch name** when you hand work back.
- **Tests come first:** write the failing regression test first, commit it, and
  show it failing on the base before the fix.
- **Run the gate yourself and report the result:**
  - `cargo test --all-features --locked`
  - `cargo clippy --all-targets --all-features --locked -- -D warnings`

  If your environment cannot build Rust, say so; never claim a result you did
  not run.
- **Do not change vendored third-party source semantics**
  (`vendor/polymarket_client_sdk_v2_source`). At most widen visibility, and say
  so in the report.
- **No real identifiers in what you write,** even though the repository is
  private: test fixtures and docs get copied around. Do not put wallet
  addresses, order hashes, transaction hashes or real token ids in code, tests,
  comments, docs or commit messages. Use synthetic fixtures.
- **Production operations:** read-only diagnosis is allowed. After explicit
  owner confirmation, agents may start, stop or restart production services,
  change production configuration, or write to the production database within
  the confirmed scope. Existing confirmation remains valid for that operation;
  diagnosis or a rule change alone is not authorization. Follow
  `docs/OPERATIONS.md`, back up before database writes, use reviewed transactional
  operator tools with the engine lock for offline changes, and verify and report
  the resulting state. Never clear financial safety gates merely to make a
  change succeed. Deployment remains owner-only unless separately authorized.

## Financial-Correctness Gates

These gates were passed before live trading started. Every change must keep them
true:

- **One engine:** Phase 0 repaired the upstream `Fill.filled` defect and
  established a single active engine process.
- **Repeated envelopes:** Phase 0.5 proved the real CLOB behavior of a repeated
  identical signed envelope using a deliberately tiny canary order. Any new
  order form needs its own owner-approved canary before it is used.
- **Uncertain submissions:** an order submission that may have crossed the
  network boundary is uncertain, not failed. Query it first. Without proven
  lookup and idempotency behavior, move the account/token to `needs_reconcile`
  rather than retrying.
- **Accounting:** only confirmed `filled_qty` changes virtual lots. Receipt
  accounting, reservation release and intent finalization must be idempotent
  and atomic. Reservations record actual spend, including taker fees, once
  known.
- **Token queries:** a token-query error is never a zero position. It blocks
  further work for that account/token until reconciliation.
- **No-fill decisions:** a missing match in authenticated trade history is not
  proof of no fill. A GTD no-fill or historical fill correction needs
  independent chain evidence (see the `persistent_control` chain commands).

## Architecture Boundaries

- **Leader events:** Activity WS and Activity REST backfill create canonical
  leader events. On-chain data is confirmation/audit only and must not create a
  second executable event.
- **Ledger:** the durable database ledger is the input to execution. In-memory
  channels are wakeups only.
- **Serialization:** execution serializes by `(account_id, token_id)`, not by
  leader. Leader identity is used for attribution and policy.
- **Schedule:** persist the shard algorithm/version/lane count. Do not change
  the schedule while non-terminal work exists.
- **Positions:** use a dedicated strict copy-execution API. Do not silently fall
  back to a generic position method that can omit unregistered tokens.
- **Decisions:** persist every order decision's quantity, price, tick rule, TIF
  and deadline before preparing a signed order. Do not execute stale events.
- **Hot path:** the leader-signal-to-submit path is latency-sensitive. Do not
  add network calls to it; use the warmed metadata caches, and say in your
  report if you could not avoid one.

## Repository Discipline

- **Secrets:** keep secrets, private keys, environment files, databases and
  order artifacts out of Git.
- **DRADIS:** do not vendor DRADIS or carry its commit history into this
  repository.
- **Schema:** make schema changes through versioned, additive migrations. Use
  operator tools, not manual file edits, for authorized production data changes.
  Panel and notifier read the database
  read-only, so a release with a migration must say so; the owner's deploy steps
  depend on it.
- **Money-moving paths:** add failure-injection and replay tests before
  implementing them.
- **Proof:** a green build or healthy WebSocket is not proof of safe execution.
  Verify the behavior a change affects before stating that it is complete.
