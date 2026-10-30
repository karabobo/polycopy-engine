# Documentation navigation

Start with [AGENTS](../AGENTS.md), [current work](../PLAN.md) and the latest
[deployment record](../RELEASES.md); then load only references relevant to the task.
Historical reports describe observations at their recorded revision, not today's
production state. Operations still require the authorization in AGENTS.

## Current references

| Topic | Read here | Use |
|---|---|---|
| Project and local commands | [README](../README.md) | Build and entry points; phase narratives are background |
| Vocabulary | [CONTEXT](../CONTEXT.md) | Shared domain terms |
| Implementation intent | [Blueprint](COPY_ENGINE_BLUEPRINT.md) | Execution intent and financial correctness; phase labels organize the design |
| Execution lanes | [Concurrency](CONCURRENT_EXECUTION.md) | Runner design and residual risks; old shadow-funding reviews are historical |
| BUY collateral latency work | [Venue cash cache plan](VENUE_CASH_CACHE_IMPLEMENTATION.md), [ADR 0003](adr/0003-venue-cash-authority-for-latency.md) | Opt-in venue snapshots/pending spend; replaces RPC activation as latency prerequisite; implemented, integration review; not deployed or activated |
| Shared funds and strategy versions | [Shared funding](SHARED_FUNDING.md) | Module contract, evidence requirements and deferred activation |
| Signal ingestion | [Dual activity](DUAL_ACTIVITY_EXECUTION.md) | WS/REST groups, receipt members, execution claims and durable planning |
| Pending signal research | [Pending-first study](PENDING_SIGNAL_DESIGN.md), [target-window results and ambiguity reduction](PENDING_SIGNAL_LONG_REPORT.md) | Proposed decoding/dedup/failure boundaries, complete-group association and read-only evidence; not executable policy |
| Operations | [Operations](OPERATIONS.md), [panel](OPS_PANEL.md) | Operator commands and configuration |
| Deployment boundary | [Server deployment](SERVER_DEPLOYMENT.md), [progression runbook](LIVE_PROGRESSION_RUNBOOK.md) | Procedures within AGENTS authorization; no automatic startup approval |
| Next installation preparation | [WS pool rollout preparation](DEPLOYMENT_PREPARATION.md) | Read-only preflight, cumulative migrations and activation boundaries; not a deployment record |
| Venue integration | [SDK boundary](INTL_CLOB_SDK_BOUNDARY.md), [vendored dependencies](VENDORED_DEPENDENCIES.md) | Adapter/dependency constraints |
| Read-only observations | [Book observation](BOOK_OBSERVATION.md) | Book sampling |
| Research | [Public outcome and P&L](POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md) | Evidence collection method, not trading authorization |
| Configuration decision | [ADR 0001](adr/0001-trading-config-apply-is-declarative.md) | Rationale for declarative apply; current behavior belongs in the panel topic |

## Where code belongs

This is a map of the existing Rust modules, not a claim that the repository
already implements strict DDD layers. Follow the relevant implementation and
tests before selecting a change location; Rust visibility does not enforce all
architectural dependency directions.

```text
src/bin/                   CLI/service entry points and wiring
src/copytrading/
  ingest/                  WS/REST ingestion and canonicalization
  plan.rs                  Durable event-to-intent planning
  execute.rs, prepare.rs   Execution decisions and envelope preparation
  orchestrate/             Order lifecycle orchestration
  persistent.rs, db.rs     Durable state and database support
  runner*.rs, gate.rs      Scheduling, dispatch and runtime admission
  funds.rs, reconcile.rs  Funding admission and recovery/reconciliation
  ops/                     Operator interface
src/venue/                 Venue API boundary and adapters
migrations/                Versioned database changes
```

For a new signal source, trace ingestion into the canonical durable event and
planner; do not create an independent execution path. For sizing/order changes,
trace the decision, persisted intent and envelope preparation together. Receipt
and recovery changes must preserve transaction ownership and replay safety.
Venue protocol details belong at the adapter boundary, while CLI/UI code calls
the relevant engine/operator APIs. This placement guidance does not assert that
all existing modules already satisfy the desired separation; record a discovered
boundary problem in the task instead of expanding a refactor silently.

## Historical evidence and material to consult selectively

Keep these at their existing paths for now. Their old "live", "pending" or
"unsubmitted" wording is time-bound; use PLAN and RELEASES for current records.

- Phase evidence: [Phase 0 status](PHASE_0_STATUS.md),
  [GHOST template](PHASE_0_GHOST_REPORT.md), [canary report](PHASE_0_5_CANARY_REPORT.md),
  [Phase 7 verification](PHASE_7_VERIFICATION.md). A template is not a completed test.
- Design history: [live handoff](LIVE_EXECUTION_HANDOFF.md),
  [DRADIS reference baseline](DRADIS_REFERENCE_BASELINE.md),
  [panel implementation history](archive/ops-panel-implementation.md).
  Remaining panel/deployment checks are tracked in PLAN.
- Superseded alternative: [block-anchored collateral](BLOCK_ANCHORED_COLLATERAL.md).
  It is not a merge prerequisite for the accepted venue-funding model.
- [Concurrency review archive](archive/concurrency-review-history.md) preserves
  findings and retractions; permanent shadow-spend rules there were superseded.
- Diagnoses and handoffs: [canary drift](canary-production-drift-diagnosis.md),
  [fixed-share sizing](fixed-shares-sizing-handoff.md),
  [overfill and price floor](fixed-shares-overfill-and-price-floor.md),
  [leader strategy](leader2-strategy-redesign-handoff.md),
  [GTD market-end lookup](gtd-market-end-lookup-bug.md),
  [GTD expiry](gtd-maker-expiry-too-short.md),
  [maker market identifier](maker-only-wrong-market-identifier-bug.md),
  [post-only crossing](maker-only-post-only-crosses-book-bug.md),
  [GTD polling recovery](poll-resting-gtd-404-permanently-blocks-startup.md),
  [maker share scale](size-ratio-maker-only-share-scale-bug.md).
  Consult these for a specific regression, not as an independent task backlog.

## Maintenance conventions

- **One home per fact:** PLAN holds tasks/owners and links; PRs hold change details
  and verification; topic docs describe current behavior; ADRs explain owner
  tradeoffs with lasting constraints/high reversal cost; RELEASES records actual
  deployments/configuration changes and links durable evidence where available.
- **During development:** the coordinator updates PLAN on assignment, substantial
  blocking/unblocking, merge or cancellation. Agents use independent worktrees
  and keep routine progress in commits/PRs. Discuss overlapping edits; a local
  PLAN row cannot reserve work across branches. Main contains reviewed integrated
  changes and may be ahead of production; unfinished branches may be ahead of main.
- **With a behavior change:** update the affected topic in the same PR. Link an
  existing PR/ADR when relevant; do not manufacture documents to fill empty cells.
  A decision is not implementation, and implementation is not deployment.
- **At a decision:** put the question and ADR link in PLAN if owner input is needed.
  Record the outcome and rationale in the ADR and link it from the affected topic.
  When a settled decision is replaced, retain its path, mark it superseded and
  link its replacement. Current policy remains in the topic, not in a growing
  series of routine ADRs.
- **At completion:** keep durable explanations in the topic, evidence in the PR
  or a selected archive file, and remove completed PLAN rows at iteration end.
  No continuous activity log or accumulating test-count history in PLAN.
- **When retiring a document:** extract still-valid knowledge, fix incoming links,
  then remove duplicates/obsolete drafts; Git retains history. Move material to
  `docs/archive/` only when its observations or reasoning remain useful. Add a
  short historical notice and successor link, not a lengthy retirement narrative.
  Existing historical files need not all move at once. No redirect shell by default.
- **Verification:** check local links and that removed pages have no active
  references. Preserve evidence limits and permissions. Existing Rust gates stay
  intact; no mandatory document-state enums, full inventory schema or new CI gate
  is introduced by this migration.

Remaining wording drift is handled when the topic is next touched, rather than by a
mass rewrite. If a stale statement affects the current task's safety or correctness,
resolve it before relying on it; historical text does not override AGENTS.
