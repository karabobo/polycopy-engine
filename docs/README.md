# Documentation navigation

Start with [`@AGENTS.md` · polycopy-engine：代理工作指南](../AGENTS.md#polycopy-engine代理工作指南), [`@PLAN.md` · Current work](../PLAN.md#current-work) and the latest
[`@RELEASES.md` · Production releases](../RELEASES.md#production-releases); then load only references relevant to the task.
Historical reports describe observations at their recorded revision, not today's
production state. Operations still require the authorization in AGENTS.

## Current references

| Topic | Read here | Use |
|---|---|---|
| Project and local commands | [`@README.md` · polycopy-engine](../README.md#polycopy-engine) | Build and entry points; phase narratives are background |
| Vocabulary | [`@CONTEXT.md` · Polycopy Engine](../CONTEXT.md#polycopy-engine) | Shared domain terms |
| Implementation intent | [`@docs/COPY_ENGINE_BLUEPRINT.md` · Copy Engine Blueprint](COPY_ENGINE_BLUEPRINT.md#copy-engine-blueprint) | Execution intent and financial correctness; phase labels organize the design |
| Execution lanes | [`@docs/CONCURRENT_EXECUTION.md` · Concurrent execution: design, protocol and review notes](CONCURRENT_EXECUTION.md#concurrent-execution-design-protocol-and-review-notes) | Runner design and residual risks; old shadow-funding reviews are historical |
| BUY collateral latency work | [`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · FUND-10: CLOB cash snapshots off the BUY hot path](VENUE_CASH_CACHE_IMPLEMENTATION.md#fund-10-clob-cash-snapshots-off-the-buy-hot-path), [`@docs/adr/0003-venue-cash-authority-for-latency.md` · ADR 0003: Venue-authoritative cash snapshots for BUY latency](adr/0003-venue-cash-authority-for-latency.md#adr-0003-venue-authoritative-cash-snapshots-for-buy-latency) | Opt-in venue snapshots/pending spend; replaces RPC activation as latency prerequisite; implemented, integration review; not deployed or activated |
| Shared funds and strategy versions | [`@docs/SHARED_FUNDING.md` · Shared funding module](SHARED_FUNDING.md#shared-funding-module) | Module contract, evidence requirements and deferred activation |
| Signal ingestion | [`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds) | WS/REST groups, receipt members, execution claims and durable planning |
| Pending signal research | [`@docs/PENDING_SIGNAL_DESIGN.md` · Pending 优先信号：设计与只读验证](PENDING_SIGNAL_DESIGN.md#pending-优先信号设计与只读验证), [`@docs/PENDING_SIGNAL_LONG_REPORT.md` · Pending 信号只读比较与减少歧义方案](PENDING_SIGNAL_LONG_REPORT.md#pending-信号只读比较与减少歧义方案) | Proposed decoding/dedup/failure boundaries, complete-group association and read-only evidence; not executable policy |
| Operations | [`@docs/OPERATIONS.md` · Operations](OPERATIONS.md#operations), [`@docs/OPS_PANEL.md` · 跟单操作面板使用说明](OPS_PANEL.md#跟单操作面板使用说明) | Operator commands and configuration |
| Deployment boundary | [`@docs/SERVER_DEPLOYMENT.md` · Server deployment](SERVER_DEPLOYMENT.md#server-deployment), [`@docs/LIVE_PROGRESSION_RUNBOOK.md` · Persistent execution and optional live-progression runbook](LIVE_PROGRESSION_RUNBOOK.md#persistent-execution-and-optional-live-progression-runbook) | Procedures within AGENTS authorization; no automatic startup approval |
| Next installation preparation | [`@docs/DEPLOYMENT_PREPARATION.md` · Deployment preparation — Activity WS pool](DEPLOYMENT_PREPARATION.md#deployment-preparation--activity-ws-pool) | Read-only preflight, cumulative migrations and activation boundaries; not a deployment record |
| Venue integration | [`@docs/INTL_CLOB_SDK_BOUNDARY.md` · Polymarket Intl CLOB SDK boundary](INTL_CLOB_SDK_BOUNDARY.md#polymarket-intl-clob-sdk-boundary), [`@docs/VENDORED_DEPENDENCIES.md` · Vendored dependencies](VENDORED_DEPENDENCIES.md#vendored-dependencies) | Adapter/dependency constraints |
| Read-only observations | [`@docs/BOOK_OBSERVATION.md` · Order-book observations (diagnostic only)](BOOK_OBSERVATION.md#order-book-observations-diagnostic-only) | Book sampling |
| Research | [`@docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md` · Polymarket public outcome, trade, and PnL research](POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md#polymarket-public-outcome-trade-and-pnl-research) | Evidence collection method, not trading authorization |
| Configuration decision | [`@docs/adr/0001-trading-config-apply-is-declarative.md` · Trading Config apply disables any Leader left out of it](adr/0001-trading-config-apply-is-declarative.md#trading-config-apply-disables-any-leader-left-out-of-it) | Rationale for declarative apply; current behavior belongs in the panel topic |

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

- Phase evidence: [`@docs/PHASE_0_STATUS.md` · Phase 0 status](PHASE_0_STATUS.md#phase-0-status),
  [`@docs/PHASE_0_GHOST_REPORT.md` · Phase 0 GHOST verification report](PHASE_0_GHOST_REPORT.md#phase-0-ghost-verification-report), [`@docs/PHASE_0_5_CANARY_REPORT.md` · Phase 0.5 CLOB submission-safety canary](PHASE_0_5_CANARY_REPORT.md#phase-05-clob-submission-safety-canary),
  [`@docs/PHASE_7_VERIFICATION.md` · Phase 7: end-to-end verification](PHASE_7_VERIFICATION.md#phase-7-end-to-end-verification). The dated records do not establish current balances.
- Design history: [`@docs/LIVE_EXECUTION_HANDOFF.md` · Live execution handoff spec](LIVE_EXECUTION_HANDOFF.md#live-execution-handoff-spec),
  [`@docs/DRADIS_REFERENCE_BASELINE.md` · DRADIS reference baseline](DRADIS_REFERENCE_BASELINE.md#dradis-reference-baseline),
  [`@docs/archive/ops-panel-implementation.md` · Historical panel implementation plan](archive/ops-panel-implementation.md#historical-panel-implementation-plan).
  Remaining panel/deployment checks are tracked in PLAN.
- Superseded alternative: [`@docs/BLOCK_ANCHORED_COLLATERAL.md` · Block-anchored collateral snapshot and spend coverage](BLOCK_ANCHORED_COLLATERAL.md#block-anchored-collateral-snapshot-and-spend-coverage).
  It is not a merge prerequisite for the accepted venue-funding model.
- [`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](archive/concurrency-review-history.md#concurrent-runner-review-evidence) preserves
  findings and retractions; permanent shadow-spend rules there were superseded.
- Diagnoses and handoffs: [`@docs/canary-production-drift-diagnosis.md` · Canary/production BUY-path drift diagnosis](canary-production-drift-diagnosis.md#canaryproduction-buy-path-drift-diagnosis),
  [`@docs/fixed-shares-sizing-handoff.md` · Fixed-shares BUY sizing, and same-market balancing: handoff](fixed-shares-sizing-handoff.md#fixed-shares-buy-sizing-and-same-market-balancing-handoff),
  [`@docs/fixed-shares-overfill-and-price-floor.md` · Fixed-shares BUYs can fill far above their target: one fix, one retracted](fixed-shares-overfill-and-price-floor.md#fixed-shares-buys-can-fill-far-above-their-target-one-fix-one-retracted),
  [`@docs/leader2-strategy-redesign-handoff.md` · Leader 2 strategy redesign: proportional sizing, no per-direction cap, maker-only execution](leader2-strategy-redesign-handoff.md#leader-2-strategy-redesign-proportional-sizing-no-per-direction-cap-maker-only-execution),
  [`@docs/gtd-market-end-lookup-bug.md` · Post-only GTD maker retry: end_date_iso does not mean what the code assumes](gtd-market-end-lookup-bug.md#post-only-gtd-maker-retry-end_date_iso-does-not-mean-what-the-code-assumes),
  [`@docs/gtd-maker-expiry-too-short.md` · GTD maker fallback is now 100% non-functional: GTD_MAKER_EXPIRY violates the venue's real minimum](gtd-maker-expiry-too-short.md#gtd-maker-fallback-is-now-100-non-functional-gtd_maker_expiry-violates-the-venues-real-minimum),
  [`@docs/maker-only-wrong-market-identifier-bug.md` · maker_only path calls market_spec_for_gtd with token_id instead of condition_id](maker-only-wrong-market-identifier-bug.md#maker_only-path-calls-market_spec_for_gtd-with-token_id-instead-of-condition_id),
  [`@docs/maker-only-post-only-crosses-book-bug.md` · maker-only GTD orders always cross the book at exact best_ask, halting the whole service](maker-only-post-only-crosses-book-bug.md#maker-only-gtd-orders-always-cross-the-book-at-exact-best_ask-halting-the-whole-service),
  [`@docs/poll-resting-gtd-404-permanently-blocks-startup.md` · poll_resting_gtd's unhandled 404 permanently blocks service startup, with no existing recovery path](poll-resting-gtd-404-permanently-blocks-startup.md#poll_resting_gtds-unhandled-404-permanently-blocks-service-startup-with-no-existing-recovery-path),
  [`@docs/size-ratio-maker-only-share-scale-bug.md` · size_ratio sizing produces 4-decimal share counts that every maker-only GTD order rejects](size-ratio-maker-only-share-scale-bug.md#size_ratio-sizing-produces-4-decimal-share-counts-that-every-maker-only-gtd-order-rejects).
  Consult these for a specific regression, not as an independent task backlog.

## Maintenance conventions

- **One home per fact:** PLAN holds tasks/owners and links; PRs hold change details
  and verification; topic docs describe current behavior; ADRs explain owner
  tradeoffs with lasting constraints/high reversal cost; RELEASES records actual
  deployments/configuration changes and links durable evidence where available.
- **During development:** the coordinator updates PLAN on assignment, substantial
  blocking/unblocking, merge or cancellation. Agents isolate work in a separate worktree when needed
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
