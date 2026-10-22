# Current work

Iteration: establish one work overview and usable documentation entry points.
Migrated on 2026-10-23 from repository records; production was not queried.
[Latest deployment record](RELEASES.md) records a paused installation. This plan
neither authorizes a resume nor treats a merged change as deployed.

The coordinator assigns tasks here. Update the corresponding row on assignment,
substantive blocking/unblocking, merge completion or cancellation; keep ongoing
progress and verification in the PR. IDs stay stable; avoid reordering others'
rows. Empty PR/ADR cells mean no link has been established, not missing paperwork.
At iteration end remove completed rows once durable knowledge and evidence have
homes; Git/PR history retains the work. Unassigned follow-ups are not commitments.

| ID | Task / completion evidence | State | Owner | Branch / PR | Relevant reference / ADR |
|---|---|---|---|---|---|
| DOC-01 | Consolidate entry points, migrate STATUS, verify links and unchanged safety clauses | Ready for review | Documentation agent | `docs/governance-foundation` / [PR #10](https://github.com/karabobo/polycopy-engine/pull/10) | [Navigation](docs/README.md) |
| OPS-01 | Decide rollback procedure for migration 0023; verify binary/schema compatibility rather than assuming a symlink rollback | Owner decision needed | Owner; implementation unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md) |
| EXEC-01 | Verify current proportional SELL implementation/review/release status before scheduling remaining work | Needs verification | Unassigned | `fix/proportional-sell` (legacy record) | [Blueprint](docs/COPY_ENGINE_BLUEPRINT.md) |
| EXEC-02 | Decide whether the share-capped FAK canary is still needed; execution requires owner authorization | Owner decision needed | Owner | | [Canary evidence/procedure](docs/PHASE_0_5_CANARY_REPORT.md) |
| TEST-01 | Close reliability evidence gaps: real process kill/restart, end-to-end startup and operator command coverage | Backlog | Unassigned | | [Review evidence](docs/archive/concurrency-review-history.md) |
| PERF-01 | Measure live three-lane overlap/latency and tick_wait p90/p95 when an authorized observation window exists | Blocked on observation window | Unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md), [deployments](RELEASES.md) |
| FUND-01 | Measure venue balance-read lag and refusal/uncertain rates; do not infer block-bound settlement consistency | Backlog | Unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md) |
| REVIEW-01 | Obtain full review report and triage remaining Medium/Low items beyond M1/M2/M5 | Blocked on review report | Unassigned | | |
| RESEARCH-01 | Review leader 2/3/4 sizing, slippage, fees, latency, SELL following and P&L over an identified settings/window | Backlog | Unassigned | | [Research method](docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md) |
| INGEST-01 | Assess conflicting valid outcome indices between feeds and historical unsupported-index rows; sentinel rejection does not resolve or replay them | Backlog | Unassigned | | [Dual activity](docs/DUAL_ACTIVITY_EXECUTION.md), [deployment limits](RELEASES.md) |
| DOC-02 | Reconcile stale panel-plan claims and blueprint identity wording when those topics are next touched; verify unresolved actions before carrying them forward | Backlog | Unassigned | | [Panel plan](docs/OPS_PANEL_PLAN.md), [blueprint](docs/COPY_ENGINE_BLUEPRINT.md) |

Previously listed WS/REST, venue-funding and notification implementation rows
are not carried forward as pending releases: deployment/integration history
supersedes those stale entries. Detailed old review narratives remain in the
[review archive](docs/archive/concurrency-review-history.md) where useful;
other former status text remains in Git history at `4f714e5:docs/STATUS.md`.
