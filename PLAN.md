# Current work

Iteration: consolidate panel documentation and remove obsolete project-origin text.
Migrated on 2026-10-23 from repository records; production was not queried.
[Latest deployment record](RELEASES.md) records the verified deployment and its
observation limits. This plan neither authorizes a resume nor treats a merged
change as deployed.

The coordinator assigns tasks here. Update the corresponding row on assignment,
substantive blocking/unblocking, merge completion or cancellation; keep ongoing
progress and verification in the PR. IDs stay stable; avoid reordering others'
rows. Empty PR/ADR cells mean no link has been established, not missing paperwork.
At iteration end remove completed rows once durable knowledge and evidence have
homes; Git/PR history retains the work. Unassigned follow-ups are not commitments.

| ID | Task / completion evidence | State | Owner | Branch / PR | Relevant reference / ADR |
|---|---|---|---|---|---|
| OPS-01 | Decide rollback procedure for migration 0023; verify binary/schema compatibility rather than assuming a symlink rollback | Owner decision needed | Owner; implementation unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md) |
| EXEC-01 | Verify current proportional SELL implementation/review/release status before scheduling remaining work | Needs verification | Unassigned | `fix/proportional-sell` (legacy record) | [Blueprint](docs/COPY_ENGINE_BLUEPRINT.md) |
| EXEC-02 | Decide whether the share-capped FAK canary is still needed; execution requires owner authorization | Owner decision needed | Owner | | [Canary evidence/procedure](docs/PHASE_0_5_CANARY_REPORT.md) |
| EXEC-03 | FAK-first fallback pricing: use immutable original FAK ceiling and budget, align to market tick without a second leader-price floor; retain fixed shares, funding gates and existing retry lifecycle | Merged via PR #21; final CI passed. Separate failing-test/fix commits cover price-limit loss and fixed-share budget ratchet; 745 Rust tests and strict Clippy passed. No cancel/replace; not deployed | Codex | `codex/fak-fallback-pricing` / [PR #21](https://github.com/karabobo/polycopy-engine/pull/21) | [Shared funding](docs/SHARED_FUNDING.md) |
| EXEC-04 | Direct post-only pricing and bounded cancel/replace; preserve original price/budget/share limits, durable cancel confirmation and recovery, shared funding safety | Merged via PR #22; final PR CI passed and merge commit is e85f476. Owner-approved exact-order cancel acknowledgement plus later terminal matched quantity permits replacement only; old cash obligations remain until chain reconciliation. Test-first failure/replay/restart coverage; 761 Rust tests and strict Clippy passed. Additive migration 0031; not deployed | Codex | `codex/post-only-limited-repricing` / [PR #22](https://github.com/karabobo/polycopy-engine/pull/22) | [Shared funding](docs/SHARED_FUNDING.md) |
| TEST-01 | Close reliability evidence gaps: real process kill/restart, end-to-end startup and operator command coverage | Backlog | Unassigned | | [Review evidence](docs/archive/concurrency-review-history.md) |
| PERF-01 | Measure live three-lane overlap/latency and tick_wait p90/p95 when an authorized observation window exists | Blocked on observation window | Unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md), [deployments](RELEASES.md) |
| FUND-01 | Measure venue balance-read lag and refusal/uncertain rates; do not infer block-bound settlement consistency | Backlog | Unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md) |
| FUND-02 | Implement shared durable funding reservations, receipt debits, evidence-bound quiescent rebasing and recovery; retain versioned post-only GTD and FAK-first strategies | Main integration merged via PR #18. Activation integration merged via [PR #19](https://github.com/karabobo/polycopy-engine/pull/19); not deployed. Branch `fix/shared-funding-activation-prereq`: review must-fixes, expired pre-submit sweep, admission-close classification, health-proof negative control, off-path health renewal, `funding_control` operator tooling, in-engine startup activation bridge (restart check preserved; engine re-proves its own session; a restart with unfinished work defers and retries after the runner recovers, with accepted-GTD and expired-intent regressions; a maintenance request from a reconcile gate is durable and blocks auto-activation), and strictly read-only dry-run semantics. FAK taker-fill `OrderFilled` layout confirmed against six existing real fills. Remaining: FUND-03 window, owner canary and deploy authorization; deployment/activation owner-only | Codex | `fix/shared-funding-activation-prereq` | [Shared funding](docs/SHARED_FUNDING.md) |
| FUND-03 | Extend the zero-fill FAK absence window through submission plus the existing 30-minute settlement margin; preserve fresh cash anchors, 128-confirmation boundaries, dual-RPC controls and cash-flow vetoes | Merged via PR #20; 742 Rust tests, strict Clippy and CI passed. Nonzero FAK and GTD unchanged. Not deployed | Codex | `codex/funding-fak-window` | [Shared funding](docs/SHARED_FUNDING.md) |
| FUND-04 | Fix funding status totals for retained cancel holds and cross-process read-only health diagnostics; preserve trading-session and lease gates | Merged via [PR #23](https://github.com/karabobo/polycopy-engine/pull/23) at e0a8990 after two independent reviews and green CI; 764 local Rust tests and strict Clippy passed. Trading session/lease gates unchanged; not deployed | Codex | `codex/funding-diagnostics` | [Shared funding](docs/SHARED_FUNDING.md) |
| FUND-05 | Implement complete-history bootstrap and segmented reconciliation without skipping obligations or relaxing evidence | Merged via [PR #24](https://github.com/karabobo/polycopy-engine/pull/24) at a1f4537 after green CI and two independent reviews. Complete historical obligations, non-authoritative checkpoints and atomic adoption; 780 local tests and strict Clippy passed. Additive migration 0032; actual-provider/account dry run pending; not deployed | Codex | `codex/funding-history` | [Complete-history verification](docs/SHARED_FUNDING.md#complete-history-bootstrap-and-segmented-reconciliation) |
| REVIEW-01 | Obtain full review report and triage remaining Medium/Low items beyond M1/M2/M5 | Blocked on review report | Unassigned | | |
| RESEARCH-01 | Review leader 2/3/4 sizing, slippage, fees, latency, SELL following and P&L over an identified settings/window | Backlog | Unassigned | | [Research method](docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md) |
| INGEST-01 | Assess conflicting valid outcome indices between feeds and historical unsupported-index rows; sentinel rejection does not resolve or replay them | Backlog | Unassigned | | [Dual activity](docs/DUAL_ACTIVITY_EXECUTION.md), [deployment limits](RELEASES.md) |
| DOC-02 | Consolidate panel behavior/history, retain unresolved actions and remove obsolete identity text | Ready for review | Documentation agent | `docs/topic-consolidation` / [PR #11](https://github.com/karabobo/polycopy-engine/pull/11) | [Panel](docs/OPS_PANEL.md), [blueprint](docs/COPY_ENGINE_BLUEPRINT.md) |
| OPS-02 | Establish evidence for the panel apply/rollback workflow on the target host; local tests do not prove production use | Needs verification; any writes require owner scope | Unassigned | | [Panel](docs/OPS_PANEL.md) |
| OPS-03 | Assess pre-build disk checks and release-retention policy; current deploy script preserves old releases, so automatic deletion needs a separate decision | Backlog | Unassigned | | [Operations](docs/OPERATIONS.md) |
| CONFIG-01 | Identify whether the old local trading-config copy still exists and is used before proposing removal; verify old leader-setting requests against current intent | Needs verification | Unassigned | | [Historical plan](docs/archive/ops-panel-implementation.md) |
| ARCH-01 | Restore venue dependency direction and add a parsed-source regression; align runtime documentation and locked CI | Merged in PR #13; deployed a877a79 on 2026-10-24 (see RELEASES) | Codex | `codex/architecture-governance` / [PR #13](https://github.com/karabobo/polycopy-engine/pull/13) | [Blueprint](docs/COPY_ENGINE_BLUEPRINT.md) |
| ARCH-02 | Verified all source paths and endpoint IDs; qualified the shared library source mapping, corrected external flags and SQLx/scratch-copy relationships. Preserve runtime containers; shared-directory and external-endpoint recognition still limit the scanner | Model corrections complete; remaining scanner limitation documented | Codex | [PR #13 scope and evidence](https://github.com/karabobo/polycopy-engine/pull/13) | [Source mapping and interpretation](docs/COPY_ENGINE_BLUEPRINT.md#archyl-source-mapping-and-interpretation) |

Previously listed WS/REST, venue-funding and notification implementation rows
are not carried forward as pending releases: deployment/integration history
supersedes those stale entries. Detailed old review narratives remain in the
[review archive](docs/archive/concurrency-review-history.md) where useful;
other former status text remains in Git history at `4f714e5:docs/STATUS.md`.

RESEARCH-01 includes the old small-trade analysis before changing minimum trade
size. Archived setting requests require current verification. DOC-01 was merged
in [PR #10](https://github.com/karabobo/polycopy-engine/pull/10).
