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
| OPS-05 | Assemble official WS/REST/dedup, FUND-06 and PERF-03 into one locally built readiness candidate | Candidate prepared in draft PR #32: base `0db65f7` includes main `fc977c4` plus current-cash, RPC diagnostics and batch-proof patches. 896 Rust tests, strict Clippy, standalone ingest and 43 Python tests passed; code CI green on `0317edc`; 14 Linux release binaries built locally and packaged with hashes. Isolated proof applied all 1,881 classifications; 10 stored receipts replayed twice unchanged; reopen/restart closed admission and retained obligations. Activation blocked: 208 zero proofs hit the first provider 10-block log-range limit and retained cash exceeds baseline. Full reactivation remains unverified. Pending signals deferred; no merge, production deployment or activation | Codex | `codex/ws-funding-inflight-readiness` / [PR #32](https://github.com/karabobo/polycopy-engine/pull/32) | [Rollout readiness](docs/LATENCY_ROLLOUT_READINESS.md) |
| FUND-06 | Remove synchronous BUY balance reads (~220 ms observed); reuse local reservations and implement a bounded cash cutover | Merged to main via PR #30 (`54cbb09`): atomic cash generations (migration 0034), covered-receipt replay guard, retained obligations, cash-cutover dry-run/apply and startup/background recovery. 852 tests passed with default scheduling; strict Clippy passed. Periodic refresh waits for idle without blocking healthy GTD work. Current-cash activation unblock assigned to Codex (`codex/fund06-current-cash`, base `fc977c4`): remove historical detail dependency using authenticated terminal trade evidence plus existing exact receipts; retain unresolved cash, test BUY balance-call count, then isolated rehearsal. Timing follow-up (`codex/fund06-rehearsal-timing`) completed: the 300-second sample identifies serial repeated venue/RPC reads; batch/reuse implementation `12c3acc` on `codex/fund06-batch-proof` (base `2efa2fd`) passed 895 Rust tests and strict Clippy after test-first regressions; complete authenticated trade index, independent final snapshot and request-scoped pinned RPC reuse. Owner restarted the server; read-only verification confirms Linux x86_64 / glibc 2.39 and service inactive with no engine process. Local macOS ARM64 cross-build for Linux x86_64/glibc 2.28 completed in 72 seconds. Initial isolated run completed the first 185 obligations in 132 seconds versus the prior 300-second sample, then was deliberately stopped after 613 obligations to include the zero-proof fixed-block reuse regression/fix (`ecbce2b` / `a7de0e6`); 896 Rust tests and strict Clippy passed. Corrected local artifact completed all 1,881 obligations in 1,535 seconds and applied the cash generation only to the disposable copy. 208 zero-proof paths were refused by provider 0 at eth_getLogs: capability probes confirm its free plan accepts 10-block requests but refuses the current 100-block span. Retained obligations exceed the observed cash baseline, so BUY activation remains blocked. The private harness was corrected to read stored receipt_json: 10 receipts replayed twice without changes, and reopen/restart closed admission while retaining all obligations. Full reactivation is pending the RPC range compatibility fix. No server compilation, production changes or trading resume. Actual-account activation and measured live savings remain pending; PERF-03 subsequently merged via PR #31; not deployed or activated; production unchanged | Codex | `codex/funding-cash-cutover` / [PR #30](https://github.com/karabobo/polycopy-engine/pull/30) | [BUY latency cutover plan](docs/SHARED_FUNDING.md#buy-latency-cutover-plan-proposed-not-implemented) |
| EXEC-05 | Prevent premature GTD accounting: polling, recovery and cancel confirmation require settled fill evidence; retain unresolved obligations and restart idempotency. Historical correction is design only | Merged to main via PR #29 (6cd1172); failing regressions reproduced before fixes; complete maker settlement gates polling/recovery/cancel confirmation, retains unresolved obligations and restart idempotency. 826 tests, strict Clippy and PR CI passed; historical correction remains a proposal. Not deployed; production unchanged | Codex | `fix/gtd-settlement-accounting` / [PR #29](https://github.com/karabobo/polycopy-engine/pull/29) | [Shared funding](docs/SHARED_FUNDING.md) |
| OPS-04 | Owner-authorized deploy and trading resume of reviewed main `e47e223`; preserve risk settings and existing venue-balance funding path | Completed: deployed `e47e223` and resumed at 14:13 CST on 2026-10-26; schema 33, single engine and feed recovery verified. Existing funding/strategy configuration preserved; no fresh-fill timing sample yet | Codex | `codex/deploy-main-20261026` | [Operations](docs/OPERATIONS.md), [releases](RELEASES.md) |
| OPS-01 | Decide rollback procedure for migration 0023; verify binary/schema compatibility rather than assuming a symlink rollback | Owner decision needed | Owner; implementation unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md) |
| EXEC-01 | Verify current proportional SELL implementation/review/release status before scheduling remaining work | Needs verification | Unassigned | `fix/proportional-sell` (legacy record) | [Blueprint](docs/COPY_ENGINE_BLUEPRINT.md) |
| EXEC-02 | Decide whether the share-capped FAK canary is still needed; execution requires owner authorization | Owner decision needed | Owner | | [Canary evidence/procedure](docs/PHASE_0_5_CANARY_REPORT.md) |
| EXEC-03 | FAK-first fallback pricing: use immutable original FAK ceiling and budget, align to market tick without a second leader-price floor; retain fixed shares, funding gates and existing retry lifecycle | Merged via PR #21; final CI passed. Separate failing-test/fix commits cover price-limit loss and fixed-share budget ratchet; 745 Rust tests and strict Clippy passed. No cancel/replace; code deployed in `e47e223` on 2026-10-26 (see RELEASES) | Codex | `codex/fak-fallback-pricing` / [PR #21](https://github.com/karabobo/polycopy-engine/pull/21) | [Shared funding](docs/SHARED_FUNDING.md) |
| EXEC-04 | Direct post-only pricing and bounded cancel/replace; preserve original price/budget/share limits, durable cancel confirmation and recovery, shared funding safety | Merged via PR #22; final PR CI passed and merge commit is e85f476. Owner-approved exact-order cancel acknowledgement plus later terminal matched quantity permits replacement only; old cash obligations remain until chain reconciliation. Test-first failure/replay/restart coverage; 761 Rust tests and strict Clippy passed. Additive migration 0031; code deployed in `e47e223` on 2026-10-26 (see RELEASES); no strategy override activated during deployment | Codex | `codex/post-only-limited-repricing` / [PR #22](https://github.com/karabobo/polycopy-engine/pull/22) | [Shared funding](docs/SHARED_FUNDING.md) |
| TEST-01 | Close reliability evidence gaps: real process kill/restart, end-to-end startup and operator command coverage | Backlog | Unassigned | | [Review evidence](docs/archive/concurrency-review-history.md) |
| PERF-01 | Measure live three-lane overlap/latency and tick_wait p90/p95 when an authorized observation window exists | Blocked on observation window | Unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md), [deployments](RELEASES.md) |
| PERF-02 | Add immediate ingestion wakeups while other lanes are in flight and advisory execution-wait breakdown; test first, retain timer fallback, durable ownership, serialization and funding gates | Merged via PR #28 at `03e6f17` after review and green CI. Notification regression reproduced on base; 812 all-feature tests, strict Clippy and standalone ingest check passed. Timer fallback, replay/serialization/funding coverage and first-execution-only timing retained. No migration; deployed in `e47e223` on 2026-10-26; trading resumed (see RELEASES) | Codex | `codex/runner-wakeup-timing` / [PR #28](https://github.com/karabobo/polycopy-engine/pull/28) (base `74303d8`) | [Concurrency](docs/CONCURRENT_EXECUTION.md) |
| PERF-03 | Separate ordered decisions/reservations/accounting from bounded in-flight network requests; attribute results by durable order identity | Merged to main via PR #31 (`fd263b5`), after FUND-06 PR #30; coordinator fixed stored-capacity overflow, panel preview and token-ID ordering; 879 tests and strict Clippy passed. Main integration CI passed; migration 0035, opt-in account capacity; not deployed or activated. Synthetic acceptance and reused lifecycle evidence documented; live latency/process-kill/HTTP peak not proven | Codex final review / mcode initial implementation | `codex/perf03-mcode-implement` / [PR #31](https://github.com/karabobo/polycopy-engine/pull/31) (FUND-06 merged first; main integration CI passed) | [Implementation and acceptance](docs/PERF_03_IMPLEMENTATION.md), [Concurrency](docs/CONCURRENT_EXECUTION.md) |
| FUND-01 | Measure venue balance-read lag and refusal/uncertain rates; do not infer block-bound settlement consistency | Backlog | Unassigned | | [Concurrency](docs/CONCURRENT_EXECUTION.md) |
| FUND-02 | Implement shared durable funding reservations, receipt debits, evidence-bound quiescent rebasing and recovery; retain versioned post-only GTD and FAK-first strategies | Main integration merged via PR #18. Activation integration merged via [PR #19](https://github.com/karabobo/polycopy-engine/pull/19); code deployed in `e47e223` on 2026-10-26 (see RELEASES). Branch `fix/shared-funding-activation-prereq`: review must-fixes, expired pre-submit sweep, admission-close classification, health-proof negative control, off-path health renewal, `funding_control` operator tooling, in-engine startup activation bridge (restart check preserved; engine re-proves its own session; a restart with unfinished work defers and retries after the runner recovers, with accepted-GTD and expired-intent regressions; a maintenance request from a reconcile gate is durable and blocks auto-activation), and strictly read-only dry-run semantics. FAK taker-fill `OrderFilled` layout confirmed against six existing real fills. FUND-03 is integrated; shared funding remains unenrolled. Actual-provider/account evidence and any required owner-approved canary remain prerequisites for separate activation | Codex | `fix/shared-funding-activation-prereq` | [Shared funding](docs/SHARED_FUNDING.md) |
| FUND-03 | Extend the zero-fill FAK absence window through submission plus the existing 30-minute settlement margin; preserve fresh cash anchors, 128-confirmation boundaries, dual-RPC controls and cash-flow vetoes | Merged via PR #20; 742 Rust tests, strict Clippy and CI passed. Nonzero FAK and GTD unchanged. Code deployed in `e47e223` on 2026-10-26 (see RELEASES); shared funding remains unenrolled | Codex | `codex/funding-fak-window` | [Shared funding](docs/SHARED_FUNDING.md) |
| FUND-04 | Fix funding status totals for retained cancel holds and cross-process read-only health diagnostics; preserve trading-session and lease gates | Merged via [PR #23](https://github.com/karabobo/polycopy-engine/pull/23) at e0a8990 after two independent reviews and green CI; 764 local Rust tests and strict Clippy passed. Trading session/lease gates unchanged; code deployed in `e47e223` on 2026-10-26 (see RELEASES); shared funding remains unenrolled | Codex | `codex/funding-diagnostics` | [Shared funding](docs/SHARED_FUNDING.md) |
| FUND-05 | Implement complete-history bootstrap and segmented reconciliation without skipping obligations or relaxing evidence | Merged via [PR #24](https://github.com/karabobo/polycopy-engine/pull/24) at a1f4537 after green CI and two independent reviews. Complete historical obligations, non-authoritative checkpoints and atomic adoption; 780 local tests and strict Clippy passed. Additive migration 0032; actual-provider/account dry run pending; code deployed in `e47e223` on 2026-10-26 (see RELEASES); shared funding remains unenrolled | Codex | `codex/funding-history` | [Complete-history verification](docs/SHARED_FUNDING.md#complete-history-bootstrap-and-segmented-reconciliation) |
| REVIEW-01 | Obtain full review report and triage remaining Medium/Low items beyond M1/M2/M5 | Blocked on review report | Unassigned | | |
| RESEARCH-01 | Review leader 2/3/4 sizing, slippage, fees, latency, SELL following and P&L over an identified settings/window | Backlog | Unassigned | | [Research method](docs/POLYMARKET_PUBLIC_OUTCOME_AND_PNL_RESEARCH.md) |
| INGEST-01 | Assess conflicting valid outcome indices between feeds and historical unsupported-index rows; sentinel rejection does not resolve or replay them | Backlog | Unassigned | | [Dual activity](docs/DUAL_ACTIVITY_EXECUTION.md), [deployment limits](RELEASES.md) |
| INGEST-02 | Prioritize reducing signal identity ambiguity; assess pending-first discovery and redundant Activity WS without production changes | Read-only comparison and offline group-association prototype complete. Added an active BTC 5-minute research address for a separate 45-minute window; dual-RPC receipt closure and second-exchange replay verified. Historical duplicate-field fills can be preserved as complete groups; paging, price discrepancies and SELL cash direction remain explicit. Research prerequisites integrated via PR #25; durable execution integration is tracked in INGEST-03. No deployment or trading resume | Codex | `codex/pending-signal-observation` (base `eb721fb`) | [Read-only results and ambiguity reduction](docs/PENDING_SIGNAL_LONG_REPORT.md), [primary sources](docs/PENDING_SIGNAL_LONG_SOURCES.md), [signal design](docs/PENDING_SIGNAL_DESIGN.md) |
| INGEST-03 | Durable Activity fill groups, confirmed member identities and unique per-account execution rights; test cross-source replay, partial fills and restart recovery | Merged via PR #25 at aef80e6 after green PR CI and two independent reviews; 797 local Rust tests, strict Clippy and 10 offline decoder tests passed. Additive migration 0033. Automatic extra-member confirmation requires explicit signal RPC configuration; aggregate-only conflicts remain unresolved. Standalone `ingest` build failure recorded at this integration is addressed separately in BUILD-01. Deployed in `e47e223` on 2026-10-26; trading resumed (see RELEASES) | Codex | `codex/signal-group-entitlements` / [PR #25](https://github.com/karabobo/polycopy-engine/pull/25) | [Signal ingestion](docs/DUAL_ACTIVITY_EXECUTION.md) |
| INGEST-04 | Official Activity WS connection pool and connection-level observation; preserve group claims, restart idempotency and financial gates | Merged via PR #27 at 0e7ac64 after green CI and diff review. Independent reader leases, bounded receiver queue, durable connection provenance and read-only coverage reports; loopback tests cover duplicate delivery, disconnect, reconnect, database reopen, abort and SQLite lock delay. 807 all-feature tests, strict Clippy, standalone ingest all-target check and 167 ingest library tests passed. This PR adds no migration or pending execution. Deployment preparation checked stopped service and schema 26; full main rollout requires 0027–0033 and separate funding/signal RPC activation checks. Deployed in `e47e223` on 2026-10-26; trading resumed (see RELEASES) | Codex | `codex/activity-ws-multiconnection` / [PR #27](https://github.com/karabobo/polycopy-engine/pull/27) | [Signal ingestion](docs/DUAL_ACTIVITY_EXECUTION.md) |
| BUILD-01 | Fix standalone `ingest` compilation without enabling execution; preserve shared budget-window validation bounds | Merged via PR #26 at a023c0d after green PR CI and diff review; standalone ingest all-target compilation and 161 ingest library tests passed; 798 all-feature tests and strict Clippy passed. CI regression was committed and reproduced both missing execution-gated imports before the fix. Budget-window values and public constant paths preserved. No migration; deployed in `e47e223` on 2026-10-26; trading resumed (see RELEASES) | Codex | `codex/standalone-ingest-build` / [PR #26](https://github.com/karabobo/polycopy-engine/pull/26) | [Blueprint](docs/COPY_ENGINE_BLUEPRINT.md) |
| DOC-02 | Consolidate panel behavior/history, retain unresolved actions and remove obsolete identity text | Ready for review | Documentation agent | `docs/topic-consolidation` / [PR #11](https://github.com/karabobo/polycopy-engine/pull/11) | [Panel](docs/OPS_PANEL.md), [blueprint](docs/COPY_ENGINE_BLUEPRINT.md) |
| OPS-02 | Establish evidence for the panel apply/rollback workflow on the target host; local tests do not prove production use | Needs verification; any writes require owner scope | Unassigned | | [Panel](docs/OPS_PANEL.md) |
| OPS-03 | Assess pre-build disk checks and release-retention policy; current deploy script preserves old releases, so automatic deletion needs a separate decision | Backlog | Unassigned | | [Operations](docs/OPERATIONS.md) |
| CONFIG-02 | Make the operational leader/address roster easy to add, edit, disable, archive and restore while retaining ledger identity/history | Planning only, requested 2026-10-29. Existing config apply already supports membership changes; assess panel/archive UX and pending-work semantics before implementation. Independent of FUND-06/PERF-03 | Unassigned | | [Mutable leader roster](#mutable-leader-roster), [Panel](docs/OPS_PANEL.md), [ADR 0001](docs/adr/0001-trading-config-apply-is-declarative.md) |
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

## FUND-06 current-cash activation unblock (2026-10-30)

Timing follow-up implemented in `codex/fund06-rehearsal-timing` at base
`424d2fe`: opt-in stage/obligation/RPC progress, independent order-detail and
trade-page timings, and cancellation-safe records. Red tests preceded both
implementation slices. Full gate: 892 tests passed, strict Clippy passed.
Progress omits account/order/token/endpoint identifiers and never constructs a
partial proof or changes cash release. The coordinator completed a 300-second
isolated timing run: 185 of 1,881 obligations completed and the 186th was
cancelled cleanly. Detail/history CLOB reads consumed 54.45% of wall time;
RPC consumed 43.32%, including only 1.00% wall time in 429 backoff. The observed
bottleneck is serial repeated reads (about 1.6 seconds per obligation), not a
single stuck order or primarily rate-limit backoff. No baseline was applied;
cash mode remains off and the source snapshot is unchanged. The coordinator
independently clean-rebuilt 892 tests and strict Clippy successfully.
Next proposal, not implemented: batch authenticated trades indexed by order and
reuse request-scoped pinned block/receipt/static-binding evidence, retaining all
1,881 obligations, fresh final balance/venue checks and atomic apply. See the
[bounded timing result](docs/SHARED_FUNDING.md#bounded-cash-initialization-timing-2026-10-30).
No production change, activation, deployment or historical correction.

Owner: Codex; branch `codex/fund06-current-cash`, base reviewed main `fc977c4`.
Implementation verified locally: historical-detail 404 and missing-fee refusal
were reproduced in separate failing-test commits before fixes. Full gate: 888
tests passed; strict Clippy passed. The BUY no-balance-call acceptance covers
FAK fill, FAK-to-GTD fallback and direct post-only. Isolated account rehearsal passed the venue audit but full proof stopped on
an RPC HTTP error; no baseline was applied. Follow-up reproduced ZAN HTTP 429
with an explicit per-second CU rate-limit response; the same receipt succeeded
three times with pacing. Bounded read-only HTTP 429 backoff is implemented after
a failing regression; 888 tests and strict Clippy pass. The isolated full run
passed venue audit but reached its 1,200-second bound before producing a complete
proof. No baseline was applied; actual-account apply/replay/reopen remains
unverified. That earlier run had no per-obligation progress. The later
300-second instrumented run above now attributes the dominant sampled cost to
serial repeated venue and RPC reads; do not widen history governance.
No deployment, activation or production write.
Reuse the existing current-balance baseline, reservations and replay guards.
Remove historical order-detail availability as a prerequisite when authenticated
trade evidence and exact mature receipts establish covered cash. Do not infer
zero fill from missing history, retire unresolved obligations, alter lots, or
change runtime risk limits. No deployment or production changes.

Acceptance: first reproduce historical-detail 404 with available paginated
trades; verify incomplete/pending/conflicting evidence retains obligations;
cover FAK and expired GTD, old-receipt replay and restart; demonstrate zero
synchronous collateral reads in both BUY strategies with shared funding active.
Run full tests and strict Clippy, then repeat isolated account cutover/apply/
reopen verification. Live latency savings remain unmeasured until authorized
activation. Do not expand this work into historical position reconstruction.

## BUY latency implementation sequence

Agreed direction (2026-10-29): shared funding and bounded in-flight requests
are complementary. Ordered cash mutations do not require serial network waits.
Keep these as two implementation steps, not one combined rewrite.

1. **FUND-06 first — remove the synchronous BUY balance read.** Complete atomic
   cash-baseline initialization, durable covered-receipt replay protection and
   startup/background integration using the existing shared reservations. Both
   FAK-first (including GTD fallback) and direct post-only retain their original
   price limits, fixed shares and funding constraints. The observed roughly
   220 ms per BUY is the removable request cost, not a measured end-to-end
   improvement from this implementation. Historical position attribution work
   remains separate from this latency goal.
2. **PERF-03 next — shorten the submission entry and track bounded in-flight
   work.** Persist the decision, reserve funds and record submission ownership
   in short ordered transactions before sending. End the database transaction
   before network I/O. Subject to available funding and concurrency limits,
   independent orders may overlap their network requests; responses are
   attributed by durable attempt/order identity and applied atomically and
   idempotently, regardless of arrival order. Reuse the funding module rather
   than introducing a second balance or reservation authority.

The current runner already overlaps work across lanes and refills idle lanes;
its one-operation-per-lane rule can still make unrelated orders on the same
lane wait behind a slow request. PERF-03 should separate this network wait from
ordered admission while preserving dependency serialization for
`(account_id, token_id)`. Sending a request alone does not make dependent work
safe to run. Do not alter the persisted schedule while non-terminal work exists.
An uncertain submission keeps its cash obligation and is recovered by exact
order lookup; it is neither an automatic release nor permission to submit a new
order. Confirmed receipts move reserved cash into accounted spend exactly once.
Restart recovery must retain in-flight ownership and prevent duplicate execution.

Verification for PERF-03 starts with regressions for reversed response order,
shared-account reservation contention, timeout/late receipts, duplicate replies,
restart recovery and same-token dependencies. Demonstrate that a slow request
does not block eligible independent work and that the in-flight limit is enforced.
Measure scheduling wait separately from submission RTT: overlap targets queueing,
not the venue's own response time. Compare live outcomes only in a separately
authorized rollout/observation window; neither item authorizes deployment,
activation or production changes. Use the short-entry/state-machine design idea
without importing Nautilus adapter code, dependencies or builder attribution.

## PERF-03 implementation slices (implementation complete; review pending)

Scope agreed 2026-10-30: reduce scheduling wait behind independent network
requests after FUND-06. Keep FUND-06 review isolated; implementation must include
its reviewed fixes before integration. No deployment or cash activation is
included. No new order forms, pricing changes, historical corrections or roster
changes. Reuse existing attempt transitions and cash authority; do not build a
second order ledger or add network calls to the signal hot path.

### 1. Prove the scheduler change with failing regressions

Use deterministic venue barriers, not timing sleeps: two independent token/market
heads on the same persisted shard; hold A's response and require B to reach the
venue before releasing A. Verify the global bound, same-token persisted ordering,
same-market exclusion, earliest-deadline selection among eligible heads, and no
starvation of due polls/recovery. Commit and run failures before implementation.
Keep the current legacy scheduler behavior covered when the option is disabled.

### 2. Separate lane assignment from active-work capacity

Keep shard algorithm/version/lane count unchanged. Select eligible token queue
heads beyond the first busy head on a shard. Acquire intent ownership and
nonblocking token/market ownership in the existing total order; skip blocked
candidates without letting waiting tasks consume all available capacity. These
existing dependency guards remain held through execution/result application.

Introduce an explicit bounded active-work capacity independent of shard count;
wire it through unified Trading Config with validation, a compatibility default
that retains the existing scheduler, and startup application for the first slice.
No live concurrency resizing in this slice. Maintain a separate bounded lookup
budget so submissions cannot starve recovery/polling; document the combined
network bound, including each strategy's sequential fallback/retry calls.
Do not create an unbounded queue of spawned futures or reserve cash for work
waiting indefinitely for capacity.

Enhanced overlap requires shared-funding admission for the account; keep the
existing path for unenrolled accounts. Ordered decision/preparation/reservation
and durable submission marking must finish before network submission, with no
DB transaction held over HTTP. Recheck deadline, admission and health at the
existing submission boundary. Preserve full cash obligations until the existing
verified lifecycle authorizes their conversion/release. FAK fallback and direct
post-only cancel/replace remain sequential within each intent.

### 3. Independently apply results and recover ownership

Reuse durable intent/attempt/order identities and atomic idempotent receipt
application. In-memory completion only wakes the scheduler; it is not evidence
that an order failed or funds can be released. Release capacity on completion
without dropping a possibly submitted obligation. Timeout, task cancellation or
panic after submission marking retains uncertainty and follows exact-order
recovery; it must not cause a new envelope to be sent automatically.

Add reversed-response, duplicate/late response, shared-cash contention and
transaction-failure regressions. Reopen a real test database at preparation,
submission-marking and post-send/pre-apply boundaries; verify single execution
ownership and exactly-once accounting. Exercise GTD polling and cancellation
alongside new work, including admission closure while requests are in flight.
Existing fail-closed startup rules remain in force for uncertain submissions.

### 4. Validate queueing benefit and hand off

Run the full test suite and strict Clippy. Compare old/new scheduling with the
same deterministic workload and venue delays: independent same-shard work should
start before a slow response, total capacity must remain bounded, and dependent
work must not overtake. Report ready_wait, capacity/dependency waits, submit RTT,
completed/uncertain counts and cash invariants separately. Keep existing timing
field meanings; add capacity wait observation only if it cannot be derived.

Update CONCURRENT_EXECUTION and OPS_PANEL with the implemented contract, option
and rollback behavior in the implementation PR. Do not claim venue RTT or live
p95 improvement from simulated tests. A separately authorized rollout compares
with FUND-06 active and the enhanced scheduler disabled first, then enables the
scheduler, so balance-read removal and queueing gains remain distinguishable.

## Mutable leader roster

Requested 2026-10-29; plan only. Here "roster" means the configured leaders and
wallet aliases, not deletion of the execution database. Clarify a different
roster/database target before implementing if the owner means another store.

Current behavior already permits adding leaders, changing policies/display names,
and adding/removing enabled wallet aliases through Trading Config. Omitted
leaders and aliases are disabled rather than physically deleted (ADR 0001).
Leader identity is referenced by events, intents and position lots; retaining
those rows does not require keeping the leader on the active operational list.

Proposed scope:
- Reuse the existing config-apply and panel preview workflow for membership
  changes. Present add, disable, archive/remove-from-active-list and restore as
  clear operations. Keep archived entries available in history and avoid
  unintentionally reactivating them when exporting/reapplying configuration.
- Preserve stable leader IDs and historical wallet attribution. Change display
  names independently; do not repurpose an old leader identity for a new trader.
- Specify what happens to already planned work and existing positions when a
  leader is disabled: new-entry admission, pending/unsubmitted intents, accepted
  orders, recovery and later SELL following must have explicit semantics. Keep
  outstanding order recovery and cash obligations intact. Do not silently assume
  disabling a leader means flattening its positions or releasing its reservations.
- Validate disable/restore, alias changes/conflicts, configuration round trips,
  historical attribution and restart behavior with regression tests before code
  changes. This is separate from shared-funding activation and not a prerequisite
  for the BUY latency work.

Initial effort assessment: ordinary membership/policy changes are already
supported and low effort; a clear archive/restore panel workflow is small to
medium scope, subject to configuration round-trip behavior. Live hot reload and
new exit-only behavior are separate medium-scope extensions, not implied here.
Physical deletion of referenced leader/history rows is a larger data-lifecycle
change and is not needed to make the roster adjustable; it is outside this plan.
No production configuration or database changes are authorized by this entry.
