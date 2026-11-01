# Work status

Funding decisions, implementation/deployment records, historical reviews and follow-ups. Update it in the same commit that opens or closes an item. Keep real identifiers (addresses, order or transaction hashes, token ids) out of this file.

Task-specific handoff documents are named in their corresponding record.

## Duplicate-signal incident (2026-10-20)

The owner requested a pause and a fix after read-only inspection found that
the same fill's WS outcome index was 1 while some REST observations reported
999. Since the existing canonical identity includes the index, unresolved REST
rows created additional executable events. This is an ingestion defect, not
cross-lane execution of one token: that token stayed serialized as required.

The [official Data API v2 conventions](https://data-api.polymarket.com/v2/docs)
describe 999 as an unable-to-label sentinel, not an outcome. The production
SDK still uses the older `/activity` route; that v2 statement is context, not
a claim that both routes have identical schemas. The fix fails closed on the
observed unsupported index rather than inferring a value from `Down`/`No`.

Production admission was paused at 15:23 CST using the existing operator;
the engine exited with its expected fuse status, no unfinished attempts or
open cases remained, and a consistent schema-26 backup was retained. The owner
subsequently authorized deploying the repair while retaining this pause;
there is still no authorization to resume trading.
Previously booked duplicate fills are real holdings and are not reversed,
deleted, or sold by this repair.

The source fix rejects unsupported indices before any durable event,
observation or execution-queue write, at the shared WS/REST ingestion boundary.
It preserves valid canonical keys, price precision, policy and trading paths;
there is no schema/vendor change or added network call. A red-first test uses
the real REST DTO, backfill, planner and runner against a synthetic venue to
reproduce the second submission. REST-first/WS-first and corrected replays,
both ingress sources, invalid-index boundaries and all empty financial tables
are covered. All 670 locked all-features Rust tests, all-target Clippy and
43 Python tests pass. Two independent reviews passed (94/100 and 96/100).
PR #8 merged as `a2e908b` after every PR CI job passed; the post-merge main CI
also passed. The production host completed its native release build in
10m 09s and made that release current on 2026-10-20 at 15:52 CST. All ten
expected ELF binaries, the compiled guard and embedded source provenance
were verified. The new read-only control binary reports the retained pause;
no engine service was started. Every database table, the trading configuration
and installed notifier were unchanged. This verifies a paused installation,
not live execution of the fix. See `@RELEASES.md` — “a2e908b — 2026-10-20 15:52 (trading remains paused)”. It does not resolve a
different defect where two sources disagree between otherwise valid 0/1
indices, and does not rewrite or requeue historical unsupported-index rows.

## Current funding decision (2026-10-16)

Production authorization update (2026-10-19): the owner explicitly permits
confirmed service/configuration/database operations by agents and requests
three execution lanes. Applied on 2026-10-20 at 14:57 CST: the existing
`10fc66e` engine restarted with persisted `lane_count = 3`, one process and
unchanged shard algorithm/version. An administrative pause drained the runner;
the locked operator rechecked all gates, made a verified private backup, then
changed only the schedule count/timestamp. All other tables were fingerprinted
unchanged before restart. Binary and trading configuration checksums matched;
WS connected, both REST cursors advanced, and fuse/case/queue checks were clear.
No post-switch order has arrived in the initial verification window, so live
three-lane overlap/latency is not yet measured. Unrelated primary-checkout files
remain untouched. See `@RELEASES.md` — “Configuration only: three lanes — 2026-10-20 14:57” and `@docs/OPERATIONS.md` — “Change execution lane count”.

The owner accepts the existing production reliance on venue collateral/allowance
and venue funds checks. The review rows in `@docs/STATUS.md` — “Historical concurrency reviews” retain historical findings; the permanent
shadow-spend model and its chain-evidence merge gate are superseded. This does
not remove rolling budgets, active reservations, the fuse or uncertain-order
recovery, and does not authorize production deployment.

Implementation verification: the fixed-size follow-on BUY regression was
committed red on the preceding base, then passed after the removal. The same
regression verifies that new receipts create no shadow rows and inherited rows
remain untouched without reducing available collateral. The full locked,
all-features suite passes 646 tests (including 38 concurrency integration
tests), and all-target Clippy with warnings denied passes. The count is lower
because obsolete shadow-retirement tests were removed, not skipped. No new
migration, vendor change, network call on the hot path or production change.

PR CI follow-up (2026-10-17): the credential scan failed before scanning because
the pinned Gitleaks action requires `GITHUB_TOKEN` for pull requests. Pass the
automatic job token, grant this job only contents/PR read access, and disable
PR comments. The failed CI run is the reproduction; merge remains conditional
on the replacement run passing all jobs.

## Implementation records

These rows preserve the recorded branch and review labels. They are not a
newly verified task queue; the accepted funding decision is in `@docs/STATUS.md` — “Current funding decision (2026-10-16)”.

| Item | Owner | Branch | Notes |
|---|---|---|---|
| Dual WS/REST execution and reconciliation | reviewer | `codex/rest-ws-execution`, off deployed `3401090` | Fresh REST signals share canonical events and intents with WS. Durable planning queue covers events behind the cursor; duplicate source observations retain each fill. Migration 0026; Independent per-alias polling, completion cursors and source-health gates are implemented; defaults to two seconds without overriding explicit intervals. Review follow-up stages REST observations, checkpoints split windows, and preserves legacy source-observation uniqueness. Interrupted passes retain a conservative decision bound for unstaged tails and overlapping WS observations, without replacing actual source receipt metadata. 666 tests and all-target Clippy pass; third-round independent dual review passed with no must-fix or should-fix findings. Awaiting owner review and release. No production changes. |
| Venue funding without permanent shadow holds | implementation | `codex/concurrent-venue-funding`, off `a40dfc2` | Removes shadow spends from admission and receipt recording, and removes the periodic retirement worker. Active reservations are still checked inside the decision transaction; normal GTD queries and restart recovery remain. Historical migrations are unchanged; existing shadow rows are ignored, never deleted. Regression: a second fixed-size BUY remains possible after the venue reports the first deduction. Obsolete shadow-model tests are removed; core concurrency, token/market serialization, budgets, gate, replay and shutdown tests stay. |
| Collateral prerequisite evidence, three parallel checks | reviewer | `codex/collateral-evidence-verification`, off `62ffacd` | `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “11. Primary-source verification, 2026-10-15” records first-party sources and local code checks. Official token source/deployment map establishes pUSD and six decimals, without live account metadata verification. Keccak verification resolves the alleged topic conflict as V1 versus V2; the existing V2 topic and layout agree with official source, while its fill proof covers principal only. Balance getter and refresh endpoints are distinct; the local parser accepts both allowance response shapes. Official docs describe checks, open-order reservations and settlement lifecycle, but no snapshot-bound concurrent admission guarantee was found. Read/write client identity and ledger startup binding exist; actual holder, known allowance values, external signatures and proxy control remain unverified. EIP-1898 and Polygon milestone/finalized documentation are linked for provider evaluation. Documentation only; no runtime or schema change, no production access, no release or multi-lane approval. |

## Deployment records

These entries summarize completed deployments. Release details are in
`@RELEASES.md` — “Production releases”.

| Item | Owner | Branch | Notes |
|---|---|---|---|
| Feishu source and refusal details | deployed | `codex/notify-execution-reasons`, off `0afba6c` | PR #6 merged after green CI and dual final review. Red-first regressions cover REST participation, mixed batches, refusal amounts and market context. Only currently record-only REST is summarized; absent work does not prove expiry. Cards distinguish rolling limits, per-order principal, collateral, market minimums, duplicate direction and stale signals; recorded amounts show need/remaining/shortfall. Safe REST Debug parsing fills missing WS metadata; refusal counts survive threshold crossings. 27 Python tests, 668 Rust tests and all-target Clippy pass. Notifier `405c532` deployed 2026-10-19 02:02 with cursor preserved and script checksum verified. Trading engine process/config unchanged; no migration. Existing global send cap retained. See `@RELEASES.md` — “Notifier only: 405c532 — 2026-10-19 02:02 (`codex/notify-execution-reasons`)”. |
| GTD poll can starve the sole database connection | deployed | `codex/gtd-pool-progress`, off `0ecd736` | Reproduced the pool timeout with one lane. Bounded independent GTD tasks now progress during scheduler DB waits and retain the existing outcome/fuse handler; an abort-on-drop guard cancels them when the scheduler exits. Two red-first regressions cover progress without resubmission and cancellation. All 668 tests, all-target Clippy, dual independent review and PR CI pass; PR #4 merged. Owner-authorized native deployment of `10fc66e` on 2026-10-18, followed by evidence-backed recovery of four expired GTD fills through existing operator commands. All four intents completed and all cases closed before resuming the fuse and restarting at 23:42. See `@RELEASES.md` — “10fc66e — 2026-10-18 23:42 (`codex/gtd-pool-progress`)”. No migration, policy change or lane-count change. |
| Concurrent execution, first phase | deployed | `codex/concurrent-execution` | Lane dispatcher, atomic funding admission, GTD fetch/apply split and observability, built on `efa7047` and integrated with the accepted venue-funding model. Owner-authorized activation on 2026-10-20 sets `execution_schedule.lane_count` to 3 using the existing `10fc66e` binary. Design and residual risks: `@docs/CONCURRENT_EXECUTION.md` — “Concurrent execution: design, protocol and review notes”; live overlap/latency measurement remains a follow-up. |

## Historical concurrency reviews

The first through tenth review rounds are retained as implementation history.
Their shadow-spend gates and pending-review language were superseded by
`@docs/STATUS.md` — “Current funding decision (2026-10-16)”; they do not define current merge or funding requirements.

| Item | Owner | Branch | Notes |
|---|---|---|---|
| First-phase review: six P1s | reviewer | `abfb065`, `cf7fb21` | The first review returned six P1s and a do-not-merge verdict. All six are addressed; each has a named regression test, and five of the six were confirmed to fail with their fix reverted. P1-6's specific failure mode (a leaked write transaction poisoning the pool) could **not** be reproduced: SQLx resets a SQLite connection when it returns one to the pool. The transaction is now a real `Transaction` anyway, so rollback is explicit and covers cancellation. Awaiting re-review. |
| Second-phase review: four P1s | reviewer | this branch, off `75ac2a1` | The re-review returned four P1s on top of the first phase, plus a request to retract the P1-6 framing. All four are addressed; each has a named regression test, and the fix for each was confirmed to fail with the fix reverted. P2-1 binds `next_read_sequence` to the persisted `last_applied_read_seq` watermark so a restart cannot issue sequences below the persisted floor. P2-2 makes the scheduler's timer arm a real `select!` participant, so an idle lane can pick up mid-drain signals instead of waiting on the slow lane. P2-3 adds a per-attempt `last_polled_at` cooldown on the GTD poll queue so perpetually resting intents cannot starve the rest. P2-4 binds spend retirement to `created_at <= observed_at` of the snapshot, so a spend committed after the figure was read cannot be retired by an unrelated decrease. The P1-6 regression test now only guards the ledger invariant (failed admission leaves no decision, no reservation, and the pool is immediately usable again); the original "leaked transaction poisons the pool" claim is retracted, as the driver-level symptom could not be reproduced. |
| Third-phase review: three P1s | reviewer | this branch, off `263c5d3` | The third review returned three more P1s. Public history now orders tests before fixes so a third party can reproduce the red→green transition from `git log`. P2-5 captures `observed_at` *before* the venue read in `size_and_reserve`/`reverify_admission` and threads it through `record_snapshot_and_read_collateral`; the previous signature generated the timestamp inside the apply transaction, so any spend committed during the read window satisfied `created_at <= observed_at` and was incorrectly retired by a drop the read had nothing to do with. P2-6 drops the cooldown filter from `list_runnable_intents_by_phase`'s poll bucket -- every intent with an accepted GTD attempt is in `polls` regardless of cooldown, with the cooldown only sorting; previously a freshly-polled resting GTD re-entered the hot queue and re-issued its lookup through `walk_existing_attempt`, doubling the per-round query budget. P2-7 adds the supervision timer as a permanent `select!` arm in `complete_next` (independent of `has_idle_lane`) and calls `supervise()` directly when it fires; previously a WS drop while every lane was busy could not reach the gate until the next completion. The P2-5 test is a real read-window race (spend committed between read start and apply), not the 2099-future-date comparator case the previous P2-4 test used. |
| Fourth-phase review: two P1s | reviewer | this branch, off `9fdd631` | The fourth review returned two more P1s. Public history continues to show red→green. P1-1 removes `retire_unproven_with_decrease` from the snapshot path: a balance observation is not proof a specific spend caused the drop (the venue API gives one number and the simplest alternative explanation is an external transfer the engine never sees directly), so every observed decrease is now recorded as `unattributed_decrease_usdc` and the spend stays held until an explicit per-spend confirmation -- the venue's order receipt or a matching row in its trade history -- lands through `restore_reservation_and_finalize_recovered_fill`. The previously load-bearing `created_at <= observed_at` filter is removed; `record_snapshot_and_read_collateral`'s `observed_at` parameter is removed too. Two pre-existing tests are rewritten to assert the new model. P1-2 converts the open-fuse error in `supervise()` from a runner-fatal `?` propagation into a stop reason: the breaker is re-latched, `state.stop` is set, and the function returns `Ok(None)` so the outer loop's existing in-flight draining logic processes every dispatched task to its outcome before the runner returns (via `Self::finish`, which signals the fuse-driven stop as `Err(Persistent(FuseOpen))`). The pre-fix failure mode was an order past the admission gate losing its submit reply because the process exited before the receipt came back. |
| Fifth-phase review: one P1 | reviewer | this branch, off `14096fd` | P1-1 (the only P1 the fifth review raised) ties spend retirement to per-attempt evidence from the venue's authenticated trade history: the matcher walks both `taker_order_id` and any `maker_orders[].order_id` so a post-only GTD maker fill is no longer invisible to the per-attempt rule, and the proof is the row's `status` (`Matched`, not `Mined`) plus a strictly-positive `size`. The deadline for the fuse finalization is also bounded -- a submit that never returns cannot pin the process past `finalization_deadline`. The previous shape retired on `Filling`/`Filled` directly; that was a no-proof shortcut. The new path requires the venue to have named our order id; an external transfer cannot retire our hold. |
| Sixth-phase review: four P1s | reviewer | this branch, off `21552bb` | P1-A separates "trade named our order" from "balance dropped". A matching trade row alone no longer retires a spend: trade-confirmation flips a `trade_confirmed` flag (migration `0024`), retirement still has to wait for the next balance-decrease observation. P1-B moves reconciliation off the hot path. The matcher's network wait now runs in a `tokio::spawn` task -- the spawned task does not block dispatch, completion handling, supervision, or the deadline. `confirm_unproven_spend_via_trade_history` releases the database connection before the trade-history query and re-acquires a fresh connection only for the small `UPDATE`, so a stuck venue cannot pin the pool's only connection. P1-C extends the matcher to walk `trade.maker_orders[].order_id`; a post-only GTD maker fill is visible to the per-attempt rule. P1-D adds a periodic reconciliation timer and a `runner_events_log` table for surfacing Busy events on the runner. The `last_reconcile` watermark lives on `LaneDeps` so a `run_round()`-driven test loop still advances the gate, and the spawned task clears `reconciliation_in_flight` even when an error short-circuits the rest of the pass. The matcher now returns `ReconciliationError` instead of swallowing the venue failure, and the spawned task logs a `Busy` row on every error. A trade-history query error must surface as a Busy event on the runner, not silently vanish. |
| Seventh-phase review: four P1s, one P2, one compat gap | reviewer | this branch, off `cd19154` (rebased from `10ecd51`) | P1-1 keeps a small external balance drop from retiring a larger hold: `retire_trade_confirmed_spends` now requires `decrease >= remaining` for each spend in the FIFO, with leftover decrease kept as `unattributed_decrease_usdc` for the next observation. A drop that does not cover a spend's remaining portion is no proof that drop belongs to *that* spend; the cheaper explanation is an unrelated transfer. P1-2 takes the spawned task's `read_sequence` *before* `collateral_snapshot_strict`, matching the admission path, so a slow spawned read cannot get a sequence higher than a newer admission read and overwrite a strictly-newer snapshot. P1-3 wraps both network steps in `tokio::time::timeout` (5 s budget) and degrades to a `Busy` event rather than letting `reconciliation_in_flight` stay latched when the venue hangs. P2-1 anchors the trade-history window's lower bound to `MIN(order_attempts.submission_started_at)` for still-unconfirmed spends (with the same 1 s skew tolerance the admission-path strict window uses); the `Scheduler.first_submission_window_start` field is removed because it had no assignment path. Compat: the matcher accepts the same terminal GTD status set the orchestrator uses (`Matched` and `Confirmed` from `AccountTradeStatus`); `Mined` is still excluded because the venue's optimistic pre-confirmation state can still roll back, and `Retrying` is still excluded because the venue has not decided the fill yet. Public history is rebased so the order reads `test → test-fix → fix → docs`. |
| Eighth-phase review: two P1s, one P2 | reviewer | this branch, off `c4c6b22` | **Partly retracted by the ninth review -- see the ninth-phase review row in `@docs/STATUS.md` — “Historical concurrency reviews”. The cumulative pool is not a conservative model and must not be cited as one.** P1-1 (cumulative pool) replaced the per-observation `decrease` that `retire_trade_confirmed_spends` previously consumed: `record_snapshot_and_read_collateral` read the prior `unattributed_decrease_usdc`, added the current decrease, and fed the cumulative pool to the retirement pass, so partial reflections (5 then 6 against a 10.2 spend) retired together and a spend confirmed *after* the venue had already shown the drop retired with no further observation. P1-2 kept the strict `pool < remaining → break` rule. P2 (per-match persistence) writes each match as soon as it is found. What survived the ninth review: the per-match persistence, the no-partial-retirement rule, and partial reflections of the venue's drop still accumulating -- but only against a spend the venue had already named. |
| Tenth-phase review: one P1 still open | reviewer | this branch, off `b289720` | The tenth review **closed** atomicity and per-candidate failure isolation, and kept the attribution P1 open as a merge blocker. It also corrected a claim in the previous hand-off: the code did *not* keep holding when the evidence was unclear. The ninth round's cap bounded the unattributed pool by the outstanding venue-named set, but a cap bounds *how much* a decrease may release, never *whose* money the decrease was. The review's own example — a venue-named 10.2 spend, the balance still reporting 100, and an unrelated transfer of exactly 10.2 — made `eligible` 10.2, filled the pool, released the hold, and over-reported `available` by 10.2. The seventh-round test that covered the smaller-transfer case had passed for the wrong reason: it only ever showed that 5 cannot retire 10.2. **`record_snapshot_and_read_collateral` therefore no longer retires anything.** The decrease is recorded in `unattributed_decrease_usdc` and released to nobody; `retire_trade_confirmed_spends` and `trade_confirmed_spend_total` had no other caller and are deleted. `trade_confirmed` stays — it is the fact the venue's history actually establishes and the input a future evidence decision would need — but it releases nothing on its own. The column is purely diagnostic again, exactly as migration 0023 always said it was. **The operational cost is deliberate and severe: with no retirement path wired, every fill lowers `available` permanently and `unproven_collateral_spends` rows never leave, so an account that keeps trading will eventually refuse admission.** At that review, the evidence decision was treated as a merge blocker. It was later superseded by the accepted venue-funding decision; the alternative proposal is retained in `@docs/STATUS.md` — “Archived research”. Ten tests, all confirmed red on `ae35c1e`; the eighth-round cumulative-pool test is deleted rather than inverted because it is the same shape with smaller numbers. |
| Ninth-phase review: two P1s, one P2 | reviewer | this branch, off `dc86578` | **Superseded in part by the tenth review — the pool scoping recorded in this row did not close the attribution P1 and must not be cited as if it had.** **P1-1 (pool scoping)**: the pool was fed by every observed decrease with no limit on the spend set, so two external transfers of 6 taken while the account held no orders accumulated 12 and the next 10.2 fill was released from money the venue never took. `record_snapshot_and_read_collateral` now reads the still-unretired total of this account's `trade_confirmed = 1` spends first; if that set is empty the observation funds nothing and the carried pool is dropped with it, and otherwise the pool is bounded by it. An entry can therefore never exceed the spend set it may be charged against, nor outlive it -- a non-empty leftover implies some spend still has a remaining portion. The explicit cost: a decrease that lands *before* the venue's history names the order no longer funds that order once the confirmation arrives, so the hold stays until a later decrease covers it. Holding is the only answer that cannot over-commit until a per-spend evidence source that survives a confirmation lag is decided; **that decision is still open and is the gate on calling P1-1 fully closed.** **P1-2 (atomicity)**: the spawned background path took a plain connection, so retirement, the pool debit and the baseline update autocommitted separately; an exit between them left the spend retired with the baseline at its old figure and the next pass spent the same decrease a second time. The three writes now commit in one short `BEGIN IMMEDIATE` transaction opened at the call site -- the admission path already opens its own and sqlx rejects a nested begin. Nothing inside it waits on the network. **P2 (candidate isolation and rotation)**: a query error now records the first failure and continues instead of breaking, so a permanently broken first row no longer strands every spend behind it; the first failure is still returned after the batch so a stuck venue still produces a Busy event. Rotation is separate and covers what isolation cannot: a candidate that *hangs* is killed by the caller's budget, not by the loop, so the start offset advances once per pass before any query runs. It is process-local like `READ_SEQUENCE` and resets on restart, costing one extra pass over the head in exchange for no schema change on a live system. Four tests, all confirmed red on `99b7c88`. |

## Archived research

| Item | Notes |
|---|---|
| Chain-anchored collateral research | Archived alternative, not a merge gate for the owner-accepted venue funding model. The 2026-10-16 decision removes permanent completed-spend deductions and the retirement worker. Historical observations and design obligations remain in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “Block-anchored collateral snapshot and spend coverage”; no chain-based release is implemented. |

## Waiting for an owner decision

| Item | Notes |
|---|---|
| Rollback plan for migration 0023 | The added funding tables are unknown to the older binary. Rolling back means deploying the previous binary *and* deciding what to do with `account_funds_state` / `unproven_collateral_spends`; switching the symlink alone is not a rollback. Until this is settled, the safe rollback target is this release running with `lane_count = 1`. |
| Proportional SELL following | `fix/proportional-sell`: SELL follows event shares × persisted size_ratio, capped by attributed lot and strict available balance. Maker-only applies to BUY; new and resumed SELL decisions use FAK. Awaiting review/release. |
| Run the share-capped FAK canary | Tool ships in `release/sell-canary`. Steps: `@docs/PHASE_0_5_CANARY_REPORT.md` — “Procedure” within “Share-capped FAK experiment” (≤ 5 USDC, explicit submit confirmation). |

## Follow-ups (not started)

| Item | Notes |
|---|---|
| Remaining code-review items (Medium/Low beyond M1, M2, M5) | Triaged once the full review report is available. |
| Re-measure `tick_wait` after `release/runner-drain` | Compare p90/p95 from the `timing:` lines with the baseline in `@RELEASES.md` — “854e5f0 — 2026-10-10 23:36 (`release/runner-drain`)” after 1–2 days. |
| Reliability batch test gaps | H2 replays crash-left state rather than real kill points; H3 has no end-to-end startup test; H4 is not a full command matrix. The concurrency work added crash-left and replay tests but still not a real process kill/restart. |
| Measure venue balance-read lag after rollout | The owner accepts venue snapshots and venue funds checks. No permanent shadow spend is deducted. Measure lag and refusal/uncertain rates; do not claim block-bound settlement consistency. |
| Leader 2/3/4 trade-by-trade review | After several days on the current settings: sizing vs 20 %, slippage vs the leader, fees, latency, sell following, P&L. |

## Recently closed

| Item | Release |
|---|---|
| Owner-authorized three-lane activation and confirmed production-operation permissions | 2026-10-20, existing `10fc66e` engine; configuration-only switch, no migration. Operator has 16 offline tests, red-before-green lock/backup regressions and dual independent review. Full locked all-features Rust tests and all-target Clippy passed; initial production checks clear, live parallel overlap not yet observed. |
| Tenth-phase review: attribution P1 still open as a merge blocker (balance observations no longer retire holds; the ninth-round pool scoping retracted as insufficient) | `codex/concurrent-execution`, this branch |
| Ninth-phase review: two P1s, one P2 (pool scoped to the venue-named spend set, atomic retirement + pool debit + baseline, per-candidate failure isolation and pass rotation) | `codex/concurrent-execution`, this branch |
| Eighth-phase review: two P1s, one P2 (cumulative unattributed pool, no partial retirement, per-match persistence in the spawned reconciliation task) | `codex/concurrent-execution`, this branch |
| Seventh-phase review: four P1s, one P2, one compat gap (amount-coverage retirement, read-sequence-before-read, spawned-task deadline, window-from-permanent-anchor, Confirmed-status matcher) | `codex/concurrent-execution`, this branch |
| Second-phase review: four P1s (read-sequence watermark, idle-lane timer, GTD poll rotation, spend attribution) | `codex/concurrent-execution`, this branch |
| Third-phase review: three P1s (observed_at race, GTD hot-queue leak, WS supervision in busy-all-lanes) | `codex/concurrent-execution`, this branch |
| Fourth-phase review: two P1s (per-spend confirmation for retirement, fuse-open bounded finalization) | `codex/concurrent-execution`, this branch |
| Runner drain: loop wiring untested | `codex/concurrent-execution` — the loop moved to `copytrading::runner` and `tests/concurrent_execution.rs` drives it, drain decision and lost wakeup included. |
| Queued hot work waited a full tick between intents (`tick_wait` p95 2.1 s) | `release/runner-drain` |
| Code-review reliability batch: fresh deadline at the submit marker, crash-left `submitting` recovery, credential/account binding at startup, `persistent_control` lock-before-migrate and migration-free pause, GTD zero-fill releases its reservation, SELL sizing ignores BUY reservations, filled-with-zero opens a case | `release/reliability` |
| Leader 3 market-tick settings; leader 4 per-order cap 100 | panel, 2026-10-10 |
| Sells priced on the market tick (sub-cent sells no longer lifted above the bids once `min_price` is 0.001) | `release/sell-canary` |
| CI credential-policy step could never pass (book sampler) | `release/sell-canary` |
| Ratio FAK priced on the market tick (sub-cent markets); fallback GTD shrinks to the FAK budget; bounded cold-tick lookup | `release/market-tick` |
| Hidden 10 USDC per-order constant; the account per-order cap is now the only, editable limit (bounded by the rolling budget, with a panel warning when it more than doubles) | `release/per-order-cap` |
| CI systemd unit check red since 2026-09-29 (missing placeholders, unresolved default targets) | `release/per-order-cap` |
| GitHub `main` replaced with the local release line; repository private | 2026-10-10 |
| Ratio FAK over-sizing at penny prices (budget at leader + tolerance) | 23211e6 |
| Taker fees missing from reservations and budgets | 23211e6 |
| Capped FAK orders rejected once fees were counted | 23211e6 |
| Operator recovery of a fee-bearing FAK BUY failed | 23211e6 |
| A crossed fallback GTD was retried as a second FAK (intent 1283) | 9e6e4a1 |
| `deploy/backup-db.sh` failed silently (no `sqlite3` on the host) | 9e6e4a1 |
| Maker-only fills far below the leader price lose money: price floor | c253e2a |
| GTD recovery could finalise before expiry | 43acbf4 |
| Historical wrong no-fill (intent 723) | 43acbf4, repaired 2026-10-07 |
| A finalised partial fill held collateral headroom | 43acbf4 |
