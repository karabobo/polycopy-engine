# PERF-03 bounded independent execution: mechanical handoff

Status: authorized local implementation, 2026-10-30. Coordinator/final reviewer:
Codex. Implementer: local mcode. Parallel reviewer: separate local mcode,
read-only. Base is c5ec1f5 plus this planning commit. FUND-06 is independently
under review; integrate its reviewed fixes before any eventual merge. This task
does not authorize pushing, merging, deployment, SSH or production access.

## Objective and fixed boundaries

Let independent token/market work on the same persisted shard start while an
older request awaits its response. Preserve the existing order lifecycle,
original price caps, fixed shares, funds authority and dependent ordering.
This reduces queueing; it does not reduce venue RTT. No Nautilus code/dependency,
new order form, pending signal execution, historical correction or roster work.
Do not modify FUND-06 semantics or vendor source. If correctness requires such a
change, report the concrete blocker to Codex instead of expanding scope.

## Execution steps and commits

1. Read AGENTS, PLAN, docs/CONCURRENT_EXECUTION.md, docs/SHARED_FUNDING.md,
   docs/OPS_PANEL.md. Trace runner dispatch/select/wait/complete, registry guards,
   configuration parse/apply/export/startup, and submission marking. Record exact
   affected symbols in the final handoff, not a generated planning tree.
2. Write deterministic regression A01 first using the production Runner and
   synthetic venue barriers. Commit test separately and run it against unchanged
   implementation. A behavior assertion failure is preferred; compiler errors
   alone do not prove the head-of-line defect. Save command, exit and failure.
3. Add configuration regression tests, commit them, demonstrate failure, then
   implement opt-in runtime max_inflight_orders (optional positive integer;
   absent means unchanged legacy lane scheduling). Reject zero, negative,
   fractional and overflowing values. Use unified config apply/export/panel and
   startup loading, not a secret environment-only switch. First version applies
   at startup only. Existing lane_count and persisted shard mapping are unchanged.
   Add a versioned additive migration only if persistence needs one; preserve
   old configs and round-trip the new value. No arbitrary financial limit.
4. Add a bounded enhanced scheduler. Expand selection beyond the first busy
   shard head while retaining each token's oldest eligible intent. Try ownership,
   token and market guards in that order, before database work; release partial
   acquisition on contention and skip to independent work. Never spawn unlimited
   lock waiters. Keep guards through network execution and accounting. Do not
   reacquire the same guards inside execute_owned after transferring them.
   Do not allow poll_owned to bypass the same registry. No DB transaction spans
   HTTP. Deadlines/admission/health remain checked at the submission boundary.
5. Enable enhanced scheduling only for accounts with shared funding authority;
   unenrolled accounts preserve legacy execution. Closed funding admission allows
   existing recovery/polling but no new submissions. Capacity is per runner/account
   (one configured account per process), counts whole hot operations, and does
   not count resting accepted GTD orders as outstanding HTTP requests. Preserve
   max_gtd_queries as a separate lookup bound. Document hot + lookup envelope;
   inspect internal parallel calls rather than assuming task count equals HTTP
   count. FAK retries/fallback and post-only replacement stay serial per intent.
6. Add remaining acceptance regressions before each corresponding fix. Completion
   frees capacity but never releases cash by itself. Preserve durable attempt
   state on panic/timeout/cancellation after submission marking. Use existing
   exact-order reconciliation, not a blind new envelope. Re-read ledger on wakeups.
   Prevent hot traffic starving due GTD polls and bounded recovery work.
7. Update concurrency/ops topic docs and PLAN with implemented behavior, migration
   if any and remaining limitations. Do not rewrite unrelated files or run broad
   formatting over unchanged code. Commit implementation and docs locally.
8. Run all required gates yourself. Deliver commit sequence, test-to-acceptance
   mapping, RED/GREEN evidence, logs, diff summary and unresolved issues. No push.

## Acceptance matrix (all required unless explicitly blocked)

| ID | Fixture/action | Required assertion |
|---|---|---|
| A01 | Shared funding; one shard; A/B distinct tokens and market guards; hold A response | B reaches venue before A released; legacy mode B waits |
| A02 | Capacity 2; three independent eligible heads | At most 2 hot operations; C starts after either completion; no lost intent |
| A03 | A/B same account/token, different leaders; also opposite tokens sharing market guard | No dependent overlap/overtaking; unrelated C remains runnable; guards released on partial-acquisition failure |
| A04 | Busy/owned earliest head, later independent heads and deadlines | Earliest eligible heads selected; no busy-head starvation or spin loop; persisted shard validation unchanged |
| A05 | Shared cash enough for only one of two simultaneous BUY reservations | No overspend, negative available or double reservation; loser never submits unfunded |
| A06 | B response before A; duplicate and late response | Correct attempt attribution, exactly-once lots/spend, no premature hold release |
| A07 | Timeout/panic/cancel after durable submit marker | Obligation retained; exact-order recovery; no automatic new envelope or duplicate execution |
| A08 | File-backed DB reopened after prepare, submitting and response-before-apply | Existing startup gates preserved; recoverable durable state; replay does not double-account |
| A09 | Accepted GTD due polling plus saturated independent hot work | Poll gets bounded opportunity; ownership prevents concurrent hot/poll of one intent; lookup bound holds |
| A10 | Gate/health expires between dispatch and submit; stale deadline | No new send; submitted work remains recoverable; no safety-gate clearing |
| A11 | FAK no-match fallback and direct post-only cancel/replace | Existing price/share limits and cancel-confirm-before-replace tests still pass; no per-intent overlap |
| A12 | Missing/new/invalid runtime config; apply/export/reload | Default legacy behavior; value persists; invalid input rejected atomically; no schedule mutation |
| A13 | Controlled old/new workload with identical venue response barriers | Demonstrate earlier independent dispatch, report queue versus RTT separately; no live latency claim |

Tests use synthetic identifiers. Use barriers/notifications and bounded timeouts
for hangs, not sleep-based throughput assertions. Reuse existing coverage where
it truly exercises the enhanced path; identify its exact test name. New helper
unit tests alone are insufficient: A01/A02/A03/A09 must drive the real runner.

Required gates: cargo test --all-features --locked;
cargo clippy --all-targets --all-features --locked -- -D warnings;
git diff --check. Report actual totals and failures, never infer from prior 852.
A local green build is not a production activation decision.

## Parallel read-only review assignment

Review plan and base call paths for contradictions, missing tests, lifecycle or
funding risks. Do not edit repository, create commits, run production/network
queries or contend for implementation build directories. Cite file/line and a
concrete failure path for findings; distinguish required fixes from preferences.
Deliver acceptance gaps and suggested minimal tests. This first pass is not a
review of uncommitted future implementation. Codex later reviews the final diff,
re-runs targeted proofs/gates as needed and resolves findings before declaring
completion. Reviewer findings are evidence, not authority to change scope.

## Coordinator verification mapping (2026-10-30)

Implementation branch: `codex/perf03-mcode-implement`. All evidence is local and
synthetic; no deployment, funding activation or observed production speedup.

- A01/A02/A03/A04: `tests/bounded_inflight.rs` a01–a04 exercise the real runner;
  `enhanced_heads_choose_oldest_token_id_despite_reversed_deadlines` additionally
  reproduces and fixes minimum-ID selection with reversed deadline/input order.
- A05/A06: shared-cash contention and out-of-order completion through the real
  runner; A06 replays each actual-shaped receipt three times through
  `finalize_receipt_replay`, checking lots and debit remain unchanged.
- A07/A08: parked submission plus explicit fuse shutdown, durable hold retention,
  file-backed database reopen, and rejection of uncertain startup. These simulate
  crash boundaries, not an OS process kill. Existing
  `receipt_failure_rolls_back_both_cash_and_lots`,
  `rollback_never_leaves_a_hold_and_replay_never_doubles_it`, and
  `direct_reprice_confirmation_is_atomic_and_recovers_after_prepare_crash`
  cover the unchanged atomic accounting/preparation layers; these are not new
  enhanced-scheduler process-kill tests.
- A09/A10: due poll with hot traffic, latched admission closure while queued,
  and a deadline changed to expire only after the preceding submit is observed.
  A transient feed close alone is not a persistent stop: healthy supervision
  can reopen it, so the test uses the existing latched breaker contract.
- A11: existing FAK fallback and direct post-only lifecycle suites remain in the
  full gate, including `direct_reprice_waits_for_cancel_ack_and_a_later_terminal_query`
  and `direct_reprice_preserves_old_cash_and_wont_cancel_without_replacement_funds`.
  The scheduler does not change those internal state machines.
- A12: `tests/perf03_config.rs`, plus the binary's
  `startup_capacity_load_checks_full_integer_range`, cover parsing/apply/export,
  stored overflow rejection, preview and configured-to-absent clearing.
- A13: synthetic scheduling comparison and deterministic A01 overlap proof.
  Microsecond RTT differences are observations, never ordered assertions or a
  claimed venue latency improvement. Global HTTP rate/peak and live p95 remain
  outside this local operation-bound proof.

Review dispositions: accounts storage and declarative absent/null clearing are
intentional; panel and startup reject malformed stored values instead of casting.
Registry acquisition happens without retaining a database connection; dependency
guards then remain held across execution/accounting, as before. A blanket ban on
holding a guard during later database work would break this serialization and was
not adopted. Existing per-candidate hydration is extended with market identity;
this change does not add per-candidate identity queries or rewrite the SQL layer.
