# Official signals, shared cash and bounded execution readiness

This is a candidate handoff, not a deployment record. Owner scope: local build,
integration verification and disposable real-account rehearsal only. No main
merge, production installation, funding activation or trading resume.

## Candidate and dependency order

Remote main verified at `fc977c4`: FUND-06 PR #30 (`54cbb09`) precedes
PERF-03 PR #31 (`fd263b5`). Candidate starts at `0db65f7` and includes those
commits plus the current-cash evidence fixes, sanitized RPC diagnostics/bounded
retry, opt-in timing, batched authenticated trade index and proof-local fixed
RPC reuse. The latter changes still need PR review and CI before integration.
No pending collector or pending execution changes are included.

| Layer | Candidate behavior | Production read-only observation |
|---|---|---|
| Official Activity WS | Three independent readers by default, per-reader reconnect and bounded shared persistence queue | Installed release `e47e223`; process stopped after owner reboot |
| REST recovery | Independent per-alias workers, persisted overlapping windows/cursors | Installed; no post-reboot running health claim |
| Cross-source identity | Canonical events, groups/member identities and durable per-account claims; duplicate observations do not grant execution rights | Installed; extra ambiguous-member confirmation requires separate signal RPC configuration |
| BUY shared cash | Reserve and account locally; cash mode avoids synchronous BUY venue-balance reads; background health/reconciliation remains outside hot path | Account unenrolled, schema 33; not active |
| Bounded execution | Configured `runtime.max_inflight_orders`, shared-funding account, independent token/market work can overlap even within a shard | Schema 35 capacity field not installed; legacy scheduling remains the installed implementation |

PERF-03 retains account/token and market dependency guards. It improves
independent-work queueing; it does not make same-token orders concurrent or reduce
venue RTT. FAK fallback and direct post-only replacement retain their existing
price, quantity and confirmation rules. Pending-first signals remain deferred.

## Verification required for this candidate

- Run the complete Rust gate and strict Clippy on the combined candidate.
- Run standalone ingest without execution features and existing Python CI tests.
- Map real-runner overlap/capacity/funding/replay tests and signal pool tests to
  the combined candidate, not merely old branch summaries.
- Build Linux x86_64 release binaries locally with locked dependencies and all
  features. Record source commit, toolchain, target, features and SHA-256 for each
  binary outside Git. Do not call `remote-release.sh`: it builds remotely and
  switches production `current`.
- Finish the bounded isolated-account rehearsal: capture/prove/apply, reject
  repeated apply, replay covered receipts twice, reopen/recover, and compare
  original financial tables. Partial progress is not a completed initialization.
- Preserve unresolved holds. Record a concrete refusal or timeout if proof does
  not complete; do not expand into historical position correction or waive proof.

## Later owner-authorized rollout

1. Review/merge pending candidate changes and rerun CI on the integrated commit.
2. Locally rebuild that exact reviewed commit; verify the Linux artifact manifest.
3. Back up the production database/config and install the reviewed artifact under
   the existing release layout. Apply additive migrations 0034 and 0035 through
   reviewed tools. Do not use raw SQL or manually change funding gates.
4. While stopped, supply the two verified funding providers and apply the unified
   config through its operator tool. Keep pending signals disabled; preserve
   leaders, original risk limits and strategies. Finish authenticated cash dry-run
   and explicit apply, with all unresolved obligations retained.
5. Start with cash mode and legacy scheduler first; check startup authority and
   new BUY timing shows no synchronous venue-balance call. Then enable the agreed
   bounded capacity through unified config and restart as required by its
   startup-only contract. Capacity is an owner config value, not a new code limit.
6. Compare first executions only by side, strategy, submit count and process:
   balance, ready_wait, tick_wait, submit_rtt_first/total and total. Queue is
   already included in tick_wait; total excludes tick_wait. Check cash/receipts,
   independent request overlap, duplicate execution and recovery outcomes.

Expected benefit remains a hypothesis until live samples: about 220 ms removed
from each affected BUY balance lookup, plus possible queue savings. Official WS
redundancy improves resilience but does not establish earlier upstream matching
notification. Do not attribute venue RTT or same-token serialization gains to
PERF-03. No production rollback has been exercised by this local handoff.

## Current results

Combined-candidate verification at `0317edc`: 896 all-feature Rust tests and
strict Clippy passed; standalone ingest check passed with its existing unused
Side conversion warning; 27 notifier and 16 lane-operator Python tests passed.
The first full run reproduced an accepted nonblocking socket in the RPC test
fixture; the fixture was fixed before the full rerun. Production transport
semantics were not changed by that fixture fix.

Acceptance evidence on this candidate:

- `live_pool_duplicates_disconnect_reconnect_and_restart_keep_one_intent` and
  `identical_members_cross_source_and_restarts_have_one_right_each`: redundant
  connection/source delivery and restart reuse the existing execution rights.
- `cutover_goal_both_buy_routes_and_fak_fallback_use_no_balance_rpc`: both BUY
  routes and FAK fallback panic on any collateral balance/allowance read and pass.
- `tests/bounded_inflight.rs` A01/A02/A03/A05/A06/A07/A08/A09/A10: independent
  overlap, hard capacity, dependent ordering, shared cash, response identity,
  uncertain work retention, database reopen, polling and admission/deadline gates.
  These are synthetic real-runner tests, not a new live canary.

Fourteen Linux x86_64 release binaries were cross-built locally with all features
and locked dependencies. The package manifest records full source commit
`0317edce61d5867c373036458823f90c8f034e5e`, ELF architecture and every SHA-256.
The candidate funding CLI passed checksum, dynamic-link and read-only status
checks on the disposable server copy. The package was not installed in the
production release directory. Test/build logs and account evidence stay outside
Git. PR #32 is a draft; no merge is authorized.

PR #32 CI passed on `0317edc`: test/Clippy, security/unit policy and blueprint
checks. The actual-account rehearsal runtime was `a7de0e6`; the candidate differs
only in documentation and the RPC test fixture.

The initial proof traversed all 1,881 obligations and installed a generation in
the disposable copy in approximately 1,535 seconds, within the 30-minute bound.
It included 1,673 members and retained 208 obligations. All 208 zero-proof paths
ended at provider 0's eth_getLogs refusal. Direct capability probes confirmed:
Alchemy's current free plan rejects a 100-block request (HTTP 400 / -32600,
explicit maximum 10 blocks), while the second provider accepts that range; both
accept a 10-block request. Successful probes are capability checks, not no-fill
evidence for any order. This is a funding reconciliation limit, unrelated to
pending signal subscription or monthly quota exhaustion.

Retained cash exceeds the proved baseline, so this candidate is **not ready for
BUY activation**. Do not release those holds, skip members or fund around the
unresolved proof merely to pass the rehearsal. The next concrete compatibility
work is to support the provider's range limit while keeping complete coverage
and independent evidence, then re-run initialization. Full startup reactivation
remains unverified.

The initial harness failed after apply because legacy quantity summary columns
were NULL even though receipt_json existed. This is a private-harness input issue,
not a failed cash transaction. Replay must use the stored receipt JSON, not coerce
missing summary fields to zero. The corrected private harness read stored receipt_json and replayed 10 covered
receipts twice. Generation, baseline and every cash-member watermark/hold were
unchanged. Database reopen plus recover_after_restart closed admission, cleared
health and retained all obligations. The source-copy hash stayed unchanged;
integrity was OK, and original columns/rows in leader_events, copy_intents,
order_attempts and position_lots remained identical. This verifies restart
closure, not successful startup reactivation; the latter remains blocked/unrun.
The original harness also rejected repeated application before its replay parsing
failure. No production ledger or service state changed.
