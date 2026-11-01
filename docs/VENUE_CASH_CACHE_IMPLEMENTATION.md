# FUND-10: CLOB cash snapshots off the BUY hot path

Status: implementation assigned to local mcode; Codex owns acceptance and review.
Base: main fc977c47cb205ad511d6e44be56ec0db82952672 plus this planning commit.
Owner decision: [`@docs/adr/0003-venue-cash-authority-for-latency.md` · ADR 0003: Venue-authoritative cash snapshots for BUY latency](adr/0003-venue-cash-authority-for-latency.md#adr-0003-venue-authoritative-cash-snapshots-for-buy-latency).
This task authorizes local implementation/tests only, not push, merge, deployment,
activation, SSH, live API calls, production data or configuration changes.

## Goal and scope

Remove the synchronous collateral balance/allowance request from eligible BUY
sizing, FAK-to-GTD fallback and submission revalidation. Use account-wide durable
CLOB snapshots, reservations and uncovered spend. Keep the existing original price
cap, fixed shares, fees, budgets, fuse, uncertain-order recovery and token/market
locks. The measured ~220 ms saving is a hypothesis for later rollout, not a
promised p50/p95 or sub-millisecond SQLite latency.

No Polygon RPC setup, historical block scan or full historical order proof is a
prerequisite. Do not extend FUND-09. Preserve that abandoned worktree as-is; do
not cherry-pick it or the RPC diagnostics/batch/pacing branches into this task.
Existing chain/operator tools and existing no-fill/correction rules remain
available for exceptional work. Do not silently release a GTD no-fill obligation
or correct a historical position as a side effect of a cash refresh.

Excluded: PERF-03 unbinding, same-token overlap, market-lock changes, FAK/post-only
strategy changes, cancellation/repricing redesign, pending signals, vendor source
semantics, historical correction, production changes, and HTTP transport rewrites.

## Trust boundary (implement this, do not reopen the RPC project)

This is the owner's venue-authoritative funding model. For a precisely identified
confirmed spend, a successful fresh authenticated venue snapshot requested after
confirmation can retire its local pending deduction. This deliberately trusts
CLOB's balance/allowance freshness and final funds checks. Local request order and
CONFIRMED do not mathematically prove cross-endpoint linearizability. Do not label
this as independently verified settlement visibility or 100% proof of balance
inclusion. Do not replace this trust boundary with dual RPC checks.

The SDK provides balance reading and explicit balance-cache update operations.
Verify their actual locked-version contracts. A background explicit cache refresh
before the post-confirmation read may be used if supported; an update acknowledgement
alone is not a balance snapshot. Never use it in BUY sizing. Document which calls
are made. Tests exercise stale cached responses and delayed/reordered requests;
they do not invent a server consistency guarantee.

Manual trading/transfers are handled by subsequent venue snapshots. A decrease
reduces admission funds; a deposit or SELL credit comes from the snapshot only,
never an additional local credit. Unseen external activity between observations
is a bounded observation gap, not something this local module claims to prevent.

## Integration map

Read AGENTS.md, PLAN.md, docs/README.md, RELEASES.md, CONTEXT.md and the current
funding/concurrency topic docs first. Trace these paths before editing:

- src/copytrading/funds.rs: account_funds_state, next_read_sequence,
  record_snapshot_and_read_collateral, sum_active_buy_reservation.
- src/copytrading/execute.rs: size_and_reserve,
  reprice_fixed_share_buy_after_no_fak, submission admission and
  finalize_receipt_with_conn / replay / recovery callers.
- src/copytrading/orchestrate/: partial GTD polling, terminalization, recovery,
  uncertain submissions and authentic cancel confirmation. Preserve these rules.
- src/venue/intl_clob.rs: collateral_snapshot_strict and authenticated trade
  readers; reuse exact-order/trade identity and confirmed-fill checking already
  present. Inspect OrderReceipt's actual principal/fee evidence.
- src/bin/copy_persistent.rs: startup identity/recovery and background lifecycle.
- Locate unified trading-config runtime parsing, persistence, export and ops panel
  preview paths. Follow existing optional-runtime-setting conventions.
- migrations/: additive migration after existing 0035; inspect numbering again
  before editing. No destructive schema cleanup.

Prefer a small funds helper/background module over making the runner or venue
adapter own the financial ledger. No new framework or generated specs tree.

## Protocol and invariants

### 1. Opt-in and authority

Add an explicit optional venue-cash-cache setting in unified trading configuration;
absent/disabled preserves current behavior. Choose concrete names consistent with
existing runtime fields. Persist and round-trip enablement, refresh cadence and
maximum snapshot age; validation rejects zero, invalid/overflow values and a
cadence that cannot refresh before the maximum age. Suggested defaults when enabled:
2 s refresh, 10 s maximum age. These are freshness settings, not financial limits.
Do not introduce a hidden env-only enable switch or edit existing risk limits.

This mode does not require a shared_funding_accounts row. Reject conflicting
simultaneous venue-cache and enrolled chain-funding authority explicitly. Do not
silently deregister or migrate an already enrolled account. Keep existing chain
funding accounts operating under their existing rules unless separately converted.
Only code/config validation is implemented now; no actual account is enabled.

### 2. Durable observation and request sequencing

The existing next_read_sequence tracks local reads, not server settlement.
Persist a per-account highest ISSUED snapshot sequence before network I/O; the
highest APPLIED sequence is not sufficient. At request start capture the current
process generation and exact spend/confirmation watermarks eligible for retirement.
No network operation occurs under the SQLite writer transaction.

On a new confirmed accounting delta, write/update a durable spend record in the
same transaction as receipt accounting/reservation transition. Use durable order
identity (account + attempt/exact order identity) and cumulative principal/fees;
repeated receipts create no new debit. Record the highest issued request sequence
as a floor. A request already in flight cannot retire this new fact.

When exact trade confirmation is recorded, record the highest issued sequence and
confirmed cumulative amount/version in that same transaction. A future snapshot
may retire only the captured confirmed amount with snapshot sequence strictly
above the confirmation floor. Never retire a newer partial fill or a late fee
increase using an older confirmation or an older snapshot.

An implementation can use one cumulative row per attempt with covered and observed
watermarks rather than one row per replay. Keep covered/tombstone identity after
retirement so old callbacks cannot recreate spend. No floats for money.

### 3. Availability and atomic snapshot adoption

Compute availability inside BEGIN IMMEDIATE, alongside reservation persistence.
Use min(balance, allowance) less existing outstanding responsibilities and uncovered
spend; floor at zero. Recheck freshness/process authority after waiting for the lock.
A raw in-memory TTL cache alone is not the authority.

Avoid counting an active order's full reservation and its contained spend twice.
For the first version a conservative per-intent max(active fee-inclusive reservation,
uncaptured cumulative spend) is acceptable while active, transitioning atomically
to uncovered-spend-only after terminalization. If a different formula is used,
prove partial-fill and multi-attempt coverage in tests; never drop one representation
before installing its replacement. Fully covered spend is not added to availability.

Adopt the new snapshot and advance ONLY eligible captured spend watermarks in one
writer transaction. A failed transaction changes neither. Reject older responses,
wrong account/binding/process generation, stale responses and mutated confirmation
versions. A successful background read does not reset fuse or token reconciliation.

Freshness is bounded from request start, not merely response arrival. Slow responses
cannot gain a fresh lifetime by arriving late. No background DB writer lock is held
across network calls. Failed snapshots are not zero balances and are not new authority.

### 4. Partial fills, confirmation, and ambiguous work

Reuse authenticated exact trade identity: account, order, token, side, maker/taker
member, trade id, matched quantity and fee basis. Account for multiple partial fills
and multiple trades per order; CONFIRMED must cover the amount being retired.
MATCHED, MINED, RETRYING, missing history, pagination failure and unrelated trades
must not retire a deduction. FAILED trades never add virtual holdings. A missing
fee is not fee=0; retain the existing fee ceiling until an authoritative outcome
allows transition. Preserve rejected-before-send vs uncertain-after-send behavior.

Background reconciliation queries only outstanding work from this mode, using
bounded batches of relevant exact orders/trades and existing pagination support.
Do not scan all historic attempts or all token history indefinitely. No constant
N-second expiry may silently release unsettled cash. A stuck item remains visible
as an item with a concrete reason; available unrelated cash can still fund orders.
Existing independent no-fill rules are not bypassed by this implementation.

### 5. Bootstrap and restart without historical replay

Initialize a durable cutover watermark/generation under the existing engine lock.
Use a fresh venue snapshot and current outstanding local work; do not require a
proof for every previously completed historical order. The cutover is a venue trust
boundary, not a claim that historic accounting has been audited or corrected.
Preserve all currently nonterminal/uncertain responsibilities and independent gates.
Do not convert ambiguous work into a completed/zero-fill order to make startup pass.

Persist the cutoff for pre-mode historical attempts. Replaying an identical old
receipt must not create a new deduction. A genuinely increased late receipt must be
handled as a new fact requiring current venue reconciliation, not discarded by id.
Do not rewrite old lots or old receipt_json. Test both covered replay and new facts.

On restart invalidate cached process authority, preserve all pending amounts and
request/confirmation watermarks, then refresh off-path. A fresh snapshot can enable
admission with still-pending spends deducted; it need not wait for every spend to
confirm. Existing startup blocks for unknown submissions/open cases remain. Renew
confirmation evidence when necessary; do not claim one balance read always suffices.
Do not reuse the previous process's positive cache merely because its timestamp is
recent. No full-history audit and no RPC on startup for this mode.

### 6. Background loop and hot path

One bounded refresh/confirmation worker per account, coalescing terminal events with
timer ticks. At most one snapshot request in flight per account; preserve test seams
for out-of-order stale completions. Bound network deadlines and batch size, cancel
workers on shutdown, release no money on cancellation/error. Busy trading need not
reach global quiescence to refresh a snapshot; ledger transactions reconcile races.

A fresh cache allows BUY sizing/fallback/admission without any collateral network
request. Cold/stale/error state yields a recoverable not-admitted outcome and wakes
the background worker, never a synchronous venue fallback, never a database-error
fuse for ordinary cache staleness. Do not block SELL position checks on this change.

Expose cache age, last issued/applied seq, pending amount/count, freshness/admission
reason and background failure reason in the existing diagnostic path. No identifiers
or credentials in log examples/tests/docs. Mark unavailable timings unavailable.

## Test-first implementation slices

Commit each behavior regression before its corresponding implementation. Execute it
on unchanged behavior and save the failure (a behavior failure, not just a missing
symbol compile error). Reuse actual integration seams and scripted venue responses.

1. A01/A02 hot-path and request-order regressions; implement opt-in/schema/sequencing
   and local-only admission. Keep old mode default and exercise real Runner/execute.
2. A03-A07 receipt, confirmation, partial-fill, overlap and atomic adoption tests;
   implement durable pending/covered amounts and authenticated bounded confirmation.
3. A08-A11 bootstrap/restart/failure/staleness tests; wire bounded background worker.
4. A12-A14 config isolation, unchanged safety and observability/performance checks.
   Update affected current topic docs, then run full gates and provide handoff.

| ID | Acceptance scenario and required observation |
|---|---|
| A01 | Healthy opted-in BUY, FAK fallback and submit validation use zero collateral balance/allowance/snapshot calls; panic-on-call reader proves it. Local account has no shared-funding row and RPC is unconfigured. |
| A02 | Snapshot seq 11 issued but not applied, then a spend/confirmation arrives while last-applied=10; seq 11 returns and cannot retire it. New eligible seq 12 may. Also reverse two replies; older response cannot replace newer balance or resurrect authority. |
| A03 | Initial 100, confirmed BUY 20: pending amount protects the request-overlap window. Under the explicit venue-authority contract, eligible post-confirmation balance 80 retires only the covered 20 and leaves available 80, never 100 or 60. Repeated adoption/receipt is unchanged. |
| A04 | MATCHED/MINED/RETRYING/FAILED, missing/foreign trade, incomplete pagination and unknown fee do not prematurely retire spend or change confirmed lots. Multiple confirmed trade members must cover the exact retired amount. |
| A05 | Partial cumulative spend 10 then 20; first confirmation/snapshot covers only 10, later 10 remains. Older callback is a no-op; later fee/cash increase stays held. |
| A06 | Two tokens/lanes reserve concurrently against one account; combined claims never exceed local authority. Test active reservation to pending-spend transition without a gap or double charge, including FAK rejection/fallback and partially filled GTD. |
| A07 | Inject failure between snapshot write, covered-watermark update and commit; old snapshot and pending amounts survive. Repeat after SQLite close/reopen. |
| A08 | Restart with pending spends, active GTD and uncertain work; prior process cache is invalid, holds persist, background refresh restores only permitted admission. No history/RPC call, no duplicate debit. |
| A09 | First enable uses current snapshot plus outstanding work and durable old-attempt cutoff. Old identical receipt replay does not add spend; increased late fact is not ignored; no old lot/receipt rewrite. |
| A10 | Paused/slow/failed background I/O does not hold the writer or block fresh-cache BUY. Once cache expires, BUY waits/refuses without HTTP fallback. Lock-wait crossing freshness deadline is refused. |
| A11 | Manual withdrawal reduces future local availability, deposit/SELL credits enter once through venue snapshot. An unobserved external change is documented as venue-freshness risk, not claimed solved. |
| A12 | Opt-in absent/disabled preserves behavior. Config apply/export/panel preview round-trip. Invalid bounds rejected. Chain-enrolled conflict rejected without mutation. No production configuration changed. |
| A13 | Original cap, fixed shares, fee-inclusive budgets/fuse, uncertain submission handling, token/market serialization and GTD no-fill/cancel obligations preserved. No enabling PERF-03 or new cancellation route. |
| A14 | Background calls are bounded/coalesced and cancelled on shutdown. Deterministic injected-220ms reader test demonstrates hot-path call elimination, with no assertion that live p50/p95 or SQLite <1ms is guaranteed. |

Run yourself and include exit codes and test totals:

```sh
cargo test --all-features --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
git diff --check
```

No production evidence/canary may be invented from these local gates. Report exact
branch/head, regression commits and RED outputs, final gates, migration number,
config default, changed symbols, residual limitations and unverified live savings.
Codex reviews the report and full diff and reruns gates before acceptance. Do not
push/merge/deploy/activate as part of this handoff.

## Separate B: existing sample analysis (Codex, read-only)

Use the saved 64 first-execution / 56 BUY sample, not all current history. Dedup by
journal timestamp, invocation and intent, then retain only each intent's first
execution. Resolve actual persisted strategy, version and order attempts from the
isolated ledger. A single-submit BUY is not necessarily a successful FAK; multiple
submits do not automatically prove exactly one FAK then one GTD.

For every row report observed FAK outcome, confirmed quantity, average executed
price vs leader price, actual evidenced fee (unknown if absent), fallback outcome,
submit counts/RTTs, operation total and ready_wait. Report GTD exchange fill timestamp
only where present; local ledger completion/update is a separate recognition time,
not the maker matching time. Aggregate by anonymized leader/strategy and route.

For slow first submits >800ms, compare preceding submit silence >30s and concurrent
request intervals only where independently recorded. submit_at/reply_at can refer
to the last submit; do not mislabel these as the first FAK timestamps. Missing book/
poll start/end logs are unobservable, not zero overlaps. No causal conclusion from
correlation alone and no strategy/config switch. A fourth queued order saves at
most 3*220ms of waiting behind three prior orders; 4*220ms also includes its own
service-time saving, under otherwise identical saturated FIFO assumptions.

Future POST instrumentation is a separate small task: measure only observable
build/sign/send-call-to-headers/body stages; reqwest execute timing alone cannot
separate pool queue/DNS/TCP/TLS/request-send/TTFB. No fake stage attribution and no
vendor semantic changes in FUND-10.

## Final review corrections (2026-10-31)

The review branch is `codex/venue-cash-cache-final-review`, based on the
implementation commit `e05f138`. This is local code, not a deployed feature.
Migration 0037 adds per-attempt cumulative principal/fee watermarks. Receipt
watermarks, pending cash changes and normal accounting share one transaction.
Repeated receipts do not debit twice; a higher cumulative principal or fee
adds only its positive difference, including unchanged-quantity fee updates.
Retired spend rows and receipt watermarks survive restart. For an old attempt
without a cash watermark, an already-accounted identical receipt establishes
its watermark without a debit. A new increased fact with no historical cash
watermark retains the entire newly observed cumulative cash amount rather than
inferring the old execution price; this can conservatively hold extra cash.

Restart clears the old observation as well as its authority. Merely issuing
HTTP does not restore it. Prepared BUY recovery rechecks freshness and total
held cash inside both submit-marker transactions, before a network request.
Accepted and uncertain orders continue their existing query-only recovery.
`needs_reconcile` intents and prepared/submitting/uncertain/accepted attempts
retain their fee-inclusive cash reservation, even if intent status changes.
Authenticated trade pagination overlap is deduplicated by trade identity;
confirmation updates are serialized with snapshot issuance/adoption.

Remaining limits: the venue freshness trust boundary in ADR 0003 still applies.
Trade-history responses do not carry an exact paid-fee field. Known FAK fees
are computed from the authenticated confirmed members using the intent's pinned
fee rate and exponent, as detailed below. Unknown fee evidence remains held.
This review does not establish measured live latency savings. Direct maker replacement still requires
existing shared-funding enrollment; this work does not enable it under venue
cash authority. No production activation is implied by passing local tests.

## Confirmation follow-up (2026-10-31)

Branch `codex/venue-cash-confirmation-fixes` starts at `93a4fc7` and does not
include later mcode panel changes. No merge, deployment or activation is implied.

- Migration 0038 adds an account-local durable confirmation cursor. Each pass
  claims at most 16 eligible rows in cyclic ID order and persists its last ID
  before network I/O. Missing history, failed calls, cancellation or unknown fees
  do not starve later IDs. Cursor movement never changes money or releases holds.
- GTD receipts without explicit executed principal use that attempt's immutable
  signed envelope price; neither the original tolerance ceiling nor a newer
  attempt's price is used. A missing signed GTD price is an error. Confirmed
  maker history uses the exact maker member's side, quantity and price.
- FAK fallback rechecks cached cash and request-start freshness inside
  `BEGIN IMMEDIATE`, before reservation changes. Refusal leaves the original
  fixed shares and reservation untouched and does not call the venue.
- Fee retirement uses only deduplicated CONFIRMED exact-order taker members and
  the persisted rate/exponent, via the existing fee formula. The verified fee is
  capped by the recorded fee responsibility. The reservation ceiling is never
  promoted to a paid fee merely because principal matched. Partial confirmation
  covers only its own members; missing/invalid policy confirms principal only.
  Unverified residuals remain held and participate in fair polling.
- Confirmed principal plus verified fee advances the confirmation watermark in
  one writer transaction. A snapshot must be issued strictly after that fact to
  retire it; already-issued snapshots, failed transactions and replay do not
  release it. A late fee increase remains subject to new confirmation and a
  later snapshot. This is the venue-authority trust model in ADR 0003, not an
  independently queried on-chain fee proof. No RPC dependency was added.
- Removed `receipt_money_delta`; cutover/replay tests now call the production
  receipt recording function, preserving cumulative cash watermarks.

### Paused process startup

The process startup boundary permits an enabled venue cash cache to refresh
while the persistent fuse is paused. It retains engine-lock, account-identity,
configuration, schedule and recovery checks. Ingestion and execution are not
started until explicit fuse resume; recovery checks run again at that boundary.
The cache-ready state alone never enables trading. Cancellation stops the worker
without releasing obligations. A disabled cache keeps the previous fuse-open
startup rejection. This does not change an already-running runner's fuse-stop
behavior or enable PERF-03.

### Real-process paused-startup acceptance

`tests/paused_startup_process.rs` launches the actual `copy_persistent` child
binary, with a temporary SQLite ledger, a pending synthetic BUY, synthetic
credentials and a loopback HTTP CLOB fixture. It requires at least three observed
balance requests and adopted snapshots while the child stays alive; the fuse
and pending intent remain unchanged and no order attempt or non-balance CLOB
request is allowed. Forced child termination must release the engine lock.

This is a native debug-build process test, not a production or cross-built Linux
release execution claim. `POLYCOPY_DEBUG_CLOB_HOST` is compiled only into debug
builds and accepts only HTTP IP-loopback origins with explicit ports. Release
builds do not read it and retain the fixed production CLOB host. No signing,
identity, startup or fuse check is bypassed by the fixture. The test clears the
child environment and never uses real credentials or production data.
