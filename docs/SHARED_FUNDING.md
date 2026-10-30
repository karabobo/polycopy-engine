# Shared funding module

This is an opt-in module under implementation, not a deployment or account
activation. Existing accounts have no shared-funding row and retain venue-based
collateral admission. Migrations 0027-0032 are additive; applying them alone
neither enrolls an account nor selects a new strategy.

Migration 0029 adds `copy_intents.execution_price_usdc`. The maker-only GTD path
persists its executed price there instead of overwriting `planned_price`:
`planned_price` is the sizing decision and is read back as the retry price
ceiling, so overwriting it made a post-only crossing retry price only at or
below the previous maker price. The executed notional continues to live in
`execution_notional_usdc`; both are audit columns written in the pre-sign
transaction, before the envelope exists.

Migration 0030 adds `shared_funding_accounts.operator_maintenance`. An operator
maintenance request sets it even when the gate stays `reconcile` (the stricter
gate is preserved), so a restart can never auto-reconcile into trading against
that decision. Startup activation refuses while it is set; only a verified
`rebase --apply` clears it in the transaction that installs the new baseline.
Both the startup gate and this marker keep the independent safety gates (open
cases, submitting/uncertain attempts, fuse) untouched.

Migration 0031 adds the direct-maker replacement lifecycle and canceled-order
cash holds. Orders prepared before this migration have no lifecycle row and
continue their existing polling behavior. Existing accounts are not enrolled
and no strategy configuration is changed by the migration.

## Scope

The module provides account-wide cash reservations, idempotent receipt debits,
evidence-bound baseline replacement, and fail-closed recovery. Both versioned
strategies use these same transactions. The operator commands and the startup
bridge are wired: `funding_control` status/enroll/maintenance/rebase/health plus
an in-engine startup activation bridge. On every start the restart safety check
clears the process session, the health lease and the ready gate; the trading
process then re-proves a fresh quiescent baseline with the same verifier and
atomic apply and reopens admission under its own session. A restart with
unfinished work (accepted GTD, expired prepared attempt, open case) does not
fail startup: new-order admission stays closed while the runner recovers and
sweeps, and the proof is retried until the ledger is quiescent. An enrolled
account started without `POLYCOPY_FUNDING_RPC_URLS` fails startup instead of
trading on an unverifiable lease, and an operator `maintenance` gate is never
auto-reopened.
The health loop (interval default 10 s, clamped 1-20 s inside the 30 s lease)
only extends freshness: it never raises the baseline or reopens a non-ready gate.

FAK evidence: real taker FAK fills on the deployed account emit `OrderFilled`
with the taker order hash as the indexed order topic, the account as maker, and
side/token/makerAmount/takerAmount/fee words matching the venue receipt; six
existing fills (BUY and SELL) were checked. The exact-hash absence scan is
therefore applicable to FAK. For zero-filled FAK attempts, FUND-03 extends the
absence window through submission plus the existing 30-minute recovery
settlement margin. The endpoint is the first block at or after that timestamp
(rounded upward to seconds), must be covered by the fresh cash anchor, and must
have the existing 128 confirmations. A target event in that window forbids a
zero-fill proof. Dual-RPC agreement, nonempty exchange controls and the complete
cash-flow scan remain required, including rejection of conflicting cash evidence
outside the absence window. The margin is a conservative recovery rule, not
proof of a venue-wide maximum settlement delay. It adds no order-path calls or
waits, but a rebase involving a recent zero-filled FAK must wait for this window
to mature. Nonzero FAK receipts and GTD maturity rules are unchanged.

## Cash responsibilities

Spendable cash is `max(0, baseline - uncovered BUY debits - unresolved holds)`.
All lanes share the same account ledger. A reservation is committed with the
sized decision under `BEGIN IMMEDIATE`. The worst-case taker fee is rounded
up to six collateral decimals before affordability checks and persistence;
signed principal and order size are unchanged. The submission marker checks admission
and commits the responsibility before the request can cross the network.
Both submission entry points sample the health-check time after acquiring the
write lock. A lease expiring during a pool or SQLite lock wait rejects the
submission without moving its hold, recording a receipt, or reserving budget.

A confirmed receipt updates cash responsibilities in the same transaction as
virtual lots and attempt accounting. Replays do not debit twice. Confirmed BUY
principal moves from the hold into the debit; unproven fees and unfilled portions
remain held until independently covered by settlement evidence. SELL proceeds
are pending information, not spendable credit. Definitive no-match can return a
hold to the reserved state for the existing retry; uncertain submission cannot.
Expiry releases an unsent reservation in the same transaction as cancellation
and rejection of any never-submitted prepared attempt. A release failure rolls
back all three changes; any possibly submitted responsibility remains held.

Restart invalidates the process-bound admission lease. It does not release a
hold, reuse an old ready flag, or clear independent reconciliation cases/fuses.
Maintenance closes new admission while retaining existing responsibilities.
Funding closure permits existing-order queries and receipt accounting, including
FAK recovery and GTD polling. The scheduler skips new planning and filters pending
work before choosing lane heads so it cannot starve recovery. Prepared/rejected
attempts cannot prepare or submit again while closed; the durable submission
check remains mandatory. Independent token locks, account fuses, feed health
and stop controls retain their existing behavior.
Health evidence can renew freshness but cannot increase the baseline or reopen
a closed gate. A later integration must provide these observations off the
signal-to-submit path; this module adds no hot-path collateral network call.

## Operator diagnostics

`funding_control status` totals current holds plus every unretired
`post_only_cancel_holds` obligation for that account. Both classes count in
`active_holds`; decimal amounts remain exact and retired holds do not count.

`funding_control health` without `--apply` reads a consistent snapshot for a
ready account even if a different engine process owns it or the lease has
expired. Its evidence remains diagnostic: it changes no session, lease, gate,
baseline or migration. Trading capture, `apply_health`, and submission retain
their existing session/lease checks. In particular, this change does not make
expired leases auto-recover or let an independent `health --apply` take over
the engine. Maintenance/reconcile gates still require reconciliation.

## Safe baseline replacement

Replacement is a quiescent transaction, not a fresh CLOB balance assignment:

- Account, signer, holder, signature type, chain and collateral must agree.
- All submitted responsibilities must be terminal; unknown work and independent
  safety gates block replacement.
- Two RPC providers must agree on a canonical finalized anchor. Balances and
  allowance use the block hash, including an invalid-hash negative control.
- Order hash, signed amounts, TIF/expiry, exchange domain, token, side, receipt
  membership and exact accounted shares bind settlement to the old obligation.
- Budget-denominated FAK BUYs bind principal to the persisted USDC budget and
  shares to exact SDK tick-based truncation. Their target size may differ from
  signed shares; settlement uses the verified signed amount ratio. Exact-share
  FAK and GTD retain strict size/price binding.
- BUY cash includes its fee; SELL cash is net of fee. Actual collateral Transfer
  flows must reconcile both the receipt and the anchored balance. An unbound
  fee event or a same-sized transfer is insufficient evidence.
- Zero-filled obligations additionally require the independent exact-hash
  no-fill scan with non-empty exchange control streams. Its end is the first
  block at or after the order settlement boundary, at least 128 blocks behind
  both providers and no later than the fresh finalized cash anchor. The cash
  flow scan still covers the full interval through that anchor. An order whose
  settlement boundary is not yet mature must wait; retries do not move the
  order boundary forward to the new cash tip.
- The final transaction rechecks the epoch, revision and full responsibility
  snapshot. Baseline replacement and retirement of covered holds/debits commit
  together. Retirement also records the exact proven shares and principal on
  existing receipt rows, so later enrichment with those same facts remains a
  replay. New facts beyond the retired evidence still close admission. Global
  settlement identities remain across epochs.

The current verifier intentionally refuses incomplete history, ambiguous cash
netting or unsupported signed payloads. Complete history is split into cash
segments of at most 20,000 blocks, retaining 100-block RPC batches. It does
not silently skip historical orders to make initial enrollment succeed. Live
account bootstrap and provider suitability remain activation prerequisites.

Manual trading/transfers need an agreed maintenance window: close admission,
drain and verify orders, perform manual activity, then establish a fresh verified
baseline before resuming. A health check cannot guarantee detection of a
withdrawal occurring immediately after the check. In particular, an external
SELL below tracked virtual holdings blocks reconciliation; it does not silently
rewrite strategy lots. No automatic manual-trade attribution is included here.

## Strategy versions

The optional account `execution_strategy` is captured in each new intent:

- `post_only_gtd_v1`: BUY and SELL use post-only GTD, with tick-aligned prices
  strictly outside the opposite quote and within the policy band.
- `fak_first_v1`: retains FAK first, with the existing eligible BUY no-match to
  post-only GTD fallback. It does not create a new SELL fallback.

For eligible FAK-first BUY fallbacks, the maker price is the original persisted
FAK limit capped by `best_ask - market_tick`, then rounded down to the market
tick. The leader price is not floored a second time, so decimal noise in a
leader price cannot discard already-authorized price tolerance. The existing
advisory-book failure/empty-book behavior remains: use the original limit
aligned down to the market tick, with post-only enforced by the venue.

The first FAK envelope remains the immutable price, share and budget reference
across deterministic crossing rejections and resume. A previous cheaper GTD
reservation must not become the original budget. Fixed-share policies retain
the exact target; insufficient collateral, allowance or shared funds prevent
submission rather than shrinking it. Ratio-based policies retain their existing
budget-affordability rounding. Admission health and atomic account-wide
reservations still gate submission. Accepted/resting GTD orders are polled, not
canceled or repriced; this change adds no chasing, new retries, network reads,
strategy selection or schema migration.

Omitting the version preserves legacy per-leader BUY maker-only behavior and
SELL FAK. Changing account configuration does not change existing snapshots.

### Direct post-only bounded replacement

This applies only to new `post_only_gtd_v1` decisions on an enrolled, healthy
shared-funding account, under the [owner-approved evidence rule](adr/0002-post-only-replacement-evidence.md).
FAK-first fallbacks and legacy `maker_only` decisions do not chase.

Initial BUY price is `floor_tick(min(original_limit, best_ask - tick))`;
SELL uses `ceil_tick(max(original_limit, best_bid + tick))`. The policy band,
maker floor, fixed original target and original budget remain binding. Accepted
orders may move toward the opposite book side only within those limits. Each
intent persists a maximum of three cancellation cycles, at least two seconds
apart, also respecting the existing five-attempt window. Market reads occur on
the resting-order polling path; no network call is added to initial submission.
The original decision deadline and signed expiry are never extended. No cycle
starts with less than 180 seconds left on the original signed GTD expiry.

The protocol persists `cancel_pending` before requesting exact-order cancellation.
Only an authenticated acknowledgement naming that order plus a strictly later
terminal `CANCELED`/`CANCELLED` query can permit replacement. The terminal matched
quantity must not decrease or exceed the signed shares. A missing/wrong/lost
acknowledgement never permits replacement; polling continues until the original
order terminates. An acknowledgement followed by `LIVE` remains pending. A
fully filled order ends normally. Unknown submissions retain query-first recovery.

Confirmed shares are applied once, in the same transaction that finalizes the
old attempt, transfers its remaining cash obligation, and records `ready` for
replacement. The new quantity is the original target minus **all** previously
confirmed fills. A remaining quantity below the venue minimum or not exactly
representable at two decimals ends the intent; it is never rounded into an
extra fill or resized for affordability. SELL rechecks strict holdings less
other active reservations. A rejected replacement ends chasing rather than
falling back to the original full quantity.

A terminal matched quantity is not exact cash settlement evidence. Its lot
quantity can be booked, but its full unproven cash amount stays in
`post_only_cancel_holds`; it is included in account availability even when
reserving the next order for the same intent. New orders require additional
funds. The existing chain reconciliation must cover both old and new attempts
before retiring old holds. Subsequent contradictory facts on an old receipt
close funding admission and cannot debit the new order's reservation. Rolling
budgets remain conservative and can stop chasing early.

A restart resumes the persisted phase. Cancellation ambiguity never creates a
new envelope. A crash after replacement preparation resumes the exact saved
envelope. Closed admission permits confirmation/accounting but no new venue
write. An expired, never-submitted replacement can be cleared even with prior
finalized attempts, only when those old obligations are individually retained;
this allows quiescent recovery without releasing old cash. A target fully filled
during cancellation remains completed, including recovery after confirmation.
Local regression coverage does not establish live venue cancel/fill finality;
no production activation or cancel/replace canary is recorded by this change.

GTD status observations must identify the exact signed order before they can
change lots or release reservations; a mismatched order opens reconciliation
and retains the reservation.

Final GTD price, notional, tick and expiry are persisted before signing. Lane
assignment and durable scheduling are unchanged. New order forms, particularly
post-only SELL, still require owner-approved venue canary evidence before use.

## Complete-history bootstrap and segmented reconciliation

FUND-05 implements bounded complete-history verification and audit checkpoints.
Migration 0032 is additive and introduces only `funding_history_runs` and
`funding_history_segments`; neither table grants funds or retires obligations.
This implementation is not a deployment or account-activation record. The
configured providers and actual account history still need an end-to-end dry run.

### Complete inventory and boundaries

Capture every unretired finalized attempt, including legacy attempts without a
shared-funding receipt, together with signed envelopes, submission times,
accounted quantities, tracked positions, current holds, canceled-order holds
and receipt retirement state. A stable digest binds the full ledger inventory;
the final transaction re-captures and compares it as well as epoch/revision.
A rejected historical attempt with nonzero accounted shares is contradictory
and blocks capture instead of disappearing from the audit.

Initial coverage starts at the configured `history_start_block`, which must be
strictly before the earliest uncovered order's possible settlement. Verify the
opening balance at that canonical block with hash-pinned state; historical cash
need not have started at zero. Later epochs start at the last verified anchor;
late old receipts trigger the existing full-history path. A recent arbitrary
boundary, unsupported envelope, missing receipt or open safety case cannot be
used to skip old obligations. Existing global settlement identities survive
rebasing and reject contradictory reuse across epochs.

### Bounded evidence, complete aggregate

Cash intervals are contiguous `(B0, B1]`, `(B1, B2]`, with at most 20,000 blocks
per segment and at most 100 blocks per log request. Each segment is verified
independently against both providers: matching canonical anchors, pinned
opening/closing balances, complete holder Transfers, successful matching
receipts, collateral routing and allowance checks. Adjacent segments must agree
on their shared boundary balance. Exact cash conservation is required in every
segment. A gap, conflicting duplicate, missing transfer, RPC error or provider
disagreement prevents a complete proof.

The verifier accumulates each signed order's exact shares, principal and fees
across all segments. It compares total shares with the accounted quantity only
after full coverage, so partial fills crossing segment boundaries are neither
lost nor counted twice. Duplicate order/settlement identities are rejected.
BUY/SELL fee and receipt/Transfer checks are unchanged; external cash activity
is included in the complete flow rather than attributed to a copied fill.

Zero-fill scans start at the first block that could contain a submission-time
fill and end at the mature order boundary, retaining the existing settlement
margin and 128-block finality. Funding verification can aggregate contiguous
absence segments of at most 5,001 blocks. Both exchanges are scanned in every
segment. Nonempty control streams are required for each exchange over the full
window, with provider agreement over boundary hashes and complete control data.
Any exact-order event in any segment vetoes zero-fill; an empty subrange alone
never proves it. The standalone recovery `prove_zero` limit is unchanged.
The cash audit continues through the fresh final anchor and still vetoes fills
beyond the absence endpoint.

### Progress and crash recovery

A manifest binds the complete request and protocol version. Each cash checkpoint
stores exact boundary anchors and an evidence digest. Saving a checkpoint checks
the current ledger inventory under a write transaction, requires contiguous
bounds, and is idempotent. It cannot change the baseline, receipts, holds,
virtual lots, maintenance, fuse, health lease or admission gate.

On resume, the verifier validates the manifest and chain of checkpoints, then
**re-proves every saved segment from both RPCs** and compares the evidence digest
before continuing beyond that prefix. Persisted JSON is never deserialized into
a `VerifiedReconciliation`. Corrupt manifests/bounds invalidate audit progress;
a changed segment invalidates it and its descendants. A changed ledger inventory
uses a different manifest and must be fully verified. Checkpoint invalidation
only deletes audit-progress rows, never financial records.

This deliberately conservative first implementation does not skip network
revalidation of completed segments after a restart. It can repeat substantial
RPC work; checkpoints are not a trusted offline proof cache. Zero-fill controls
are also re-proved for the complete order window on each run. No performance
claim or actual-provider historical coverage is implied by local fixture tests.

### Final adoption and sustained operation

After historical and zero-fill verification, extend the cash proof to a newly
agreed finalized anchor. Recheck canonical segment boundaries, authenticated
venue identity/open orders/holdings/collateral, and current chain balance. The
final anchor must still satisfy the existing 120-second freshness bound; the
completed proof keeps the 10-second application bound. Failure or slow RPCs
require another proof; neither bound is enlarged.

The single adoption transaction rechecks the full inventory and independent
safety gates, validates global settlement identities, installs the new epoch
and baseline, and retires exactly covered obligations together. Proof freshness
is rechecked after acquiring the writer lock and before commit. Failure rolls
back all financial changes; replay cannot adopt the same proof twice. A
checkpoint, including the final cash segment, is never permission to adopt.

`funding_control rebase` is a read-only complete proof, including read-only
checkpoint access. `rebase --collect` takes the engine lock and persists audit
progress only. `rebase --apply` also persists progress, but changes the baseline
only after the complete proof succeeds. `--collect` and `--apply` are mutually
exclusive. All modes require the existing quiescent reconciliation state.
Startup uses the same segmented verifier under the engine's own session and
preserves restart invalidation, maintenance refusal and deferred recovery.

For an authorized rollout, agree a manual-trading/transfer exclusion window
around the final proof and adoption. Manual cash movements must be explained by
full chain evidence. A manual SELL/transfer that makes actual holdings smaller
than tracked lots still blocks adoption; no automatic lot rewrite is provided.
The previous constraints on second-exchange evidence, provider capabilities and
new order-form canaries remain. Health renewal only renews freshness; it never
credits SELL proceeds, retires cancel holds or updates a baseline. Periodic
quiescent rebase remains necessary as obligations accumulate; automatic live
baseline changes and automatic expired-lease recovery are outside this change.

## GTD matched exposure and confirmed settlement

An order's terminal status and `size_matched` describe matching, not necessarily
successful settlement. Both FAK-first fallback GTDs and direct post-only GTDs
must verify complete authenticated maker settlement before adding a virtual lot.
The normal poll obtains all pages of unfiltered authenticated history (the taker
asset may be complementary), matches the exact maker order, token and side, and
requires the order's associated trade identities and total matched quantity to
agree. Identical trade replays count once; conflicts, missing members and malformed
legs are not confirmation. Only `CONFIRMED` members establish settlement;
`MATCHED`, `MINED`, and `RETRYING` remain pending. FAK execution is unchanged.

Pending or incomplete evidence leaves the accepted attempt and its funding
obligation intact. The existing expiry plus five-minute retry bound remains;
a failed exact-order member, or evidence still unresolved at that bound, opens
reconciliation without booking even the confirmed subset. This intentionally
requires independent reconciliation for a mixed confirmed/failed order rather
than guessing a smaller final quantity. It can delay availability of real shares.

The same boundary applies to GTD recovery and direct-maker cancel confirmation.
An authenticated cancellation acknowledgement is still necessary, but while
matched settlement is unresolved this implementation waits before accounting or
replacement. It therefore never frees a share allowance based on a failed or
still-retrying member. Once settlement is confirmed, the original target, limit,
budget and expiry remain authoritative and the old cash hold is retained as before.
This is a conservative implementation within [ADR 0002](adr/0002-post-only-replacement-evidence.md),
not permission to weaken its old-obligation rule. GTD recovery never substitutes
matched shares for USDC principal. SELL proceeds and cash availability still
require the existing independent cash reconciliation.

Evidence requests run in GTD polling/recovery, not the signal-to-submit path.
They add authenticated history reads to terminal GTD polls and may increase
post-trade confirmation latency/API usage. No migration, funding enrollment,
strategy/configuration change, new order form or production data correction is
part of this change. Reopening the database, replaying a previously fetched
observation and recovering after a closed-gate restart do not book twice.

### Historical overstatement correction plan (not implemented)

Do not replay a smaller receipt through the monotone normal finalizer and do not
replace virtual lots with the wallet's current balance. Neither proves ownership
or repairs the linked records.

A separately reviewed operator tool should first produce a read-only proposal:
resolve the exact signed order, complete authenticated trade identities/statuses,
independent canonical chain fills and cash evidence; reconstruct all subsequent
BUY/SELL/transfer/redemption activity and leader attribution; compare the original
receipt, accounted quantity, lots, rolling budgets and any funding obligations.
Missing or conflicting evidence blocks the proposal. The difference alone is not
permission to release cash or erase history.

After separate owner authorization, take a consistent backup, stop the engine
and acquire its lock. Apply a version-checked, idempotent correction in one
transaction, retaining immutable old/new evidence and updating only the affected
attempt, attributable lot and independently proven budget/funding differences.
Reject negative lots, changed source rows, already consumed ownership, or an
incomplete cash proof. Keep unresolved cash held and safety gates closed; a failed
transaction must roll back completely. Re-run the whole-history dry run and
review the resulting invariants before any separate resume/activation decision.
This branch contains no repair command and performs no historical correction.

## Retained-history feasibility before cash activation

`funding_control retained-plan <account-id> --observed-balance <amount>` is an
explicitly non-authoritative, read-only diagnostic. It requires no enrollment,
RPC setting, engine lock or migration and rejects `--apply`. The balance is an
unverified observation supplied for a scenario, never a new cash baseline.

The report includes every finalized, unretired historical attempt. BUY principal
comes from the stored signed maker amount, not the accounted partial-fill
quantity. Identical signed order identities/payloads are counted once; a
conflicting identity, malformed BUY payload or unresolved execution prevents a
headroom estimate. Cancelled intents are terminal but do not retire their cash
obligations. SELL history provides no speculative credit. Existing unretired
debits and cash holds are reported separately to avoid silently equating them
with signed principal. Account and token fields are checked for consistency;
this diagnostic does not verify signatures, chain settlement or fee coverage.

`signed_principal_only_headroom` is the scenario balance minus historical signed
BUY principal, floored at zero, before fees and any additional obligations.
It is not available funding. `fees_proven=false` and
`authorizes_baseline=false` are unconditional. The diagnostic never changes lots,
receipt accounting, holds, reconciliation checkpoints or safety gates. No
NautilusTrader code, dependency or builder attribution is used.

The owner-approved direction separates cash readiness from historical position
attribution while retaining all unproven cash responsibilities and restricting
SELL for affected assets. This command implements the feasibility step only;
it does not implement a new baseline adoption path or change SELL behavior.
An isolated historical-copy scenario found retained BUY principal greater than
the separately observed cash balance, even before fees. Retain-everything
activation would therefore provide no spendable capacity. Further work must
prove the relevant historical cash settlements before removing their holds;
no missing-position cleanup or balance decrease alone grants that release.
Current strict reconciliation and startup behavior remain unchanged. Future
cash-only adoption and asset isolation require their own regressions and proof
binding before they can be enabled. No production activation is authorized by
this report.


### Independent cash-history diagnostic

`funding_control cash-audit <account-id>` captures the existing enrolled ledger
inventory read-only and scans its entire requested cash history through an agreed
finalized anchor. It can be run on an enrolled isolated rehearsal copy without
production enrollment. It does not instantiate the authenticated venue adapter,
so a historical position discrepancy cannot prevent the chain audit from starting.
Account/binding and quiescence checks at inventory capture remain in force.

The scan reuses the existing two-provider canonical anchors, hash-pinned state
negative control, exchange/collateral binding, complete transfer/balance checks,
successful receipt checks, signed-order binding and segmented cash collection.
Every segment boundary is rechecked after collection. Errors produce no report;
no checkpoint, quantity, receipt, hold, epoch, lease or safety gate is written.
The command rejects both `--apply` and `--collect` and takes no engine lock or
migration. It needs the configured `POLYCOPY_FUNDING_RPC_URLS` but no signing key.

The separate `CashHistoryAudit` type cannot be supplied to reconciliation apply.
Each order is classified as `matched_nonzero`, `quantity_mismatch`, or
`absence_unproven`. Zero matching events are never an independent no-fill proof.
A matching quantity does not establish final order closure or permission to
release cash. The output always has `venue_checked=false`,
`authorizes_baseline=false` and `authorizes_release=false`; it is not a new
spendable balance. It does not extend its anchor to current state or prove a
manual-operation-free window. Existing activation and SELL behavior are unchanged.

A bounded provider preflight on 2026-10-29 found Alchemy accepted a 10-block
historical log request but refused the 100-block range used by the current
scanner. The configured public dRPC endpoint returned HTTP 403 from both local
and server probes. This is a time-specific access observation, not proof of
missing chain data. The inspected inventory spans approximately 2.74 million
blocks: four log filters require about 110,000 requests per provider at 100
blocks, or about 1.1 million at 10 blocks, before receipt and state queries.
Do not silently shrink the history or treat errors as empty results. Full
cash-history success has not been established; usable independent providers and
a practical complete-scan budget are still prerequisites.


<a id="buy-latency-cutover-plan-proposed-not-implemented"></a>

## BUY latency cash cutover (implemented, not activated)

Objective: remove the synchronous collateral balance/allowance request from
normal BUY admission. The dated 40-BUY sample had a 219.78 ms mean balance
stage (218 ms median). That is a target saving, not a promise about end-to-end
percentiles. Both FAK-first, including GTD fallback, and direct post-only retain
original price limits, fixed shares and fee coverage.

### First implementation slice

Exact-order cash evidence and allocation are now implemented as library APIs;
they are now connected to the opt-in cash cutover command and atomic apply path.
`Rpc::prove_closed_order_cash` reads the authenticated exact order and its
associated trades when available. An HTTP 404 instead reads every page of
asset-filtered authenticated trade history and selects exact order members;
other HTTP errors are not treated as missing history. Missing detail is never
fabricated into a terminal order. Positive history must be confirmed, internally
consistent, within the signed price/principal bounds and older than the settlement
margin at the balance anchor. GTD and SELL retain their signed share limits. FAK BUYs, including signed
share-target orders, may gain actual shares at a better price; total settled
principal cannot exceed the signed budget. This follows the existing receipt
contract and does not change the persisted sizing decision. GTD requires signed expiry plus that
margin; FAK has no resting remainder. Empty, pending, failed, conflicting or
immature history cannot release cash. Existing authenticated no-open-order
checks bracket cutover. Both paths verify successful canonical transaction
receipts with both RPCs, actual collateral cash flow and exact account/order/token
membership, 128 confirmations, and a final observation/anchor recheck. This
changes cash coverage only, not historical position lots or zero-fill evidence.
Zero or pending/failed fills cannot produce this positive-fill proof.

The chain-evidence HTTP client retries HTTP 429 at most twice after the initial
request, with one- and two-second backoff. A numeric `Retry-After` up to ten
seconds is honored when longer; unsupported or longer delays return an error
rather than retrying early. Other HTTP failures, transport errors, malformed
responses and JSON-RPC errors remain errors. Diagnostics retain HTTP status
without endpoint credentials or response bodies. This applies to read-only chain
evidence, outside the BUY submission path; it neither retries order submissions
nor treats exhausted retries as zero-fill evidence.

For bounded isolated rehearsals, `observe_funding` installs a task-scoped
`FundingProgressObserver`; normal execution remains silent. Events report
start/completed/error/cancelled, monotonic elapsed times, obligation ordinal and
total, RPC provider index/method, order-detail and trade-page ordinal/timing, and
rate-limit backoff attempt/delay. Parent stage durations include child work: do
not add obligation/closed-cash/RPC times together, or add backoff to RPC time. They omit
account, token, order, transaction, endpoint and error-body data. A flushed JSONL
observer preserves completed stages and the last started operation if the process
is killed; cancelling the future emits explicit cancelled stages. These are
progress diagnostics, never resumable proof checkpoints or authorization to
release cash. Use `measure_funding_stage` around isolated capture/apply/replay/
reopen/restart operations to distinguish proof time from lifecycle checks.

`allocate_cutover_cash` uses these proofs to exclude already-included cash from
new reservations and retains the full signed BUY principal plus a supplied fee
ceiling for unresolved orders. Fee ceilings are rounded up; absent ceilings
withhold an available-cash estimate. Exact signed-envelope aliases share one
liability owner; unsettled SELL proceeds grant no credit. The input cash and fee
ceilings still need independent verification before adoption: allocation is not
an authorizing proof and cannot be passed to existing reconciliation apply.

Regression coverage includes both BUY routes and FAK fallback with a collateral
reader that fails on any balance/allowance call. They submit successfully using
the existing local ledger path. This establishes the available hot-path behavior,
not successful cutover of the live account or measured live latency improvement.
Atomic initialization, replay protection and startup/background integration are
implemented by migration 0034 and the existing funding authority. This branch
has not activated or changed production; no vendor source change or new hot-path
network call is introduced.

### Bounded cash initialization timing (2026-10-30)

A coordinator-run isolated rehearsal using the timing instrumentation ended by
graceful cancellation at 300,002 ms. It completed 185 of 1,881 obligations and
cancelled the 186th during its final venue-order recheck. All 8,954 progress
records parsed, no spans remained unmatched, and the observer reported no write
failure. This was a diagnostic sample, not a successful full initialization:
no cash members or baseline were installed, cash mode remained off with the
copy in maintenance, database integrity passed, and the original snapshot hash
was unchanged. Actual-account apply/replay/reopen remains unverified.

| Non-overlapping measured work | Elapsed | Share of run |
|---|---:|---:|
| Venue order detail | 81,112 ms | 27.04% |
| Venue trade-history pages | 82,247 ms | 27.42% |
| RPC calls, including backoff | 129,955 ms | 43.32% |

The two CLOB rows together account for 54.45% (rounding differs from the sum of
rounded rows). RPC includes three backoffs totalling 3,003 ms, or 1.00% of wall
time; do not add this again. Parent obligation/closed-cash stages include these
leaf waits and must not be summed with them. RPC recorded 2,980 successful calls
and two expected hash-pinning negative-control errors. Detail queries recorded
371 expected historical 404 fallbacks and one cancellation; all 371 trade-page
queries completed. Repeating detail/history reads before and after each order's
proof contributes directly to the elapsed time.

The observed window shows progress at about 1.6 seconds per obligation, with no
single-order stall. At that sampled rate the full inventory would take roughly
50 minutes, explaining why the earlier uninstrumented 20-minute run was too
short; this is an extrapolation, not a measured full-run duration. Repeated
serial reads, rather than the remaining 429 backoff, are the measured bottleneck.
The inventory has 1,881 distinct signed orders across 1,092 assets; 323 assets
have multiple orders, with a maximum of 15 orders for an asset.

The next minimal optimization is a proposal only: fetch authenticated account
trades in bounded complete batches and index exact order members; reuse pinned
blocks, exact transaction receipts and static binding observations within one
proof request. Cache keys must preserve provider and anchor identity, and errors
must not become cached absence. Keep every captured obligation, dual-provider
verification, fresh final balance/venue checks, replay guards and atomic apply.
Do not change historical lots or skip unresolved obligations. The timing work
adds no cache, batch behavior or new funding authority. Its implementation passed
892 tests and strict Clippy; the coordinator also independently clean-rebuilt
both gates.

### Atomic cash generations and recovery

`funding_control cash-cutover <account-id>` captures an enrolled, quiescent
account through a read-only connection and proves a fresh pinned cash balance.
`--apply` takes the engine lock and adopts the sealed evidence atomically.
Positive fills use exact receipts; zero-fill release still needs the existing
independent mature exact-hash absence proof. A failed/missing positive proof is
retained, never treated as zero. Unresolved BUYs retain signed principal plus the
persisted admission fee curve's conservative ceiling (rounded up to six decimals);
post-only GTD has no taker fee. Missing taker fee metadata blocks adoption if the
order cannot otherwise be covered. Unsettled SELLs create no spendable credit.
The account open-order audit still requires no external or engine open orders.

Migration 0034 stores a cash-mode marker and per-attempt members, canonical
liability owners, retained amounts, covered watermarks and later observations.
Only explicitly classified attempts replace their former debit/hold representation;
unrelated holds remain. Current cash, generation, settlement identities, members
and session/health are installed in one writer transaction. Capture/revision and
freshness are rechecked after acquiring the lock and freshness again before commit.
A failed transaction leaves the previous generation intact. Position lots are not
changed by cutover; strict execution-side SELL checks remain.

Identical or older covered receipts are cash no-ops. A larger receipt fact is
persisted, closes admission and returns the attempt to the next proof inventory.
A proof below that new observed watermark cannot reopen it as covered. Retained
cash is never released merely because a callback arrived. After database reopen,
restart invalidates the session/health as before. The startup prover selects cash
verification for opted-in accounts and queries only uncovered/retained attempts;
it does not repeat the global historical cash/position bootstrap.

The off-path health loop attempts a short admission boundary after 60 seconds
since the last cash proof only when the account is already quiescent. A healthy
busy account keeps trading and renewing health. After lease expiry or a health
veto, admission closes and existing work drains through the runner;
non-quiescence or unavailable evidence defers reopening. Explicit
operator maintenance remains closed. Cash-mode health checks include retained
responsibilities in the expected cash floor; a failed check closes admission and
requests a new boundary. Deposits/SELL credits become spendable only through a
new verified baseline. This is periodic observation, not instant detection of
manual activity. Legacy funding accounts retain their existing verifier and
renewal behavior until an explicit cash cutover. The measured live latency gain
and actual-account cutover rehearsal remain separate validation steps.

### Local verification

The completed FUND-06 slice passes `cargo test --all-features --locked`
(852 tests with default test scheduling) and strict all-target/all-feature Clippy.
Regressions cover transaction rollback, stale inventory, covered/late receipts,
retained cash, read-only capture, database reopen, session recovery, external-cash
health vetoes, canonical-anchor continuity and non-blocking periodic refresh.
New API tests were committed failing before implementation; late-watermark,
retention, health-floor and busy-refresh failures were reproduced at runtime.
No actual-account cutover, live latency measurement or production write was made.

### Reuse and actual gap

`execute.rs` already selects shared local funds instead of the venue balance
reader, including FAK fallback. `shared_funding.rs` already provides transactional
account-wide reservations, idempotent receipt debits and process/health gates.
These paths are reused. The legacy bootstrap imports every finalized unretired
historical attempt and checks tracked positions before collecting cash history;
the opt-in cash path replaces that bootstrap and subsequent baseline maintenance.

The opt-in cutover separates cash state from historical lot attribution.
It does not activate accounts automatically; this branch still requires review
before integration and deployment. Full-history scanning and redemption/lot cleanup are removed from the
latency project's critical path; the existing diagnostics remain optional.
No new order form or third-party adapter is required.

### Classify cash against one cutover anchor

Inventory all engine attempts plus authenticated external open orders. Inventory
is complete, but evidence retrieval targets individual relevant orders rather
than scanning every intervening chain block. A timestamp or a database finalized
flag alone does not establish that cash has already settled.

| Order condition | Cash treatment at cutover | Evidence needed |
|---|---|---|
| Never submitted | No external debit; expire/discard old unsent work through existing lifecycle, or retain its local reservation | Durable submission boundary and existing atomic unsent cleanup |
| Closed, all executions successfully settled at/before the balance anchor | Already included in opening cash; do not debit again | Exact-order closure plus complete settled executions, successful canonical receipts and fee/cash binding to the same account; compare settlement blocks with the balance anchor |
| Resting or partially filled | Drain before the first cutover where practical; otherwise retain the remaining maximum cash responsibility including fees | Fresh exact-order state, confirmed settled portion and authenticated open-order inventory; do not subtract a settled portion twice |
| Matched/mined but not confirmed, failed/retrying settlement, uncertain submission, or incomplete closure evidence | Retain an upper bound on cash that might still leave the anchor balance; query/recover before release | Exact order/settlement evidence; missing data never makes this zero |
| Confirmed zero fill | No cash debit only after the existing independent no-fill requirements are met | Existing independent chain evidence; empty venue history is insufficient |
| Historical lot mismatch with closed and fully settled cash | Leave position attribution unchanged; it does not recreate cash spending | Cash closure is independent; retain strict SELL checks and any existing safety gates |

For the first cutover prefer an empty open-order set and no active submission.
Do not add automatic cancellation just to satisfy this preference. If a bounded
historical responsibility cannot be explained, retain it rather than replacing
it with an arbitrary zero. If retained responsibilities consume all cash, report
that specific inventory; do not silently fall back to assuming all history is
settled. A confirmed settled partial fill alone does not prove the remaining
order cannot execute.

Opening available cash is anchored actual cash minus obligations that can still
debit that cash. Venue allowance remains a separate spending ceiling. Historical
settled debits are included in the opening cash already; never subtract all past
signed BUY principal. For example, with anchor cash 100, an already-settled BUY
of 30 and a still-pending maximum responsibility of 20, available cash is 80,
not 50. If the pending 20 later settles, convert its hold into a debit so available
cash remains 80 until a subsequent baseline incorporates that settlement.

### Minimal implementation sequence

1. **Cutover classification and evidence binding.** Add a read-only cutover
   preview over the existing inventory/evidence interfaces, not another global
   chain scanner. Bind each decision to exact attempt/order, settled cash and
   fees, remaining responsibility and the common cash anchor. Report unresolved
   cases individually. Keep existing no-fill and independent safety gates.
2. **Atomic initialization and replay boundary.** Persist the cutover generation,
   included settlement identities/accounted high-water marks and retained holds
   together with the new baseline, using an additive migration if needed.
   Recheck inventory/revision and evidence freshness after taking the writer
   lock. Never use a blanket retirement UPDATE to implement partial coverage.
   An identical old receipt is a no-op; genuinely new old-order facts trigger
   recovery and cannot be discarded solely because their attempt predates the
   cutover. Failure rolls back all initialization writes. Retry/restart preserves
   the classification and does not charge old settled money again.
3. **Background synchronization and recovery.** Reuse the health loop and local
   admission branches. Observations may veto/reduce admission but cannot replace
   the baseline while settlement inclusion is ambiguous. Initially refresh the
   baseline at a short no-new-order boundary after draining in-flight work;
   verify only responsibilities since the last cutover plus explicitly retained
   older ones. Do not require a new historical bootstrap on each restart. Restart
   still closes admission until the persisted boundary, pending work and fresh
   account state have been checked. SELL credits and deposits become spendable
   when incorporated in the refreshed baseline, not merely when observed.

Manual transfers/trading use the same brief refresh boundary. Unexpected balance
reductions restrict new BUY admission; a rising balance does not erase local
pending debits. This is background synchronization, not a hidden synchronous
balance query on each BUY. External activity can occur between observations,
so this does not claim instantaneous detection. An insufficient-funds rejection
requests background refresh; an uncertain network result follows existing lookup
and recovery rules rather than an automatic resubmit.

### Regression and acceptance cases

| Case | Expected result |
|---|---|
| Two lanes each request 60 from 100 | Only one reservation succeeds |
| Anchor 100, old settled spend 30, pending hold 20 | Available 80; old spend is not charged again |
| Pending 20 becomes confirmed debit 20 | Hold-to-debit conversion leaves available 80 |
| New anchor 80 includes that debit | Retire only the covered debit; available stays 80 |
| Partial fill, late fill, fee enrichment, FAK fallback, retained cancel obligation | Each cash responsibility counted once; no early release or quantity/price expansion |
| Old receipt replay before/after restart | No repeated debit, no position change introduced by cash bootstrap |
| Transaction failure or inventory change during capture/apply | No partially installed baseline or lost hold; fresh retry required |
| Deposit/withdrawal overlaps a local fill | No balance-based guess that the fill was included; use the refresh boundary |
| Invalid/expired health or ambiguous submission | Existing closure/recovery behavior; no silent synchronous balance fallback |
| Both BUY strategies and FAK fallback with an instrumented balance reader | Zero balance/allowance network calls from successful local admission paths |

Implement failing regressions first through existing execution, reconciliation
and CLI seams. Then run all-feature locked tests and strict Clippy, rehearse on
an isolated ledger, and review before any separately authorized deployment or
activation. Compare same-strategy first-execution samples before/after: balance
request count and duration, local reservation cost, total excluding tick_wait,
and tick_wait separately. Do not count skipped orders as latency wins or add
queue twice. Acceptance is removal of the roughly 220 ms balance stage without
new hot-path network waits; actual total and queue benefits are measured later.

This plan changes no production data and authorizes no historical position
correction. Full-history RPC capacity is not itself the deliverable. Baseline adoption is available through the reviewed transactional tool path in
this branch; production use still requires separate deployment/activation approval.


### Request-scoped initialization acceleration

The cash-cutover path can fetch a complete authenticated account trade inventory
once, index it by exact maker/taker order identity, and reuse positive mature
closure evidence during the request. Orders without such evidence keep the
existing order-detail/retained-obligation and independent zero-fill paths. An
empty history never proves zero fill. Pagination failures, cursor loops and
conflicting trade IDs reject the snapshot. The account binding is checked before
fetching it.

After processing all obligations the verifier fetches a second independent full
trade inventory. Every included order that used the index must retain identical
trade content and closure. Equal shares alone are insufficient. Only then does
it perform the existing fresh anchor, balance, allowance and authenticated venue
audit and return evidence for atomic installation. No partial index or progress
record can release cash.

The RPC transport cache belongs to one proof invocation and distinguishes provider,
method and complete parameters. It reuses successful non-null receipts, fixed
block-number responses and canonical hash-pinned calls. It does not cache errors,
nulls, latest/finalized tags or chain IDs. The final anchor continuity and current
balance audits use the original uncached transport. Another proof/restart gets a
new cache. This changes initialization cost, not the BUY hot path, financial
obligations, schema or execution policy.

Local gate for `12c3acc`: 895 all-feature locked Rust tests and strict all-target
Clippy passed. The first full run hit a pre-existing loopback retry-test socket
`WouldBlock`; an unchanged full rerun with default scheduling passed. Regression
commits precede implementation; the coordinator additionally reproduced acceptance
of a changed final trade at unchanged quantity and fixed it. Actual-account
rehearsal results are separate from these local gates.

The isolated rehearsal executable can be cross-built locally on macOS ARM64 with
`cargo-zigbuild` and the Rust `x86_64-unknown-linux-gnu` target. The verified build
used cargo-zigbuild 0.24.0 / Zig 0.17.0, `--target x86_64-unknown-linux-gnu.2.28`,
`--all-features --locked`, and the dev profile with debug information and
incremental compilation disabled. The source is an archive of the reviewed
commit plus the separate private rehearsal harness; neither credentials nor an
account database are build inputs. Check the resulting ELF architecture, file
checksum and target shared-library compatibility before running in a disposable
rehearsal directory. This does not replace the production release or authorize
trading startup. Cross-build logs and private-account results remain outside Git.

The zero-fill fallback also uses the same request-local fixed-read scope. A
regression checks that repeated historical boundary reads are reused while chain
head reads remain fresh and unproven obligations retain their cash. Final anchor
audits still bypass the scope. The additional regression passed with the full
896-test suite and strict Clippy; this is not an account activation result.
