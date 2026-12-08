# Shared funding module

This is an opt-in module. Unenrolled accounts retain venue-based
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
zero-fill proof. Exact-hash scans cover all three exchanges (both CTF Exchange V2
deployments and Exchange V3). An empty Exchange V3 control stream is tolerated only for windows
ending before block 98,280,000 (about 2026-12-01 12:00 UTC); V3 traded sparsely
before that, and has been continuously active since. Exchange V3 exposes its collateral
as `COLLATERAL_TOKEN()`, not `getCollateral()`. Dual-RPC agreement, nonempty exchange controls and the complete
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
- `fak_only_v1` (per leader only; migration 0050): a BUY sends one FAK. An
  explicit no-match rejects the intent and releases its reservation in one
  transaction; no GTD is prepared, signed or submitted. The zero-fill FAK is
  already a definitive venue rejection, so no submission is uncertain. SELL
  follows `fak_first_v1`. Config apply refuses it on the account, whose column
  keeps its two-version CHECK.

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
shared-funding account, under the [`@docs/adr/0002-post-only-replacement-evidence.md` · 0002: Post-only replacement evidence and retained cash obligations](adr/0002-post-only-replacement-evidence.md#0002-post-only-replacement-evidence-and-retained-cash-obligations).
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
Because the decision deadline bounds replacement, an order that is not
repriced inside that window rests unchanged until its signed expiry.

While the decision deadline is open, each evaluation of a resting order logs
one `reprice_eval` line: old price, replacements used, the quote's best bid and
ask, the candidate price and the outcome (`cancel_requested` or
`skip:<reason>`, e.g. `min interval`, `no improvement`, `book stale`,
`replacement funds`). Admission failures name the check: `supervisor admission
closed`, `fuse open`, `not enrolled in shared funding` (an account on the
venue-cash mode never reprices) or `funding gate not ready`. Nothing is logged after the deadline, and the log never
changes a decision.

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

GTD status observations must identify the exact signed order before they can
change lots or release reservations; a mismatched order opens reconciliation
and retains the reservation.

Final GTD price, notional, tick and expiry are persisted before signing. Lane
assignment and durable scheduling are unchanged.

## Complete-history bootstrap and segmented reconciliation

FUND-05 implements bounded complete-history verification and audit checkpoints.
Migration 0032 is additive and introduces only `funding_history_runs` and
`funding_history_segments`; neither table grants funds or retires obligations.
Run an end-to-end dry run against the configured providers and account history
before applying the initial baseline.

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
are also re-proved for the complete order window on each run.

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
back all financial changes; replay cannot adopt the same proof twice. Adoption requires the complete verified proof; checkpoints store audit progress.

`funding_control rebase` is a read-only complete proof, including read-only
checkpoint access. `rebase --collect` takes the engine lock and persists audit
progress only. `rebase --apply` also persists progress, but changes the baseline
only after the complete proof succeeds. `--collect` and `--apply` are mutually
exclusive. All modes require the existing quiescent reconciliation state.
Startup uses the same segmented verifier under the engine's own session and
preserves restart invalidation, maintenance refusal and deferred recovery.

For rollout, agree a manual-trading/transfer exclusion window
around the final proof and adoption. Manual cash movements must be explained by
full chain evidence. A manual SELL/transfer that makes actual holdings smaller
than tracked lots still blocks adoption; no automatic lot rewrite is provided.
Retain the second-exchange evidence and provider-capability checks. Health renewal only renews freshness; it never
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

The history window starts 60 seconds before the order's venue `created_at`
(SETTLE-01). The venue's `after` filter is strict and whole-second
(`match_time > after`), and an order filled on arrival can carry a `created_at`
later than its fills' match second. The former `created_at - 1s` bound then
excluded every member trade, so settlement stayed unverified until the fuse
opened at expiry plus five minutes. Exact-order-ID matching keeps the wider
window harmless; delayed-FAK settlement uses the same bound.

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
The implementation follows [`@docs/adr/0002-post-only-replacement-evidence.md` · 0002: Post-only replacement evidence and retained cash obligations](adr/0002-post-only-replacement-evidence.md#0002-post-only-replacement-evidence-and-retained-cash-obligations). GTD recovery never substitutes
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
Missing or conflicting evidence blocks the proposal; cash changes require the
corresponding settlement evidence.

Before applying a correction, take a consistent backup, stop the engine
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
receipt accounting, holds, reconciliation checkpoints or safety gates.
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
binding before they can be enabled.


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
A matching quantity leaves the obligation held until order closure and cash
settlement are verified. The output always has `venue_checked=false`,
`authorizes_baseline=false` and `authorizes_release=false`; it is not a new
spendable balance. It does not extend its anchor to current state or prove a
manual-operation-free window. Existing activation and SELL behavior are unchanged.

A bounded provider preflight on 2026-10-29 found Alchemy accepted a 10-block
historical log request but refused the 100-block range used by the current
scanner. The configured public dRPC endpoint returned HTTP 403 from both local
and server probes. The inspected inventory spans approximately 2.74 million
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
`Rpc::prove_closed_order_cash` reads the authenticated exact order and each
associated trade, then verifies successful canonical transaction receipts with
both providers at a common anchor. It never requests `eth_getLogs`. Confirmed
association coverage, maker/taker identity, signed limits, collateral transfers,
receipt membership, 128 confirmations and a final closure/anchor recheck are
required. Zero or pending/failed fills cannot produce this positive-fill proof.

`allocate_cutover_cash` uses these proofs to exclude already-included cash from
new reservations and retains the full signed BUY principal plus a supplied fee
ceiling for unresolved orders. Fee ceilings are rounded up; absent ceilings
withhold an available-cash estimate. Exact signed-envelope aliases share one
liability owner; unsettled SELL proceeds grant no credit. Reconciliation apply accepts verified settlement proofs; allocation output
and externally supplied fee ceilings require verification before adoption.

Regression coverage includes both BUY routes and FAK fallback with a collateral
reader that fails on any balance/allowance call. They submit successfully using
the existing local ledger path. These regressions verify admission without balance/allowance network calls.
Atomic initialization, replay protection and startup/background integration are
implemented by migration 0034 and the existing funding authority.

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
Full-history scanning and redemption/lot cleanup are removed from the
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
an isolated ledger, and review before rollout. Compare same-strategy first-execution samples before/after: balance
request count and duration, local reservation cost, total excluding tick_wait,
and tick_wait separately. Do not count skipped orders as latency wins or add
queue twice. Acceptance is removal of the roughly 220 ms balance stage without
new hot-path network waits; actual total and queue benefits are measured later.

Apply a baseline through the transactional operator tool after its verification
checks pass. Position correction uses a separate accounting workflow.

## FUND-10 venue cash alternative

[`@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` · FUND-10: CLOB cash snapshots off the BUY hot path](VENUE_CASH_CACHE_IMPLEMENTATION.md#fund-10-clob-cash-snapshots-off-the-buy-hot-path) and
[`@docs/adr/0003-venue-cash-authority-for-latency.md` · ADR 0003: Venue-authoritative cash snapshots for BUY latency](adr/0003-venue-cash-authority-for-latency.md#adr-0003-venue-authoritative-cash-snapshots-for-buy-latency) define the opt-in
venue-authoritative alternative. It removes synchronous BUY collateral reads
without requiring RPC history proofs. An account cannot enable it while enrolled
in shared funding; there is no automatic conversion. Additive migrations
0036–0038 install configuration, receipt watermarks and confirmation progress,
but leave the mode disabled by default.

## 买入滑点上限与价格步长

BUY 的价格上限为 leader 成交价加上 `max(price_tolerance_abs, leader_price × price_tolerance_bps / 10000)`。
固定 2 美分上限对应 `price_tolerance_abs="0.02"`、`price_tolerance_bps=0`。

严格上限修复（已进入 main，8.220.180.39 已随 FUND-12 部署）：买入限价向下对齐价格步长，不能向上跨过上述上限。
若价格下界与可用的限价冲突，则拒绝该意图；不通过抬高价格满足下界。
首次 FAK、直接挂单和 FAK 后的 GTD 都受该买入上限约束。配置变更适用于新规划的意图，
已有意图沿用持久化的策略与订单；本次修复不修改 SELL 定价、数量规则或订单恢复流程。

验证：3 项回归先复现价格越界与最低价格冲突，再通过修复；完整 978 项 Rust 测试、
严格 Clippy 通过。覆盖带尾数的 leader 价格、1／2 美分配置、比例滑点、FAK／GTD／直接挂单、
资金预留与重启恢复。没有新增网络调用、数据库迁移或 SDK 变更。
## 零成交回执与预算读取的停机核对（FUND-12）

2026-11-03 11:45 CST，只读核对 8.220.180.39 的 `8e1543a`／schema 41。
服务在 05:46:07 CST 以状态码 21 停止，paused=1，未关闭对账事项为 0，
暂停原因是 `persistent budget state is malformed`。不是累计限额耗尽。

04:35:25 CST，固定金额 Leader 发出一笔 5 USDC 预算 FAK。HTTP 200，SDK 调用约 1646ms，
没有 SDK 成交补查。持久化回执为 requested=5、accepted=5、filled=0、remaining=0；
意图被终结为 completed，没有记入持仓，也没有 GTD 后备尝试。
本地零成交回执不等于已独立证明交易所无成交；本轮 Data API 交叉查询失败，实际成交仍需核实。

`finalize_receipt_with_conn` 将该笔 `persistent_budget_reservations.amount_usdc` 改为 0，
状态仍为 `reserved`；`rolling_reserved_total` 则拒绝 `amount <= 0`。
05:46:07 CST，另一市场的第二个意图已准备 FAK，但尚未写入提交标记，
预算读取遇到这条零金额记录便熔断，第二笔没有跨过提交边界。
当前资金读取与回执记账对合法零支出的处理不一致，修复前需补故障重放回归。

同一次核对还发现首单 Leader 价格为 0.815726036948246，绝对容差 0.02，
理论最高限价 0.835726036948246，实际 FAK 限价却被上取整为 0.84；
价差约 2.4274 美分，超过配置的 2 美分。这里比较的是提交限价，不是实际成交滑点。

03:37–05:46 CST 的窗口内，固定金额 Leader 共 10 个信号：8 个同市场同方向信号被拦截，
1 个实际提交、1 个仅准备未提交。比例 Leader 只有 9 条超龄回填信号，全部拒绝，没有新有效
下单样本；两者都没有 GTD 实盘样本。未发现同一事件重复意图或同一意图重复提交。
配置文件与数据库中的固定 5 USDC、10% 比例／5 USDC 上限、期限和预算均一致。

本轮没有修改生产配置、账本或服务，也没有恢复交易。匿名核对记录：
`/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/post-start-audit-20261103/summary.json`。

### FUND-12 修复行为

账户汇总、账户提交准入和 Leader 提交准入统一接受非负的实际预算金额。
零成交留下的 `reserved=0` 审计记录计入零支出；不删除历史记录，不改变滚动窗口，
负数和无法解析的金额仍拒绝。回归覆盖真实回执终结、事务故障回滚、重新打开数据库后的重放，
以及同一 Leader 下一笔提交。此修复不需要迁移或修改历史零金额行。

FAK 成功响应还须为 `matched` 且 maker／taker 金额均为正，才直接生成成交回执。
延迟撮合、未知状态或空金额转入已有的不确定提交查单流程，保留原签名订单和资金预留；
明确的 FAK 无匹配拒绝仍沿用 GTD 后备流程。正常成功提交不增加网络调用，
这类不确定响应会执行原有认证成交补查。依据见 [Polymarket 下单状态](https://docs.polymarket.com/trading/place-orders)。

BUY 容差上限按 tick 向下取整；若策略最小价格高于该上限则拒绝本次意图，
FAK 与其 GTD 后备使用同一原始价格上限。例如上述 0.835726036948246 上限在 0.01 tick 下为 0.83。
复用 `codex/fix-strict-price-tolerance` 工作区的相关修复与回归，原工作区未改动。

`persistent_control dump-trades` 支持已提交的 FAK／GTD，包括已终结尝试，仍只读打开数据库。
输出仅含匹配数量、状态、时间与成交量，不输出真实订单或代币标识。
FAK 可通过 `POLYCOPY_GTD_CHAIN_RPCS` 指定两个独立 RPC，检查提交后 30 分钟内的精确哈希缺席、
非空对照日志与区块终局性；这项诊断不修改账本，也不执行恢复。

2026-11-03 12:35 CST，修复提交 `f5c14f8` 已部署至 8.220.180.39 并恢复跟单。
首单认证历史无精确匹配，双 RPC 的提交后 30 分钟精确哈希缺席检查通过；原零支出行保留。
过期未提交意图已由持锁运维工具关闭，配置及原旧账本不变。部署与验证见
`@docs/releases/2026-11.md` — “8.220.180.39 FUND-12 故障修复与恢复 — 2026-11-03 12:35 CST”。

合并审查补充：FAK 只读诊断的扫描终点按整秒向上取整，覆盖完整毫秒边界；
精确查单出现非零撮合量或订单身份冲突时，拒绝输出缺席检查通过。新增离线回归覆盖这两项判断。

2026-11-03，[PR #41](https://github.com/karabobo/polycopy-engine/pull/41) 经两轮独立双人审查合并 main，
提交 `13c9258`。修复了首轮指出的扫描端点毫秒截断及精确查单冲突问题；
完整 991 项本地测试、严格 Clippy 和 [PR CI 三组检查](https://github.com/karabobo/polycopy-engine/actions/runs/41581585068) 通过。
完整诊断 CLI 的模拟网络及数据库不变端到端测试为非阻断后续，新增判断已有离线回归。
诊断补充已随 main `8bee7c7` 于 2026-11-03 13:20 CST 本地构建部署到 8.220.180.39；
配置及账本历史不变，缓存预热后恢复原运行状态。详见
`@docs/releases/2026-11.md` — “8.220.180.39 main 本地构建部署 — 2026-11-03 13:20 CST”。


## FAK 延迟受理恢复（EXEC-05）

成功提交返回 `DELAYED`，且订单 ID 与持久化签名订单哈希一致时，尝试记为
`accepted`，保留预留，进入只读查单队列。它不触发 FAK 重提、GTD 回退或立即
账户熔断；其他符合资金及市场约束的意图可以继续。真正的传输失败仍走不确定提交恢复。

查单使用原订单身份；网络读取在执行锁外，应用结果时重新核验当前尝试及意图状态。
精确订单已终态、关联成交集合与累计数量一致且所有成员为 `CONFIRMED` 时，
原子记账并释放预留。明确撤销、累计零成交且无关联成交证据可记零成交。
查单失败后的恢复见下节；普通成功 FAK 的下单关键路径不增加网络调用。

旧版已标为 `uncertain` 的订单仍走现有对账工具，不根据错误文本转换为已受理或重新提交。

## 延迟 FAK 证据闭环（EXEC-07）

精确查单和完整认证历史并行读取；精确查单最多等待 2 秒，404、错误或超时不再跳过历史。
有订单响应时继续使用上述终态校验，不能用链上缺席覆盖活动订单或矛盾信息。
无订单响应时，提交满 30 分钟后使用 `POLYCOPY_GTD_CHAIN_RPCS` 配置的至少两个独立
HTTPS Polygon RPC，沿用精确哈希、双方区块及日志一致性、128 次确认的证据规则：

- 认证历史存在成交：所有相关记录必须已确认，且 BUY 的累计数量、金额与链上证据完全一致。
  缺少终态订单的 SELL 正成交仍需现有对账流程，不能套用 BUY 链上解码。
- 认证历史没有相关成交：提交后 30 分钟的完整缺席扫描通过，才具备零成交证据。
- 两条路径均继续检查该窗口之后至各 RPC 当前链头的精确哈希日志和未过滤控制日志。
  任何后续成交（包括未最终确认的成交）或读取失败都阻止自动结算。30 分钟不是交易所最迟结算保证。

等待期限从持久化 `submission_started_at` 起计算为 45 分钟，给证据窗口之后的区块确认
留出时间，不因重启或重试延长。前 30 分钟每轮最多 5 秒；成熟扫描每轮最多 120 秒，
同一尝试至少间隔 60 秒。冷却中的 FAK 在轮询派发前排除，同时不进入下单队列，
避免占用其他 GTD 的轮询名额。扫描仍使用现有有界轮询工作池。

完整历史失败、成交未确认、数量/金额矛盾、RPC 未配置或证据不完整时继续保留预留。
期限届满仍未完成结算则打开对账事项；提交时间缺失、损坏或晚于当前时间也进入对账。
EXEC-07 已部署路径中，零成交确认后终结意图。EXEC-09 D 的本地实现改为：BUY 在原决策期限内确认零成交时，以同一意图续接 GTD；期限已过则原子释放并结案，不补下过期信号。资金转移、重放与迁移见 `@docs/EXECUTION_FEEDBACK.md` — “D：零成交续接与市场名额等待”。

部署时需在引擎环境配置 `POLYCOPY_GTD_CHAIN_RPCS`（逗号分隔，节点须来自独立服务）；
不配置时仍可凭精确订单终态结算，但不能自动完成缺订单的链上证据恢复。
本改动不迁移数据库、不改 SDK、Leader 策略、市场去重或资金模式。
离线回归覆盖查单失败/超时、历史失败、确认数不足、双 RPC 失败、窗口后成交、
冷却公平性、零成交释放及重复应用。已随 `19d5b83` 部署至 8.220.180.39，保留原熔断停机；生产记录见 `@RELEASES.md` — “Production releases”。
