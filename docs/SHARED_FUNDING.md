# Shared funding module

This is an opt-in module under implementation, not a deployment or account
activation. Existing accounts have no shared-funding row and retain venue-based
collateral admission. Migrations 0027-0031 are additive; applying them alone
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
netting, unsupported signed payloads or scans exceeding 20,000 blocks. It does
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

## Proposed complete-history bootstrap and segmented reconciliation

**Design only (FUND-05); not implemented, migrated, or authorized for production
execution.** The diagnostics fixes do not remove the activation blocker.
The current complete cash scan is capped at 20,000 blocks, and an individual
zero-fill scan at 5,001 blocks. First enrollment includes every unretired
finalized attempt, including legacy attempts without shared-funding receipts.
An old baseline can also outlive these bounds before a later restart. Raising
the caps, choosing a recent start that skips orders, importing a venue balance,
or deleting old obligations is not the proposed solution.

### Authority and evidence boundaries

Use two phases: a resumable evidence collection followed by one verified
baseline commit. A completed segment is **not** a funding epoch. It cannot
retire a hold/receipt, credit a SELL, reduce a debit, clear maintenance/fuses,
modify virtual lots, or renew/open admission. Until the whole proof completes,
the previous baseline and all unresolved obligations stay authoritative.

Keep existing identity and signed-envelope checks, two independent RPCs,
hash-pinned state and invalid-hash controls, canonical block agreement,
confirmed receipts/fees/Transfers, zero-fill settlement maturity and finality,
venue audits and exact quantities. Unsupported historical payloads or missing
receipts are explicit blockers requiring evidence or a reviewed decoder; they
are never treated as zero or silently filtered out.

### Complete inventory and first boundary

Capture the account binding, epoch/revision, all unretired attempts and receipts,
current and canceled holds, and tracked lots. Freeze an inventory digest that
includes signed envelopes, submission times, accounted quantities and retirement
state. Pending, submitting, uncertain or accepted work must finish or follow the
existing query-first/operator recovery rules before the final capture. An open
case or independent fuse still blocks application.

For first enrollment, choose and verify an opening block strictly before the
earliest uncovered order's possible settlement. Pin the opening collateral
balance at that block; a nonzero historical opening balance is acceptable only
with the existing hash-pinned balance evidence. It is not an assumption that
historical cash was zero. Every uncovered order must fit inside the inventory's
complete lifetime coverage. For later epochs, start at the last verified anchor.
A late fact belonging to an older epoch invalidates reuse from the affected
boundary; preserve global settlement identity checks when rebuilding history.

### Bounded, contiguous collection

Partition cash history into adjacent intervals `(B0, B1]`, `(B1, B2]`, and so
on, each within the existing 20,000-block bound. Retain the smaller RPC log
request batches. Each segment must prove both boundary balances and all holder
Transfers, with `opening balance + exact net transfers = closing balance`,
using agreeing providers and canonical block hashes. A gap, overlapping event
with conflicting contents, incomplete page, removed log, provider disagreement
or unverified receipt rejects that segment. Boundary overlap used for checking
must not double-count any `(chain, transaction, log index)`.

Maintain a separate accumulator for each order's signed identity, exact shares,
principal and fee. Orders may settle across segment boundaries; no per-order
proof is complete until its full required lifetime and every fragment are
covered. Validate receipt cash against actual holder Transfers, including
multi-order transactions. Global settlement identities prevent one event from
being assigned to two obligations or counted again across epochs.

Zero-fill evidence has its own exact-order interval: establish the first block
that could contain a submission-time fill and the mature endpoint (including
the existing FAK/GTD settlement margin and confirmation depth). Do not start
all absence scans at an arbitrarily old account epoch. If that exact interval
itself exceeds 5,001 blocks, collect contiguous bounded absence segments, then
verify the **union** covers the complete lifetime. Every requested exchange is
scanned over every segment. Nonempty exchange control streams must hold over
the complete proof, with existing negative controls retained; a target event
anywhere forbids zero-fill. An empty subrange alone proves nothing. This needs
a typed aggregate verifier; concatenating independently accepted partial proofs
must never manufacture a complete absence proof. Cash-flow vetoes continue
through the final cash anchor, including beyond the absence endpoint.

### Restartable progress without financial authority

A future additive schema may persist an audit manifest and segment checkpoints:
account/inventory digest, protocol version, exact bounds and hashes, provider
agreement, evidence digest and per-order coverage. Write progress idempotently;
a crash resumes the first incomplete segment. These tables are audit progress,
not funding authority, and must not be accepted by the existing apply function
as a complete proof.

On resume, validate the manifest, ledger inventory and canonical continuity.
Recheck referenced anchors with both providers; a changed anchor invalidates
that segment and its descendants. Corrupt or unverifiable evidence is recollected.
A cache is reusable only for the same immutable obligations and proven blocks.
An append-only new tail requires a new full inventory and coverage check; a
changed old obligation invalidates its affected proof. Never label a saved JSON
manifest as verified merely because an earlier process wrote it.

### Final cutover and sustained operation

Historical collection may prepare evidence without changing live authority.
For adoption, close admission using existing maintenance controls, drain work,
verify no external open orders, and exclude manual transactions during the final
proof/cutover. Offline apply still takes the engine lock. Re-capture all current
obligations and extend the proof through a **fresh** agreed finalized cash
anchor; an old collection target cannot become today's balance. Recheck venue
identity, strict holdings, balance/allowance, complete Transfers and current
chain state as required by the existing verifier. Finish the final evidence
checks within current freshness bounds; re-prove on timeout rather than extending
the permitted age. A complete aggregate is constructed by the verifier, not by
an operator-provided flag or balance.

In one final transaction, recheck epoch/revision, inventory, independent safety
gates and proof freshness, then install the baseline and retire exactly the
covered old obligations together. Failure leaves all financial state unchanged.
Startup still invalidates the offline process session and requires the engine's
own verified startup activation. Reusable historical evidence can reduce repeated
collection, but does not replace fresh tail evidence or process authorization.

Subsequent reconciliation uses the same segmented mechanism, so time since the
previous epoch is not a permanent recovery barrier. Define an explicit drain/
rebase cadence before rollout: unreconciled cancel holds and uncredited SELL
proceeds can exhaust spendable capacity even with plenty of venue cash. Health
renewal remains freshness-only; automatic baseline updates during live trading
are outside this design. A short RPC outage still closes admission when the
lease expires; any automatic recovery policy would be a separate change.

Manual BUYs/transfers must be explained by complete cash evidence and the
existing venue/holdings checks, not attributed as copied fills. A manual SELL
or transfer that reduces actual holdings below tracked lots still blocks apply;
no automatic lot rewrite is proposed. The current second-exchange, fee/SELL
and provider verification boundaries must be checked against actual evidence
before activation, without inventing missing history.

### Required acceptance evidence before implementation is activated

Use synthetic fixtures for multiple cash/absence segments and orders spanning
boundaries; cover earliest submission in the first boundary block, duplicate
logs, gaps, truncated responses, reorgs, provider disagreements, changed old
receipts, delayed fills, fees/SELL cash, unsupported envelopes and manual flows.
Inject crashes before/after checkpoint writes and before the final transaction;
replay must neither retire partial history nor duplicate debits. A ledger change
during collection or lock wait must reject stale adoption. Demonstrate that
all intermediate progress leaves the old baseline, holds and gates unchanged.
Then validate a complete dry-run against the actual account's entire inventory
and configured providers, followed by a separately authorized limited activation.
This proposal does not authorize any such production write or canary.
