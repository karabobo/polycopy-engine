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
