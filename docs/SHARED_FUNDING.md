# Shared funding module

This is an opt-in module under implementation, not a deployment or account
activation. Existing accounts have no shared-funding row and retain venue-based
collateral admission. Migrations 0027 and 0028 are additive; applying them alone
neither enrolls an account nor selects a new strategy.

Migration 0029 adds `copy_intents.execution_price_usdc`. The maker-only GTD path
persists its executed price there instead of overwriting `planned_price`:
`planned_price` is the sizing decision and is read back as the retry price
ceiling, so overwriting it made a post-only crossing retry price only at or
below the previous maker price. The executed notional continues to live in
`execution_notional_usdc`; both are audit columns written in the pre-sign
transaction, before the envelope exists.

## Scope

The module provides account-wide cash reservations, idempotent receipt debits,
evidence-bound baseline replacement, and fail-closed recovery. Both versioned
strategies use these same transactions. The operator enrollment/rebase/health
commands are still separate work; the only lifecycle wired so far is lease
renewal. `copy_persistent` starts it only when `POLYCOPY_FUNDING_RPC_URLS`
(two or more comma-separated HTTPS endpoints) is set; the interval defaults to
10 s and is clamped to 1-20 s, well inside the 30 s lease. Renewal proves
health with both providers and the authenticated venue snapshot, then only
extends freshness: it never raises the baseline or reopens a gate that is not
`ready`. Without that configuration, or before enrollment, the loop is inert.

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

Omitting the version preserves legacy per-leader BUY maker-only behavior and
SELL FAK. Changing account configuration does not change existing snapshots.
Final GTD price, notional, tick and expiry are persisted before signing. Lane
assignment and durable scheduling are unchanged. New order forms, particularly
post-only SELL, still require owner-approved venue canary evidence before use.
