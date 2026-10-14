# Block-anchored collateral snapshot and spend coverage

**Status: design proposal. Nothing here is implemented, nothing is deployed, and
this document does not close the open P1.** The engine still never releases a
hold, `codex/concurrent-execution` is still not merged, and multi-lane execution
is still not enabled. This is the investigation the tenth review asked for: what
verifiable fact could stand in for the balance decrease that four review rounds
removed.

**Two known gaps in this draft, both material, stated up front rather than left
to the reader:**

- **A historical balance does not, by itself, license spending today.** Even
  with a perfect anchor between a snapshot and a settlement, collateral can
  leave the account after the snapshot block for reasons the ledger never
  recorded. §6.1 states the condition under which the formula is sound and what
  happens when it does not hold.
- **Block height is not chain identity.** Comparing `e ≤ B` proves two numbers
  are ordered, not that both facts came from one chain. §5.2 specifies the
  hash binding, ancestry proof and fork handling that are required, and §5.4
  what must happen when an already-released event loses its chain membership.
  Merely refusing the *next* snapshot is not sufficient.

---

## 1. The proposition that has to be proven

The engine admits an order against a balance figure. Before it may release a
hold recorded for spend *S*, it has to have proven:

> **S is already deducted from the very balance figure the engine is admitting
> against.**

Every previous scheme failed at the same step. A decrease equal to *S*'s amount
is equally consistent with the venue absorbing our fill and with an unrelated
transfer of the same size. Bounding the pool by the outstanding spend set,
accumulating it across partial reflections, and requiring an amount match were
all attempts to infer *whose* money a scalar moved. None of them established it,
because the information is not in the data.

So the evidence must carry its own **point of reference**. The proposal is to
make that point of reference the block number at which the collateral balance was
read, and to require every piece of spend evidence to be anchored to the same
block.

## 2. What the current API surface establishes — and what it does not

Verified by reading the vendored SDK and this repository's venue layer:

| Surface | Shape | What it does not give |
|---|---|---|
| `BalanceAllowanceResponse` (vendored SDK) | `balance: Decimal`, `allowance: Option<String>`, `allowances: HashMap<Address, String>` | no timestamp, no block number, no pending/unsettled component, no per-order breakdown |
| `OrderStatusType` (vendored SDK) | `Live`, `Matched`, `Canceled`, `Delayed`, `Unmatched`, `Unknown` | no settlement-vs-balance ordering |
| `AccountTradeStatus` (this repo) | `Matched`, `Mined`, `Confirmed`, `Retrying`, `Failed`, `Unknown` | no settlement-vs-balance ordering |

Two limits on what may be concluded from that table, both of which earlier
drafts of this work got wrong:

1. **The absence of an explicit anchor in the response struct is not proof that
   the server offers no consistency contract.** It may hold a balance
   consistent with some internal ordering that is simply not exposed in the
   schema. Settling this requires the venue's official documentation or
   implementation evidence, neither of which has been consulted. Until then the
   only defensible statement is the narrow one: *the returned structure does not
   carry an anchor we can rely on.*
2. **`Matched` and `Confirmed` cannot be ordered against a balance update by
   name.** Nothing in the vocabulary states when the venue's collateral figure
   is updated relative to a fill. Their relationship to the balance clock is an
   open question, not something to be derived from naming.

## 3. The account identity — partly existing, partly unverified

An earlier draft of this document claimed the repository has no funder or
proxy-wallet concept. **That was wrong, and the code says so.** `AGENTS.md`
requires no real identifiers in what we write, so this refers to code rather
than to any configured value.

What already exists in `src/venue/intl_clob_exec.rs`:

- `FUNDER_ENV` (`POLYCOPY_CLOB_FUNDER`) is a documented runtime input.
- `IntlClobCopyAdapter` carries `funder: Option<Address>` alongside
  `signer: PrivateKeySigner` and `signature_type: SignatureType`.
- The pairing is validated at construction: EOA mode must **not** carry a
  funder (`UnexpectedFunder`), and the non-EOA modes must carry one
  (`MissingFunder`). The SDK's `SignatureType` distinguishes `Eoa`, `Proxy`,
  `GnosisSafe` and `Poly1271`.
- The funder is passed into the SDK client builder, so it is the address the
  venue is actually instructed to use.

So the concept does not need introducing. What is genuinely unverified is
narrower and sharper:

1. Is the configured funder the actual holder of the collateral asset — that
   is, is `balanceOf(funder)` the account's tradeable collateral? A signature
   address, a funder and a balance-account identity are three things that the
   code keeps distinct and does not assert to be equal.
2. Does the identity used by the **read** path match the identity used to
   **submit**? The adapter logs them together on one path, but a balance read
   that authenticates as the signer while orders are submitted for the funder
   would make every number in this document describe the wrong account.
3. Which address does the allowance name? The allowance is granted to a
   *spender*, which is the exchange, not the holder. The two must not be
   conflated when auditing who can move funds (§6.1).
4. Does the neg-risk exchange hold collateral differently from the standard
   exchange, and does either appear in the `EXCHANGES` set used by
   `venue/gtd_chain_evidence.rs`?

Still absent and required: no collateral token contract address appears
anywhere in `src/`. `AssetType::Collateral` is the CLOB's symbolic asset type,
not an address. And `Rpc` in `venue/gtd_chain_evidence.rs` supports
`eth_blockNumber`, `eth_getLogs` and `first_block_at(timestamp)` but has **no
`eth_call`**, so no block-pinned ERC-20 read exists yet.

## 4. The evidence contract

A snapshot is a persisted, versioned record. One per account per advance.

**Identity — configured, recorded, never assumed**

- account id
- collateral token contract address
- holder address (whose balance was read) and how it was derived — funder,
  signer, or otherwise (§3)
- allowance spender(s) and the allowance values, with the owner of each
- the identity the read path authenticated as, recorded so a mismatch with the
  submit path is detectable rather than silent

**Position**

- `block_number` — the block the balance was read at
- `block_hash` — that block's hash; the position is meaningless without it (§5.2)
- `onchain_balance` — `balanceOf(holder)` in the state at that exact block
- `venue_balance_reported` — the venue's figure read near the same moment,
  recorded **for comparison and diagnostics only**
- `chain_valid` — sticky flag, cleared when evidence loses chain membership
  (§5.4). While cleared, BUY admission is refused outright.
- `precondition_kind` and `precondition_checked_at` — which of §6.1's options
  this snapshot was admitted under, and when it was last verified. A snapshot
  whose precondition has not been checked within its stated interval cannot
  authorize a release.

**Provenance**

- when the read was issued and returned
- the local read sequence, so an out-of-order read can be refused
- the canonical block fetch that pinned `block_hash`

**Coverage evidence, per recorded attempt**

- the order-attempt identity the evidence is matched against
- the settlement event's transaction hash and log index
- the block number **and block hash** the event was included in
- the verified ancestry path from that block to the snapshot block (§5.2), or a
  reference to a cached, previously verified one
- `proven_usdc` accumulated for that attempt so far — an amount, not a flag
  (§6.2)

The venue trade history remains part of coverage — it is what establishes that
the event belongs to *this* attempt rather than to some other order id — but it
is no longer sufficient on its own. Coverage of an amount requires all of:

1. the venue's authenticated trade history names this attempt's order id;
2. that order's settlement event exists on chain in a block that is a
   **verified ancestor** of the snapshot block (§5.2), not merely lower in
   height; and
3. the event's own reported amount, accumulated per attempt, is what raises
   `proven_usdc`.

Failing any one of them leaves the remainder held.

## 5. Anchoring both to the same block

### 5.1 The coverage rule

> **Read the balance at `B = head − CONFIRMATION_DEPTH`. A spend is covered by
> `B` when its settlement event is included in a block that is a verified
> ancestor of `B`.**

The intent of `head − CONFIRMATION_DEPTH` is that an event at least that far
behind is not expected to be reorganised out, so the deduction can be treated as
real. Two things must be said about that carefully, because an earlier draft of
this document got the first one wrong:

- **A confirmation depth is a policy, not a proof.** The repository's existing
  `FINALITY` constant in `venue/gtd_chain_evidence.rs` is the confirmation depth
  this codebase already uses. It does not establish that a reorg beyond that
  depth is impossible, and this document must not claim it does. What the
  constant buys is a bounded window: the deeper the confirmation, the less likely
  a reorg, and the more expensive the ancestry walk in §5.2. Whether the chosen
  depth is defensible for the chain in use has to be checked against that chain's
  documented finality behaviour. Until that is done, the honest statement is
  "not expected to reorg", not "cannot reorg".
- **Depth alone does not make the deduction provably inside the balance.** The
  two facts must also come from one chain. That is §5.2.

### 5.2 Chain identity

Block height is not chain identity. `e ≤ B` compares two numbers; it does not
prove the event and the balance describe the same chain. Four mechanisms are
required, and each is a distinct obligation:

1. **The balance read is bound to `B`'s hash, not merely its number.** The
   snapshot stores `block_number` **and** `block_hash`. A read that reports
   `block_number = B` with a different hash is a different chain and must be
   refused. Practically this means fetching the canonical block for `B` and
   pinning its hash alongside the `eth_call` that reads the balance, so the two
   cannot come from different views.
2. **Ancestry is verified, not inferred from height.** Each settlement event
   carries its own `blockHash` from `eth_getLogs`. Before that event is allowed
   to release anything, the engine must establish that the event's block is an
   ancestor of `B` — by walking `parentHash` links from the event's block up to
   `B`, or by an equivalent verified path. A height comparison alone is not
   sufficient and must not be used as a shortcut.
3. **Same height, different hash is a fork, not an update.** If a snapshot at
   `B` arrives with a hash that differs from the stored hash for `B`, the chain
   moved underneath the engine. Admission is refused outright; it is not
   treated as a stale read to be dropped.
4. **An RPC that cannot serve the pinned block or its ancestry fails closed.**
   Error, timeout or an inconsistent answer yields no coverage. It is never an
   empty result and never a "no fills found".

The ancestry walk has a real cost — up to `CONFIRMATION_DEPTH` header fetches per
verified event unless the engine keeps an incremental chain store. That cost is a
design input to be sized, not an afterthought.

### 5.3 What `B` buys

If the event is a verified ancestor of `B`, the balance read at `B` reflects all
state through `B`, so the deduction is inside the figure being admitted against —
subject entirely to §6.1. Nothing after `B` is assumed. A spend whose event lands
after `B` is not covered, and its hold stands, because the money is not yet
inside the figure.

The cost is explicit: **the funds snapshot lags the chain head by the
confirmation depth**, so admission is decided against a finality-old figure. That
is a bounded-staleness trade-off, not the current unbounded hold, and whether it
is acceptable is the owner's call (§9).

`venue/gtd_chain_evidence.rs` already supplies the exchange addresses, the depth
constant and query/validation helpers worth reusing. Its maker-fill proof is
**not** a funds snapshot: it proves a fill occurred for an order hash, which
establishes identity but says nothing about the balance clock.

### 5.4 Losing chain membership after a release

This is the case that decides whether the model is safe or merely cautious.

Suppose a spend was released because its event was a verified ancestor of `B`.
Later the engine observes that the event's block is not on the chain that `B`
itself belongs to — a deep reorg, or the RPC having served views from two
different forks. The release was wrong, and collateral the venue never took has
already been treated as spent.

**Refusing the next snapshot advance is not a remedy.** By then the wrong release
has already fed admissions. The required behaviour:

- A durable `chain_valid` flag on the snapshot is cleared. Once cleared, it
  stays cleared until a full re-verification completes.
- While it is cleared, **no BUY admission is possible.** Not "admission is
  conservative" — admission is refused outright, because the ledger's own
  arithmetic can no longer be trusted.
- Every release derived from the suspect evidence is re-derived from scratch.
  The rebuild is not incremental; a release is undone by rebuilding the
  coverage set, not by appending a correction.
- Any order admitted while the suspect evidence was in force is surfaced to the
  operator for review, since the venue may have accepted orders the engine could
  no longer fund.

The engine must therefore be able to detect this, not merely avoid triggering it.
Detection comes from §5.2's checks running on every advance, including checks
against evidence already used.

## 6. Computation rules

### 6.1 The formula, and the condition it is sound under

```text
available(B) = onchain_balance(B)
             - Σ { recorded spends not covered by B }
             - Σ { effective reservations held by in-flight BUY intents }
```

Every term is non-negative-subtracting; the result is floored at zero. But this
formula has a hole, and stating it is the point of this section.

**The hole.** Nothing in those terms accounts for collateral that left the
account *after* block B for a reason the ledger never recorded. Balance 100 at B;
afterwards an external party withdraws 80; the engine records no new spend.
`onchain_balance(B)` is still 100, no spend is uncovered, no reservation is
held, so the formula reports 100 available while the account holds 20. The
engine would then admit orders against 80 USDC that is gone.

Matrix row 1 in §9 previously answered this with "the hold stands". That was
wrong: an external withdrawal has no local hold to keep. There is nothing to
hold.

**The venue's rejection does not fill the gap either.** The venue may refuse an
order it cannot fund, which helps in practice. But that is a mitigation at the
venue's own tempo and on the venue's own accounting, and leaning on it requires
exactly the two things §2 says are unproven — that it is timely, and that it is
consistent with the same collateral the chain figure describes. It may be added
as defence in depth once proven; it may not be assumed, and it may not stand in
for the proof.

**The model is therefore sound only under an explicit precondition, which has two
acceptable forms. The design must pick one and check it, every snapshot.**

*Option A — enumerable outflows.* Enumerate the holder's collateral-token
`Transfer` events over `(B, head]` and subtract every net outflow not already
accounted for by a recorded spend, adding net inflows. This closes the hole by
construction and does not depend on any assumption about who else can move the
funds. It costs a bounded log scan per snapshot, and the scan itself must be
anchored and verified per §5.2.

*Option B — verified account control.* Prove, at snapshot time and on chain, that
no third party can move the holder's collateral: the allowance audit shows zero
allowance to any spender outside the exchanges this engine submits through, and
custody of the signing key is a single process. Under that premise every
post-`B` outflow is either this engine's own settlement — already recorded as a
spend, or covered by the reservation of an in-flight submission — or does not
happen. The allowance half is verifiable with the block-pinned `eth_call` §3
already requires; the custody half is a configuration and process fact, and must
be stated as such rather than presented as a code guarantee.

Option A is the stronger default and the one this proposal recommends; Option B
is cheaper and, if it were ever adopted, is only defensible with Option A as a
fallback for the case the audit cannot settle. **Whichever is chosen, an
unverifiable or unverified precondition means the model does not apply and no
release is permitted** — the engine falls back to holding, which is today's
behaviour and is safe.

A mixed posture — assume control, and treat a venue refusal as confirmation —
is explicitly rejected. It is the original defect with a network hop in it.

### 6.2 Spend coverage is an amount, not a flag

Partial fills and fees are listed in §9, but a boolean "covered" would silently
release the whole recorded spend the moment any settlement event for that attempt
was found. Coverage is therefore accumulated per attempt:

- Each attempt records `proven_usdc`: the collateral amount the engine has proven
  deducted on chain, summed over verified settlement events belonging to that
  attempt's order id, at the amount the event itself reports.
- The held remainder for that spend is
  `amount_usdc − proven_usdc − retired_usdc`, floored at zero.
- `retired_usdc` is raised only as `proven_usdc` advances, monotonically, so
  replay is idempotent.
- A spend is fully released only when the remainder reaches zero. A partial fill
  whose venue still holds the rest releases only what is proven.
- Taker fees count toward `amount_usdc` (they are already booked into it at
  realised size) and must be included in what the engine proves was deducted. If
  the on-chain event does not carry the fee explicitly, the fee portion is not
  proven and stays held rather than being assumed away.

This is what makes "we found a settlement event" insufficient on its own.

### 6.3 The venue's reported balance

The venue's reported balance is an **execution constraint, not a funding
source**. It may refuse an order the venue would not accept. It may never
release a hold. The two numbers come from different clocks and possibly
different accounting bases; using one to release the other's hold is the error
this document is written against.

## 7. Snapshot versioning

Release must be bound to the snapshot version, or the proposal reintroduces the
original bug with a different input.

- **Advance only, by hash as well as number.** A snapshot at a block already
  stored with a *different* hash is a fork, not a stale read: refuse admission
  (§5.2), do not drop it silently.
- **Equal block is a re-read**, and may only fill in fields that were
  unavailable before.
- **Atomic.** Advancing the snapshot, recomputing which spends it covers,
  updating reservations and computing available all happen in one write
  transaction — the same requirement the ninth review applied to the
  venue-snapshot path, carried over unchanged.
- **Coverage is recomputed from persisted evidence**, never from elapsed time. A
  spend does not become covered because a wall clock advanced.
- **A covered spend stays covered** as later snapshots advance — but a later
  snapshot that is *older* may not become the admission basis. Rejecting
  regression is what prevents a stale-but-higher balance from re-entering.
- **`chain_valid` is sticky false** until a full re-verification, per §5.4.

## 8. Conditions explicitly rejected as retirement proof

Each of these was tried or proposed, and each fails for the same reason.

- **Two sources reporting equal numbers.** On-chain 100 at block B, an external
  transfer out and back in, and the venue also reports 100. Equality is
  consistent with both having observed different moments. It proves nothing
  about time consistency and **must not be written as a retirement condition**.
- **A confirmation depth presented as a finality guarantee.** `FINALITY` in this
  repository is a depth the code already uses. It bounds how far back the
  snapshot is taken and how long the ancestry walk may be; it does not prove a
  reorg beyond it is impossible (§5.1).
- **A height comparison presented as ancestry.** `e ≤ B` is necessary and not
  sufficient; the event's block must be a *verified* ancestor of `B` (§5.2).
- **An amount threshold on a balance decrease.** Rejected in the ninth review;
  reintroducing it would restore the over-release the tenth review closed.
- **A time threshold or TTL.** Rejected in every round; elapsed time cannot
  distinguish "the venue caught up" from "the venue is lagging".
- **Ordering `Matched`/`Confirmed` against the balance update by name.** Not
  derivable from the vocabulary; see §2.
- **A matching trade row on its own.** It proves the venue named the order. It
  says nothing about the balance clock. This is what the corrected
  `retire_spend_with_evidence` comment now says.
- **A venue refusal treated as proof of solvency.** It may only ever refuse. It
  becomes admissible as a second line of defence once its timeliness and its
  consistency with the same collateral are proven (§6.1).
- **Assuming single-actor account control without checking it.** The premise is
  legitimate; leaving it unchecked is not (§6.1 Option B).

## 9. Failure-scenario test matrix

Every row is a scenario the model must have a defined, tested answer for before
the evidence contract is considered settled. "Held" means the spend's hold
stands; "refused" means admission is impossible, not merely reduced.

| # | Scenario | Expected behaviour | What would be wrong |
|---|---|---|---|
| 1 | External withdrawal after block B, no local spend | Outflow enumerated (§6.1 Option A) and deducted, or admission refused because the account-control precondition is unverified | Reporting the snapshot figure as available — there is no local hold to keep, so "held" is not an answer |
| 2 | External deposit after block B | Inflow netted in; never creates a hold | Treating a rise as absorption of anything |
| 3 | New spend recorded during the confirmation wait | Held; its event is after `B` | Covering it because the clock moved on |
| 4 | Taker fee not present in the on-chain event | The fee portion stays held; it is not assumed deducted | Understating `proven_usdc` by the fee |
| 5 | Partial fill, remaining order live | `proven_usdc` covers only the filled portion; the remainder stays held | Retiring the whole `amount_usdc` because one event was found |
| 6 | Settlement event reorged out below the confirmation depth | Never covered | Treating an unconfirmed event as final |
| 7 | Event at height `e ≤ B` but on a different chain | Ancestry unproven → not covered; if already released, §5.4 applies | Accepting the height comparison as ancestry |
| 8 | Snapshot at `B` arrives with a different hash than stored | Refused as a fork | Dropping it as a stale read |
| 9 | **Event already released loses chain membership** | `chain_valid` cleared, **all BUY admission refused**, coverage rebuilt from scratch, affected admissions surfaced | Refusing only the next snapshot advance |
| 10 | `eth_call` / `eth_getLogs` error or timeout | No coverage; a Busy event; **never** a zero balance and never "no fills" | Any RPC error degrading to an empty result |
| 11 | Venue balance moves while the chain does not | Venue figure may refuse the order; it may not release a hold | Using the venue figure as a funding source |
| 12 | Funder in config is not the collateral holder | Read fails closed; no snapshot | Reading the signer, or the exchange, by assumption |
| 13 | Read path authenticates as a different identity than the submit path | Refused at startup or first read | Silently describing the wrong account |
| 14 | Allowance granted to a spender outside our exchange set | Precondition unverified → no release (§6.1 Option B) | Assuming sole control |
| 15 | Neg-risk exchange holds collateral differently | Snapshot refused until §3 is answered per exchange | Assuming the standard-exchange layout |
| 16 | Snapshot regresses to an older, higher block | Refused as an error | Falling back to the older figure |
| 17 | Two lanes advance the snapshot concurrently | One transaction serialises them; the loser re-reads | Admitting against a snapshot it did not write |
| 18 | Spend covered at `B`, later snapshot lower | Coverage retained; `available` falls accordingly | Re-covering the spend and inflating `available` |

Rows 1, 7, 8 and 9 are the ones this document previously got wrong or omitted.
Row 1 in particular is the difference between "holds collateral" and "reports a
number that can lead reality", and it is the reason §6.1 states a precondition
rather than a formula alone.

## 10. Open questions requiring owner or venue answers

1. The collateral token contract address (§3).
2. Whether the configured funder is the actual holder, and whether the read and
   submit paths use the same account identity (§3).
3. Whether the venue exposes any consistency contract its response schema does
   not reveal (§2.1).
4. Whether `balanceOf(holder)` equals the venue's tradeable collateral in every
   respect, including fees and any venue-side hold — this must be proven before
   the chain figure is used as a funding base at all.
5. **Which of §6.1 Option A or Option B is adopted, and by what the precondition
   is checked on every snapshot.**
6. Whether the chosen confirmation depth is defensible for the chain in use, and
   how the ancestry walk in §5.2 is made affordable.
7. Whether the two exchanges in `EXCHANGES` settle to the same holder (§3).
8. What recovery looks like after a `chain_valid` clear in production, given
   that admitted orders cannot be unwound (§5.4).

Until 1–5 are answered, no number produced by this model may be used to release
a hold. The engine keeps holding, which is the safe direction and the reason the
merge remains blocked.
