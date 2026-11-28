# Block-anchored collateral snapshot and spend coverage

**Status: archived research, superseded for the concurrent release by the owner
decision of 2026-10-16.** The owner accepts the production venue balance and
admission-check trust premise. Execution no longer deducts completed fills as
permanent shadow spends, and this proposal is not a prerequisite for that
release. It remains a record of a stronger, unimplemented accounting model.
Its gates describe the proposal, not current runtime behavior or deployment
authorization.

**Four known gaps in this draft, all material, stated up front rather than left
to the reader:**

- **A historical balance does not, by itself, license spending today.** Even
  with a perfect anchor between a snapshot and a settlement, collateral can
  leave the account after the scan head for reasons no local hold corresponds
  to. `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.2 Three time regimes, kept apart” splits this into three time regimes and says plainly that without
  exclusive account control or an atomic constraint at the venue, this design
  can claim soundness **as of block `B`** and nothing stronger.
- **Block height is not chain identity.** Comparing `e ≤ B` proves two numbers
  are ordered, not that both facts came from one chain. “5.2 Chain identity” specifies the
  hash binding, the backwards ancestry walk and the fork handling that are
  required, and “5.4 Losing chain membership after a release” what must happen when an already-released event loses its
  chain membership. Merely refusing the *next* snapshot is not sufficient.
- **Neither candidate approach is a proven precondition.** “6.3 Candidate approaches, not proven preconditions” demotes both to
  candidates with stated, undischarged limitations. Option A is a scan, not a
  proof. Option B's allowance check cannot establish exclusive control at all.
- **Coverage arithmetic must be one definition, applied once.** “6.4 Coverage arithmetic, worked through one partial fill” works one
  partial fill through end to end: coverage is deducted once, `proven` is a
  cumulative set-sum rather than this round's additions, deduplication is by
  event identity rather than by monotonicity, and an anomalous event is refused
  before it reaches the arithmetic rather than capped inside it.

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
   schema. Official documentation and client source have now been consulted
   (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “11. Primary-source verification, 2026-10-15”); they do not establish a snapshot binding or atomic concurrent
   collateral-reservation contract. That is an unresolved guarantee, not proof
   that the backend lacks one. The response structure itself still carries no
   anchor we can rely on.
2. **`Matched` and `Confirmed` cannot be ordered against a balance update by
   name.** Nothing in the vocabulary states when the venue's collateral figure
   is updated relative to a fill. Their relationship to the balance clock is an
   open question, not something to be derived from naming.

## 3. The account identity — partly existing, partly unverified

An earlier draft of this document claimed the repository has no funder or
proxy-wallet concept. The implementation has both; this section examines
code rather than configured account values.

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
2. The read adapter is constructed from a clone of the authenticated submit
   client, so its credentials and signature mode match by construction. The
   getter supplies that signature mode to the server. L2 authentication names
   the signer; the signed order's maker is the funder when configured. These
   different roles are expected, not an identity mismatch by themselves.
   What still needs account-specific verification is the server's effective
   balance holder and its agreement with the intended maker/funder. Startup
   already checks the client's signer, funder and mode against the ledger.
3. Which address does the allowance name? The allowance is granted to a
   *spender*, which is the exchange, not the holder. The two must not be
   conflated when auditing who can move funds (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.1 The formula, and what it does not establish”).
4. Does the neg-risk exchange hold collateral differently from the standard
   exchange, and does either appear in the `EXCHANGES` set used by
   `venue/gtd_chain_evidence.rs`?

The vendored SDK already supplies the collateral contract through
`contract_config(chain_id, neg_risk).collateral`; it need not be invented.
Official V2 deployment and token evidence is recorded in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “11. Primary-source verification, 2026-10-15”. An address
shared by two network configurations still denotes different chain-specific
contract instances. `AssetType::Collateral` is a symbolic request type, not an
address. `Rpc` in `venue/gtd_chain_evidence.rs` supports
`eth_blockNumber`, `eth_getLogs` and `first_block_at(timestamp)` but has **no
`eth_call`**, so no block-pinned ERC-20 read exists yet.

## 4. The evidence contract

A snapshot is a persisted, versioned record. One per account per advance.

**Identity — configured, recorded, never assumed**

- account id
- collateral token contract address
- holder address (whose balance was read) and how it was derived — funder,
  signer, or otherwise (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “3. The account identity — partly existing, partly unverified”)
- allowance spender(s) and the allowance values, with the owner of each
- the identity the read path authenticated as, recorded so a mismatch with the
  submit path is detectable rather than silent

**Position**

- `block_number` — the block the balance was read at
- `block_hash` — that block's hash; the position is meaningless without it (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.2 Chain identity”)
- `onchain_balance` — `balanceOf(holder)` in the state at that exact block
- `venue_balance_reported` — the venue's figure read near the same moment,
  recorded **for comparison and diagnostics only**
- `chain_valid` — sticky flag, cleared when evidence loses chain membership
  (“5.4 Losing chain membership after a release”). While cleared, BUY admission is refused outright.
- `scan_head` — the `H` the flow scan reached, since R2's boundary (“6.2 Three time regimes, kept apart”)
- `precondition_kind` and `precondition_checked_at` — which “6.3 Candidate approaches, not proven preconditions” candidate this
  snapshot was evaluated under, and when. Recorded as *not discharged* until
  the limitations in “6.3 Candidate approaches, not proven preconditions” are answered; a snapshot whose precondition is not
  discharged cannot authorize a release.

**Provenance**

- when the read was issued and returned
- the local read sequence, so an out-of-order read can be refused
- the canonical block fetch that pinned `block_hash`

**Coverage evidence, per recorded attempt**

- the order-attempt identity the evidence is matched against
- the settlement event's transaction hash and log index
- the block number **and block hash** the event was included in
- the verified ancestry path from that block to the snapshot block (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.2 Chain identity”), or a
  reference to a cached, previously verified one
- `proven` — the sum over **distinct** event identities (transaction hash plus
  log index) of events verified as ancestors of `B`; an amount, not a flag
  (“6.4 Coverage arithmetic, worked through one partial fill”)
- `applied_coverage` — the validated cumulative figure actually applied against
  `amount_usdc`; this is what the existing `retired_usdc` column would hold
  under the proposed model. There is no `max()` guard hiding evidence loss
  (“6.4 Coverage arithmetic, worked through one partial fill”).

The venue trade history remains part of coverage — it is what establishes that
the event belongs to *this* attempt rather than to some other order id — but it
is no longer sufficient on its own. Coverage of an amount requires all of:

1. the venue's authenticated trade history names this attempt's order id;
2. that order's settlement event exists on chain in a block that is a
   **verified ancestor** of the snapshot block (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.2 Chain identity”), not merely lower in
   height; and
3. the event's own reported amount, accumulated per attempt, is what raises
   `proven_usdc`.

Failing any one of them leaves the remainder held. Verification of the existing
V2 topic and layout in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “11. Primary-source verification, 2026-10-15” establishes decoder scope, not snapshot-bound
coverage or the actual holder's identity.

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
  a reorg, and the more expensive the ancestry walk in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.2 Chain identity”. Whether the chosen
  depth is defensible for the chain in use has to be checked against that chain's
  documented finality behaviour. Until that is done, the honest statement is
  "not expected to reorg", not "cannot reorg".
- **Depth alone does not make the deduction provably inside the balance.** The
  two facts must also come from one chain. That is “5.2 Chain identity”.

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
   For supporting nodes, EIP-1898 specifies a block parameter object containing
   `blockHash` and `requireCanonical: true`. Merely fetching a hash before or
   after an independently height-pinned call does not give the same binding.
   Provider support must be verified; unsupported calls fail closed.
2. **Ancestry is verified, not inferred from height.** Each settlement event
   carries its own `blockHash` from `eth_getLogs`. Before that event is allowed
   to release anything, the engine must establish that the event's block is an
   ancestor of `B`.

   The walk runs **from `B` backwards** to the event's block, following
   `parentHash` at each step — newer to older, not the other way round. An
   earlier draft of this document had the direction reversed; walking forward
   from the event would only confirm the event's own lineage, which is not the
   question being asked.

   The walk length is `B − event_block`, and it is **not** bounded by
   `CONFIRMATION_DEPTH`. The confirmation depth governs how stale the *snapshot*
   is; it says nothing about how far back a particular event sits. An order
   submitted long ago and settled late, or an event re-verified during a
   rebuild, can be arbitrarily far below `B`, and the design must handle that
   distance rather than assume it fits inside the window. Practical mitigations
   — an incremental header chain store, or verifying at most the events that a
   given snapshot advance actually depends on — are engineering decisions with
   real costs, not details to be waved at.
3. **Same height, different hash is a fork, not an update.** If a snapshot at
   `B` arrives with a hash that differs from the stored hash for `B`, the chain
   moved underneath the engine. Admission is refused outright; it is not
   treated as a stale read to be dropped.
4. **An RPC that cannot serve the pinned block or its ancestry fails closed.**
   Error, timeout or an inconsistent answer yields no coverage. It is never an
   empty result and never a "no fills found".

The ancestry walk has a real cost — `B − event_block` header fetches per verified
event, which is unbounded by the confirmation depth, unless the engine keeps an
incremental chain store. That cost is a design input to be sized, not an
afterthought.

### 5.3 What `B` buys

If the event is a verified ancestor of `B`, the balance read at `B` reflects all
state through `B`, so the deduction is inside the figure being admitted against —
subject entirely to `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.1 The formula, and what it does not establish” and “6.2 Three time regimes, kept apart”. Nothing after `B` is assumed. A spend whose event lands
after `B` is not covered, and its hold stands, because the money is not yet
inside the figure.

The cost is explicit: **the funds snapshot lags the chain head by the
confirmation depth**, so admission is decided against a finality-old figure. That
is a bounded-staleness trade-off, not the current unbounded hold, and whether it
is acceptable is the owner's call (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “9. Failure-scenario test matrix”).

`venue/gtd_chain_evidence.rs` already supplies the exchange addresses, the depth
constant and query/validation helpers worth reusing. Its maker-fill proof is
**not** a funds snapshot: it proves a fill occurred for an order hash, which
establishes identity but says nothing about the balance clock.

The official Polygon finality documentation provides a research lead beyond
selecting another fixed depth: milestones and the RPC `finalized` block tag
(`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “11.4 Block binding and finality”). Provider support, canonical hash identity and accounting still
need validation. This proposal does not change the existing depth constant or
silently substitute a different snapshot algorithm.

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
Detection uses the checks in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.2 Chain identity” on every advance, including checks
against evidence already used.

## 6. Computation rules

### 6.1 The formula, and what it does not establish

```text
available(B) = onchain_balance(B)
             - Σ { recorded spends not covered by B }
             - Σ { effective reservations held by in-flight BUY intents }
```

This is the **historical** accounting: what was provable at block `B`. It is not
a statement about the instant an order is submitted.

**The hole.** Nothing in those terms accounts for collateral that left the
account *after* block `B` for a reason the ledger never recorded. Balance 100 at
`B`; afterwards an external party withdraws 80; the engine records no new spend.
`onchain_balance(B)` is still 100, nothing is uncovered, no reservation is
held, so the formula reports 100 available against a real 20.

An earlier draft answered this with "the hold stands". That was wrong: an
external withdrawal has no local hold to keep. There is nothing to hold.

### 6.2 Three time regimes, kept apart

The most important thing this document has to stop conflating is *when* each
fact is true. There are three regimes, and a release decision has to be
justified in all three.

| Regime | What it establishes | What it cannot |
|---|---|---|
| **R1 — up to `B`** | The collateral position at `B`, and which spends are deducted inside it | Anything about `B+1` onward |
| **R2 — `(B, H]`** | Net flows observed up to scan head `H`, if the scan is run at all | Anything after `H`. An external withdrawal at `H+1` lands before the engine's next submission and is invisible to the R1 snapshot and R2 scan |
| **R3 — `H` to submission** | Nothing, on its own | This is the window in which `available` can lead reality, and no read closes it |

**R2 is a scan, not a proof.** Option A in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.3 Candidate approaches, not proven preconditions” enumerates flows up to a fixed
head `H`. Between `H` and the moment the engine submits, the position can move.
So the earlier claim — "closes the hole by construction, no assumption about
who can move the funds" — is **too strong and is retracted here.** What the scan
establishes is the position at `H`; it establishes nothing after.

**Inflows carry their own risk.** Crediting a net inflow observed in `(B, H]`
straight into `available` means admitting orders against funds that may not yet
reach the confirmation depth chosen in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.1 The coverage rule” — funds whose existence a reorg
could undo. A post-hoc `chain_valid = false` does not repair that: the order is
already placed and already spent. Two policies are possible and the choice has
to be explicit rather than inherited from the arithmetic:

- **Confirmed inflows only.** A net inflow is credited only once its governing
  transaction is a verified ancestor of `B`, not merely observed during the
  scan. Conservative; inflows then lag by the confirmation depth like
  everything else.
- **Recent inflows admitted.** Faster, but `available` then rests on funds
  younger than the confirmation depth, and the reorg exposure is carried rather
  than eliminated.

This proposal does not choose. It records that the second option changes the
model's risk profile and is the owner's call.

**What actually makes R3 survivable.** Only two things, and neither is a local
read:

- **Exclusive account control** — every movement out is this engine's and is
  recorded locally. Option B in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.3 Candidate approaches, not proven preconditions”, whose limitations are severe.
- **An atomic constraint at the venue** — the venue is the arbiter of whether
  the order can be funded, at submission time, on its own state.

Without one of them this design **cannot claim that `available` never
overestimates the current position.** It can only claim that it is sound as of
`B`. That is weaker and still useful — it bounds the local ledger instead of
guessing — but it must be stated as the weaker thing it is, and no release
condition may be written as though it were the stronger one.

### 6.3 Candidate approaches, not proven preconditions

An earlier draft presented two options as the conditions under which the formula
is sound. Both are demoted here to **candidates with stated limitations**,
because neither limitation has been discharged.

**Option A — enumerable flows up to a scan head.**

Enumerate the holder's collateral-token `Transfer` events over `(B, H]` and net
them against recorded spends.

- *Limitations.* It fixes the position at `H` and nothing beyond (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.2 Three time regimes, kept apart”, R2). It
  requires reading events for the holder's entire token history, not only this
  attempt's, and it has to decide what an unmatched flow *means* — which is the
  same attribution question the balance decrease had, one level down. It also
  needs the account identity resolved first (“3. The account identity — partly existing, partly unverified”) and `eth_call` to exist at all.
- *Not a safety proof.* It reduces the unknown to the `(H, submission]` window.

**Option B — verified exclusive account control.**

Intended to close R2 and R3 by asserting that every movement is this engine's.

- *Limitations, and they are structural.* A standard ERC-20
  `allowance(owner, spender)` answers "how much may **this** spender move". A
  finite number of calls cannot prove that *no other* spender holds an
  allowance. Proving a universal negative over an unbounded spender set is not
  something this interface can express, and enumerating "known spenders" is an
  assumption rather than a check.
- An approved exchange can still fill orders this engine's ledger never recorded:
  **historical signatures that remain valid**, resting orders placed by another
  client against the same account, or anything the venue accepts under an
  authorisation this process did not issue.
- A proxy wallet can carry other owners, other modules, or a threshold policy
  this process cannot see or revoke.
- Custody of the *current* signing key excludes nothing that was already signed.
  "We hold the key now" is not "no other authorisation exists".

Option B therefore requires a custody and revocation regime this repository does
not have: enumeration of every authorisation source, reconciliation and
revocation of outstanding orders placed outside this engine, and — for proxy
wallets — proof that no other party can move the account. Until that exists,
Option B is an aspiration and **must not be recorded as a satisfied
precondition.**

**Neither option is marked proven, and neither may enter a release condition
until its limitations are discharged.** An unverifiable precondition means no
release is permitted, whatever the option is called: the engine holds, which is
today's behaviour and is safe.

A mixed posture — assume control and treat a venue refusal as confirmation —
remains explicitly rejected: it is the original defect with a network hop in it.

### 6.4 Coverage arithmetic, worked through one partial fill

A boolean "covered" would release a whole recorded spend the moment any
settlement event for that attempt was found, which is wrong for partial fills.
Coverage is an **amount**. Getting the arithmetic right matters more than the
naming, and an earlier draft of this section got it wrong.

**The defect.** It specified

```text
held = amount_usdc − proven_usdc − retired_usdc
```

while also letting `retired_usdc` rise as `proven_usdc` rises. Those two are the
same fact subtracted twice. Amount 10, proven 4, retired 4 → the formula
reports 2 held when 6 is correct. Coverage must be deducted **once**.

**The rule.**

```text
proven(attempt, B) = Σ { event.amount
                        : event ∈ E(attempt, B) }

  where E(attempt, B) is the persisted, deduplicated set of settlement
  events that belong to this attempt and are verified ancestors of B

applied_coverage   = min(amount_usdc, proven(attempt, B))

held(attempt)      = amount_usdc − applied_coverage
```

`proven` is the **cumulative** sum over the whole event set, not the events
added since the last pass. An earlier draft excluded `already_applied` from the
sum and then took `max(previous_applied, proven)`; the two halves disagreed. With
"new events only" in the numerator, batch 1 at 4.00 and a second batch at 6.00
give `max(4.00, 6.00) = 6.00` and leave 4.00 held — not the 10.00 the worked
example asserts. One definition, used consistently.

`applied_coverage` **is** what the existing `retired_usdc` column holds. It is
not an additional term beside `proven_usdc`; keeping both names and subtracting
both is the bug. One number, subtracted once.

**`max()` is deliberately absent.** Under normal forward progress the cumulative
set only grows, so coverage rises without needing a guard. But if a rebuild
finds *fewer* verified events than before — evidence lost its chain membership,
or a membership error is found — `max(previous, proven)` would keep the old,
higher value and release collateral that is no longer proven. That is the
failure mode `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.4 Losing chain membership after a release” exists to catch, and clamping would hide it. A coverage
figure that decreases is therefore not clamped: it is routed into the “5.4 Losing chain membership after a release”
reorg-recovery flow, which stops admission and rebuilds from scratch.

**The `min()` in `applied_coverage` is a last-resort bound, not the anomaly
handler.** The ordering matters: an event is validated *before* it enters
`E(attempt, B)` at all, so an over-reporting or malformed event is stopped
earlier and never reaches the arithmetic. If the cap is ever actually reached,
that is a signal the validation step failed — not a routine outcome, and not a
substitute for the anomaly reconciliation rule in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.4 Coverage arithmetic, worked through one partial fill”.

**Worked example.**

| Step | Event | `proven` | `applied_coverage` | `held` |
|---|---|---|---|---|
| Attempt booked | — | 0.00 | 0.00 | **10.00** |
| Batch 1 settles | `e₁`, reports 4.00, verified ancestor of `B` | 4.00 | 4.00 | **6.00** |
| Re-scan finds `e₁` again | `e₁`, duplicate | 4.00 | 4.00 | **6.00** |
| Batch 2 settles | `e₂`, reports 6.00, verified ancestor of `B` | 10.00 | 10.00 | **0.00** |
| Separate discrepancy example: no prior coverage; trusted total deduction 20.00 against booking 10.00 | verified but exceeds booking | 20.00 | not auto-applied; reconciliation opened | **10.00** |

The third row is why **deduplication is by event identity — transaction hash
plus log index — and not by monotonicity.** "Monotonically non-decreasing, so
replay is idempotent" was the earlier justification, and it is wrong for an
accumulating model: monotonicity stops a *smaller* value from winning, but a
re-scan that adds per-event without tracking identity adds 4.00 twice and
releases 8.00 against a 4.00 deduction. Coverage must be a set-sum over
distinct event identities. The persisted value is a cache of that set, not an
independent accumulator.

**Anomalous evidence is refused, not capped.** Distinguish two cases:

- A **trusted** on-chain deduction that exceeds the local booking is a real
  accounting discrepancy. The event enters the evidence set, the discrepancy is
  surfaced for reconciliation, and the hold stays as it was. Applying a cap here
  would quietly discard a genuine signal that the ledger disagrees with the
  chain.
- **Malformed input, an identity conflict between the venue and the chain, or a
  decode failure does not enter the evidence set at all.** It is not evidence,
  and no arithmetic on it is meaningful.

A cap bounds the size of an update. It cannot make anomalous evidence
trustworthy, and it must not be used as the handling rule for either case.

**Fees.** `amount_usdc` is booked at realised size and includes the taker fee.
Proven coverage counts only what the event itself evidences. If the on-chain
event does not carry the fee, the fee portion is **not** proven and stays held —
it is not assumed away on the grounds that the venue must have charged it.

**Relationship to the existing column.** `retired_usdc` keeps its meaning as
"the part of this spend the engine has applied coverage to". Nothing else
changes about it, and nothing may subtract from `amount_usdc` twice.

### 6.5 The venue's reported balance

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
  (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.2 Chain identity”), do not drop it silently.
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
- **`chain_valid` is sticky false** until a full re-verification, per “5.4 Losing chain membership after a release”.

## 8. Conditions explicitly rejected as retirement proof

Each of these was tried or proposed, and each fails for the same reason.

- **Two sources reporting equal numbers.** On-chain 100 at block B, an external
  transfer out and back in, and the venue also reports 100. Equality is
  consistent with both having observed different moments. It proves nothing
  about time consistency and **must not be written as a retirement condition**.
- **A confirmation depth presented as a finality guarantee.** `FINALITY` in this
  repository is a depth the code already uses. It bounds how far back the
  snapshot is taken and how long the ancestry walk may be; it does not prove a
  reorg beyond it is impossible (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.1 The coverage rule”).
- **A height comparison presented as ancestry.** `e ≤ B` is necessary and not
  sufficient; the event's block must be a *verified* ancestor of `B` (“5.2 Chain identity”).
- **An amount threshold on a balance decrease.** Rejected in the ninth review;
  reintroducing it would restore the over-release the tenth review closed.
- **A time threshold or TTL.** Rejected in every round; elapsed time cannot
  distinguish "the venue caught up" from "the venue is lagging".
- **Ordering `Matched`/`Confirmed` against the balance update by name.** Not
  derivable from the vocabulary; see “2. What the current API surface establishes — and what it does not”.
- **A matching trade row on its own.** It proves the venue named the order. It
  says nothing about the balance clock. This is what the corrected
  `retire_spend_with_evidence` comment now says.
- **A venue refusal treated as proof of solvency.** It may only ever refuse. It
  becomes admissible as a second line of defence once its timeliness and its
  consistency with the same collateral are proven (“6.2 Three time regimes, kept apart”, R3).
- **Assuming single-actor account control without checking it.** The premise is
  legitimate; leaving it unchecked is not (“6.3 Candidate approaches, not proven preconditions”, Option B).

## 9. Failure-scenario test matrix

Every row is a scenario the model must have a defined, tested answer for before
the evidence contract is considered settled. "Held" means the spend's hold
stands; "refused" means admission is impossible, not merely reduced.

| # | Scenario | Expected behaviour | What would be wrong |
|---|---|---|---|
| 1 | External withdrawal after block `B`, no local spend | Outflow netted if it is observed in `(B, H]`; anything after `H` is unhandled by design and must not be claimed as covered | Reporting the snapshot figure as current — there is no local hold to keep, so "held" is not an answer |
| 1b | External withdrawal at `H+1`, before the engine submits | Not detectable locally; the venue is the only arbiter. Must be stated as an accepted limit, not modelled as solved | Claiming the scan makes `available` never overestimate |
| 2 | External deposit after block `B` | Credited only once the inflow policy (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.2 Three time regimes, kept apart”) is chosen and satisfied; never creates a hold | Treating any observed rise as spendable, or as absorption |
| 3 | New spend recorded during the confirmation wait | Held; its event is after `B` | Covering it because the clock moved on |
| 4 | Taker fee not present in the on-chain event | The fee portion stays held; it is not assumed deducted | Understating proven coverage by the fee |
| 5 | Partial fill, remaining order live | Proven coverage covers only the settled batches; the remainder stays held | Retiring the whole `amount_usdc` because one event was found |
| 5b | The same event is re-observed on a later scan | Deduplicated by transaction hash plus log index; coverage unchanged | Adding it again, which monotonicity alone does not prevent |
| 5c | Trusted evidence exceeds `amount_usdc`, or input is malformed | Trusted discrepancy opens reconciliation without automatic coverage; malformed input never enters the evidence set | Treating a cap as validation or silently accepting bad evidence |
| 6 | Settlement event reorged out below the confirmation depth | Never covered | Treating an unconfirmed event as final |
| 7 | Event at height `e ≤ B` but on a different chain | Ancestry unproven → not covered; if already released, `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “5.4 Losing chain membership after a release” applies | Accepting the height comparison as ancestry |
| 8 | Snapshot at `B` arrives with a different hash than stored | Refused as a fork | Dropping it as a stale read |
| 9 | **Event already released loses chain membership** | `chain_valid` cleared, **all BUY admission refused**, coverage rebuilt from scratch, affected admissions surfaced | Refusing only the next snapshot advance |
| 10 | `eth_call` / `eth_getLogs` error or timeout | No coverage; a Busy event; **never** a zero balance and never "no fills" | Any RPC error degrading to an empty result |
| 11 | Venue balance moves while the chain does not | Venue figure may refuse the order; it may not release a hold | Using the venue figure as a funding source |
| 12 | Funder in config is not the collateral holder | Read fails closed; no snapshot | Reading the signer, or the exchange, by assumption |
| 13 | Read path authenticates as a different identity than the submit path | Refused at startup or first read | Silently describing the wrong account |
| 14 | Allowance granted to a spender outside our exchange set | Option B's precondition cannot be discharged → no release (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.3 Candidate approaches, not proven preconditions”) | Assuming sole control |
| 14b | An outstanding order or signature predating this run | Account control is not exclusive; Option B unavailable → no release | Counting current key custody as proof no other authorisation exists |
| 15 | Neg-risk exchange holds collateral differently | Snapshot refused until `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “3. The account identity — partly existing, partly unverified” is answered per exchange | Assuming the standard-exchange layout |
| 16 | Snapshot regresses to an older, higher block | Refused as an error | Falling back to the older figure |
| 17 | Two lanes advance the snapshot concurrently | One transaction serialises them; the loser re-reads | Admitting against a snapshot it did not write |
| 18 | Spend covered at `B`, later snapshot lower | Coverage retained; `available` falls accordingly | Re-covering the spend and inflating `available` |

Rows 1, 1b, 5b, 7, 8, 9, 14b are the ones this document previously got wrong or
omitted. Rows 1 and 1b are the difference between "holds collateral" and
"reports a number that can lead reality". Rows 5b and 5c are the difference
between idempotent coverage and coverage that releases twice. Row 14b is why
Option B cannot be recorded as a satisfied precondition.

## 10. Open questions requiring owner or venue answers

1. Validate the source/deployment-map collateral configuration against the live
   chain and implementation at a recorded block hash (`@docs/BLOCK_ANCHORED_COLLATERAL.md` — “11.1 Collateral, deployment roles and event ABI”).
2. Whether the configured funder is the actual holder, and whether the read and
   submit paths use the same account identity (“3. The account identity — partly existing, partly unverified”).
3. Whether the venue exposes any consistency contract its response schema does
   not reveal (“2. What the current API surface establishes — and what it does not”).
4. Whether `balanceOf(holder)` equals the venue's tradeable collateral in every
   respect, including fees and any venue-side hold — this must be proven before
   the chain figure is used as a funding base at all.
5. Which candidate in “6.3 Candidate approaches, not proven preconditions” is pursued, and what discharges its stated
   limitations. **Neither is currently a usable precondition.**
6. Whether the owner accepts that, absent exclusive account control or an
   atomic venue constraint, soundness is claimed only as of block `B` — and
   only over the `(B, H]` scan window (“6.2 Three time regimes, kept apart”, R3).
7. Which inflow policy applies: confirmed inflows only, or recent inflows
   admitted with carried reorg exposure (“6.2 Three time regimes, kept apart”).
8. Whether the chosen confirmation depth is defensible for the chain in use, and
   how the ancestry walk of unbounded length (“5.2 Chain identity”) is made affordable.
9. Whether the two exchanges in `EXCHANGES` settle to the same holder (“3. The account identity — partly existing, partly unverified”).
10. What recovery looks like after a `chain_valid` clear in production, given
    that admitted orders cannot be unwound (“5.4 Losing chain membership after a release”).

Until 1–7 are answered, no number produced by this model may be used to release
a hold. The engine keeps holding, which is the safe direction and the reason the
merge remains blocked.

## 11. Primary-source verification, 2026-10-15

This section records three parallel investigations against baseline `62ffacd`.
Only documentation changes result. No authenticated venue calls, production
configuration, credentials, account database or order artifacts were accessed.
No live holder balance, allowance value or proxy implementation was verified.
Protocol addresses and event-topic values are intentionally referenced through
source roles rather than copied here. Git revisions in source URLs identify
source versions, not blockchain transactions.

Local evidence is reproducible from these baseline files:

- [Adapter construction and identity binding](../src/venue/intl_clob_exec.rs), `from_env` and `verify_account_identity`.
- [Ledger identity comparison](../src/copytrading/account_identity.rs) and [startup call](../src/bin/copy_persistent.rs).
- [Strict collateral getter and allowance parser](../src/venue/intl_clob.rs).
- [Vendored contract configuration](../vendor/polymarket_client_sdk_v2_source/src/lib.rs), [getter/refresh methods](../vendor/polymarket_client_sdk_v2_source/src/clob/client.rs), and [maker construction](../vendor/polymarket_client_sdk_v2_source/src/clob/order_builder.rs).
- [Chain event decoder and principal-only proof](../src/venue/gtd_chain_evidence.rs), [signed reconstruction](../src/venue/signed_order.rs), and [expected-order-ID capability checks](../src/venue/order_hash.rs).

### 11.1 Collateral, deployment roles and event ABI

| Question | Established evidence | Remaining limit |
|---|---|---|
| Network | The adapter uses SDK `POLYGON`, chain ID 137 | No fresh RPC network measurement is claimed here; network remains part of contract identity |
| Collateral | Vendored `src/lib.rs` selects `.collateral` through `contract_config(chain_id, neg_risk)`; pinned official deployment map agrees with the Polygon configuration | Matching source configurations is not live proxy/implementation attestation |
| Name and precision | Pinned official `CollateralToken` implementation returns Polymarket USD, pUSD, and six decimals | Source-verified metadata; live `symbol()` / `decimals()` at a recorded block were not obtained |
| Candidate spender roles | Vendored maps name standard V1/V2 exchange, neg-risk V1/V2 exchange, and the neg-risk adapter | Five known candidates, not five current approvals, not an exhaustive spender inventory |
| Existing chain scanner | `gtd_chain_evidence::EXCHANGES` selects the two mapped V2 exchanges | V1 historical proof needs a separate emitter set and decoder; current scanner is not a universal history reader |
| Event-topic discrepancy | Computing Keccak-256 from the two official canonical signatures produces different V1/V2 topics; current `TOPIC` equals the V2 result | No topic replacement is justified; deployment identity still matters |

Canonical signatures used for the local Keccak-256 check (not SHA3-256):

```text
V1: OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)
V2: OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)
```

The official V2 emitter has four topics and seven non-indexed words: side,
token ID, maker amount filled, taker amount filled, fee, builder and metadata.
The existing decoder's layout agrees. However, its `FillProof.usdc()` sums
principal from `usdc_atomic`; it does not add the fee word. Reusing that value
as proof of principal plus fees would overstate what this helper establishes.
Fee ownership and actual holder debit must be established before extending it.

Primary sources, with contract source versions fixed:

- [V2 deployment map](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/README.md).
- [CollateralToken implementation](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/collateral/CollateralToken.sol).
- [V2 Events emitter](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Events.sol).
- [V1 ITrading event declaration](https://github.com/Polymarket/ctf-exchange/blob/ed5c7708b7be3aa98bf5f0c6602b57cc498e2ef4/src/exchange/interfaces/ITrading.sol).
- [Official V2 migration guide](https://docs.polymarket.com/v2-migration), consulted on 2026-10-15: it documents pUSD and the April 2026 production cutover. It does not establish this account's holder or prove complete historical event coverage.

### 11.2 Balance API and submission guarantees

The current engine invokes `balance_allowance` in `src/venue/intl_clob.rs`.
The vendored SDK getter sends `GET /balance-allowance`, injecting its configured
signature type when the request omits it. The separate `update_balance_allowance`
method sends `GET /balance-allowance/update` and returns no balance body.
Conflating those endpoints was an error in the earlier investigation.

The repository allowance parser combines `response.allowances` with the optional
singular `response.allowance`, parses every supplied value and takes the minimum.
It does not categorically reject the singular form. SDK comments describe a
wallet balance and cached state; neither comments nor a refresh endpoint supply
a snapshot-to-settlement ordering guarantee.

The official [Order Lifecycle](https://docs.polymarket.com/concepts/order-lifecycle)
page documents balance/allowance checks and reservations for existing open
orders. It defines MATCHED as sent for execution, MINED as chain inclusion and
CONFIRMED as successful finality, with RETRYING and FAILED failure paths. Its
atomicity statement concerns settlement. These are meaningful contracts, but
they do not establish linearizable admission across concurrent requests or bind
a particular balance response to a particular settlement. The matcher may mark
`trade_confirmed` from MATCHED, but that local fact must not be described as
final settlement or as funds coverage.

The official [Wallets and Authentication](https://docs.polymarket.com/trading/wallets-auth#sync-clob-allowances)
page describes cache synchronization after approvals. The official
[Error Codes](https://docs.polymarket.com/resources/error-codes#order-processing-errors)
page documents insufficient-funds/allowance refusals. Neither source reviewed
supplies a freshness SLA, a balance snapshot anchor or the R3 atomic guarantee.
No such guarantee was found; this does not prove none exists internally.

Third-party ghost-fill counts, timing statistics and claims that lock accounting
is exclusively client-side are not adopted as evidence. In particular, the
official open-order reservation rule prevents claiming that the venue has no
reservation concept. Its treatment of matched, unsettled concurrent trades
still needs an explicit contract.

### 11.3 Local identity and account-external authorizations

`IntlClobCopyAdapter::from_env` passes funder and mode into the SDK, then creates
the read adapter from `client.clone()`. Both paths therefore share one
authenticated client. The SDK's L2 headers identify the signer; its order builder
chooses `maker = funder.unwrap_or(signer)`. For Poly1271 the payload signer also
uses the funder. Distinct role names do not imply distinct authenticated accounts.

`verify_account_identity` compares the adapter's actual signer, funder and mode
with the ledger's three account fields. `copy_persistent` invokes it before
execution. This proves local configuration binding, not which balance holder
the server resolves or which assets a proxy actually owns. Also, although SDK
and configuration enumerate Poly1271, the repository's signed-order
reconstruction and expected-order-ID helpers reject that mode. No equal recovery
support across every signature mode is claimed.

Tracked sample configurations use different synthetic modes. Neither establishes
the deployed account's actual mode, holder or allowance. Those account-specific
facts remain unverified; no absence is inferred from lack of access. A later
owner-run check should report non-secret mode, account ID and equality checks
for signer/funder/ledger/maker/holder; private account identifiers and raw secret
files do not belong in this document.

There has been no complete audit of external authorizations. Known allowances
cannot rule out other spenders, previously signed orders, other clients or proxy
owners/modules. The official [Manage Orders](https://docs.polymarket.com/trading/manage-orders)
page also describes session-key-scoped order/trade visibility; one authenticated
listing is not automatically a complete wallet-wide inventory. This is a
completeness condition, not a claim that this account uses session keys.

### 11.4 Block binding and finality

[EIP-1898](https://eips.ethereum.org/EIPS/eip-1898) specifies hash-pinned state
queries and `requireCanonical: true`. A usable provider must support the method
and parameters; fetching a block hash separately is not itself a hash-pinned
`eth_call`. This task did not repeat live provider capability tests.

Polygon's official [Finality documentation](https://docs.polygon.technology/pos/concepts/finality/finality)
describes milestone finality and querying `eth_getBlockByNumber` with
`"finalized"`. Evaluate this first-party mechanism instead of replacing the
repository's fixed 128-block policy with a second-hand 256-block claim.
Unsupported/stalled finality reads, inconsistent hashes and ancestry failures
must still prevent use of a new snapshot. No RPC provider or live account has
been certified by this documentary investigation.

The historical-snapshot versus current-funding gap in `@docs/BLOCK_ANCHORED_COLLATERAL.md` — “6.2 Three time regimes, kept apart” remains open.
These findings refine the prerequisites; they do not activate any retirement,
authorize real orders, or remove the merge and multi-lane gates.
