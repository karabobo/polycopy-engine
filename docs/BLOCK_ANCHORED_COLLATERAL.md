# Block-anchored collateral snapshot and spend coverage

**Status: design proposal. Nothing here is implemented, nothing is deployed, and
this document does not close the open P1.** The engine still never releases a
hold, `codex/concurrent-execution` is still not merged, and multi-lane execution
is still not enabled. This is the investigation the tenth review asked for: what
verifiable fact could stand in for the balance decrease that four review rounds
removed.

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

## 3. Prerequisite: identify the asset and the holder

This is not a detail to be settled during implementation. **The repository
currently has no knowledge of either.**

Verified as absent:

- No collateral token contract address appears anywhere in `src/`.
  `AssetType::Collateral` is the CLOB's symbolic asset type, not an address.
- No funder / proxy-wallet concept exists. `EXCHANGES` in
  `venue/gtd_chain_evidence.rs` are the two CTF exchange contracts used as log
  sources for settlement events — they are **spenders**, not balance holders.
- `Rpc` in `venue/gtd_chain_evidence.rs` supports `eth_blockNumber`,
  `eth_getLogs` and a `first_block_at(timestamp)` binary search. It has **no
  `eth_call`**, so reading an ERC-20 balance at a specific block is not
  implemented anywhere and would have to be added.

An ERC-20 balance is `balanceOf(holder)` on the collateral token. The holder is
frequently not the signer and frequently not the exchange contract — proxies and
funder wallets are normal in this venue family. The allowance read names a
*spender*, which is a different address again. Assuming any of these coincide is
exactly the class of error this document exists to prevent.

**To verify before any implementation:**

- the collateral token contract the venue reports `AssetType::Collateral` for;
- the address whose balance is the account's tradeable collateral (funder or
  proxy wallet), and how it is configured;
- which address the allowance is granted to, and whether more than one exchange
  is in the allowance set;
- whether the neg-risk exchange holds collateral differently from the standard
  exchange, and whether both appear in `EXCHANGES`.

## 4. The evidence contract

A snapshot is a persisted, versioned record. One per account per advance.

**Identity — must be recorded, never hard-coded**

- account id
- collateral token contract address
- holder address (whose balance was read)
- allowance spender(s) and the allowance values

**Position**

- `block_number` — the block the balance was read at
- `block_hash` — that block's hash
- `onchain_balance` — `balanceOf(holder)` in the state at `block_number`
- `venue_balance_reported` — the venue's figure read near the same moment,
  recorded **for comparison and diagnostics only**

**Provenance**

- when the read was issued and returned
- the local read sequence, so an out-of-order read can be refused

**Coverage evidence, per recorded spend**

- the order-attempt identity the evidence is matched against
- the settlement event's transaction hash and log index
- the block that event was included in
- the head block observed when the event was judged final

The venue trade history remains part of coverage — it is what establishes that
the event belongs to *this* attempt rather than to some other order id — but it
is no longer sufficient on its own. Coverage requires both:

1. the venue's authenticated trade history names this attempt's order id, and
2. that order's settlement event exists on chain, in a block at or before the
   snapshot block.

## 5. Anchoring both to the same block

The rule that replaces every amount threshold:

> **Read the balance at `B = head − FINALITY`. A spend is covered by `B` when
> its settlement event is included in a block `e ≤ B`.**

Why `head − FINALITY`:

- If `e ≤ B = head − 128`, then `head − e ≥ 128`, so the event is at the
  repository's existing finality depth and cannot be reorged out from under the
  balance we are trusting.
- The deduction is then provably inside `balanceOf(holder)` at `B`, because the
  balance read at `B` reflects all state through `B`.
- Nothing after `B` is assumed. A spend whose event lands at `B+1` is *not*
  covered, and its hold stands — which is correct, because the money is not yet
  inside the figure being admitted against.

The cost is explicit and should not be discovered in production: **the funds
snapshot lags the chain head by at least 128 blocks.** Admission is therefore
decided against a collateral figure that is finality-old. That is a different
trade-off from the current one — bounded staleness instead of unbounded holding
— and it is the owner's decision, not a detail.

`FINALITY` and the two exchange addresses already exist in
`venue/gtd_chain_evidence.rs` and its query/validation helpers are reusable.
Its maker-fill proof is *not* a funds snapshot and is not sufficient on its own:
it proves a fill happened for an order hash, not that the resulting balance is
the one being admitted against.

## 6. Computation rules

```text
available(B) = onchain_balance(B)
             - Σ { recorded spends not covered by B }
             - Σ { effective reservations held by in-flight BUY intents }
```

- **Spends not covered by B** include spends recorded after B was taken, spends
  whose settlement event is not yet in a block ≤ B, and spends whose event is not
  yet final. Each is carried in full, principal and fees, at its realised size.
- **Reservations** keep the current semantics: an in-flight intent with no
  persisted decision holds nothing, so it cannot double-count against its own
  future spend.
- **Every term is non-negative-subtracting.** The result is floored at zero and
  never allowed to lead reality.

**The venue's reported balance is an execution constraint, not a funding
source.** It may refuse an order that the venue would not accept. It may never
release a hold. The two numbers come from different clocks and possibly
different accounting bases; using one to release the other's hold is the error
this document is written against.

## 7. Snapshot versioning

Release must be bound to the snapshot version, or the proposal reintroduces the
original bug with a different input.

- **Advance only.** A snapshot whose `block_number` is lower than the stored one
  is refused. A refusal is an error, never a fallback to the older figure.
- **Equal block is a re-read**, and may only fill in fields that were
  unavailable before.
- **Atomic.** Advancing the snapshot, recomputing which spends it covers,
  updating reservations and computing available all happen in one write
  transaction. This is the same requirement the ninth review applied to the
  venue-snapshot path, and it carries over unchanged.
- **Coverage is recomputed from persisted evidence**, never from elapsed time. A
  spend does not become covered because a wall clock advanced.
- **A covered spend stays covered** as later snapshots advance — but a later
  snapshot that is *older* may not become the admission basis. Rejecting
  regression is what prevents a stale-but-higher balance from re-entering.

## 8. Conditions explicitly rejected as retirement proof

Each of these was tried or proposed, and each fails for the same reason.

- **Two sources reporting equal numbers.** On-chain 100 at block B, an external
  transfer out and back in, and the venue also reports 100. Equality is
  consistent with both having observed different moments. It proves nothing
  about time consistency and **must not be written as a retirement condition**.
- **An amount threshold on a balance decrease.** Rejected in the ninth review;
  reintroducing it would restore the over-release the tenth review closed.
- **A time threshold or TTL.** Rejected in every round; elapsed time cannot
  distinguish "the venue caught up" from "the venue is lagging".
- **Ordering `Matched`/`Confirmed` against the balance update by name.** Not
  derivable from the vocabulary; see §2.
- **A matching trade row on its own.** It proves the venue named the order. It
  says nothing about the balance clock. This is what the corrected
  `retire_spend_with_evidence` comment now says.

## 9. Failure-scenario test matrix

Every row is a scenario the model must have a defined, tested answer for before
the evidence contract is considered settled. "Held" means the spend's hold
stands.

| # | Scenario | Expected behaviour | What would be wrong |
|---|---|---|---|
| 1 | External transfer out after block B | Held until a later snapshot covers it; the transfer is not attributed to any spend | Charging the drop to the nearest spend by amount — the original defect |
| 2 | External transfer in after block B | `onchain_balance` rises; no hold is created | Treating a rise as absorption of anything |
| 3 | New spend recorded during the finality wait | Held; its event is at `> B` | Covering it because the clock moved on |
| 4 | Taker fee not present in the on-chain event | Held at the realised size including fees | Understating the hold by the fee |
| 5 | Partial fill, remaining order live | Covered only for the filled portion at the realised size | Retiring the whole `amount_usdc` |
| 6 | Settlement event reorged out below finality | Never covered; if already covered, the snapshot advance that depended on it is refused | Treating an unfinalised event as final |
| 7 | `eth_call` / `eth_getLogs` error or timeout | No coverage; a Busy event; **never** a zero balance and never "no fills" | Any RPC error degrading to an empty result |
| 8 | Venue balance moves while the chain does not | Venue figure may refuse the order; it may not release a hold | Using the venue figure as a funding source |
| 9 | Holder address is a proxy wallet not in the config | Read fails closed; no snapshot | Silently reading the signer or the exchange address |
| 10 | Neg-risk exchange holds collateral differently | Snapshot refused until §3 is answered per exchange | Assuming the standard-exchange layout |
| 11 | Snapshot regresses to an older, higher block | Refused as an error | Falling back to the older figure |
| 12 | Two lanes advance the snapshot concurrently | One transaction serialises them; the loser re-reads | Admitting against a snapshot it did not write |
| 13 | Spend covered at B, then a later snapshot is lower | Coverage retained; `available` falls accordingly | Re-covering the spend and inflating `available` |

## 10. Open questions requiring owner or venue answers

1. The collateral token contract and the funding/holder address (§3).
2. Whether the venue exposes any consistency contract its response schema does
   not reveal (§2.1).
3. Whether `balanceOf(holder)` equals the venue's tradeable collateral in every
   respect, including fees and any venue-side hold — this must be proven before
   the chain figure is used as a funding base at all.
4. Whether 128 blocks of snapshot staleness is acceptable to the owner (§5).
5. Whether the two exchanges in `EXCHANGES` settle to the same holder (§3).

Until 1–3 are answered, no number produced by this model may be used to release
a hold. The engine keeps holding, which is the safe direction and the reason the
merge remains blocked.
