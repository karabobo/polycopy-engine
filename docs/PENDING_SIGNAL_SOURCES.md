# Pending signal: primary-source findings

Research date: 2026-10-25. Repository base: `9deedb8`.
This is evidence for a read-only study, not authorization to create executable
chain signals. No production process, configuration or database was changed by
this research. Measurements such as “40 ms” and “98%” remain hypotheses until
the same-account, same-event comparison establishes their denominators.

## Contract family and version binding

The two exchange destinations in `src/venue/gtd_chain_evidence.rs` correspond
to **CTFExchangeV2** and **NegRiskCtfExchangeV2** in the official
[CTF Exchange V2 deployment list](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/README.md#deployed-contracts).
The vendored SDK's `OrderV2` fields agree with this family's signed order shape.
Pin source revision `ccc0596074f4dfd62c944fbca4de252893b82b4b` for the study;
do not silently substitute a different “Protocol V2” repository or a V1 ABI.
Address-list agreement is not deployed-bytecode equivalence. Before declaring
a production decoder supported, bind chain, destination, runtime bytecode and
any implementation/adapter dependencies to verified source, and replay actual
receipts from both configured exchanges. That deployment check remains open.

## Complete candidate decoding

The operator entry point is `matchOrders`, with a condition identifier, taker
order, maker-order array, taker fill amount, maker fill array, taker fee and
maker fee array. Maker-array lengths must agree and be nonzero. A leader can be
the taker or any maker; the transaction sender is the operator rather than a
reliable leader identifier. Use each order's `maker` as funds-owner identity,
and preserve `signer` separately. A filter on transaction sender equal to a
leader would miss the intended settlement flow.
[Entry point](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/CTFExchange.sol).

The calldata order tuple contains salt, maker, signer, token, maker amount,
taker amount, side, signature type, timestamp, metadata, builder and dynamic
signature bytes. The signed totals describe the order limit, not the quantity
filled by this transaction. BUY uses collateral as the maker asset and outcome
shares as the taker asset; SELL reverses them. Match classifications are
opposite-side/same-token exchange, two-BUY mint, and two-SELL merge. Preserve the
leader's token and side when complement tokens occur.
[Order structure](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/libraries/Structs.sol).

For a maker leg, requested making amount comes from its fill-array entry;
taking amount uses integer floor division of making times signed taker amount
by signed maker amount. Reproduce atomic integer arithmetic, not floating-point
price multiplication.
[Calculator](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/libraries/CalculatorHelper.sol).

The all-complementary path sums maker-implied taker consumption and maker fills;
the taker fill parameter is an upper bound there, not necessarily the actual
taker principal. Mixed mint/merge paths settle aggregate assets and measure the
taker's received-asset delta. A decoder must reproduce the selected path,
including each maker leg and rounding, rather than applying the taker's signed
ratio to the taker fill parameter. Validate token membership, matching prices,
remaining order quantities, signatures, pause states and balances separately:
syntactically decodable calldata is still only a candidate, not successful
execution. Unknown adapters or unsupported paths stay non-actionable.
[Settlement implementation](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Trading.sol).

Fees are supplied separately and denominated in collateral. BUY cash outflow
includes principal plus fee; SELL cash proceeds are reduced by fee. Record
principal, fee, gross shares and net cash separately; do not derive fee from a
legacy signed `feeRateBps` field absent from this order type. The configured fee
ceiling can change, so the source's initial value is not a live invariant.
[Fee contract](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Fees.sol),
[settlement](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Trading.sol).

## Receipt oracle and identities

Each maker has an `OrderFilled`; the taker has an `OrderFilled` **and** an
`OrdersMatched` summary. Those two taker events are not two fills. The filled
event indexes order hash, maker and taker and encodes side, token, filled
amounts, fee, builder and metadata. Compare predicted per-order amounts against
successful canonical receipts, preserving log multiplicity. Fee transfers are
not additional principal fills.
[Event emitter](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Events.sol).

Order hashes are EIP-712 domain-bound and omit signature bytes. The domain uses
the exchange name and version `2`; the full domain also binds chain and
verifying contract. Reconstruct it with the actual deployment, not a struct
hash alone.
[Hashing](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Hashing.sol).

Design implications from these identities and the local ingestion code:

- Transport identity `(provider, connection, transaction hash)` records an
  observation. Multiple providers/connections can observe one candidate.
- `(chain, sender, nonce)` groups competing transaction versions, but is not a
  fill key: replacement calldata can change orders, amounts or entire batches.
- `(chain, exchange, order hash)` identifies an order, not one fill. The same
  order can be partially filled repeatedly, including in different successful
  transactions. Do not globally discard later order-hash occurrences.
- Candidate legs need transaction/call position, order role and maker index;
  finalized evidence needs block hash, transaction hash and log index. Retain
  an explicit mapping rather than guessing that indices always coincide.
- Local Activity identity currently contains transaction, leader, market,
  token, outcome, side, price and size; public Activity has no guaranteed order
  hash/log index. Cross-source reconciliation may be one-to-many and ambiguous.
  Preserve ambiguity and suppress duplicate provisional execution; do not
  assert exact identity from nearby timestamps or rounded prices.
- A transaction hash change must not automatically create a new copy intent;
  conversely, distinct successful partial fills must not be collapsed merely
  because they share one order hash. The study must quantify both errors.

These are proposed safeguards, not an implemented universal dedup key.

## Pending transport boundaries

Alchemy documents filtered pending subscriptions for Polygon, returning hashes
or complete transaction objects, but only from its own mempool. Full-object
delivery avoids an extra hash-to-transaction lookup on the measurement path;
both modes still require separate measurements. Filtering a known direct
exchange destination does not cover arbitrary outer wrapper destinations.
No provider document establishes this application's “40 ms” or “98%” claim.
[Provider specification](https://www.alchemy.com/docs/reference/alchemy-pendingtransactions).

Subscriptions are current-event streams tied to their connection; disconnects
lose subscriptions, and notifications are not a historical replay API.
Use confirmed block/log catch-up to measure gaps, without pretending it
reconstructs when a missing pending observation would have arrived. Reorgs can
remove logs and cause transaction notifications to recur.
[Geth subscription semantics](https://geth.ethereum.org/docs/interacting-with-geth/rpc/pubsub).

For the read-only state machine, a missing hash/receipt, timeout or provider
disconnect means **unknown/unobserved**, not zero fill or cancellation. A
reverted canonical receipt establishes failure of that transaction version;
it does not prove the order was never filled by a different transaction. A
replacement must be resolved together with its competing versions. An
unresolved observation at the window end remains censored in the report.

## Support and evidence matrix

| Area | Established from sources/code | Still required before executable use |
|---|---|---|
| Contract family | Configured destinations correspond to official CTF Exchange V2 deployment list | Runtime/source binding for both exchanges and relevant adapters |
| Direct call ABI | Entry tuple and dynamic signature known | Strict decoder tests and exact round-trip validation |
| Maker partial fills | Per-leg amount plus integer-ratio calculation known | Real receipt equality for BUY/SELL, repeated orders, multiple makers |
| Taker fills | Complementary aggregation differs from the input ceiling | Replay all-complementary and mixed mint/merge; account for actual settlement |
| Fees | Separate collateral fees; BUY/SELL net cash differs | Exact event/cash comparison and deployed fee behavior |
| Order identity | EIP-712 deployment-bound hash | Hash equality against contract/event evidence |
| WS/REST bridge | Local Activity lacks a universal per-fill key | Multiplicity, aggregation and conflict handling, with no double execution |
| Pending availability | Provider-local mempool, no replay guarantee | Target-account coverage, full-decode coverage and paired lead-time distribution |
| Pending failure | Absence alone is not failure | Replacement/reorg/drop/revert classification and safe account policy |
| Production | Research makes no execution call | Separate reviewed implementation and explicit activation decision |

Unknown shapes count toward the coverage denominator. Unsupported V1 calls,
wrapper batches, malformed arrays, unexpected contract code and ambiguous
Activity joins must be visible categories rather than silently dropped samples.

## Mixed settlement arithmetic: event amounts versus wallet deltas

The following is an algebraic derivation from the pinned contract, conditional
on the expected exact ERC20/ERC1155 transfers and one-for-one binary split/merge
semantics. It predicts a **successful call's events**, not whether the pending
call will succeed. Unknown token/adapter behavior, contract versions, callback
effects or unexpected identities require state-aware simulation/receipt review
and remain unsupported by this derivation.
Wallet-net expressions below describe the taker leg with distinct counterparties
and fee receiver. If one wallet appears in multiple maker/taker roles or is a
fee receiver, aggregate every attributed transfer before claiming its total
wallet delta; do not treat one event as the wallet's entire transaction.

Use atomic integer units throughout. For maker leg `i`, define:

```text
m_i = makerFillAmounts[i]
t_i = floor(m_i * makerOrders[i].takerAmount / makerOrders[i].makerAmount)
f_i = makerFeeAmounts[i]
F   = takerFillAmount
f_T = takerFeeAmount
B   = indices of BUY maker orders
S   = indices of SELL maker orders
```

Keep separate leg entries when an order occurs more than once; floor each leg
before summing. Never substitute floor-of-sum. A zero denominator, invalid enum,
overflow, invalid token pairing or failed fee/limit validation invalidates the
prediction rather than producing a guessed number.

### BUY taker with at least one BUY maker: mint or mixed mint/exchange

Let `C0` be exchange collateral immediately before this call pulls taker funds.
SELL makers deliver the taker's outcome shares. BUY makers buy the complement;
splitting collateral creates both outcomes. The derived amounts are:

```text
Q = sum(S, m_i) + sum(B, t_i)                    # taker gross shares received
event makerAmountFilled = F                     # taker event principal
event takerAmountFilled = Q
event fee = f_T
R_cash = C0 + F + sum(B, m_i) - sum(B, t_i) - sum(S, t_i)
```

The taker initially transfers `F + f_T`. BUY maker fees are extra deposits;
SELL maker fees reduce maker proceeds; all maker fees plus `f_T` leave the
exchange before the received-share delta is measured. They therefore cancel
from `R_cash` and do not reduce `Q` under the stated assumptions.

`_settleTakerOrder` refunds the entire remaining maker-asset balance, so the
taker's own net collateral debit is `F + f_T - R_cash`, **not invariably**
`F + f_T`. Pre-existing collateral and surplus matter. An event-only report
must label `F` as event principal, not verified wallet net spending.

### SELL taker with at least one SELL maker: merge or mixed merge/exchange

Let `A0` be exchange holdings of the taker's outcome immediately before its
transfer. BUY makers pay collateral and receive the taker outcome. SELL makers
deliver the complement for merging. The derived amounts are:

```text
P = sum(B, m_i) + sum(S, m_i - t_i)              # taker gross collateral proceeds
event makerAmountFilled = F                     # taker event shares
event takerAmountFilled = P
event fee = f_T
R_shares = A0 + F - sum(B, t_i) - sum(S, m_i)
```

Maker fees again cancel before the collateral balance delta is measured.
The taker receives `P - f_T` collateral and a refund of `R_shares`; its net
share reduction is `F - R_shares`. Pre-existing collateral is excluded by
the before/after delta, but pre-existing maker-asset shares enter the refund.
Individual terms `m_i - t_i` are mathematical signed differences in this
derivation; implementation must reconstruct aggregate asset accounting without
unsigned underflow or silently accepting impossible balances.

### Complementary-only branch and validation boundary

If every maker has the opposite side, a different direct-transfer branch uses
`sum(t_i)` as executed taker making and `sum(m_i)` as executed taker taking,
requires executed making no greater than `F`, and updates remaining order
quantity by executed making. The mixed branch instead updates by `F` and
checks received assets against `floor(F * taker.takerAmount / taker.makerAmount)`.
Surplus/refund behavior must not be backported between these branches.

Pinned source locations for the derivation:

- [Trading.sol, SELL settlement and complementary aggregation](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Trading.sol#L106-L195).
- [Trading.sol, BUY settlement and entire-balance refund](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Trading.sol#L300-L388).
- [Trading.sol, mint/merge accumulation and maker distribution](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Trading.sol#L390-L537).
- [AssetOperations.sol, balance/transfer and binary split/merge dispatch](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/AssetOperations.sol#L20-L49).

Required verification cases include pure mint, pure merge, each mixed path,
multiple makers, per-leg rounding boundaries, nonzero maker/taker fees, taker
price improvement, unused taker input and nonzero exchange starting balances.
Compare event amounts and actual token/collateral deltas as separate assertions.
None of these formulas authorizes rewriting the production funds ledger.
