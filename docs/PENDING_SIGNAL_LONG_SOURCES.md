# Target-account pending study: source and provider checks

Date: 2026-10-25. Study base: `eb721fb`. This document supports two isolated
observation stages: approximately 12 minutes for the original target accounts,
then 45 minutes with additional active BTC 5-minute research addresses. It does
not authorize production execution, configuration changes, accounts, purchases
or removal of financial gates. Earlier amount
derivations and limitations remain in [`@docs/PENDING_SIGNAL_SOURCES.md` · Pending signal: primary-source findings](PENDING_SIGNAL_SOURCES.md#pending-signal-primary-source-findings).

## Version pins and hash reconstruction

Pin Polymarket CTF Exchange V2 to
`ccc0596074f4dfd62c944fbca4de252893b82b4b`. Its Solady submodule is pinned to
`acd959aa4bd04720d640bf4e6a5c71037510cc4b`. Do not use the current head of a
different Polymarket exchange repository or unpinned signature library.

The EIP-712 digest uses:

```text
domainType = EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)
name = Polymarket CTF Exchange
version = 2
domain = keccak256(abi.encode(keccak256(domainType), keccak256(name),
                             keccak256(version), chainId, exchange))
orderType = Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)
structHash = keccak256(abi.encode(keccak256(orderType), the 11 ordered fields))
orderHash = keccak256(bytes(0x19, 0x01) || domain || structHash)
```

The dynamic signature in the calldata tuple is excluded from the struct hash.
`uint8` values still occupy ABI words; reject out-of-range values rather than
truncating. `timestamp` remains the signed integer value, without second/ms
conversion. Domain chain and exchange must come from the verified observation
context. Hashes from the normal and negative-risk exchanges cannot be merged
without their domains.
[Polymarket Hashing](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Hashing.sol),
[order fields](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/libraries/Structs.sol),
[pinned EIP-712 implementation](https://github.com/Vectorized/solady/blob/acd959aa4bd04720d640bf4e6a5c71037510cc4b/src/utils/EIP712.sol#L139-L157).

For read-only corroboration, compare the locally derived hash to exact receipt
order hashes and, where available, the exchange's `hashOrder` and `eip712Domain`
at a pinned block. A matching hash does not validate a signature or remaining
fill capacity.

## Signature semantics and state

| Type | Nonempty signature rule | Additional dependency |
|---|---|---|
| EOA (0) | Recover the order digest to signer; signer must equal maker | Correct contract-compatible ECDSA decoding |
| POLY_PROXY (1) | Recover to signer; derived proxy wallet must equal maker | Exchange-captured proxy factory and implementation |
| POLY_GNOSIS_SAFE (2) | Recover to signer; derived Safe wallet must equal maker | Exchange-captured Safe factory, implementation and creation-code hash |
| POLY_1271 (3) | Signer equals maker, maker has code, contract signature check succeeds | Contract code/storage and ERC-1271 result at the pinned state |
| Empty signature, any valid type | Contract takes the preapproval branch | Exchange preapproved mapping at execution state |

Empty signature is therefore **not automatically malformed**. An observation
without the necessary state check is `signature_state_unknown`; it must not be
reported as either proven invalid or ready to execute. The proxy/Safe checks
are deterministic address checks in this exchange, not a generic query of a
wallet's current owner list. A successful signature check still leaves order
status, pauses, fee limits, token membership, balances and allowances unresolved.
[Signature branches](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Signatures.sol#L42-L167).

Proxy/Safe factory implementation values are read in the exchange constructor
and stored as immutables. Do not query today's factory implementation and assume
it is the value captured by the exchange. Prefer the exchange's
`getProxyImplementation`, `getSafeImplementation`, `getProxyFactory`,
`getSafeFactory` and its wallet-address getters for corroboration. The proxy
salt hashes the packed 20-byte signer; the Safe salt hashes the ABI-encoded
32-byte signer. Their creation bytecode recipes also differ.
[Factory capture and getters](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/PolyFactoryHelper.sol),
[proxy derivation](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/libraries/PolyProxyLib.sol),
[Safe derivation](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/libraries/PolySafeLib.sol).

Pinned Solady ECDSA accepts 64-byte compact and 65-byte signatures. For 65-byte
input it passes the supplied recovery byte to `ecrecover`; a local library must
not silently normalize unsupported recovery bytes into valid ones. Its recovery
function deliberately does not enforce low-s uniqueness. Signature bytes are
therefore unsuitable as dedup identities. Reproduce supported encodings, and
record unsupported encodings explicitly instead of altering them.
[Pinned ECDSA](https://github.com/Vectorized/solady/blob/acd959aa4bd04720d640bf4e6a5c71037510cc4b/src/utils/ECDSA.sol#L20-L76).

## Second exchange and adapter scope

The official deployment list names both exchange deployments as the same
`CTFExchange` implementation. Exchange-level event and amount arithmetic is
therefore a shared source model, subject to deployment binding; adapter addresses
and immutable asset configuration differ. Read each exchange's `getCollateral`,
`getCtf`, `getCtfCollateral`, and `getOutcomeTokenFactory` independently.
[Exchange asset bindings](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/exchange/mixins/Assets.sol).

The collateral adapter's binary split passes an equal amount of each outcome
back to its caller; merge takes equal amounts and wraps the corresponding
collateral back. Negative-risk overrides select position identifiers using
wrapped collateral and dispatch split/merge to the legacy negative-risk
adapter. This supports using the same conditional exchange-event formulas,
but is not proof that a particular pending call can execute successfully.
The separate negative-risk `convertPositions` path has a market fee and must
not be treated as ordinary `matchOrders` or decoded with the binary trade
formula. Unknown wrapper destinations remain outside direct-call coverage.
[Collateral adapter](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/adapters/CtfCollateralAdapter.sol#L60-L112),
[negative-risk overrides and conversion](https://github.com/Polymarket/ctf-exchange-v2/blob/ccc0596074f4dfd62c944fbca4de252893b82b4b/src/adapters/NegRiskCtfCollateralAdapter.sol#L59-L162).

## Public deployment verification evidence found

Read-only Sourcify v2 lookups for both configured exchange destinations returned
`creationMatch=match`, `runtimeMatch=match`, and compilation target
`src/exchange/CTFExchange.sol:CTFExchange`. Verification dates were 2026-04-06
and 2026-04-07. Both records specify Solidity `0.8.34+commit.80d5c536`, optimizer
enabled with 1,000,000 runs, EVM `prague`, and `viaIR=false`.

Seven source files in **each** verified record were compared byte-for-byte with
the pinned official GitHub files and were equal: `CTFExchange.sol`,
`Trading.sol`, `Hashing.sol`, `Signatures.sol`, `PolyFactoryHelper.sol`,
`Structs.sol`, and `Events.sol`.

An independent public RPC comparison completed at **2026-10-25 05:58:59 UTC**.
PublicNode and dRPC both reported chain 137 and agreed on the header for block
**96134917**, at least 128 blocks behind both initial heads. For both exchanges,
`eth_getCode` used EIP-1898 `blockHash` with `requireCanonical=true`; both
providers also rejected a synthetic impossible block hash as a negative control.
Each exchange returned 21,037 bytes, equal across the two providers and equal
byte-for-byte to that exchange's Sourcify `runtimeBytecode.onchainBytecode`.
Both providers' pinned header hashes remained unchanged when checked again
after the code reads. One earlier verification attempt encountered a read error;
the complete successful pass above followed a bounded retry.

This binds the observed exchange runtime to the public verified-source records
at that block. It does not independently recompile the source or bind adapter,
collateral or factory dependency runtimes, and it does not prove pending order
validity. Sourcify's `match` is not `exact_match`: the metadata-hash distinction
must be retained in reports. The response also supplies recompiled bytecode,
immutable references and transformation values. Equal bytecode between the two
different exchanges is not expected because immutable values differ. The
aggregate evidence is retained outside Git at
`/tmp/polycopy-pending-long/runtime-binding.json`; no wallet or contract addresses,
order or transaction hashes, or real token identifiers are copied into this
document.
[Sourcify API](https://docs.sourcify.dev/docs/api/),
[match classifications](https://docs.sourcify.dev/docs/exact-match-vs-match/).

Lookup recipe, substituting addresses from existing repository configuration
without committing real identifiers:

```text
GET https://sourcify.dev/server/v2/contract/137/<CONFIGURED_EXCHANGE>?fields=all
```

No verification submission was made, no contract called with a transaction and
no production credential was accessed for these public lookups.

## Activity amount precision and receipt-bound mapping

The observed historical endpoint is legacy `/activity`, with camelCase fields.
Its official reference describes `usdcSize` as the row's USDC amount and gives
`price` the JSON type `number`. The official Rust SDK models `size` and
`usdc_size` as `Decimal`, and `price` as optional `Decimal`, describing them as
token quantity, activity USDC value and per-token trade price. Neither source
specifies decimal places, rounding direction, an exact `size * price`
identity, or a general TRADE fee-inclusion formula. A Decimal consumer cannot
restore precision already omitted by the server.
[Legacy Activity reference](https://docs.polymarket.com/api-reference/core/get-user-activity),
[official Rust SDK, pinned](https://github.com/Polymarket/rs-clob-client-v2/blob/561830b9ee502c6e67cce314f0e53a80b8885b09/src/data/types/response.rs#L229-L259).

The official Python SDK describes amounts in USDC, shares in outcome units and
prices in USDC per share; its Activity model aliases `usdc_size` to `amount`.
This is a snake_case model for the newer feed, not a stronger precision or
fee contract for the sampled camelCase response. Third-party claims that every
Activity trade amount is fee-inclusive are not used as guarantees here.
[Official Python model, pinned](https://github.com/Polymarket/py-sdk/blob/7032ed06175b0bbea77b2d9e898bd9f252af2041/src/polymarket/models/data/activity.py),
[current v2 Activity reference](https://docs.polymarket.com/api-reference/feeds/list-account-activity).

A read-only recheck of the study's private historical artifact found **40 BUY
rows**. Matching the transaction, wallet, token and side produced a unique
receipt-validated leg subset with equal integer share quantity for every row.
In 33 rows, the persisted decimal `size * price` equalled event principal; in
7 it did not. Those seven absolute differences were between 0.00009 and
0.0030016 collateral micro-units. In all 40 rows, `usdcSize` equalled the
selected BUY principal plus fee exactly at the six-decimal unit scale. This is
sample evidence from persisted response values, not an API rounding contract,
a SELL result, or proof of whole-wallet net cash movement. The private artifact
is `/tmp/polycopy-pending-long/target-history-private.json`; its identifiers
must remain outside Git.

A conservative observation mapper should keep these distinct evidence levels:

1. **Static candidate:** reconstruct signed order identities and event-amount
   predictions from calldata, retaining execution-state and net-wallet-delta
   unknowns. Do not manufacture exact principal by rounding Activity price or
   presume that BUY principal plus fee is always wallet debit.
2. **Receipt-bound association:** require a successful receipt on the checked
   canonical chain, the allowed exchange emitter, and exact equality of decoded
   candidate legs with the receipt's order identities and integer event amounts.
   Within that transaction, match wallet, asset and side, then require a unique
   allocation of integer shares to legs. Preserve all ambiguous allocations.
   For these BUY samples, exact `usdcSize = sum(principal + fee)` is additional
   corroboration; tag it as the observed fee-inclusive amount rule. Record
   price-product residuals separately. Do not silently widen a tolerance or
   transfer this rule to SELL, rebates, conversions, mixed-role wallets or other
   feed versions. Multiple Activity rows must not independently consume the
   same fill leg; a transaction hash alone is never an execution dedup key.
3. **Wallet settlement:** require the appropriate asset-transfer evidence and
   complete attribution of refunds, fees and other roles before asserting net
   cash movement. Mixed mint/merge paths can refund pre-existing exchange asset
   balances; matching event amounts does not eliminate that state dependency.

These are proposed evidence rules, not a claim that all of them already run in
the collector. A receipt established after mining cannot retrospectively make
the earlier pending signal fully validated: retain separate arrival, static
decode and receipt-association times. A removed/reorged receipt invalidates its
association until revalidated. Nothing in Activity mapping authorizes releasing
our own order reservations or bypassing the existing funding proofs.

### Does Data API v2 expose an unambiguous fill identifier?

As checked on 2026-10-25, the official OpenAPI embedded in the `/v2/activity`
and `/v2/trades` reference pages does **not expose a per-fill ID, order hash,
log index or per-row sequence ID** in their ordinary trade-row schemas. The
official Python SDK's `Trade` and `TradeActivity` models at the pinned revision
above likewise have none. Two public read-only requests, one per endpoint,
each returned HTTP 200 and five rows; their raw field sets also lacked these
identifiers. The activity request selected `type=TRADE`; the trades request
used `taker_only=false`. This is a finding about these checked interfaces and
samples, not a claim that every Polymarket interface lacks such identifiers.
[Activity OpenAPI](https://docs.polymarket.com/api-reference/feeds/list-account-activity.md),
[Trades OpenAPI](https://docs.polymarket.com/api-reference/feeds/list-trades.md),
[SDK models](https://github.com/Polymarket/py-sdk/blob/7032ed06175b0bbea77b2d9e898bd9f252af2041/src/polymarket/models/data/activity.py).

Both feeds document a `(block_timestamp, sequence_id)` pagination seek anchor,
but `sequence_id` is not returned as a row field. `next_cursor` is an opaque,
signed next-page cursor, not a documented per-fill identity or a chain-log join
key. `transaction_hash` identifies settlement and can cover multiple fills;
the trade feed's taker-only default changes row selection, not identity.
Therefore switching these reads to v2 does not by itself replace the legacy
transaction/quantity/price association with a stable cross-source fill key.
The study's separate receipt-bound batch-group association remains relevant;
it is an observation implementation, not a production execution change. No
authentication, trading or API migration was attempted in this check.

## Free public WebSocket constraints

PublicNode lists Polygon Bor HTTP and WebSocket endpoints. Its public page did
not provide a numeric per-client pending throughput or connection/subscription
limit in the material checked. Availability is not an SLA or an unlimited-use
promise. Record bytes, gaps, close reasons, queue drops and rate-limit responses;
cap the observation duration and resource budget.
[PublicNode](https://www.publicnode.com/),
[Polygon endpoint page](https://polygon.publicnode.com/).

dRPC's rate-limit page states 120,000 CU/minute/IP under normal free-tier
conditions, potentially reduced to 50,400 during demand. Its current EVM
subscription page lists 20 CU for a subscription and 20 CU for a notification.
The older blog's 10/25 schedule is not the current documented table. Neither
page establishes the exact simultaneous subscription cap for the public Polygon
endpoint. Do not equate an account's advertised monthly allocation with a
guaranteed keyless public-endpoint allocation.
[Rate limits](https://drpc.org/docs/howitworks/ratelimiting),
[current EVM subscription table](https://drpc.org/docs/pricing/subscriptions/evm).

The prior smoke observed JSON-RPC code 36 with `Subscription limit exceeded`.
In the current observation's first approximately 189 seconds, there were five
RPC errors: **two code 36 subscription-limit responses and three code 15 public
endpoint rate-limit responses**. The early observation overlapped a pre-run;
that timing alone does not establish the cause or a numeric connection limit.
The sixth connection generation successfully subscribed at approximately 189
seconds, with no additional RPC errors at this interim check. Final duration
and later errors belong in the completed study report.

The actual collector closes the affected connection on any RPC error and
reconnects with exponential backoff, from about 3 seconds to a 60-second cap
plus jitter, within the overall observation deadline. It does **not** implement
the previously stated permanent stop on the first limit response. This is a
bounded observation retry policy, not evidence that a provider permits unlimited
retries or guarantees capacity. Record the refused intervals as coverage gaps;
do not infer capacity from the number of errors or add connections, accounts or
paid service to defeat a limit. Official dRPC guidance currently lists a
subscription-limit error under code 52, so numeric mappings must not be assumed
identical across gateways; retain both actual code and message.
[dRPC official error guidance](https://github.com/drpcorg/drpc-agent-skills/blob/main/skills/drpc-rpc/errors.md).

Where supported, combine the two exchange addresses in one `logs` subscription
and filter the maker topic to the watched wallets. This reduces irrelevant
notifications; it does not recover missed pending transactions. Hash-only
pending still requires bounded hydration and its own complete-signal timestamp.
Free-transport failure is a measured coverage limitation, never a reason to
claim completeness from the surviving provider alone.
