# Phase 0.5 CLOB submission-safety canary

Status: **historical record; the `canary_probe` tool was retired in EXEC-02
(2026-11-27).** The records document the then-built envelope, duplicate,
lookup, and receipt behavior and remain evidence for that construction version.
They are not a prerequisite for starting persistent execution. The probe's
source is in Git history before the EXEC-02 removal.

This report documents the CLOB behavior relevant to recovery design. A
`submitting` or `uncertain` attempt still follows the query-first,
`needs_reconcile` path when lookup is unavailable or contradictory.

Never commit private keys, API credentials, full signed envelopes, raw request
bodies, or unredacted wallet addresses here. Put any raw operational material
under the ignored `canary-artifacts/` directory and retain it only according to
the operational security policy.

The command was `cargo run --locked --features intl_clob --bin canary_probe`;
its full environment variable list was in the README before EXEC-02 removed
the tool. It was a dry run — it builds and signs but never submits —
unless `POLYCOPY_CANARY_CONFIRM_SUBMIT=yes` is set by the operator in their
own shell. Nothing else can set that variable. Set
`POLYCOPY_CANARY_CONFIRM_DUPLICATE=yes` in the same run to also submit a
second, independently-signed copy of the identical order for `@docs/PHASE_0_5_CANARY_REPORT.md` — “Result 2: byte-identical duplicate submission”.

## Construction-version attestation

`canary_run.rs` and production `prepare.rs` intentionally retain separate SDK
order builders. Before either builder is invoked, the all-features test
`canary_production_construction_contract` compares their independent amount
contracts: BUY is a cent-denominated maker-side USDC budget and SELL is a
maker-side share quantity. This protects against the specific drift where one
path independently rounds `qty` and `price` while the other does not; it does
not claim the two builders are the same implementation.

Every newly persisted `canary-artifacts/<label>/spec.json` contains
`build_git_commit` and `construction_fingerprint`. The fingerprint is a
build-time change detector over the two construction paths and their shared
amount contract, not a cryptographic integrity assertion. A future reviewer
must record both values alongside the live result and verify they match the
release being diagnosed. A missing or `unknown` value means the canary cannot
attest to a production build's construction version.

When an operator runs a deliberately tiny BUY canary, it must use a
cent-denominated `POLYCOPY_CANARY_SIZE` USDC budget and retain its `spec.json`
so the result can be attributed to its construction version.

## Authorization and bounds

- Date and operator: 2026-08-31, account owner, run from a remote host (local
  network could not reach the venue that day)
- Account identifier (redacted): `gnosis_safe-...255E`
- Market / outcome token (redacted): "Will the Fed increase interest rates by
  25 bps after the September 2026 meeting?" — Yes outcome
- Maximum notional and quantity: requested `size=5`, limit `price=0.55`
  (intended cap ≈ $2.75)
- Time-in-force (must be explicit): FAK
- Approval record: account owner set `POLYCOPY_CANARY_CONFIRM_SUBMIT=yes`
  themselves and ran `canary_probe` on their own remote server

## Result 1: lookup after interrupted response

- Deliberately interrupted client-side response method: not deliberately
  interrupted this run. The submission response was received normally and
  its `order_id` persisted. The immediately-following `GET /data/order/{id}`
  lookup then failed on its own, providing
  evidence for the same class of problem a genuinely lost response would
  present.
- Persisted envelope fields used for deterministic lookup: `token_id`,
  `side`, `price`, `size` were persisted to `canary-artifacts/<label>/spec.json`
  before signing or submission, per the "never rebuild an attempt" rule.
- Lookup endpoint / filters: `GET /data/order/{order_id}` (by known ID),
  re-queried both immediately after submission and again roughly six hours
  later; `GET /data/orders?asset_id=...` (blind field-based listing),
  queried at the same later time.
- Result and returned order identifier: order id
  `0xc6190561e9d5908ce5c1c3a0fc11e8f6bd140329dd41a33413fc1409204f6be5` is
  known from the original successful submission response.
  - Immediately after submission: `GET /data/order/{id}` returned
    `404 Not Found — Unable to find requested resource`.
  - ~6 hours later: the **same** `GET /data/order/{id}` call **succeeded**,
    returning the full matched order (`status: Matched`,
    `size_matched: 5.28846`, `price: 0.55`, `original_size: 5`, ...) — i.e.
    this is an **indexing/consistency delay**, not a permanent gap. The
    order became findable by ID some time after it matched.
  - At that same later time, `GET /data/orders?asset_id=<token>` (no
    `order_id` filter — the "I don't know the order_id" case) returned
    **zero orders**, even though the submitted order unambiguously exists and
    is matched. This endpoint appears scoped to currently-open/resting
    orders only, not historical/matched ones, regardless of how long has
    passed.
- Is the lookup deterministic? **Only if the order ID is already known, and
  only after waiting out an unknown indexing delay (confirmed to clear
  within ~6 hours; the actual minimum delay is unmeasured).** The blind,
  field-based path this project would need if the order ID itself were lost
  (e.g. a crash before the submission response was ever read) **does not
  recover a matched order** through this endpoint — it only lists open
  orders. Practical implication for later phases: persisting the order ID
  the moment it is known (before any further processing) is load-bearing,
  because the asset_id-filtered listing is not a viable fallback for a
  truly lost order ID once the order has matched. An `uncertain` attempt
  whose response was genuinely never received cannot currently be resolved
  by polling either lookup endpoint with only the persisted pre-submission
  envelope fields; a different recovery mechanism (e.g. a trade-history
  endpoint or on-chain confirmation) would need to be identified before
  that gap can be closed.

## Result 2: byte-identical duplicate submission

**Tested live and answered on 2026-09-01**; see `@docs/PHASE_0_5_CANARY_REPORT.md` — “Live result (2026-09-01)”.

The necessary precondition — that two independent
`sign()` calls over one built `SignableOrder` (same salt, cloned before
signing) produce byte-identical `SignedOrder` JSON — was confirmed in
multiple dry runs, both locally and on the remote host, before any live
attempt. The actual venue-side behavior when the same signed bytes are
submitted twice (idempotent response, deterministic rejection, or two
independent fills) has not yet been observed.

Three further live attempts were made specifically to test this (labels
`fed-25bps-dup-test-2026-08-31`, `fed-25bps-dup-test-2-2026-08-31`, and
`mancity-win-diagnostic-2026-08-31` — the last on a completely unrelated
market: an EPL soccer moneyline, different neg-risk group, ~250x lower 24h
volume than the Fed market). All three had their *first* submission rejected
before any order was created:
`503 Service Unavailable, {"error":"trading is disabled"}`. No `order_id`
was ever returned in any of them, so each is a clean, unambiguous rejection —
not an `uncertain` case per invariant #6 — and the tool correctly did not
proceed to the duplicate-submission step in any of the three.

Root cause, confirmed via Polymarket's own public status page
(status.polymarket.com): a **platform-wide CLOB trading outage**, unrelated
to this account or either market. Incident timeline (times as posted, UTC):
14:23 investigating, 14:30 trading paused platform-wide pending fix (with a
cancel-only period before any resumption), 16:29 ETA revised to ~10:00 next
resumption target, 17:40 ETA revised again to 11:00 for full resumption with
"at least 15 minutes" of cancel-only immediately before that. All three
canary attempts fall inside this window. This supersedes an earlier, incorrect
working theory in this report (that the rejection might reflect a
post-first-trade account review or a market-specific hold) — the account
was independently confirmed not to be in `closed_only` mode
(`BanStatusResponse { closed_only: false }`) and a second, unrelated market
also failed identically, which is only consistent with a venue-wide cause.
This question remained open and required a further live attempt made after
Polymarket confirmed the incident was resolved (not merely during its
cancel-only window) — a decision for the account owner, not something to
retry automatically or on a timer.

### Live result (2026-09-01)

- Label: `order-id-verify-2-2026-09-01`. Market: "Will Arsenal FC win on
  2026-08-31?" (EPL, Aston Villa vs. Arsenal), a different market from the
  original Fed canary and from all three outage-blocked attempts recorded in `@docs/PHASE_0_5_CANARY_REPORT.md` — “Result 2: byte-identical duplicate submission”.
  BUY, `price=0.66`, `size=5`, FAK.
- First submission: **matched in full.** `order_id
  0x828d2fc088f1c10cb5723b77a59cdf9a53673520b1984fa0309dabe9cc90489e`,
  `status: Matched`, `success: true`, `making_amount=3.3`, `taking_amount=5`
  (filled exactly at the limit price this time — no better-price improvement
  like the original Fed run).
- Second submission (the byte-identical duplicate, same salt, independently
  signed): rejected with `400 Bad Request`:
  `{"error":"order
  0x828d2fc088f1c10cb5723b77a59cdf9a53673520b1984fa0309dabe9cc90489e is
  invalid. Duplicated."}` — the venue recognized the resubmitted order by its
  own ID and refused it outright.
- Classification: **deterministic rejection, not an independent second
  fill, and not an ambiguous/idempotent-echo response.** The venue holds
  enough state to recognize "this exact order already exists" and reject a
  literal resubmission of it — it does not silently accept, silently ignore,
  or execute it a second time. This is the safe outcome for the retry
  question this canary exists to answer: resubmitting the *exact same
  signed bytes* cannot double-fill.
- Scope of what this does and does not prove: this specific test resent the
  **identical signed envelope** (same salt) for an order that had already
  fully matched. It does not by itself prove what happens on a resubmission
  of an order that is still open/partially filled, nor what happens if the
  *content* differs from a prior attempt (a new salt for "the same" logical
  intent) — those remain distinct questions the current recovery design
  (query-first, never blind-resubmit) is built to avoid needing an answer
  to.

## Result 3: receipt fields

- Stable request, accepted, filled, remaining, and venue-status fields:
  `status` (`Matched`) and `success` (`true`) correctly reflected a full FAK
  fill. `making_amount` (`2.749999`, USDC spent) and `taking_amount`
  (`5.28846`, shares received) were both present and precise; `taking_amount`
  matched the independently observed strict token balance exactly
  (`5288460` raw units ÷ 10^6 = `5.28846`), with no observed settlement lag.
- Cumulative-versus-delta fill semantics: not distinguished yet — this was
  one single, immediately-resolved FAK fill, not a partial-fill-then-later-fill
  sequence, so cumulative-vs-delta accounting across multiple receipts for one
  attempt remains untested.
- Any contradictory or missing response fields: **`size` is not a literal
  share count for a BUY limit order.** The order requested `size=5` at limit
  `price=0.55`; it matched at a better price and returned `taking_amount=5.28846`
  shares for `making_amount=2.749999` — i.e. `size` combined with `price`
  behaved as a notional/budget cap (≈ size × price), not a fixed quantity of
  shares to acquire. A future lot-accounting implementation must read
  `filled_qty` from the venue's actual matched-shares field
  (`taking_amount` for a BUY) and must never assume it equals the requested
  `size`.

## Result 4: offline order-ID hash equivalence

- Date and operator: 2026-09-01, account owner, run from the same remote host
  as the original canary.
- Label: `order-id-verify-2026-09-01`. Same market/token, side, price, and
  size as the original successful run (`fed-25bps-live-2026-08-31`): BUY,
  `price=0.55`, `size=5`, FAK, token_id
  `63842529068710005716169325380315470359047749786610778647370693404952498013178`.
- What was compared: this project's own offline prediction
  (`src/venue/order_hash.rs`'s `expected_order_id`, computed from the signed
  order before any network call, by mirroring the SDK's internal EIP-712
  signing digest and the on-chain CTF Exchange contract's public `hashOrder`
  formula) against the ID the venue itself assigned to the order.
- Result: the market had moved since 2026-08-31 (best bid `$0.57` / best ask
  `$0.99` at time of check — a much wider spread than the original run), so
  the identical `price=0.55` no longer matched. The venue rejected the
  submission with `400 Bad Request`:
  `{"error":"no orders found to match with FAK order. FAK orders are
  partially filled or killed if no match is found.","orderID":
  "0x76480b8e5a6d653f7b7b15aa51504eb959c64ddcc1ea6f3f1bb6bfdd539afad7"}`.
  This project's `expected_order_id`, printed **before** submission, was:
  `0x76480b8e5a6d653f7b7b15aa51504eb959c64ddcc1ea6f3f1bb6bfdd539afad7`.
  **These are byte-identical.**
- Significance: this is the first live confirmation that this project's
  precomputed order-ID formula equals the venue's own assigned ID for a real
  order — and it held even for a rejected, zero-fill FAK (the venue clearly
  computes/assigns the ID before or independent of matching, not only after a
  fill). This directly answers, in the positive, the open question in
  `@docs/INTL_CLOB_SDK_BOUNDARY.md` — “Remaining diagnostic question” about whether a locally computed
  signed-envelope identifier matches the venue's own field.
- What remains open: this run proved equivalence against the
  order-submission response's `orderID` field for a rejected order. The `order-id-verify-2-2026-09-01` run in `@docs/PHASE_0_5_CANARY_REPORT.md` — “Live result (2026-09-01)” (2026-09-01, same day)
  additionally proved it for a **matched** fill: `expected_order_id` again
  matched `order_id` exactly, this time with `status: Matched, success:
  true`. That closes the practical question of whether this project's
  offline computation identifies a real order regardless of whether it
  matches or is killed.

## Result 5: authenticated trade-history exact-ID lookup

On 2026-09-02, the read-only canary mode queried the authenticated bounded
`GET /data/trades` history for the token used by the matched 1-USDC-maximum
FAK in Result 4. It found exactly the previously persisted precomputed ID in
the response's `taker_order_id` field and recorded status `Confirmed`.

This was deliberately a separate execution from the submission: the public
configuration contained `POLYCOPY_CANARY_VERIFY_TRADE_LOOKUP=yes` and the
expected ID, but neither order-submission confirmation key. The read-only
branch does not construct, sign, submit, retry, or duplicate an order.

The first attempt exposed two venue response-shape defects: empty strings in
the top-level and maker-order `fee_rate_bps` fields prevented the official
SDK from deserializing the trade page. Commit `b060ed7` vendors the official
0.7.0 SDK source at its documented upstream revision and narrowly defaults
only those optional fee metadata fields. Price, size, matched amount, order
IDs, status, and timestamps remain strict. The second read-only lookup then
succeeded. The deployed artifact is retained under the canary-artifacts
directory with the recovery-lookup-2 label.

## Findings and recovery policy

### Local recovery implementation (partially live-proven)

The engine now persists a precomputed expected `taker_order_id`, the exact
signed-order JSON, and the durable instant an attempt enters `submitting`. For
a response lost after the HTTP boundary, it performs a paginated authenticated
`GET /data/trades` read for the bounded token/time window. It accepts only an
exact `taker_order_id` match from a successful taker-side trade, records that
ID, and still requires the normal strict by-ID receipt query before lot
accounting. An empty or delayed history, error, unknown status, malformed
fingerprint, or contradictory duplicate data opens `needs_reconcile`; no path
resubmits an uncertain order.

Results 4 and 5 live-prove that the precomputed identifier equals both the
venue's matched-order submission ID and the authenticated trade-history
`taker_order_id` the recovery code actually reads.

- [x] Lookup is deterministic from persisted envelope data. **Proven for the
      exact precomputed-ID path in Result 5.** By-ID lookup
      works, but only after an unmeasured indexing delay (confirmed clear by
      ~6 hours; confirmed absent immediately after matching, and reconfirmed
      on 2026-09-01). The field-based fallback for a truly lost order ID
      (asset_id-filtered listing) does **not** find a matched order at all —
      it only lists open orders. A crash before the order ID is durably
      recorded is not currently recoverable by either lookup path alone.
- [x] Byte-identical duplicate behavior is safe for the intended retry
      policy. **Tested live on 2026-09-01** (Result 2, "Live result"):
      resubmitting the identical signed bytes for an already-matched order
      was rejected outright (`400`, `"invalid. Duplicated."`) — a
      deterministic rejection, never a second fill and never a silent
      idempotent echo. This specific test covered only a full resubmission
      of an already-fully-matched order; it does not by itself cover a
      resubmission while an order is still open/partially filled.
- [x] Receipt fields are sufficient for idempotent fill-delta accounting —
      `making_amount`/`taking_amount` are precise and matched the observed
      balance change exactly, **provided `filled_qty` is read from
      `taking_amount`, not from the requested `size`** (see `@docs/PHASE_0_5_CANARY_REPORT.md` — “Result 3: receipt fields”).
- [x] The exact lookup and recovery rule has a regression test.
      `CanaryLookupRecord::{found, not_found, query_failed}` in `canary.rs`
      retains separate records for found, completed-but-empty, and query-failed
      outcomes. In addition, the local HTTP regression
      `delayed_trade_history_page_with_empty_fee_metadata_is_strictly_readable`
      now reproduces the observed sequence: by-ID order lookup returns 404,
      the first authenticated trade-history page is a successful empty page,
      and the later page carries the exact `taker_order_id`. It also uses the
      empty top-level and maker-order fee metadata returned by the venue. The
      test proves that only the optional fee fields are normalized; the order
      ID and matched size remain precise inputs to strict recovery.

The probe now also has a separate, read-only
`POLYCOPY_CANARY_VERIFY_TRADE_LOOKUP=yes` mode. Given a persisted expected
order ID and the token, it queries authenticated trade history over a bounded
24-hour window and writes an exact `taker_order_id` match/miss/failure record.
It never builds, signs, submits, retries, or duplicates an order. Result 5
provides known-matched live evidence for the recovery diagnostic.

Historical decision: **passed after independent review on 2026-09-02.** The
reviewer found no blocker: the mock makes GET requests only, the optional-fee
normalization does not extend to accounting fields, and the exact-ID/no-
resubmission recovery rules remain intact. Current canary artifacts add
construction provenance for their respective builds.

This diagnostic does not alter persistent-service configuration. The known
limitation remains: an order ID lost before durable persistence is not
recoverable by the open-order listing, so recovery must continue to depend on
the persisted precomputed ID and fail closed otherwise.

## Share-capped FAK experiment

Open question this section will answer: when an FAK BUY is signed with
`size = q` shares and a `price = L` limit, does the venue deliver exactly
`q` shares, or more when the resting asks sit above `L`? The canary tool
now supports both the existing USDC-budget FAK BUY form and a
share-denominated FAK BUY form for a head-to-head live comparison. The
build that introduces this section did not place a live order; the owner
runs the canary from their own shell.

### Procedure

1. **Pick a liquid, long-dated market** (not a 5/15-minute window) whose
   asks span **several** price levels, so a limit above the best ask can
   fill at a strictly better price.
2. **Dry run** both forms against that token at `L = best_ask + 0.02` (or
   the nearest valid tick if 0.02 is not on the market tick):
   - `POLYCOPY_CANARY_BUY_FORM=usdc` with `POLYCOPY_CANARY_SIZE=5*best_ask`
     USDC.
   - `POLYCOPY_CANARY_BUY_FORM=shares` with `POLYCOPY_CANARY_SIZE=5` shares.
3. **Live run** each form once with
   `POLYCOPY_CANARY_CONFIRM_SUBMIT=yes`. The worst-case spend for both
   forms is bounded by an in-code `5` USDC ceiling
   (`canary_run::max_canary_spend_usdc()`) and is checked before any
   signing call. The duplicate-submission flag is **refused** when the
   form is `shares` (`DuplicateRefusedForSharesForm`); this experiment
   runs a single submission per form.
4. **Verify** by running
   `POLYCOPY_CANARY_VERIFY_TRADE_LOOKUP=yes` with the persisted expected
   order ID and cross-checking against the account's public on-chain
   activity.
5. **Answer** in the results table:
   - `usdc` form: how many shares did the venue return for the budget?
   - `shares` form: did the venue return exactly `q` shares, or more?
   - Both: which `makingAmount`/`takingAmount` did the venue report?

### SDK path used for the `shares` form

The canary's `build_signable_order` uses the same builder path that the
production executor would use if it ever switched ratio FAK BUYs to the
share-denominated form: `clob::Client::market_order()` with
`.token_id(...)`, `.side(Side::Buy)`, `.price(L)`,
`.amount(Amount::shares(q))`, `.order_type(OrderType::FAK)`, then
`.build()`. That builder is the only signed-order route mapped to
`ClobOrderAmount::BuyTakerShares` in `src/copytrading/prepare.rs`. The
SDK's market builder then encodes the order with `takerAmount = q` and
`makerAmount = q × L` (truncated to the tick + lot precision), which the
venue treats as a regular FAK at limit `L` spending the maker side up
to `q × L` to obtain exactly `q` taking side. Whether the venue actually
caps the filled shares at `q` when it matches a better price is exactly
the empirical question recorded in `@docs/PHASE_0_5_CANARY_REPORT.md` — “Results”.

### Results

| Date | Label | Token | Form | L | q (or USDC) | Spend USDC | Shares filled | Filled < q? |
|---|---|---|---|---|---|---|---|---|
| _to be filled by the owner_ | | | | | | | | |

