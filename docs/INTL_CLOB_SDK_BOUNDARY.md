# Polymarket Intl CLOB SDK boundary

## Chosen dependency

The project uses a local source snapshot of official Rust SDK
[`polymarket_client_sdk_v2` 0.7.0](https://crates.io/crates/polymarket_client_sdk_v2/0.7.0). `@docs/VENDORED_DEPENDENCIES.md` — “`polymarket_client_sdk_v2`” records its upstream commit and narrow compatibility patch.
`@Cargo.toml` enables SDK `clob` for venue access and `data` for Activity REST
ingestion; the engine features control which surfaces are compiled.

The SDK's documented CLOB module exposes authenticated balance/allowance,
single-order, filtered-order-list, and authenticated trade-history operations.
The official order-management docs confirm lookup by order ID and open-order
filters by order ID, condition ID, or outcome token. The FAK trade-history ID relationship was an initial canary question.
Historical live observations are recorded in `@docs/PHASE_0_5_CANARY_REPORT.md` — “Result 5: authenticated trade-history exact-ID lookup”; they establish the tested construction, not an unconditional venue guarantee.

Sources:

- [Official Rust SDK repository](https://github.com/Polymarket/rs-clob-client-v2)
- [SDK 0.7.0 CLOB module documentation](https://docs.rs/polymarket_client_sdk_v2/0.7.0/polymarket_client_sdk_v2/clob/)
- [Official order-management documentation](https://docs.polymarket.com/trading/manage-orders)
- [Official trading quickstart](https://docs.polymarket.com/trading/quickstart)

## Phase 0 adapter surface

`IntlClobReadAdapter` accepts an already-authenticated SDK client and calls the
SDK's balance-and-allowance endpoint for collateral or exactly one conditional
outcome token. It returns the venue balance or a typed error. It never converts
an error into `0`, and it cannot list a mutable active-token set as a substitute
for a strict query.

`GhostVerifier` is a pure orchestration layer over those strict reads. It
compares each response with a timestamped manual snapshot using exact decimal
equality; a mismatch or a query failure makes the report unclean. It continues
only to collect a complete read-only diagnostic report, never to retry or change
venue state. The completed historical verification record is
[`@docs/PHASE_0_GHOST_REPORT.md` · Phase 0 GHOST verification report](PHASE_0_GHOST_REPORT.md#phase-0-ghost-verification-report).

The `ghost_verify` command either supplies pre-existing L2 API credentials or
uses the SDK's explicit derive-only endpoint to recover an existing credential
from the signing key. It never uses the SDK's create-or-derive path, which can
create an API key before falling back to derivation. The GHOST path reads balances using existing credentials; it does not create
keys, update allowances or place orders. The separate execution adapter is
`@src/venue/intl_clob_exec.rs` (`IntlClobCopyAdapter`).

`IntlClobReadAdapter` also exposes `GET /data/trades` through a strict,
paginated authenticated read for one outcome token and a bounded time window.
It returns raw `AccountTrade` observations including `taker_order_id`, role,
side, status, price, size, and match time. A query or pagination failure remains
an error and cannot be treated as empty history. The reader returns observations; matching is handled by
`@src/venue/trade_history_recovery.rs`. FAK recovery matches the persisted
precomputed ID to `taker_order_id` for the taker role. GTD recovery matches the
accepted maker order ID inside `maker_orders`, with the corresponding role,
side and quantity checks. Missing, conflicting or failed evidence remains
blocked for reconciliation.

This surface intentionally has no API for order construction, signing,
submission, cancellation, retries, automatic envelope lookup, or credential
persistence. No test contacts Polymarket; the tests use an in-memory strict
reader to lock the error-versus-zero and fail-closed recovery contracts.

## Remaining diagnostic question

Phase 0.5 can observe deterministic post-boundary lookup and byte-identical
duplicate-envelope behavior with an explicitly authorized tiny canary order.
Regardless of whether that diagnostic is run, unknown submissions must
only query and then enter `needs_reconcile`.
