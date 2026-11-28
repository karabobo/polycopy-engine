# Phase 0 status

Status: **closed 2026-08-30; GHOST remains an optional read-only diagnostic.**

This document records evidence for Phase 0 of
[`@docs/COPY_ENGINE_BLUEPRINT.md` · 4. Phase 0: Independent Baseline and Venue Repair](COPY_ENGINE_BLUEPRINT.md#4-phase-0-independent-baseline-and-venue-repair). A build, a passing
lock test, or a healthy connection is not permission to place an order.

## Completed local safeguards

- The project has an explicit Rust baseline and a versioned lockfile.
- `EngineLock` acquires a non-blocking, exclusive advisory lock next to the
  configured copy database. A second process fails at startup instead of
  sharing fixed-lane ownership of an account/token.
- The cross-process regression test proves both rejection while the first owner
  holds the guard and release after that guard is dropped.
- A pure receipt boundary keeps requested, accepted, filled, and remaining
  quantities distinct. Its FAK zero-fill and partial-fill regressions prevent
  a requested quantity from becoming a phantom filled quantity.
- The strict read-only Intl CLOB boundary uses the official SDK's single-token
  conditional-balance query. A query failure remains typed failure, never zero
  position; it has no order-writing method.
- The GHOST verifier compares the same strict CLOB reads with a manual snapshot
  of collateral and configured outcome-token balances. It accepts only
  non-negative, non-duplicated snapshot entries, applies exact comparisons, and
  marks any mismatch or query error unclean. It has no order, credential,
  persistence, or retry surface.
- The `ghost_verify` command can derive an existing L2 API credential from the
  local signing key or accept a complete pre-existing L2 credential set. It
  refuses partial configuration, never uses API-key creation, prints only row
  status, and exits non-zero for an unclean verification.
- The complete optional SDK feature compiles and its safety regressions pass
  locally with `cargo test --all-features` and `cargo build --release --all-features`.
- Git excludes credentials, local database files, raw wallet evidence, and
  signed-order artifacts. Redacted Markdown reports remain reviewable.

## Phase 0 close-out

1. Completed a GHOST-only, read-only CLOB check with authenticated collateral
   and strict token balances matched against a timestamped manual wallet
   snapshot. Redacted result recorded in
   [`@docs/PHASE_0_GHOST_REPORT.md` · Exact comparison](PHASE_0_GHOST_REPORT.md#exact-comparison): collateral and one
   outcome token both matched exactly for a Gnosis Safe account.
2. The account owner approved closing Phase 0 on 2026-08-30 per the
   financial-correctness gate review (see `@docs/PHASE_0_GHOST_REPORT.md` — “Decision”).

## Scope

Phase 0 records baseline safeguards and GHOST behavior. It does not determine
whether persistent execution may start. Persistent execution remains governed
by its runtime configuration, budget limits, fuse, and query-first
reconciliation behavior.
