# Ratio FAK market-tick implementation report

Base: `23211e6`. Branch: `fix/fak-ratio-market-tick`.
Worktree: `/Users/karabobo/Documents/polycopy-fak-market-tick`.
No push, deployment, live order, main-checkout edit, or specs directory creation.

## Verification

Test-only RED commit: `2dd88cc` (parent `23211e6`).
`ratio_fak_intent_1326_market_tick_regression` failed on the old sizing implementation:

```text
intent 1: size_ratio 467.47 sh rounded to 467 sh for a cent-exact FAK at 0.01
assertion left == right failed
  left: 0.01
 right: 0.008
0 passed; 1 failed
```

The green fixture adds the new cache-reader field set to 0.001; the policy tick remains 0.01.

Commands run with `CARGO_TARGET_DIR=/Users/karabobo/Documents/polycopy-release-fees/target`:

- `cargo test --all-features --locked`: exit 0; 560 tests passed, 0 failed, 0 ignored (523 library tests plus 37 other tests).
- `cargo clippy --all-targets --all-features --locked -- -D warnings`: exit 0, no warnings.
- `git diff --check`: clean.

Local full logs: `/tmp/polycopy-market-tick-{red,tests,clippy}.log`.
Config RED log: `/tmp/polycopy-market-tick-config-red.log`; the old parser incorrectly accepted 0.0009. The old config already accepted 0.001; the change adds the requested lower bound to both parser and apply.

## Pricing and metadata

Ratio FAK BUYs read the shared SDK client's warmed `tick_sizes` cache through the new synchronous `cached_tick_size` / `cached_market_tick` accessors. `warm_token_metadata` already populates this cache via venue minimum tick metadata. `TickCollateralCache` forwards the lookup. Cache misses return None, never HTTP, and reject with `size_ratio FAK market tick metadata unavailable` before preparation/signing.

L and reference price round up on that tick. Policy clamp and below-one cap remain; an off-tick band result rejects rather than silently violating the band or signing an invalid price. Only the USDC budget rounds to cents. The existing cent-floor cap helper now selects the largest affordable two-decimal share target. All ratio FAK orders use BuyMakerUsdc, including budget = q * L and recovered decisions. The fee maximum uses the same market tick; tests distinguish 0.001 from policy 0.01.

Local counting-HTTP SDK test checks warmed cache hits and misses, shared read/signing cache, and actual construction/signing of USDC 3.27 at 0.008 without extra HTTP. It never submits an order.

Required examples pass:

| Shape | L | Reference | q | USDC |
| --- | --- | --- | --- | --- |
| 1326, 1000 bps | 0.008 | 0.007 | 467.47 | 3.27 |
| 1326, abs 0.01 | 0.017 | 0.007 | 467.47 | 3.27 |
| 1324, 1000 bps | 0.044 | 0.04 | 75 | 3.00 |
| 1326, min_price 0.01 | 0.01 | 0.007 | 467.47 | 3.27 |

The existing 84 @ 0.63 seven-percent-fee sizing/submission tests pass under production caps. No changes to their assertions or receipt finalization.

## Every changed existing expectation

- `a_size_ratio_buy_targets_leader_event_size_times_the_configured_ratio`: exact-share flag true -> false; q=15, budget=6 unchanged.
- `ratio_fak_cent_exact_decisions_pass_construction` renamed `ratio_fak_budget_decisions_pass_construction`. All six cases now expect the budget form. For size 38.46, ratio 0.2:
  - price 0.53: q 7 -> 7.69, budget 3.71 -> 4.07;
  - price 0.50: q 7.68 -> 7.69, budget 3.84 unchanged;
  - price 0.25: q 7.68 -> 7.69, budget 1.92 unchanged;
  - price 0.20: q 7.65 -> 7.69, budget 1.53 unchanged;
  - price 0.53, cap 3: q 5 -> 5.67, budget 2.65 -> 3.00. An extra 0.01 share exceeds the cap after cent rounding.
  - size 38.4 @ 0.50: q 7.68 and budget 3.84 unchanged, only form changes.
- `ratio_only_buy_keeps_persisted_shares_after_fak_no_match` and `ratio_wins_over_different_flat_target_after_fak_no_match`: shared helper now expects persisted/FAK/GTD q 7.69 instead of 7 and FAK budget 4.07 instead of 3.71.
- `ratio_fak_too_small_rejects_with_detail_before_any_attempt`: rounded quantities in the existing rejection text are 0.8/1.8 instead of 0/1. Still rejects below 1 USDC, with the same reason template and no attempt.
- `ratio_fak_market_minimum_only_gates_maker_fallback`: q 4 -> 4.8 and 5 -> 5.8. Attempt counts and minimum-share outcomes unchanged; GTD retains 5.8.
- `ratio_fak_tolerance_fallback_preserves_exact_gtd_cost`: q 7.5/7.6 -> 7.64; FAK budgets 3.60/1.14 -> 3.66/1.14. Exact GTD costs would be 3.6672/1.146. Both exceed the original FAK reservation, so the unchanged GTD guard now rejects with `GTD maker cost exceeds original FAK reservation`, leaving one FAK attempt instead of a second resting GTD. Tests cover both fallback market ticks. No GTD logic or guard was relaxed.
- Existing successful fake balance readers explicitly expose their already-assumed 0.01 tick. These are fixture metadata additions, not weakened assertions.

## Share-denominated FAK finding

A share-input FAK BUY can be constructed, but it is **not a proven hard cap on received shares**.

The vendored SDK `src/clob/order_builder.rs` supports a limit builder with size=q and order type FAK. The BUY amounts at lines 340-344 are taker=q, maker=q*L (subject to precision). Its market builder's `AmountInner::Shares` BUY branch at lines 600-603 produces the same economic amounts. There is no independent maximum-received-shares field in this signed envelope. At a better execution price p, a maker-budget-driven match can return more than q shares. Naming an SDK argument `size` or `Shares` does not establish a venue-enforced cap.

Official documentation inspected read-only:

- https://docs.polymarket.com/trading/orders/create.md : Limit Orders/API describes BUY makerAmount=price*size and takerAmount=shares. Market Orders/API describes BUY makerAmount=USD spend and takerAmount=makerAmount/maximum price. FAK cancels unmatched remainder; it does not document a separate maximum received shares guarantee.
- https://docs.polymarket.com/concepts/order-lifecycle : order lifecycle and FAK semantics.

Therefore: SDK construction exists; hard received-share cap is not established by these sources. Do not switch order form on that assumption. This change deliberately uses the required USDC budget form. No live canary was placed, so this is a source-based finding, not a new empirical venue guarantee. Existing overfill accounting tests remain intact.

## Unchanged and follow-up

Maker-only, fixed-share, notional sizing, partial-FAK no-fallback rule, GTD price selection/guards, durable envelope handling, uncertainty query-first handling, and finalization remain unchanged. No new hot-path I/O or dependency.

SELL still rounds on the policy tick. Market-tick SELL pricing is a separate follow-up.

Operational consequence: cent-floor FAK budgets can reject a subsequent GTD by less than one cent, as detailed above. Address only in a separate owner-approved reservation change. Owner still needs to set the intended leader min_price and relative tolerance; no live config was modified.
