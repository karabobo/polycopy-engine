# Historical archive index

Time-bound evidence, diagnoses and superseded designs. Keep these at their
existing paths; old "live", "pending" or "unsubmitted" wording is historical.
Retired `persistent_control` subcommands and the former `copy_run` feature name
(now `persistent`) may still appear in these documents as they were at the time.
Current records live in [`PLAN.md`](../../PLAN.md), [`RELEASES.md`](../../RELEASES.md)
and the current topic docs in [`docs/README.md`](../README.md).

- Phase evidence: [`@docs/PHASE_0_STATUS.md` · Phase 0 status](../PHASE_0_STATUS.md#phase-0-status),
  [`@docs/PHASE_0_GHOST_REPORT.md` · Phase 0 GHOST verification report](../PHASE_0_GHOST_REPORT.md#phase-0-ghost-verification-report), [`@docs/PHASE_0_5_CANARY_REPORT.md` · Phase 0.5 CLOB submission-safety canary](../PHASE_0_5_CANARY_REPORT.md#phase-05-clob-submission-safety-canary),
  [`@docs/PHASE_7_VERIFICATION.md` · Phase 7: end-to-end verification](../PHASE_7_VERIFICATION.md#phase-7-end-to-end-verification).
- Design history: [`@docs/LIVE_EXECUTION_HANDOFF.md` · Live execution handoff spec](../LIVE_EXECUTION_HANDOFF.md#live-execution-handoff-spec),
  [`@docs/DRADIS_REFERENCE_BASELINE.md` · DRADIS reference baseline](../DRADIS_REFERENCE_BASELINE.md#dradis-reference-baseline),
  [`@docs/archive/ops-panel-implementation.md` · Historical panel implementation plan](ops-panel-implementation.md#historical-panel-implementation-plan).
- Superseded alternative: [`@docs/BLOCK_ANCHORED_COLLATERAL.md` · Block-anchored collateral snapshot and spend coverage](../BLOCK_ANCHORED_COLLATERAL.md#block-anchored-collateral-snapshot-and-spend-coverage).
- [`@docs/archive/concurrency-review-history.md` · Concurrent runner review evidence](concurrency-review-history.md#concurrent-runner-review-evidence) preserves
  findings and retractions; permanent shadow-spend rules there were superseded.
- Diagnoses and handoffs: [`@docs/canary-production-drift-diagnosis.md` · Canary/production BUY-path drift diagnosis](../canary-production-drift-diagnosis.md#canaryproduction-buy-path-drift-diagnosis),
  [`@docs/fixed-shares-sizing-handoff.md` · Fixed-shares BUY sizing, and same-market balancing: handoff](../fixed-shares-sizing-handoff.md#fixed-shares-buy-sizing-and-same-market-balancing-handoff),
  [`@docs/fixed-shares-overfill-and-price-floor.md` · Fixed-shares BUYs can fill far above their target: one fix, one retracted](../fixed-shares-overfill-and-price-floor.md#fixed-shares-buys-can-fill-far-above-their-target-one-fix-one-retracted),
  [`@docs/leader2-strategy-redesign-handoff.md` · Leader 2 strategy redesign: proportional sizing, no per-direction cap, maker-only execution](../leader2-strategy-redesign-handoff.md#leader-2-strategy-redesign-proportional-sizing-no-per-direction-cap-maker-only-execution),
  [`@docs/gtd-market-end-lookup-bug.md` · Post-only GTD maker retry: end_date_iso does not mean what the code assumes](../gtd-market-end-lookup-bug.md#post-only-gtd-maker-retry-end_date_iso-does-not-mean-what-the-code-assumes),
  [`@docs/gtd-maker-expiry-too-short.md` · GTD maker fallback is now 100% non-functional: GTD_MAKER_EXPIRY violates the venue's real minimum](../gtd-maker-expiry-too-short.md#gtd-maker-fallback-is-now-100-non-functional-gtd_maker_expiry-violates-the-venues-real-minimum),
  [`@docs/maker-only-wrong-market-identifier-bug.md` · maker_only path calls market_spec_for_gtd with token_id instead of condition_id](../maker-only-wrong-market-identifier-bug.md#maker_only-path-calls-market_spec_for_gtd-with-token_id-instead-of-condition_id),
  [`@docs/maker-only-post-only-crosses-book-bug.md` · maker-only GTD orders always cross the book at exact best_ask, halting the whole service](../maker-only-post-only-crosses-book-bug.md#maker-only-gtd-orders-always-cross-the-book-at-exact-best_ask-halting-the-whole-service),
  [`@docs/poll-resting-gtd-404-permanently-blocks-startup.md` · poll_resting_gtd's unhandled 404 permanently blocks service startup, with no existing recovery path](../poll-resting-gtd-404-permanently-blocks-startup.md#poll_resting_gtds-unhandled-404-permanently-blocks-service-startup-with-no-existing-recovery-path),
  [`@docs/size-ratio-maker-only-share-scale-bug.md` · size_ratio sizing produces 4-decimal share counts that every maker-only GTD order rejects](../size-ratio-maker-only-share-scale-bug.md#size_ratio-sizing-produces-4-decimal-share-counts-that-every-maker-only-gtd-order-rejects).
- Signal-rate observation: [`@docs/LEADER2_RECENT_ACTIVITY_2026-11-02.md` · Leader2 最近成交频率 — 2026-11-02](../LEADER2_RECENT_ACTIVITY_2026-11-02.md#leader2-最近成交频率--2026-11-02)
  (seven-day Activity trade counts behind the PERF-08 planning/dispatch work).
- Deployment preflight example: [`@docs/DEPLOYMENT_PREPARATION.md` · Deployment preparation — Activity WS pool](../DEPLOYMENT_PREPARATION.md#deployment-preparation--activity-ws-pool)
  (2026-10-25 preflight, migration checklist and rollback procedure).
