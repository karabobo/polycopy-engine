# Maker price floor implementation plan

Base: 43acbf4. Scope is the owner-provided maker-price-floor-below-leader specification.

## Risk: High
Shared configuration structs and two money-moving preparation callers. No live orders or service changes are authorized. No push.

## Dependents
- setup: validate the entire config before applying; insert/update/read policy.
- plan: immutable policy snapshot, including backwards-compatible defaults.
- orchestrate: fresh and immediate crossing retry preparation, rejection/reservation release, diagnostic inserts.
- ops/edit and ops/live_config: allow-list, validation, preview, database-to-editor round trip.
- migration: version 0021; preserve historical NULL rows.

## Plan and test coverage
1. Add a failing enforce-path integration test using the existing fake venue; prove no signing/submission and reservation release.
2. Add nullable migration and complete config/snapshot plumbing. Keep no-floor serialized snapshots unchanged where possible.
3. Evaluate exact Decimal gap after existing price/size checks before signing, using the immutable snapshot. Carry observations through a distinct pre-submit floor error; record pass/shadow/skipped best-effort with existing timeout.
4. Cover boundaries, shadow envelope equivalence/log formatting, fresh and crossing retry pass/fail, invalid config atomicity, panel round trip, migration from 0020, diagnostics failure.
5. Run cargo test --all-features --locked and cargo clippy --all-targets --all-features --locked -- -D warnings, review diff and commit locally.

No release-plan exists in this base. Existing orchestrate fake venue tests cover crossing retry, maker pricing, rejected reservations and diagnostic failures; setup tests cover config apply; migration tests cover checksums. Do not edit ui.rs or tools/notify.
