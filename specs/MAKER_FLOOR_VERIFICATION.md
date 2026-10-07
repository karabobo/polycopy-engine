# Maker price floor verification

Base: `43acbf4`; branch: `feat/maker-price-floor`.

## Gates run locally

- `cargo test --all-features --locked`: exit 0; 533 passed across all targets (496 library tests), 0 failed, 0 ignored.
- `cargo clippy --all-targets --all-features --locked -- -D warnings`: exit 0, no warnings.
- `git diff --check`: exit 0.
- Focused shadow test with `--nocapture`: captured stderr contains exactly one expected line:

```text
maker floor shadow: intent 1 attempt 1 leader=0.5472 maker=0.53 best_ask=0.54 gap=0.0172 max=0.015 would_skip=true
```

Logs on this machine: `/tmp/polycopy-maker-floor-tests.log`, `/tmp/polycopy-maker-floor-clippy.log`, `/tmp/polycopy-maker-floor-shadow.log`.
Build cache: `/Users/karabobo/Documents/polycopy-release-723/target` via CARGO_TARGET_DIR.

## Coverage

- First regression failed on the base with Resting instead of Rejected, then passed after implementation.
- Exact Decimal gaps: 0.5472 minus 0.54 passes; minus 0.53 skips; 0.545 minus 0.53 equals the maximum and passes.
- Shadow and disabled rule produce equal fake envelope fields except wall-clock expiry; prices, shares, budget, salt and signed payload match.
- Fresh enforce rejection signs/submits nothing, releases reserved quantity, records skipped and uses stable reason prefix.
- Crossing rejection makes immediate retry eligible; retry re-reads the changed book, either rejects without a second sign/submit or posts attempt 2. A skipped intent cannot retry again.
- Failed diagnostic inserts do not change enforce rejection. Existing successful-submit diagnostic-failure regression remains green. Existing 50 ms timeout is unchanged.
- Parser and apply reject malformed/out-of-range/overprecision floors, unknown modes and non-maker floors. Invalid apply leaves stored policy unchanged. Legacy repeated apply remains Unchanged.
- Intent snapshot preserves both settings despite subsequent live-policy changes; absent fields preserve legacy serialization.
- Panel export preserves fields and preview identifies both changes.
- Migration test creates a schema-0020 database, copies it with VACUUM INTO, migrates the copy, verifies old policy fields are NULL and snapshot columns are nullable; source stays at version 20.

## Self-review

- PASS correctness: one shared floor check before signing; fresh and retry callers perform existing pre-submit rejection.
- PASS performance: reuse policy already read by book prefetch; no new network request or normal-path database read for the check. Shadow uses the existing next-attempt lookup for its log.
- PASS security: no dependencies, credentials, production identifiers, deployment changes or remote operations added. SQL values remain bound parameters.
- PASS scope: pricing, sizing, retry bounds, timing format and uncertain-submission handling unchanged. `ops/ui.rs`, `ops/labels.rs` and `ops/checks.rs` only gain required None fields in test fixtures; no page layout, labels or notification changes.
- No independent reviewer agent was run; this is self-review plus local test evidence, not live venue verification.

## Migration and configuration

Migration: `0021_maker_price_floor.sql`. No live database was migrated.

Merge these keys into the existing leader-2 policy; retain all existing sizing, budget and tolerance values:

```json
{
  "maker_only": true,
  "maker_floor_below_leader": "0.015",
  "maker_floor_mode": "shadow"
}
```

This is a policy fragment, not a complete trading-config.json. No floor was enabled on a live account. No push was run. The main checkout's parked work was not modified.
