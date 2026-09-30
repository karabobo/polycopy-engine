---
type: impact
context: order-latency-reduction, baseline ac74276
---

## Target
Owner's six ordered steps in `/Users/karabobo/Documents/polycopy-engine/docs/order-latency-reduction.md`.

## Dependents
- Persistent runner: batch ordering, tick-scoped collateral, ingestion lifecycle.
- Orchestration: shared by persistent runner, bounded copy_run, and tests; preserve submission marker/deadline/budget ordering.
- EnvelopePreparer: FAK and GTD builders, local signing, SDK metadata caches.
- IntlClobReadAdapter and StrictAccountBalanceReader: sizing and fallback collateral gates, fake readers.
- Ingest runtime/activity WS: persistent execution and observation tools; notifications carry no work.

## Affected Stories
No release-plan story index exists at this baseline. Implement owner steps 1 through 6 in sequence.

## Test Coverage
Existing baseline: all-feature tests and clippy pass. Add timing coverage for FAK/maker BUY, one-response collateral/error/allowance coverage, paused-time concurrent lookups, hot-before-polls plus serialization/fuse tests, ingestion wakeups, and advisory prefetch/cache tests.

## Risk: High
Shared financial execution interfaces. Decision persistence, immutable envelopes, strict collateral freshness, query-first uncertainty, budget/fuse/deadline checks, pricing/sizing, and single executor must remain unchanged. No production orders or deployment in this task.

## Implementation sequence
1. Measure stages using monotonic clocks; separate submit/reply wall clocks from persisted runner `now`.
2. Combine balance/allowance response within existing tick lifetime (no TTL cache).
3. Sequential hot work before cold polls; preserve per-token exclusivity and fuse behavior.
4. Concurrent collateral and SDK metadata reads, before sizing, against the signing client.
5. Ledger-only realtime wakeup.
6. Timeout-bounded advisory ingest prefetch and separate recurring-market metadata warmer.

## Recommended action
Tests first at each step. Keep owner architecture/infrastructure decisions out of scope. Report measured production improvements only after owner's deployment and collection, not from unit tests.
