# Dual Activity execution feeds

Activity WS and Activity REST both create executable signals. The on-chain path
remains audit/confirmation only. Both live feeds enter `apply_trade`, use the
same canonical fill identity, and share the existing planner, execution ledger,
policy, order construction, budgets, recovery and financial fuse.

## Canonical identity and durable planning

A canonical fill identifies transaction, leader alias, market, token, outcome,
side, normalized price and normalized size. Observation timestamps are not part
of identity. Distinct price/size fills in one transaction remain distinct;
indistinguishable fills still deliberately collapse rather than duplicate spend.
Each source records one observation per canonical fill. `realtime_observed`
continues to mean WS provenance, even when REST caused execution.

Migration **0026** adds an account/event planning queue and REST completion
cursors. Ingestion writes canonical event, source observation and queue entry in
one transaction. It does not enqueue an account/event with an existing intent,
including rejected or cancelled intents. Planning inserts the intent, consumes
the queue entry and monotonically advances its cursor in one transaction.
A failed write leaves either the previous state or the complete new state;
replay never needs an in-memory notification to recover the work.

The queue also covers an old audit event whose ID the planner has passed.
Migration does not enqueue historical REST audit rows; a new WS/REST observation
is required. Neither a duplicate nor a late confirmation changes the event's
first `observed_at`, refreshes the decision deadline, or bypasses signal-age,
activation, leader enablement, price, sizing or budget policy. An old signal is
rejected or cancelled through the same paths used for WS signals.

## REST polling and progress

Each enabled alias has its own polling task, timer, five-second whole-pass
limit and exponential failure backoff (up to sixty seconds). A slow/erroring
alias cannot delay another alias's two-second cadence or stop a healthy WS.
The supervisor refreshes enabled aliases every second and aborts removed tasks;
dropping it aborts all child tasks. Successful applies wake the runner and send
nonblocking token hints to the existing metadata warmer. No new network call is
added to the signal-to-submit path.

The existing public `/activity` client is retained. See the official
[Activity endpoint](https://docs.polymarket.com/api-reference/core/get-user-activity).
A pass fixes its end time, fetches every page before applying rows, then applies
rows chronologically. The REST cursor is keyed by leader and normalized alias,
advances through the completed request end, and overlaps by thirty seconds.
WS arrivals cannot advance it. An initial cursor bootstraps from the existing
canonical high-water mark, or activation when no history exists. This bootstrap
is not a claim to reconstruct all pre-rollout history.

Pagination is capped at the documented offset ceiling. A partial/failed pass,
pagination overflow or timeout leaves the cursor unchanged; committed events can
be observed again and deduplicated on retry. API indexing lag, same-second order
ambiguity and the thirty-second overlap remain limits of this Activity source;
the implementation does not claim exhaustive chain reconciliation or guaranteed
execution within a two-second window. API lag may still cause policy-age rejects.

## Availability and rollout

The runner admits ledger work when WS is connected **or** an active REST
supervisor has a successful alias poll newer than twice the configured interval
plus five seconds. A failed poll withdraws that alias's health immediately;
old successes expire. If neither source is available, admission pauses. A
healthy source never clears a latched breaker, stop request or account fuse.
Both supervisors stopping is fatal; either one stopping alone is survivable.

The default polling interval is **2 seconds per alias**, configurable via
`runtime.backfill_every_seconds` / `POLYCOPY_PERSISTENT_BACKFILL_EVERY_SECONDS`.
Explicit existing values, including 600 seconds, are preserved. Applying this PR
alone does not rewrite production configuration. The bounded `copy_run` live
feed uses the same availability semantics and a two-second default as well.

Before rollout, back up the database for migration 0026, review the explicit
polling interval in the unified configuration, and follow `docs/OPERATIONS.md`.
Panel/notifier remain read-only and cannot apply migrations. Check both feed
states, source observations, queue consumption, intent uniqueness, stale-signal
rejections and financial recovery state after startup. A new live execution has
not been established by synthetic tests; this PR does not deploy or enable
additional execution lanes.
