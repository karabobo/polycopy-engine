# Dual Activity execution feeds

Activity WS and Activity REST both create executable signals. For V2 markets,
which the Activity WS does not publish, Exchange V3 `OrderFilled` logs whose
maker is a watched alias are a third, optional real-time source (source
`onchain_ws`, ADR 0005). Every other on-chain path remains audit/confirmation
only. All live feeds enter `apply_trade`, use the same canonical fill identity,
and share the existing planner, execution ledger, policy, order construction,
budgets, recovery and financial fuse.

## Exchange V3 fill signals (V2 markets)

Decision and measurements: [`@docs/adr/0005-exchange-v3-fill-signals.md` · ADR 0005: Exchange V3 fills as executable signals for V2 markets](adr/0005-exchange-v3-fill-signals.md#adr-0005-exchange-v3-fills-as-executable-signals-for-v2-markets).
`src/copytrading/ingest/chain_signal.rs` polls each configured HTTPS endpoint
for new heads and fetches `OrderFilled` logs from Exchange V3, filtered
server-side to watched makers. A decoded log carries the same wallet,
transaction, position ID, condition (outcome byte cleared), outcome, side,
share size and principal price that Activity REST reports for that fill, so the
signal group `(leader, wallet, transaction, token, side)` deduplicates it with
REST and WS in either order. The chain observation is marked
`realtime_observed`, gets the same REST-window decision bound as a WS arrival
and is queued like any live observation. It is real-time only: startup pins the
head, gaps beyond 30 blocks are left to REST, a failed range is retried
whole, and each query re-reads the last 3 blocks in case a load-balanced
provider answered from a node that had not indexed them yet. It never confirms fills, books receipts or releases funds.

## Canonical identity and durable planning

Migration **0033** separates Activity observations, fill groups, receipt members
and per-account execution claims. A group identifies leader, normalized wallet,
transaction, token and side. Display price, size, timestamps, WS topic and
reconnect count do not independently create execution rights. The original
canonical key remains an observation label for compatibility.

The first valid Activity observation retains one provisional execution credit.
Subsequent observations are retained in `signal_group_observations`; they do not
create another credit merely because their displayed price or aggregation differs.
This changes the old behavior that immediately treated different price/size rows
as separate fills. Additional rights now require complete-group evidence. The
first event's price, quantity and timestamps are immutable.

A completed REST window persists its row multiset as one
`signal_group_snapshots` record. Partial pages, different WS connections and
repeated polls are never added together. A background verifier compares one such
snapshot with a successful Polygon receipt from at least two distinct HTTPS RPC
endpoints. Each endpoint must bind the receipt to the requested transaction and
its current canonical block. Only configured exchange `OrderFilled` logs for the
exact wallet/token/side count: CTF Exchange V2, neg-risk CTF Exchange V2 and Exchange V3
(V2 markets), which share one `OrderFilled` ABI. ABI, removed-log, duplicate-index, failed-receipt,
wrong-chain, wrong-transaction or provider disagreement errors leave the group open.
This is canonical receipt evidence at query time, **not finality or a funding
settlement proof**.

The supported association is an exact multiset of individual share/cash amounts:
BUY cash is principal plus fee, SELL cash is principal minus fee. These equations
are checked, not assumed from display prices. Price discrepancies remain in the
observations. Aggregated or overlapping views that cannot match individual rows
stay unresolved; the verifier never invents a row-to-order correspondence.

Confirmed members use `(exchange, transaction, log_index)` identity and retain the
order hash, shares, principal and fee. The same order may have several real partial
fills, within one transaction or across transactions. It is never deduplicated
by order hash alone. Equal-size/cash members are an unordered set. Execution slots
are credits against that set, not a fabricated assignment of identical messages
to particular order hashes.

`signal_group_slots` links each group credit to exactly one canonical event.
`signal_group_claims` gives each account at most one intent per slot. The first
credit and every adopted pre-migration credit are deducted from the verified
member counts before adding slots. Rejected/cancelled/completed intents all keep
their claim. Member installation, additional events, queues and group closure
commit in one immediate transaction. Intent insertion, claim and queue consumption
also commit atomically. Replays and restarts reuse these records; an injected
failure rolls back the entire transition.

Existing Activity events and intents are adopted without resetting their status,
quantities or claims. A complete verified snapshot can queue an unplanned legacy
Activity row behind the cursor. If an existing aggregate credit cannot be covered
by an individual member, or old credits exceed proven multiplicity, no extra
right is granted. This remains an explicit unresolved group rather than silently
skipping old execution history.

New member events preserve the earliest existing observation/time boundary and use
the stricter of existing and complete-snapshot price constraints (BUY minimum,
SELL maximum). The normal planner still applies activation, age, market-direction
limits and fixed-share policy. Existing lane sizing, original price caps, budgets,
shared-funding reservations, receipt debits and financial gates remain authoritative.
No member confirmation releases funds or submits an order directly. `realtime_observed`
still means WS provenance, not receipt confirmation.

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
first decision-time `observed_at`, refreshes the decision deadline, or bypasses signal-age,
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
A pass fixes its end time and durably pins its bootstrap before fetching. It
pins a conservative pass observation bound before its first request, then stages
source observations before asking for the next page. Both initial and subsequent
passes persist their boundaries. Staged rows remain non-executable until a
complete bounded window promotes them. Cancellation, partially staged pages and
retry retain the bound, including a WS arrival for a previously received page
tail. The bound may expire a decision earlier than its actual response arrival;
it can never extend the window. WS trades newer than the fixed REST end are
unaffected. Per-source observation timestamps retain actual receipt times for
latency/reconciliation analysis, separate from this conservative decision bound.
Pages are requested oldest-first, preserving chronology within the REST window. The REST cursor is keyed by leader and normalized alias,
advances through the completed request end, and overlaps by thirty seconds.
WS arrivals cannot advance it. An initial cursor bootstraps from the existing
canonical high-water mark, or activation when no history exists.

Dense ranges are split before reaching the documented offset ceiling. Complete
subwindows checkpoint an inclusive whole-second boundary; continuation starts at
the next second of the same fixed pass, and only a new pass reapplies overlap.
Incomplete catch-up drains immediately instead of waiting for the normal poll.
A failed/partial window leaves its completion unchanged; staged observations and
the fixed pass survive retry. This avoids restarting a dense overlap forever.
A single second exceeding the endpoint's hard pagination ceiling is refused
rather than guessed. API indexing lag, same-second order ambiguity and the thirty-second overlap
limit catch-up coverage. Fresh signals can age out during a large catch-up and
are rejected by the existing signal-age policy.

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
alone does not rewrite production configuration. The former bounded `copy_run`
live feed (retired in OPS-07; the feature is now named `persistent`) used the
same availability semantics and a two-second default as well.

Before rollout, back up the database for migration 0026, review the explicit
polling interval in the unified configuration, and follow `@docs/OPERATIONS.md` — “Deploy a release”.
The panel display connection and notifier are read-only; configuration apply
uses the lock-taking, migrating `copy_config_apply` process. Check both feed
states, source observations, queue consumption, intent uniqueness, stale-signal
rejections and financial recovery state after startup.

## Group confirmation configuration and limits

`POLYCOPY_SIGNAL_RPC_URLS` is a comma-separated list of at least two distinct
HTTPS Polygon RPC URLs. Use independent providers; distinct URL strings alone
cannot establish independent infrastructure. This setting is separate from
funding RPC configuration and is not installed or changed automatically.

The ingest supervisor owns a separate confirmation worker when configured.
It polls durable open groups with completed snapshots, runs one bounded request
at a time, records `last_error` and retries after ten seconds. Each attempt has a
15-second total timeout. It holds no database transaction over the network and
adds **no synchronous network call** to signal-to-submit. RPC failure cannot stop
WS/REST or open a financial gate. Dropping the supervisor aborts the worker;
unfinished transitions replay from durable state.

Without this setting, startup logs that member confirmation is disabled: groups
retain their first provisional credit and do **not** automatically regain
additional member rights. This is an operational prerequisite for benefiting
from the new multiplicity path. Validate provider coverage/quota and REST timing during rollout. Late evidence
retains the original signal deadline.

Inspect `signal_groups.state/last_error/next_check_at`, snapshots, members, slots
and claims for unresolved groups. Unsupported ABI, incomplete indexing, cash
mismatch, aggregate-only observations and conflicting old credits stay explicit.
There is no manual override, financial gate bypass, pending-only execution or
automatic replay of expired opportunities in this change. The prior pending
observation tools remain research inputs, not executable evidence.

0033 is additive. Back up before migration. The panel display connection and
notifier are read-only; configuration apply can migrate through its operator process. Follow the schema-compatible backup/rollback procedure
in [`@docs/OPERATIONS.md` · Operations](OPERATIONS.md#operations), not a blind old-binary symlink rollback.


## Official Activity WS connection pool

The supervised runtime uses **three** official Activity connections by default.
`POLYCOPY_ACTIVITY_WS_CONNECTIONS` accepts 1–3; invalid values fail startup.
Review this transport setting during rollout. All connections use the
same existing official endpoint and subscriptions; no pending source is added.
Use the recorded connection identities to check ingress diversity.

Each reader owns its subscription, heartbeat, silence watchdog and reconnect
backoff. Initial connects are staggered by 250 ms; retries retain the existing
3–60 second exponential backoff with an additional 0–250 ms per-session jitter.
Connect and write operations have a 10-second deadline. WS availability is the
union of live reader leases; closing/reconnecting one reader only removes its
own lease. Cancelling the pool drops all leases/readers. REST availability stays
independent. Neither a WS connection nor REST success can clear a financial
breaker, stop request, account fuse or funding gate.

Readers timestamp frames before parsing/queueing. Only parsed watched trades
enter a shared 128-item persistence queue (each WebSocket message/frame is bounded
at 256 KiB); unrelated global traffic contributes counters rather than database
rows. The consumer uses the existing `apply_observed_trade` transaction, group
slots and per-account claims. It rechecks the resolver and activation rules.
Connection ID, generation and sequence never enter a business identity. Every
accepted copy remains an observation, including other connections and reconnects;
none can independently grant another execution credit. The first signal time is
its receive time, not a later database-unlock time. No synchronous network call
is added between an accepted signal and submission.

Database waits do not suspend the socket readers' heartbeats. A full queue does
not overwrite prior queued work or block every reader: it records `WS_GAP`,
withdraws that reader and reconnects it with backoff. An exhausted database write
also records a gap. Existing REST overlap is still the recovery path, not a
promise that every missing signal will remain timely. Pool shutdown can leave
queued observations unprocessed; those are not execution rights. The report
compares queued and processed counts and refuses a complete-telemetry result
when work is missing. No queue item bypasses durable planning.

### Connection-level evidence

- `WS_EVENT`: process/pool session, connection ID, reconnect generation, lifecycle
  time, disconnect reason and retry delay. Older logs without identity fields
  remain readable as the legacy single connection.
- `WS_STATS`: per-generation cumulative text/watched/enqueued/dropped/rejected
  counts, last data time and last Pong time, emitted every heartbeat tick and
  when the attempt ends. Transport health and message delivery remain distinct.
- `WS_MESSAGE`: each processed watched observation, wall-clock receive time,
  session-relative monotonic receive time, sequence, queue/persistence duration,
  outcome and canonical event label (when accepted). It does not claim a new fill.
- `WS_GAP`: queue loss or database failure. Counts must not be interpreted as
  complete signal coverage when such gaps exist.

Successful observations retain the same metadata as JSON in
`signal_group_observations.source_identifier`; `observed_at` is the receiver's
wall time and the original payload is retained. This reuses migration 0033;
there is **no new migration**. The existing `leader_event_observations` view stays
one earliest observation per source for compatibility. Use the group observation
records or new logs for per-connection comparisons, not that older view.

`ingest_latency_report <db-path> <log-file> [leader-id]` additionally prints each
session/connection's observed group count, earliest-arrival group count, maximum
queue/persistence delay and connected duration. Aggregate WS uptime counts the
union of overlapping connection intervals, not their sum. Connection telemetry
is for all watched leaders in the captured log; the optional leader filter only
filters the existing database latency section. These are Activity observation
groups, **not a chain-verified fill coverage denominator**. Monotonic clocks are
compared only within one session. Counters are bounded by captured logs: loss of
journal output itself is not repaired by this report. Raw logs/database evidence
can contain real trade identifiers and must remain private.

Synthetic loopback regressions cover concurrent duplicate sockets, disconnect
isolation, reconnect and database reopen/replay, abort cleanup, financial-breaker
preservation, bounded queue loss and receiver progress while SQLite is locked.
During rollout, measure connection coverage, sustained throughput and latency.
Pending candidates remain record-only.
