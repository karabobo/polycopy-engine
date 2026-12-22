# Copy Engine Blueprint

**Status:** implementation specification; persistent execution is controlled by runtime safeguards
**Scope:** one account, multiple leaders, leader-specific policy, Polymarket Intl CLOB
**Out of scope:** pm-robot integration, automated leader import, paper trading, multi-instance HA,
generic multi-venue support, and proportional leader exits in the first release.

This document describes execution intent and financial correctness. See
[`@docs/README.md` · Documentation navigation](README.md#documentation-navigation) for related topics, [`@PLAN.md` · Current work](../PLAN.md#current-work)
for current work and [`@RELEASES.md` · Production releases](../RELEASES.md#production-releases) for recorded deployments.
Phase labels organize the design; they are not a current task backlog.

## Runtime and dependency map

- `src/bin/copy_persistent.rs` / `polycopy-engine-persistent.service`: production
  execution entry point, one engine process with persisted execution lanes.
- `src/copytrading/ingest/`: Activity WS and REST normalize into the shared
  canonical event ledger. `plan.rs`, `runner.rs`, and `orchestrate/` turn durable
  work into prepared attempts, submissions, polling and reconciliation.
- `src/venue/`: execution contracts, receipts, strict readers and venue adapters.
  Production modules must not depend on `copytrading` or SQLx. Account-to-ledger
  binding belongs in `src/copytrading/account_identity.rs`; venue adapters expose
  their authenticated identity without querying the application database.
- `src/copytrading/db.rs` and `migrations/`: SQLx **SQLite**, with WAL and versioned
  migrations. There is no PostgreSQL service in this implementation.
- `src/copytrading/ops/`, `control_tower.rs`, and `tools/notify/`: operational
  interfaces and reporting. Operator-authorized configuration/recovery actions
  are distinct from read-only reporting.
- Book sampling is a separate diagnostic tool; its presence in a C4 diagram
  does not establish that it is a live service. The canary and GHOST
  verification tools are retired (EXEC-02, OPS-07).

Configuration validation in `setup` is available with `db`, including through
standalone `ingest`; it must not import execution-gated modules. Shared budget
window validation bounds live there, while `persistent` re-exports the same
public names for compatibility. The allowed range and configured risk limits
are unchanged. CI checks all targets with each standalone feature and the empty default set.
Cargo selects binary entry points through their manifest `required-features`.

The venue dependency boundary is checked by `tests/architecture_boundaries.rs`
using parsed Rust production modules, including feature-gated modules. Test-only
modules may use application fixtures. This structural check supplements the
financial behavior/replay suite; it does not prove safe live trading.

C4 logical components must map to the actual paths and deployed entry points
above. A scanner's missing-parent-container result requires checking its source
mapping before treating child components as missing implementation. Model labels
and scores do not override the implementation specification or release record.


### State ownership and review queue

Trace a change from its producer through the durable decision to its consumer.
Transaction-scoped helpers take the caller's SQLite connection so that receipt
application, reservations and final state commit or roll back together. See
[ADR 0004](adr/0004-ledger-transaction-ownership.md#decision) for transaction ownership.

| State or contract | Authority and mutation boundary | Reader / verification |
|---|---|---|
| Account and Leader policy | Declarative apply in `setup`, version captured by `plan` | Panel preview and runner use persisted policy (ADR 0001) |
| Activity identity and executable work | `ingest/` groups WS/REST evidence and queues planning in SQLite | Planner creates intents. Wakeups only trigger another read |
| Dispatch ownership | Persisted lane schedule plus process-local `registry` intent, token and market guards | Runner, submit and feedback workers share ownership rules |
| Signed attempt and network uncertainty | `prepare`, `reconcile` and `orchestrate/` persist the identity before submission | Venue lookup and authenticated feedback resolve that same attempt |
| Confirmed positions and cash | `execute` receipt transaction updates lots and reservations | `venue_cash_cache` is the single funding authority: snapshot coverage plus local pending spends (ADRs 0002–0003) |
| Admission and recovery | Persistent account fuse, startup checks and unresolved ledger cases | Runner gates and explicit operator commands; process exits feed systemd |
| Identity and permissions | Engine lock, account binding and service credentials at process startup | Venue receives signing capability; read-only reports open separate read-only connections |
| Operator presentation | `ops/` maps engine state into labels and service actions, `control_tower` builds ledger views | Terminal panel and notification worker have distinct output contracts |
| Timing evidence | Engine emits process-scoped boundary records; offline tools select comparable scopes | Pair and benchmark reports; sampler writes a separate observation store |

#### Dependency graph and review decisions

The [library graph](module-dependencies.dot) places an edge from the component
that uses a function item to the component that defines it. It groups children
under their first application or venue module. The `lib` node includes the
build revision constant. The all-features macOS snapshot contains 52 nodes and
128 edges. Function items include constructors and callbacks. SQL relationships,
type-only imports, re-exports and dynamic dispatch require the runtime and state
maps above. The graph covers the library; the process entry points are mapped
below.

The separate CI job checks for cycles on Linux. Its compiler is pinned because
THIR is a diagnostic format. Regular builds and tests continue to use stable Rust.
To reproduce with Rust 1.99.1, run the following from the repository root in
a shell with pipeline failure propagation enabled.

```sh
set -o pipefail
RUSTC_BOOTSTRAP=polycopy_engine cargo rustc --locked --all-features --lib -- -Zunpretty=thir-flat |
  python3 tools/module_dependencies.py --check > module-dependencies.dot
```

| Change location | Decision and contract |
|---|---|
| `feedback/evidence.rs`, `feedback/confirmed_members.rs` | Validate durable execution facts, member identity, quantity floors and rounding here. The WS worker and order orchestrator both consume those reads. Only their accounting transactions can update lots. |
| `attempt_eligibility.rs` | Sizing, budgeting and submission recheck the same deadline, zero-fill evidence and cancellation watermark through the caller's SQLite connection. Orchestration still owns network and lifecycle actions. |
| `orchestrate/refusal.rs` | New orders, resumed intents and GTD fallbacks settle a refused sizing here. Typed `SizingOutcome` variants choose between waiting for cash, isolating the account and rejecting; persisted text is never compared. A GTD fallback short of cash is rejected, not kept waiting. |
| `reconcile_case.rs` | Writes the blocked intent and its case on a borrowed connection. Each caller owns the transaction, the attempt transition and whether an open case may be repeated. |
| `venue/execution_contract.rs` | The envelope maps shares and principal to a receipt. The CLOB response adapter alone translates its maker/taker units. Historical budget BUY and exact-share BUY retain distinct units. |
| `book_observation.rs` | Reads the first lowest ask, including ties; an invalid best size fails the read. The sampler owns its independent output database. |
| `db.rs`, `persistent/cash_startup.rs` | Ledger connections share pool settings. Fuse controls preserve existing journal mode and schema. Process startup owns coordination of the fuse with the opt-in cash worker. |
| `strategy.rs`, `plan::PolicySnapshot` | The versioned direct-maker predicate is shared by sizing and replacement. Panel labels read the same versions. An absent strategy retains the historical BUY-only rule. |
| `Cargo.toml`, CI | Required features own binary availability. CI builds each supported feature alone, runs offline execution report regressions and checks library component cycles. |
| `tools/analyze_execution_pair.py` | Pair and benchmark reports share scope arithmetic on parsed records. The journal stage summary retains its numeric conversion and redaction contract. |

#### Optimization queue

* Preserve Rust API re-exports and the cache startup alias while callers can
  use those paths. Database migrations, signed envelope versions, CLI and
  report schemas retain their existing compatibility guarantees.
* A crate split for execution, budgeting or settlement needs a decision about
  shared transaction ownership and the public Rust surface. Defer it pending
  a concrete independent build or release requirement. Existing behavioral
  tests and ADR 0004 establish the contract for evaluating such a proposal.
* Changes to funding authority, replacement evidence or retry decisions require
  domain-specific evidence and operator policy. Their existing ADRs govern
  those decisions. Similar names or SQL shapes alone do not justify merging
  implementations.

### Archyl source mapping and interpretation

The shared library is named `Src (PolycopyRustLibrary)` in Archyl to associate it
with the actual `src/` tree while retaining its logical identity. Keep runtime
services distinct: sharing this source tree does not make them one process.

| Logical container | Source / runtime evidence |
|---|---|
| PersistentExecutionService | `src/bin/copy_persistent.rs`; persistent systemd unit |
| CopyExecutionService | Retired in OPS-07 (former bounded `copy_run`); history in Git |
| CanaryExecutionService | Retired in EXEC-02 (former `canary_probe`); history in Git and the Phase 0.5 report |
| GhostVerificationService | Retired in OPS-07 (former `ghost_verify` / `ghost_drift_report`); history in Git |
| BookSamplerService | `src/bin/book_sampler.rs`, `src/copytrading/book_sampler.rs`; separate observation database |
| NotificationWorker | `tools/notify/notify.py`; notification systemd unit |
| OperationsCli | `src/bin/ops_panel.rs`, `src/bin/persistent_control/` and other operator entry points |
| Src (PolycopyRustLibrary) | `src/lib.rs`, `src/copytrading/`, `src/venue/`; shared in-process Rust modules |
| SQLiteLedger | `src/copytrading/db.rs`, `migrations/`; runtime SQLite file, not a source-directory service |
| SystemdDeployment | `deploy/systemd/`; process supervision and diagnostic units |

Archyl's lightweight check matches directories to containers before validating
child components and relationship endpoints. A controlled comparison showed that
qualifying a second logical container with the same `src` directory transferred
the match from the shared library to that container. Do not duplicate source
directories, move code, or collapse runtime boundaries to satisfy this matcher.
The supported container editor has no independent source-path field. Record
unresolved shared-directory and external-endpoint findings separately from
missing source or invalid relationship IDs. External systems must have both
`type = external_system` and `isExternal = true`; their implementation is outside
this repository.

For each flagged relationship, resolve both endpoint IDs and C4 levels, check
local source paths or external integration evidence, and then inspect the stated
interaction. An existing endpoint alone does not prove a dependency. In
particular, `setup.rs`, `plan.rs`, and `execute.rs` issue their own SQLx queries
against SQLite; `db.rs` initializes pools and migrations rather than implementing
those queries. Configuration editor dry-runs apply changes to a scratch database
copy; applying configuration uses the operator workflow.

Re-evaluation evidence belongs in the PR: include the score record, the model
revision and source revision checked, and remaining matcher limitations.

## 1. Release Position and Non-Negotiable Invariants

The engine uses explicit runtime configuration, account admission checks and
query-first recovery. Phase 0.5 canary and Phase 7 GHOST records are historical evidence.

1. **Leader events are durable facts.** A WebSocket, `broadcast`, or `mpsc`
   message is only a notification. The durable event ledger is the only input to
   trading decisions.
2. **Activity data is the sole execution trigger.** Activity WS and Activity REST
   backfill create canonical events. On-chain data confirms or audits events but
   never creates an additional tradable event.
3. **The execution unit is `(account_id, token_id)`.** A leader owns attribution
   and policy, not the account's physical token balance. All position-number
   reads and writes for one account/token are serial.
4. **The database is the durable queue.** Creating a `copy_intent` and advancing
   the event consumer cursor happen in one transaction. A lane wakeup carries no
   business data and can be lost safely.
5. **A submitted logical order has one immutable envelope per attempt.** Salt,
   timestamp, expiration, payload, and signature are generated once, persisted,
   and never rebuilt for that attempt.
6. **Unknown external submission is fail-closed.** A timeout or process crash
   after the HTTP boundary is not evidence that no order exists. It must be
   queried first; absent a proven lookup and duplicate-submission guarantee, the
   account/token moves to `needs_reconcile` rather than being retried.
7. **Only confirmed fills change virtual lots.** A requested quantity, accepted
   quantity, and filled quantity are distinct. Lot accounting applies a durable,
   idempotent filled-quantity delta exactly once.
8. **Strict venue truth never degrades to an empty position list.** A token query
   error is an error, not a zero balance. It blocks new work for that account/token.
9. **Exactly one copy-engine process may own a database.** Fixed lanes serialize
   work only inside one process; a deployment lock prevents two processes from
   sending different intents for the same key concurrently.
10. **A persisted shard belongs to a persisted schedule.** The shard algorithm,
    version, and lane count are durable. A deployment cannot silently change lane
    count while non-terminal intents exist.
11. **A copied order has a deadline and bounded price.** Activation prevents old
    history from entering the ledger; signal age and a persisted decision deadline
    prevent delayed data from becoming a current-market order.

## 2. Facts Verified in the DRADIS Reference Baseline

These are implementation constraints, not hypotheses.

The fixed audit reference is recorded in
[`@docs/DRADIS_REFERENCE_BASELINE.md` · Fixed reference](DRADIS_REFERENCE_BASELINE.md#fixed-reference). The venue paths and findings in this section refer to that revision. Official Polymarket
documentation, SDK behavior and relevant verification evidence guide the
current CLOB adapter.

- `src/venues/intl/orders.rs` builds order salt and timestamp from wall-clock
  time, then signs the full EIP-712 order. Rebuilding a logical order therefore
  creates another signed order hash.
- `src/venues/intl/mod.rs` calculates `matched_shares` but currently returns
  `intent.quantity` in `Fill.filled`. A FAK zero-fill or partial-fill can be
  reported as a full fill.
- `IntlClobVenue::positions()` reads only its mutable `active_tokens` set and
  skips token-query failures. This cannot be used as a strict copy-engine truth
  source.
- `MarketId` is the Polymarket outcome-token identifier in the Intl venue. It is
  not the market-wide condition ID.
- The current `Execution` trait does not expose strict per-token positions,
  prepared-envelope lookup, or exact-envelope submission. The copy engine needs
  a dedicated trait rather than a permissive fallback.
- The installed CLOB SDK exposes order lookup by order ID and list filters by
  order ID, market, or asset. It has no verified lookup-by-envelope/salt API.

The independent adapter must not reproduce the `Fill.filled` defect: it must
keep requested, accepted, and filled quantities distinct, with FAK zero-fill
and partial-fill regression coverage before copy-engine code depends on it. The
exact CLOB behavior for repeated submission of an identical signed envelope
is recorded by the optional Phase 0.5 diagnostic.

## 3. State Model

### 3.1 Event and intent states

- `leader_events` is immutable canonical input.
- `copy_intents.status` is one of `pending`, `in_progress`,
  `partially_filled`, `completed`, `rejected`, `cancelled`,
  `needs_reconcile`, or `dead_letter`.
- `order_attempts.status` is one of `prepared`, `submitting`, `uncertain`,
  `accepted`, `rejected`, `finalized`, or `error`.

`submitting` is deliberately treated as **uncertain after a restart**. The
process can die after bytes leave the host and before it records the response.
It must never be treated as a proven non-submission.

### 3.2 Receipt and reservation rules

`OrderReceipt` has `requested_qty`, `accepted_qty`, `filled_qty`,
`remaining_qty`, and `venue_status`. For a SELL, all quantities are outcome
shares. For a BUY, requested/accepted quantities are the CLOB budget unit while
filled/remaining quantities are outcome shares, so a better-priced fill can
exceed the numeric requested budget value. Only a positive, newly accounted
`filled_qty` delta changes `position_lots`.

`copy_intents.reserved_qty` is a durable reservation, not a display field:

1. A lane calculates a sell quantity from its leader lot, strict account balance,
   and reservations owned by other active intents.
2. Before HTTP submission, it writes its own reservation in a database
   transaction.
3. A final receipt transaction applies the fill delta, adjusts/releases that
   reservation, records the receipt, and changes the intent state together.
4. An unknown order preserves its reservation and blocks further work for the
   account/token until reconciled.

An aggregate account balance cannot identify which leader owns a missing token.
Therefore `actual_balance == 0` is not proof that a particular SELL completed.
Only a venue receipt can finalize that intent automatically; otherwise it is
`needs_reconcile`.

## 4. Phase 0: Independent Baseline and Venue Repair

### Work

- Record the inspected revision and venue findings in `@docs/DRADIS_REFERENCE_BASELINE.md` — “DRADIS reference baseline”.
- Create a dedicated, strict Polymarket Intl CLOB adapter from official SDK and
  venue evidence, preserving typed query errors and exact fill accounting.
- Ensure the adapter records actual `matched_shares` as filled quantity, never
  the requested quantity. Keep requested, accepted, and filled quantities
  distinct from the first adapter boundary.
- Add a regression test for FAK zero-fill and partial-fill responses using the
  independent adapter's response representation.
- Build and run the independent GHOST path to verify CLOB connection,
  authentication, collateral, and a manually checked read-only balance.
- Add an exclusive local process lock (for example a `flock` lock file next to the
  copy database). Startup must fail if another copy-engine instance holds it.
  Compose/systemd must run exactly one replica and mount the database only from
  that host.

### Acceptance

- `cargo build --release` succeeds; once the CLOB adapter feature exists,
  `cargo build --release --features intl_clob` also succeeds.
- `cargo test` succeeds, including a test that would fail if requested quantity
  were reported as FAK zero-fill or partial-fill quantity.
- A second process cannot acquire the copy-engine lock.
- GHOST balances agree with one manually checked wallet snapshot.

## 5. Phase 0.5: CLOB Submission-Safety Canary

This diagnostic establishes real CLOB submission behavior for operators and
future implementation work.

### Questions to establish with a deliberately tiny real order

1. Can an accepted order be located deterministically from fields available in a
   persisted envelope when the HTTP response is intentionally interrupted?
2. Does submitting byte-identical signed order data twice yield an idempotent
   result, a deterministic duplicate rejection, or two independently executable
   FAK orders?
3. Which response fields are stable enough to populate `OrderReceipt` and its
   cumulative filled quantity?

### Diagnostic record

- Record the request/response behavior and the exact lookup method in a test
  report committed with the code.
- `submitting`/`uncertain` attempts query first and enter `needs_reconcile`
  when lookup is unavailable or contradictory; they do not automatically submit
  again merely because a response was lost.
- A GHOST run is read-only and cannot establish order-HTTP behavior.

## 6. Phase 1: Account Model, Connection Policy, and Schema

Create `src/copytrading/` with `leader.rs`, `event.rs`, and a standalone
versioned migration module. Migration errors must propagate rather than be
suppressed.

### Connection and migration rules

- Use a `copy_schema_migrations(version, name, checksum, applied_at)` ledger.
  Refuse startup when an already-applied migration checksum differs.
- Configure every pooled SQLite connection through `SqliteConnectOptions`:
  `foreign_keys=true`, WAL journal mode, `busy_timeout=5000`, and
  `synchronous=FULL`.
- The first release is a single-host, single-writer SQLite deployment. The
  database must reside on local block storage, not NFS/SMB.

### Core schema requirements

`accounts`, `leader_config`, and `leader_wallet_aliases` define one copied account
and enabled leader aliases. Alias writes must reject an address that belongs to
two enabled leaders before persisting the configuration.

`leader_events` stores one canonical Activity trade with:

- `canonical_event_key = 'activity:' + activity_trade_id`
- `leader_id`, `condition_id`, `token_id`, `outcome_index`, `side`, `size`,
  `price`, `tx_hash`
- distinct `occurred_at` and `observed_at`
- `onchain_confirmed`

`leader_event_observations` retains all source payloads. Activity WS and Activity
backfill may produce two observations for one canonical event. An on-chain
observation may stay unlinked if it cannot be related by an explicit source
identifier; it must not use fuzzy field matching or create another executable
event.

`copy_intents` includes at least:

- event, account, leader, token, side, immutable configuration snapshot/hash
- `planned_qty`, `planned_price`, tick size, TIF, `decision_deadline_at`
- durable `reserved_qty`
- `shard_scheme_version`, `lane_count`, and `shard_id`
- lifecycle status and timestamps

`order_attempts` includes at least:

- intent and attempt number
- exact serialized `envelope_json`
- precomputed expected venue order ID plus the full signed-order wire payload
  inside that envelope; the values are generated before the HTTP boundary and
  are never rebuilt
- attempt state, `receipt_json`, venue order ID/status
- requested, accepted, filled, remaining, and `accounted_filled_qty`
- timestamps and failure detail

`position_lots` is keyed by `(account_id, leader_id, token_id)`. It changes only
from an idempotent receipt-accounting transaction. `reconciliation_cases` records
drift, unknown submission, and manual resolution history.

Persist the scheduler configuration in an `execution_schedule` record. A startup
with a different lane count, shard algorithm, or scheme version must refuse to
run while any older non-terminal intent exists. Draining those intents or an
explicit schedule migration is required before changing lanes.

### Acceptance

- Migrations are idempotent and checksum-protected.
- Foreign-key enforcement is verified on a freshly borrowed pool connection.
- Attempting a duplicate enabled alias fails without replacing the active address
  index.
- Changing `lane_count` with pending work refuses startup.

## 7. Phase 2: Activity-Led Ingestion and Auditing

Implement `copytrading/ingest/{activity_ws,onchain_ws,backfill,normalize}.rs`.

### Rules

- Activity WS and Activity REST can both trigger execution through one canonical
  event and one intent per account/event. A matching observation from the other
  source confirms the existing event; it never submits a second order. On-chain
  data remains confirmation-only, except Exchange V3 `OrderFilled` signals for
  V2 markets, which share the same canonical identity (ADR 0005). See `@docs/DUAL_ACTIVITY_EXECUTION.md` — “Canonical identity and durable planning”.
- On-chain WS writes audit observations and confirms existing events only. It
  never creates an additional `leader_event`. The one exception is the Exchange
  V3 `OrderFilled` signal source for V2 markets (ADR 0005). It may create the
  first event of a fill, and that event is deduplicated with Activity by the
  signal-group identity.
- Address resolution uses an `ArcSwap<HashMap<normalized_address, leader_id>>`.
  Build and validate the replacement map fully, then atomically publish it.
- All paths reject `occurred_at < activation_at`. This is distinct from rejecting
  stale signals at execution time.
- REST uses a durable completion cursor per leader alias, independent of WS,
  plus a small overlap. Only a complete successful pass advances it. Canonical
  fill identity absorbs overlap; the current API provides no Activity trade ID.
- WS observations atomically record provenance and queue an unplanned
  account/event. REST durably pins a conservative observation bound before requesting pages,
  and promotes a window only after it is complete. Queuing works even when an
  event ID is behind the planner cursor. Original
  observation time and signal age remain binding; confirmation never refreshes
  a deadline. Historical REST audit rows are not promoted by migration.
- Each alias polls independently, every two seconds by default. REST failures
  back off independently; either healthy feed permits execution. All-feed
  unavailability pauses admission and never clears a financial fuse.

### Acceptance

- A maker-order counterparty address does not match a watched leader.
- Reloading aliases never exposes a temporary empty map.
- A historical event observed after activation is still rejected if it occurred
  before activation.
- Activity WS and Activity REST create one canonical event; uncorrelated on-chain
  data creates audit-only data.

## 8. Phase 3: Transactional Intent Planning

`CopyPlanner` reads the event ledger by cursor. It does not mutate lots or send
orders.

For each executable Activity event it validates the enabled leader configuration,
market/category policy, leader-trade minimum, event age, and explicit leader
filters. Rejections are durable and explainable.

For a forwarded event, one transaction must:

1. insert-or-ignore `copy_intents(event_id, account_id)` with the full policy
   snapshot, scheduler identity, and decision deadline;
2. monotonically advance the planner cursor and consume that account/event's
   durable execution-queue entry; and
3. commit before signaling the target lane.

The lane computes live sizing and the executable limit price, because those depend
on current account state and market data. Before preparing an order it persists
the resulting `planned_qty`, side-specific price bound, tick-rounded limit price,
TIF, and deadline. A recovery never recalculates a persisted decision; it either
continues that exact decision or cancels it after expiry.

Every policy must define:

- maximum signal age and decision deadline;
- price formula and side-specific tolerance bound;
- tick rounding direction, valid price range, and FAK-only behavior in v1;
- maximum order notional and leader minimum trade size; and
- market closed/resolved/invalid handling.

### Acceptance

- A crash between intent insertion and cursor update rolls back both.
- Replaying an event creates no second intent.
- A delayed WS or backfill event that exceeds its signal age becomes a durable
  rejection, never a current-market order.
- Price and quantity chosen once remain unchanged after a restart.

## 9. Phase 4: Fixed-Lane Account/Token Executor and Lots

Use a fixed number of lanes, initially selected by load testing. Route an intent
only by its already-persisted schedule and `shard_id`; recovery scans only rows
for that lane's schedule identity and shard. There is no unscoped pending-intent
scan.

Only the lane executor may read or write `position_lots` and reservations. It
claims work with a compare-and-set transition from `pending` to `in_progress`.

### Sell algorithm

For `sell_all_on_exit`, calculate:

```text
leader_sellable = leader_virtual_lot
account_sellable = strict_actual_available - reservations_of_other_active_intents
sell_qty = max(0, min(leader_sellable, account_sellable))
```

The current intent's own reservation is excluded from the second line so recovery
does not reduce its original sale. A strict token-balance error, a non-positive
result, or an already-blocked key becomes `needs_reconcile`; it is never treated
as a zero balance.

`proportional_exit` is rejected in v1. It requires a reliable leader-holdings
ledger and cannot be inferred from follower lots alone.

### Reservation and receipt transaction

The executor must not hold an SQLite write transaction across network I/O.

1. Obtain strict venue data outside the transaction.
2. In a short transaction, revalidate the claimed intent, record the immutable
   decision, and reserve the intended quantity.
3. Submit through Phase 5.
4. In one short finalization transaction, apply only the newly confirmed fill
   delta, update the lot, update `accounted_filled_qty`, release/adjust the
   reservation, store the receipt, and update the intent state.

### Acceptance

- Two leaders buying one token retain distinct virtual lots.
- Two leaders attempting SELL while the first is uncertain cannot over-reserve or
  oversell the account balance.
- Replaying the same receipt, including after a crash between external response
  and database commit, leaves lots unchanged on the second pass.
- A deliberately incorrect cross-lane route is caught by a single-in-flight
  account/token test.

## 10. Phase 5: Prepared Submission, Strict Venue API, and Reconciliation

Introduce a copy-specific `CopyExecution` trait. Only `IntlClobVenue` implements
it in v1. There is no fallback to `Execution::positions()`.

```rust
#[async_trait]
pub trait CopyExecution {
    async fn position_for_token_strict(&self, token: &MarketId) -> Result<Decimal>;
    async fn order_for_receipt(&self, order_id: &OrderId) -> Result<VenueOrderState>;
    async fn query_prepared_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<Option<OrderReceipt>>;
    async fn submit_exact_envelope(
        &self,
        envelope: &PreparedOrderEnvelope,
    ) -> Result<OrderReceipt>;
}
```

`load_or_prepare_attempt` serializes envelope creation with a short
`BEGIN IMMEDIATE` critical section. It reads an existing serialized envelope or
inserts exactly one new one. It must roll back reliably on every error and must
not hold the write lock across order HTTP calls. Immediately before the sole
future submit request, `mark_attempt_submitting` must durably store the
attempt's `submission_started_at`; an order write may never precede that state
transition.

For a response lost before its venue ID is durable, recovery may read the
authenticated trade-history endpoint for the token and bounded submission
window. It may attach an ID only when a successful taker-side trade's
`taker_order_id` exactly equals the precomputed ID in the immutable envelope.
It must then stay `uncertain` until a strict by-ID receipt lookup confirms the
fill. A missing/late record, query failure, malformed fingerprint, unknown
trade state, or contradiction opens `needs_reconcile`; it never authorizes a
repeat submission.

### Submission recovery matrix

| Persisted attempt state | Permitted recovery action |
| --- | --- |
| `prepared` | Persist `submitting` plus `submission_started_at`, then submit once. |
| `submitting` after restart | Treat as `uncertain`; query first. |
| `uncertain` | Query first; missing, late, or contradictory lookup enters `needs_reconcile`, never a blind resubmission. |
| `accepted` / `finalized` | Reconcile or finalize the receipt delta; never submit again. |
| `rejected` | A new attempt may be prepared only if the rejection is definitive and policy/deadline/retry budget permit it. |

When lookup is unavailable, returns no result, or returns contradictory data, the
intent becomes `needs_reconcile` and blocks the account/token. It is not
auto-resolved from an aggregate token balance.

Retries are finite: default maximum five attempts within ten minutes. Exhaustion
opens a visible reconciliation case. A strict venue query error also opens a case;
it never becomes an empty balance.

### Acceptance

- Concurrent calls for one `(intent_id, attempt_no)` persist one identical
  envelope.
- FAK zero-fill and partial-fill produce the correct receipt and no phantom lot.
- A crash after the request may have crossed the network boundary never causes a
  direct resubmission on restart.
- A lost response can recover only the exact precomputed ID through read-only
  trade history; an empty, delayed, or failed lookup creates one visible case
  and leaves the attempt non-resubmittable.
- Receipt finalization is idempotent under duplicate API reads and crash recovery.
- A token query error blocks the key and produces a visible case.

## 11. Phase 6: Configuration and Control Tower

The copy pipeline owns execution. Configuration is applied through the setup
and operator paths; Control Tower exposes read-only status and traceability.

- A `CopyStrategyStatusShim` always returns `NoSignal`; it displays leader status,
  intents, attempts, lots, reservations, and reconciliation cases.
- Enabling/disabling a leader affects new intent planning only. It does not erase
  lots or silently close positions.
- Configuration updates affect the next event. Existing intents retain their
  stored policy snapshot and immutable decision.

### Acceptance

- Updating one leader does not affect another leader's snapshot.
- Disabling a leader produces durable planner rejections while retaining its
  existing lot visibility.
- Control Tower can trace any attempt to event, leader, account, configuration
  snapshot, reservation, receipt, and reconciliation state.

## 12. Phase 7: End-to-End Verification and Optional Live Diagnostics

### Historical replay

Label historical PolyHermes rows before using them:

- Correct rejections, such as price or daily-limit policy, remain negative tests.
- Aggregated events that lost outcome direction are positive regressions: the new
  Activity event parser must preserve a real outcome token.
- Sell retries that expired after hundreds of attempts are regressions: they must
  converge to a receipt-backed result or visible `needs_reconcile` case.
- Combination bets remain an explicit v1 exclusion.

### Required tests

1. Event delivery, cursor crash injection, duplicate Activity WS/backfill, and
   alias reload atomicity.
2. Same account/token, multiple leaders, interleaved BUY/SELL replay with exact
   virtual-lot attribution.
3. Reservation collision where a first SELL is uncertain and a second SELL arrives.
4. Process death after request dispatch but before receipt persistence, followed by
   recovery without a duplicate lot or unsafe resubmission.
5. Duplicate receipt delivery and partial fill accounting with exactly-once lot
   deltas.
6. Token query failure, stale signal, changed lane count, and second-process lock
   acquisition failures.
7. A 12-hour GHOST run that reconciles ledger, intent, and strict venue reads
   without unexplained event loss.

### Recommended live progression

1. Optionally run a deliberately tiny canary order to observe CLOB behavior.
2. Optionally run one leader with an explicitly bounded amount for seven days.
3. Review any drift cases beyond the configured SLA.
4. Any unresolved drift or submission uncertainty still freezes its account/token
   until a human resolves the recorded case.
5. Add leaders according to the configured persistent scope. Multi-account and
   HA require a separate architecture review; they are not enabled by the v1
   schema alone.

## 13. Dependency Order

```text
Phase 0    Audit baseline, venue fix, single-instance lock
    |
Phase 0.5  Tiny CLOB submission-safety canary
    |
Phase 1    Connection policy, migrations, durable state
    |
Phase 2    Activity-led ingest and audit
    |
Phase 3    Transactional intent planning
    |
Phase 4    Fixed lanes, reservations, virtual lots
    |
Phase 5    Prepared submission, strict queries, reconciliation
    |
Phase 6    Squadron/CAG status integration
    |
Phase 7    Replay, GHOST, small live progression
```

Phase 4 and Phase 5 are runtime financial-correctness safeguards. A passing
build, green unit tests, or a healthy WebSocket alone does not bypass their
failure handling, reconciliation, budget, or fuse behavior.
