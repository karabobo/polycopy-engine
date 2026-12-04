# ADR 0005: Exchange V3 fills as executable signals for V2 markets

Status: accepted by the owner 2026-12-03 (EXEC-32). Code is on branch
`codex/exec32-chain-signal`. Production enablement is a separate, explicitly
authorized configuration change.

## Context

The architecture rule until now: "Activity WebSocket 和 REST 回填生成规范事件。链上数据只用于确认和审计，不另建第二份可执行事件。"
ADR 0003's 2026-11-16 supplement also said chain audit results never generate
additional executable signals.

On 2026-12-03 a read-only diagnosis found that the public Activity WebSocket
(`wss://ws-live-data.polymarket.com`, topic `activity`) publishes no trades on
Polymarket V2 markets (Exchange V3 / PositionManager positions):

- In one 225-second window, all 188 V1-market trades reported by the public trades API appeared on the WS. None of the 312 V2-market trades did, by transaction hash or by asset.
- A wildcard `activity/*` subscription returned no V2 trades either.
- Every leader-2 trade the WS missed while the engine was running was on a V2 market.

V2 trades therefore reach the engine only through Activity REST:

- Measured observe lag in production was 2.9–4.9 s. The parts are indexing, the 2 s poll, and whole-second timestamps.
- Leader 2's `max_signal_age_seconds` is 3. Six of its signals on 2026-12-03 were rejected for age. All six were on V2 markets, which `V2MarketPolicy::Refuse` would have skipped anyway.
- Once V2 markets are enabled (EXEC-31 phase 3), REST alone would reject most V2 signals.

Measured on the production host with its two configured HTTPS RPC endpoints:

| Quantity | Measured value |
|---|---|
| Block timestamp → `eth_getLogs` for that block available | p50 1.07–1.21 s, p90 1.43–1.65 s, max 2.16 s |
| Activity REST observe lag for the same fills | 2.9–4.9 s |

Both are measured against the same block timestamp that the signal-age check uses.

## Decision

All fills returned by one log request share the response receive time for the decision window. Block timestamps still determine trade age.

Accept exactly one on-chain executable signal source:

- **Scope:** `OrderFilled` logs emitted by the deployed Exchange V3 (`0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`).
- **Whose fills:** only logs whose indexed `maker` is an enabled leader alias.
- **Markets:** the source covers V2 markets only. V1 markets keep Activity WS and REST.

The source never confirms fills, books receipts, releases funds or resolves uncertain submissions. ADR 0003's exchange-evidence-first rule stands for all of those.

A decoded log becomes the same `NormalizedTrade` that Activity REST produces for that fill. On 21 real leader-2 V2 fills, the fields matched REST byte for byte:

| Field | Source in the `OrderFilled` log |
|---|---|
| wallet | `maker` topic. The leader's own order is always the maker field, for both taker and maker fills. |
| token | Position ID, in decimal. |
| condition | Position ID with the outcome byte cleared. |
| outcome | Low byte of the position ID. Must be 0 or 1. |
| side | `side`. |
| size | Shares from `makerAmountFilled`/`takerAmountFilled`, six decimals. |
| price | Principal collateral ÷ shares, rounded to 10 dp. The fee is excluded. |
| timestamp | Block timestamp. |
| tx | Transaction hash. |

Rejected logs:

- combinatorial positions (module 3), which stay excluded like Activity `isCombo`;
- unknown modules and non-binary outcomes;
- removed or malformed logs;
- prices outside (0, 1).

The observation enters the shared `apply_observed_trade` path with source `onchain_ws`. Migration 0002 reserved that value for on-chain observations, so no migration is needed.

- **One execution credit per fill.** The signal group `(leader, wallet, transaction, token, side)` gives the first observation from any source the single execution credit. A later Activity REST or WS observation of the same fill attaches to it, and vice versa. No new execution right comes from the second source.
- **Same planning rules as WS.** The event is queued for planning and marked `realtime_observed`. It gets the same conservative REST-window bound as a WS arrival. The planner still applies activation, signal age, price, sizing, budgets and every financial gate.

## Boundaries

- **Optional.** The source is opt-in through `POLYCOPY_CHAIN_SIGNAL_RPCS`: 1–3 distinct HTTPS endpoints, polled every `POLYCOPY_CHAIN_SIGNAL_POLL_MS` (default 300 ms, range 100–2000). Without the variable, the engine behaves exactly as before.
- **Endpoint handling.**
  - Each endpoint runs independently, and the first delivery wins.
  - Duplicates across endpoints are dropped in-process and by the group identity.
  - Endpoint URLs may embed provider keys, so logs name endpoints by index only.
- **Real-time only.**
  - On startup the cursor is pinned at the current head.
  - After a gap of more than 30 blocks, the source jumps to the most recent 30 and logs the skip.
  - History, restarts and outages remain Activity REST's job.
  - A failed range is retried whole. The cursor advances only after every log in the range was applied or deliberately rejected.
  - Every query re-reads the last 3 scanned blocks. A load-balanced provider can report a head from one node and answer `eth_getLogs` from a node that has not indexed that block, returning an empty result without an error. If that node instead rejects the range (`invalid block range params`), the poll retries the same range next time without backoff and counts a `range_retries` stat, not an error.
- **No reorg wait.** Logs are read at the head without waiting for confirmations, just as the Activity WS reports a trade before finality. A fill later reorganized away would already have been acted on. This is the same exposure the Activity WS has always had. Activity REST still observes the canonical outcome.
- **Ingestion only.** Execution admission (`execution_available`) is unchanged, and the source is not on the signal-to-submit path.
- **Former limitation, resolved 2026-12-04 (EXEC-31 phase 2):** the signal-group receipt verifier and the other chain-evidence modules now include Exchange V3, whose `OrderFilled` ABI is the same as the V2 exchanges'. V2-market groups close like V1-market groups.

## Consequences

- AGENTS.md's architecture rule now names this exception.
- ADR 0003's "no executable signals from chain data" clause is narrowed to everything except this source. Its other clauses are unchanged.
- The leader 2 loss caused by V2 markets becomes a configuration decision, not a protocol gap.
- Public RPC endpoints are third-party dependencies with rate limits and no SLA. A failing endpoint only removes a fast path, because Activity REST keeps observing every fill.
