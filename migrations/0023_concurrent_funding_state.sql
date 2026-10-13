-- Durable funding state for concurrent admission.
--
-- Three separate protections exist and none substitutes for another:
-- account collateral/allowance, per-token sellable quantity, and
-- account/leader rolling budgets. This migration covers only the first.
--
-- Why it exists: the pre-concurrency executor read the venue balance and
-- every other intent's reservation *outside* the transaction that wrote its
-- own decision. That was safe only because one worker ran at a time. With
-- lanes, two intents can read the same balance and the same (empty)
-- reservation set and both admit themselves.
--
-- The protocol deliberately has no TTL and no sleep. A venue balance
-- snapshot is only believed to have absorbed a locally recorded spend when
-- the balance is *observed to fall* by at least that amount. A repeated read
-- of the same number, a quiet local epoch, or the passage of time are never
-- taken as proof, because none of them distinguishes "the venue caught up"
-- from "the venue is lagging".
--
-- Conservative by construction: an unproven spend is released only by an
-- observed decrease, so `available` is never an over-estimate of what the
-- account can actually spend. If the venue never shows the decrease, the
-- funds stay held and further admission is refused rather than guessed.

CREATE TABLE account_funds_state (
    account_id INTEGER PRIMARY KEY REFERENCES accounts(id),
    -- Monotonic local marker of every event that can change what the account
    -- may spend: a reservation taken, a spend recorded, a snapshot observed.
    -- It is a change *detector* for local activity, never proof that the
    -- venue has caught up.
    funds_epoch INTEGER NOT NULL DEFAULT 0,
    -- The most recent venue observation. NULL until the first strict read.
    observed_balance TEXT,
    observed_allowance TEXT,
    observed_at TEXT,
    -- The decrease the most recent snapshot could not attribute to a spend
    -- outstanding at the time. Diagnostic only.
    --
    -- This is deliberately NOT a general-purpose credit balance. Carrying an
    -- unattributed decrease forward and spending it against a later fill turns
    -- a stale venue reading into an over-commitment: a balance that fell for
    -- some other reason bankrolls the next order, and a venue still reporting
    -- the old figure never contradicts it.
    unattributed_decrease_usdc TEXT NOT NULL DEFAULT '0',
    -- Highest local read sequence whose observation has been accepted. A read
    -- older than this describes an earlier moment, so applying it would
    -- over-report spendable funds and could invent or erase a decrease.
    last_applied_read_seq INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE unproven_collateral_spends (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id INTEGER NOT NULL REFERENCES accounts(id),
    intent_id INTEGER NOT NULL REFERENCES copy_intents(id),
    -- UNIQUE makes recording idempotent: replaying the same receipt (which
    -- finalization already permits) cannot double-count the spend.
    order_attempt_id INTEGER NOT NULL UNIQUE REFERENCES order_attempts(id),
    amount_usdc TEXT NOT NULL,
    funds_epoch INTEGER NOT NULL,
    -- How much of `amount_usdc` an observed balance decrease has already
    -- covered. Partial retirement is required: retiring a whole row with a
    -- decrease that only covered part of it would release funds the venue has
    -- not yet been shown to have taken.
    retired_usdc TEXT NOT NULL DEFAULT '0',
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX unproven_spends_by_account
    ON unproven_collateral_spends(account_id, id);

-- The token-resource serialization an operator needs to see when a hot lane
-- is waiting: what it is waiting on, and since when.
CREATE TABLE intent_wait_observations (
    intent_id INTEGER PRIMARY KEY REFERENCES copy_intents(id),
    lane_id INTEGER NOT NULL,
    waited_ms INTEGER NOT NULL,
    observed_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

-- The time the most recent accepted GTD poll ran for this attempt. A poll
-- scheduler that selects candidates by `id` would always pick the same
-- first N perpetually resting intents, starving every other one. Filtering
-- here on `last_polled_at < now - tick` (handled by the orchestrator query)
-- and ordering by `last_polled_at NULLS FIRST, id` makes the queue rotate.
ALTER TABLE order_attempts ADD COLUMN last_polled_at TEXT;
