-- Activity remains the canonical signal source. Receipt members confirm its
-- multiplicity; they never originate an independent executable signal.
CREATE TABLE signal_groups (
    id INTEGER PRIMARY KEY,
    group_key TEXT NOT NULL UNIQUE,
    leader_id INTEGER NOT NULL REFERENCES leader_config(id),
    wallet TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    token_id TEXT NOT NULL,
    side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
    state TEXT NOT NULL DEFAULT 'open' CHECK(state IN ('open','confirmed')),
    proof_block_hash TEXT,
    last_error TEXT,
    next_check_at TEXT NOT NULL DEFAULT '',
    UNIQUE(leader_id,wallet,tx_hash,token_id,side)
);
-- Slots are execution credits for an unordered member set. Slot zero may be
-- consumed before individual identity is known; it is never allocated again.
CREATE TABLE signal_group_slots (
    group_id INTEGER NOT NULL REFERENCES signal_groups(id),
    slot INTEGER NOT NULL CHECK(slot>=0),
    event_id INTEGER NOT NULL UNIQUE REFERENCES leader_events(id),
    PRIMARY KEY(group_id,slot)
);
CREATE TABLE signal_group_claims (
    account_id INTEGER NOT NULL REFERENCES accounts(id),
    group_id INTEGER NOT NULL,
    slot INTEGER NOT NULL,
    intent_id INTEGER NOT NULL UNIQUE REFERENCES copy_intents(id),
    PRIMARY KEY(account_id,group_id,slot),
    FOREIGN KEY(group_id,slot) REFERENCES signal_group_slots(group_id,slot)
);
-- Keep observations separate from multiplicity. Reconnects/other WS topics
-- can add evidence, never a slot. No count is derived from this table.
CREATE TABLE signal_group_observations (
    id INTEGER PRIMARY KEY,
    group_id INTEGER NOT NULL REFERENCES signal_groups(id),
    source TEXT NOT NULL,
    source_identifier TEXT NOT NULL,
    payload TEXT NOT NULL,
    price TEXT NOT NULL,
    size TEXT NOT NULL,
    observed_at TEXT NOT NULL
);
CREATE INDEX signal_observations_group ON signal_group_observations(group_id);
-- Every record is ONE completed bounded REST fetch, never a union of polls.
CREATE TABLE signal_group_snapshots (
    id INTEGER PRIMARY KEY,
    group_id INTEGER NOT NULL REFERENCES signal_groups(id),
    rows_json TEXT NOT NULL,
    UNIQUE(group_id,rows_json)
);
CREATE TABLE signal_group_members (
    group_id INTEGER NOT NULL REFERENCES signal_groups(id),
    exchange TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    order_hash TEXT NOT NULL,
    shares TEXT NOT NULL,
    principal TEXT NOT NULL,
    fee TEXT NOT NULL,
    PRIMARY KEY(exchange,tx_hash,log_index)
);
CREATE INDEX signal_members_group ON signal_group_members(group_id);
