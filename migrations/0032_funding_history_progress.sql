-- Audit progress only: these rows never grant funding or retire obligations.
CREATE TABLE funding_history_runs (
    account_id INTEGER NOT NULL REFERENCES shared_funding_accounts(account_id),
    inventory_key TEXT NOT NULL,
    protocol_version INTEGER NOT NULL CHECK (protocol_version=1),
    request_json TEXT NOT NULL,
    PRIMARY KEY(account_id,inventory_key)
);
CREATE TABLE funding_history_segments (
    account_id INTEGER NOT NULL,
    inventory_key TEXT NOT NULL,
    start_block INTEGER NOT NULL CHECK (start_block > 0),
    end_block INTEGER NOT NULL CHECK (end_block > start_block AND end_block-start_block <= 20000),
    checkpoint_json TEXT NOT NULL,
    PRIMARY KEY(account_id,inventory_key,start_block),
    FOREIGN KEY(account_id,inventory_key) REFERENCES funding_history_runs(account_id,inventory_key)
);
