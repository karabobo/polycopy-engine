-- Opt-in only. An absent account remains venue-authoritative.
-- Decimal strings are calculated in Rust, never SQLite REAL arithmetic.
CREATE TABLE shared_funding_accounts (
    account_id INTEGER PRIMARY KEY REFERENCES accounts(id),
    epoch INTEGER NOT NULL DEFAULT 0,
    revision INTEGER NOT NULL DEFAULT 0,
    gate TEXT NOT NULL CHECK (gate IN ('maintenance', 'ready', 'reconcile')),
    reason TEXT NOT NULL,
    binding_json TEXT NOT NULL,
    baseline TEXT NOT NULL DEFAULT '0',
    health_until_ms INTEGER NOT NULL DEFAULT 0,
    process_session TEXT NOT NULL DEFAULT ''
);
CREATE TABLE shared_funding_epochs (
    account_id INTEGER NOT NULL REFERENCES shared_funding_accounts(account_id),
    epoch INTEGER NOT NULL,
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    baseline TEXT NOT NULL,
    proof_json TEXT NOT NULL,
    PRIMARY KEY (account_id, epoch)
);
CREATE TABLE shared_funding_holds (
    intent_id INTEGER PRIMARY KEY REFERENCES copy_intents(id),
    account_id INTEGER NOT NULL REFERENCES shared_funding_accounts(account_id),
    epoch INTEGER NOT NULL,
    amount TEXT NOT NULL,
    -- Never released merely because an intent became terminal.
    phase TEXT NOT NULL CHECK (phase IN ('reserved', 'submitting', 'settled', 'released', 'retired'))
);
CREATE INDEX shared_funding_holds_account ON shared_funding_holds(account_id, epoch);
CREATE TABLE shared_funding_receipts (
    attempt_id INTEGER PRIMARY KEY REFERENCES order_attempts(id),
    intent_id INTEGER NOT NULL REFERENCES copy_intents(id),
    account_id INTEGER NOT NULL REFERENCES shared_funding_accounts(account_id),
    epoch INTEGER NOT NULL,
    filled_qty TEXT NOT NULL,
    debit TEXT NOT NULL,
    pending_credit TEXT NOT NULL,
    retired INTEGER NOT NULL DEFAULT 0 CHECK (retired IN (0, 1))
);
CREATE INDEX shared_funding_receipts_account ON shared_funding_receipts(account_id, epoch);
-- Global identities survive epoch switches; settlement and Transfer evidence
-- describe one cash movement, not two debits.
CREATE TABLE shared_funding_settlements (
    chain_id INTEGER NOT NULL,
    transaction_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    account_id INTEGER NOT NULL REFERENCES shared_funding_accounts(account_id),
    attempt_id INTEGER NOT NULL REFERENCES order_attempts(id),
    proof_json TEXT NOT NULL,
    PRIMARY KEY (chain_id, transaction_hash, log_index)
);
