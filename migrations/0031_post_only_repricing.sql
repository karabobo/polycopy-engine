-- Immutable original decision and crash-recoverable cancellation protocol.
-- Only new explicit post_only_gtd_v1 decisions enroll in this lifecycle.
CREATE TABLE post_only_repricing (
    intent_id INTEGER PRIMARY KEY REFERENCES copy_intents(id),
    original_qty TEXT NOT NULL,
    original_limit TEXT NOT NULL,
    original_budget TEXT NOT NULL,
    original_expiry TEXT NOT NULL,
    replacements INTEGER NOT NULL DEFAULT 0 CHECK (replacements BETWEEN 0 AND 3),
    max_replacements INTEGER NOT NULL DEFAULT 3 CHECK (max_replacements BETWEEN 0 AND 3),
    min_interval_ms INTEGER NOT NULL DEFAULT 2000 CHECK (min_interval_ms >= 2000),
    last_action_ms INTEGER NOT NULL,
    cancel_attempt_id INTEGER REFERENCES order_attempts(id),
    cancel_ack_ms INTEGER,
    phase TEXT NOT NULL DEFAULT 'resting' CHECK (phase IN ('resting','cancel_pending','ready','stopped'))
);
-- A cancelled order's unused cash is not released by venue evidence. Transfer
-- that obligation here before reserving a replacement. Rebase retires it only
-- after the ordinary chain proof covers every finalized attempt.
CREATE TABLE post_only_cancel_holds (
    attempt_id INTEGER PRIMARY KEY REFERENCES order_attempts(id),
    intent_id INTEGER NOT NULL REFERENCES copy_intents(id),
    account_id INTEGER NOT NULL REFERENCES shared_funding_accounts(account_id),
    amount TEXT NOT NULL,
    retired INTEGER NOT NULL DEFAULT 0 CHECK (retired IN (0,1))
);
CREATE INDEX post_only_cancel_holds_account ON post_only_cancel_holds(account_id,retired);
