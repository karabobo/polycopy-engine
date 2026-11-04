-- Minimal authenticated user feedback, never credentials or signed envelopes.
CREATE INDEX order_attempts_expected_identity ON order_attempts(json_extract(envelope_json, '$.expected_taker_order_id'));
CREATE TABLE user_feedback_inbox (
 id INTEGER PRIMARY KEY,
 account_id INTEGER NOT NULL REFERENCES accounts(id),
 attempt_id INTEGER NOT NULL REFERENCES order_attempts(id),
 event_key TEXT NOT NULL,
 payload_json TEXT NOT NULL,
 received_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
 applied_at TEXT,
 conflict INTEGER NOT NULL DEFAULT 0,
 UNIQUE(attempt_id,event_key)
);
CREATE TABLE user_trade_members (
 attempt_id INTEGER NOT NULL REFERENCES order_attempts(id),
 trade_id TEXT NOT NULL,
 identity_json TEXT NOT NULL,
 matched INTEGER NOT NULL DEFAULT 0,
 mined INTEGER NOT NULL DEFAULT 0,
 retrying INTEGER NOT NULL DEFAULT 0,
 confirmed INTEGER NOT NULL DEFAULT 0,
 failed INTEGER NOT NULL DEFAULT 0,
 conflict INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(attempt_id,trade_id)
);
CREATE TABLE user_feedback_rechecks (
 attempt_id INTEGER PRIMARY KEY REFERENCES order_attempts(id),
 generation INTEGER NOT NULL DEFAULT 1,
 checked_generation INTEGER NOT NULL DEFAULT 0,
 next_check_ms INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE user_stream_health (
 account_id INTEGER PRIMARY KEY REFERENCES accounts(id),
 connected INTEGER NOT NULL DEFAULT 0,
 gaps INTEGER NOT NULL DEFAULT 0,
 received_events INTEGER NOT NULL DEFAULT 0,
 rejected_events INTEGER NOT NULL DEFAULT 0,
 updated_at TEXT NOT NULL
);
