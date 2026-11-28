-- Continuation evidence is separate from an order rejection or a new signal.
CREATE TABLE fak_gtd_continuations (
 intent_id INTEGER PRIMARY KEY REFERENCES copy_intents(id),
 fak_attempt_id INTEGER NOT NULL UNIQUE REFERENCES order_attempts(id),
 created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE TABLE market_entry_waits (
 intent_id INTEGER PRIMARY KEY REFERENCES copy_intents(id),
 checks INTEGER NOT NULL DEFAULT 0,
 created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE INDEX market_entry_waits_priority ON market_entry_waits(checks,intent_id);
