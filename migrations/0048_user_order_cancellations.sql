-- Original inbound order objects, separate from normalized accounting evidence.
CREATE TABLE user_order_cancellations (
    id INTEGER PRIMARY KEY,
    attempt_id INTEGER NOT NULL REFERENCES order_attempts(id),
    received_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    raw_json TEXT NOT NULL,
    UNIQUE(attempt_id, raw_json)
);
