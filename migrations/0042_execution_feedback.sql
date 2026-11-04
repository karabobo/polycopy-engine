-- Execution acknowledgement is not settlement. Existing rows retain an
-- explicitly unverified provenance; migration never changes money or lots.
CREATE TABLE order_execution_state (
    attempt_id INTEGER PRIMARY KEY REFERENCES order_attempts(id),
    execution_state TEXT NOT NULL CHECK (execution_state IN
        ('legacy','submitting','unknown','accepted','delayed','matched','rejected','closed')),
    settlement_state TEXT NOT NULL CHECK (settlement_state IN ('unverified','pending','confirmed','none')),
    matched_qty TEXT,
    confirmed_qty TEXT NOT NULL DEFAULT '0',
    source TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE order_feedback_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    attempt_id INTEGER NOT NULL REFERENCES order_attempts(id),
    event_key TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    source TEXT NOT NULL,
    applied_at TEXT NOT NULL,
    UNIQUE(attempt_id, event_key)
);
INSERT INTO order_execution_state(attempt_id, execution_state, settlement_state, source, updated_at)
    SELECT id, 'legacy', 'unverified', 'migration', updated_at FROM order_attempts;
