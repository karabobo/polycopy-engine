-- Cumulative cash facts outlive spend retirement and process restarts.
CREATE TABLE venue_cash_receipt_watermarks (
    attempt_id INTEGER PRIMARY KEY REFERENCES order_attempts(id),
    principal TEXT NOT NULL,
    fee TEXT NOT NULL
);
