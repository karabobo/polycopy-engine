-- Fair confirmation progress is durable; advancing it never retires money.
ALTER TABLE venue_cash_cache_state ADD COLUMN confirmation_cursor INTEGER NOT NULL DEFAULT 0;
