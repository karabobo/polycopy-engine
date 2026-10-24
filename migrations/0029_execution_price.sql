-- The pre-sign GTD execution price is audit data. It must not overwrite
-- copy_intents.planned_price: that column is the sizing decision and is read
-- back as the retry price ceiling, so overwriting it made a post-only
-- crossing retry price only at or below the previous maker price.
ALTER TABLE copy_intents ADD COLUMN execution_price_usdc TEXT;
