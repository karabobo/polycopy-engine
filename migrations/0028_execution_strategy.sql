-- NULL preserves the historical per-leader BUY maker_only behavior.
-- Explicit versions apply to future intents, which snapshot the choice.
ALTER TABLE accounts ADD COLUMN execution_strategy TEXT
    CHECK (execution_strategy IS NULL OR execution_strategy IN ('post_only_gtd_v1','fak_first_v1'));
ALTER TABLE copy_intents ADD COLUMN gtd_expires_at TEXT;
-- The legacy time_in_force column has a FAK-only CHECK. Preserve historical
-- rows and foreign keys; the final pre-sign decision uses this additive field.
ALTER TABLE copy_intents ADD COLUMN execution_tif TEXT
    CHECK (execution_tif IS NULL OR execution_tif IN ('FAK','GTD'));
ALTER TABLE copy_intents ADD COLUMN execution_notional_usdc TEXT;
