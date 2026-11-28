-- Principal remains separate from the fee so recovery never signs a fee as
-- executable maker USDC. NULL identifies pre-fee historical decisions.
ALTER TABLE copy_intents ADD COLUMN taker_fee_rate TEXT;
ALTER TABLE copy_intents ADD COLUMN taker_fee_exponent INTEGER;
ALTER TABLE copy_intents ADD COLUMN planned_fee_usdc TEXT;
