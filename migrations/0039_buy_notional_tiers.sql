-- Optional, per-Leader BUY tiers; existing policies remain NULL and unchanged.
ALTER TABLE leader_policy ADD COLUMN buy_notional_tiers_json TEXT;
