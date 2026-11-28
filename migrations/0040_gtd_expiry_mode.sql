ALTER TABLE leader_policy ADD COLUMN gtd_expiry_mode TEXT CHECK (gtd_expiry_mode IS NULL OR gtd_expiry_mode = 'market_close');
