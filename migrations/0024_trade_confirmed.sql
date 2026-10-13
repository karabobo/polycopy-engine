-- 0024: add trade_confirmed to unproven_collateral_spends
--
-- The fifth-round reconciliation retired a spend the moment the venue's
-- trade history contained a matching line. That was wrong: a trade row
-- alone is not proof the balance snapshot has caught up. The sixth-round
-- fix splits the proof in two: a matching trade only marks the spend as
-- `trade_confirmed = 1`, and a fresh balance decrease then retires the
-- spend through the existing admission-path retirement. The new column
-- is monotonically 0->1 and the retirement cap (`amount_usdc`) plus the
-- existing monotonically-non-decreasing `retired_usdc` together keep
-- the partial-fill / replay path idempotent.

ALTER TABLE unproven_collateral_spends
    ADD COLUMN trade_confirmed INTEGER NOT NULL DEFAULT 0;

CREATE INDEX unproven_spends_pending_confirmation
    ON unproven_collateral_spends(account_id, trade_confirmed);