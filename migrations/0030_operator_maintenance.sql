-- A maintenance request must persist even when the gate is already
-- 'reconcile': begin_maintenance keeps the stricter gate, so without this
-- marker a restart would auto-reconcile and reopen admission despite an
-- explicit operator maintenance request.
ALTER TABLE shared_funding_accounts ADD COLUMN operator_maintenance INTEGER
    NOT NULL DEFAULT 0 CHECK (operator_maintenance IN (0, 1));
