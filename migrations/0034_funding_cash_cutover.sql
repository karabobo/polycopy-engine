-- Explicit opt-in, installed in the same transaction as a verified cash anchor.
ALTER TABLE shared_funding_accounts ADD COLUMN cash_cutover INTEGER NOT NULL DEFAULT 0 CHECK(cash_cutover IN (0,1));
CREATE TABLE funding_cash_members (
    attempt_id INTEGER PRIMARY KEY REFERENCES order_attempts(id),
    owner_attempt_id INTEGER NOT NULL REFERENCES order_attempts(id),
    account_id INTEGER NOT NULL REFERENCES shared_funding_accounts(account_id),
    epoch INTEGER NOT NULL,
    included INTEGER NOT NULL CHECK(included IN (0,1)),
    retained TEXT NOT NULL,
    covered_qty TEXT NOT NULL,
    covered_principal TEXT NOT NULL,
    observed_qty TEXT NOT NULL,
    observed_principal TEXT NOT NULL,
    dirty INTEGER NOT NULL DEFAULT 0 CHECK(dirty IN (0,1))
);
CREATE INDEX funding_cash_members_account ON funding_cash_members(account_id);
