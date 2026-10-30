-- FUND-10: opt-in venue-authoritative cash snapshots for BUY admission.
--
-- This mode is *mutually exclusive* with the shared (chain-funded) ledger for
-- the same account: an account either has shared funding or the venue cash
-- cache, never both. Nothing here rewrites an existing row, and an account
-- that never opts in keeps its current behaviour exactly.
--
-- Every amount is a decimal string computed in Rust. SQLite REAL arithmetic
-- is never used for money.

-- The opt-in switch and its two freshness settings live on the account row,
-- next to the other account-level runtime policy, so the unified trading
-- config can round-trip them like everything else it owns.
--
-- NULL means "this field was never configured". `venue_cash_cache_enabled`
-- NULL and 0 both mean the mode is off; the difference is only whether the
-- operator ever named it.
ALTER TABLE accounts ADD COLUMN venue_cash_cache_enabled INTEGER
    CHECK (venue_cash_cache_enabled IS NULL OR venue_cash_cache_enabled IN (0, 1));
ALTER TABLE accounts ADD COLUMN venue_cash_cache_refresh_interval_ms INTEGER
    CHECK (venue_cash_cache_refresh_interval_ms IS NULL
           OR venue_cash_cache_refresh_interval_ms BETWEEN 1 AND 3600000);
ALTER TABLE accounts ADD COLUMN venue_cash_cache_max_age_ms INTEGER
    CHECK (venue_cash_cache_max_age_ms IS NULL
           OR venue_cash_cache_max_age_ms BETWEEN 1 AND 86400000);

-- The durable observation state of one account's venue cash cache.
--
-- `last_issued_seq` is the highest local read sequence whose request has been
-- ISSUED, persisted *before* the network call. The highest APPLIED sequence
-- is not sufficient: a request that was already in flight when a spend was
-- recorded must not be able to retire that spend.
CREATE TABLE venue_cash_cache_state (
    account_id INTEGER PRIMARY KEY REFERENCES accounts(id),
    -- The process generation that owns the adopted observation. A snapshot
    -- adopted by a previous process is not authority for this one, however
    -- recent its timestamp is.
    process_session TEXT NOT NULL DEFAULT '',
    -- Highest local read sequence whose request has been issued.
    last_issued_seq INTEGER NOT NULL DEFAULT 0,
    -- Highest local read sequence whose observation has been adopted.
    last_applied_seq INTEGER NOT NULL DEFAULT 0,
    -- The adopted venue observation.
    observed_balance TEXT,
    observed_allowance TEXT,
    -- When the adopted observation's request was ISSUED. Freshness is
    -- bounded from request start, so a slow response cannot gain a fresh
    -- lifetime by arriving late.
    observed_issued_at_ms INTEGER NOT NULL DEFAULT 0,
    -- Diagnostic only. A failed snapshot is never a zero balance and never
    -- new authority.
    last_failure_reason TEXT NOT NULL DEFAULT '',
    last_failure_at_ms INTEGER NOT NULL DEFAULT 0,
    -- The durable cutover watermark for attempts that already existed when
    -- this mode was enabled. A replayed pre-cutover receipt must not create
    -- a new deduction; a genuinely increased late fact is a new fact and is
    -- not discarded.
    cutover_at_ms INTEGER NOT NULL DEFAULT 0,
    cutover_seq INTEGER NOT NULL DEFAULT 0
);

-- One cumulative row per durable order identity.
--
-- `covered_usdc` is the amount an adopted venue snapshot has already
-- retired. It is kept after retirement, together with the row itself, so an
-- old callback can never recreate the spend.
CREATE TABLE venue_cash_pending_spends (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id INTEGER NOT NULL REFERENCES accounts(id),
    attempt_id INTEGER NOT NULL REFERENCES order_attempts(id),
    intent_id INTEGER NOT NULL REFERENCES copy_intents(id),
    -- The durable ledger key of this order inside the account.
    order_identity TEXT NOT NULL,
    -- The exact venue order identity, when it is known. It is what an
    -- authenticated trade is matched against; it is never inferred.
    venue_order_id TEXT,
    -- Cumulative principal and fees this attempt has spent.
    principal_usdc TEXT NOT NULL DEFAULT '0',
    fee_usdc TEXT NOT NULL DEFAULT '0',
    -- Cumulative amount covered by authenticated exact-trade confirmation.
    confirmed_usdc TEXT NOT NULL DEFAULT '0',
    confirmed_version INTEGER NOT NULL DEFAULT 0,
    -- Whether the confirmation already covers the whole recorded spend. It
    -- is a flag rather than a decimal comparison because SQLite would
    -- compare the amount columns as text.
    fully_confirmed INTEGER NOT NULL DEFAULT 0 CHECK (fully_confirmed IN (0, 1)),
    -- The highest ISSUED snapshot sequence when the latest spend or
    -- confirmation fact was recorded. Only a snapshot issued strictly after
    -- this may retire the confirmed amount, so a request that was already in
    -- flight can never retire a newer fact.
    retire_seq_floor INTEGER NOT NULL DEFAULT 0,
    -- Amount already retired by an adopted snapshot.
    covered_usdc TEXT NOT NULL DEFAULT '0',
    covered_seq INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    UNIQUE (account_id, order_identity)
);

CREATE INDEX venue_cash_pending_by_account
    ON venue_cash_pending_spends(account_id, id);
