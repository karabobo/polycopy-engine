-- Allow the per-leader `fak_only_v1` strategy (a BUY no-match rejects the
-- intent instead of resting a GTD). SQLite cannot alter a CHECK, so the table
-- is rebuilt with identical columns and rows. No table references
-- leader_policy, and it has no indexes or triggers of its own. The account
-- column keeps its two-version CHECK: fak_only_v1 is refused there by config.
CREATE TABLE leader_policy_new (
    leader_id INTEGER PRIMARY KEY REFERENCES leader_config(id),
    -- An event older than this (occurred_at vs. now) at planning time is a
    -- durable rejection, never a current-market order.
    max_signal_age_seconds INTEGER NOT NULL CHECK (max_signal_age_seconds > 0),
    -- How long after an intent is created the lane may still act on it.
    decision_window_seconds INTEGER NOT NULL CHECK (decision_window_seconds > 0),
    -- Allowed price movement from the leader's own trade price, in basis
    -- points, before the lane's later price-bound calculation (Phase 4).
    price_tolerance_bps INTEGER NOT NULL CHECK (price_tolerance_bps >= 0),
    tick_size TEXT NOT NULL,
    min_price TEXT NOT NULL DEFAULT '0.01',
    max_price TEXT NOT NULL DEFAULT '0.99',
    max_order_notional TEXT NOT NULL,
    -- A leader trade smaller than this is not copied at all.
    min_leader_trade_size TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
, rolling_budget_usdc TEXT, budget_window_seconds INTEGER, max_order_shares TEXT, balance_within_market INTEGER NOT NULL DEFAULT 0
    CHECK (balance_within_market IN (0, 1)), price_tolerance_abs TEXT NOT NULL DEFAULT '0', size_ratio TEXT, allow_repeated_market_direction INTEGER NOT NULL DEFAULT 0
    CHECK (allow_repeated_market_direction IN (0, 1)), maker_only INTEGER NOT NULL DEFAULT 0
    CHECK (maker_only IN (0, 1)), maker_floor_below_leader TEXT, maker_floor_mode TEXT CHECK (maker_floor_mode IN ('shadow', 'enforce')), buy_notional_tiers_json TEXT, gtd_expiry_mode TEXT CHECK (gtd_expiry_mode IS NULL OR gtd_expiry_mode = 'market_close'), gtd_duration_seconds INTEGER
    CHECK (gtd_duration_seconds IS NULL OR gtd_duration_seconds >= 140), execution_strategy TEXT
    CHECK (execution_strategy IS NULL OR execution_strategy IN ('fak_first_v1', 'post_only_gtd_v1', 'fak_only_v1')), min_first_buy_notional_usdc TEXT);
INSERT INTO leader_policy_new SELECT * FROM leader_policy;
DROP TABLE leader_policy;
ALTER TABLE leader_policy_new RENAME TO leader_policy;
