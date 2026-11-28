-- NULL disables the filter. When set, a Leader BUY is planned only if it is
-- that Leader's first observed BUY on the token and its size x price is at
-- least this many USDC. SELL planning is unaffected.
ALTER TABLE leader_policy ADD COLUMN min_first_buy_notional_usdc TEXT;
CREATE INDEX leader_events_leader_token_side ON leader_events(leader_id, token_id, side);
