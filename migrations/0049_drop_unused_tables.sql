-- 0049: drop tables that no current source, test, tool or deployment script
-- reads or writes.
--   market_order_locks: superseded by market_direction_order_locks (0016).
--   intent_wait_observations: diagnostic table with no writer or reader.
--   runner_events_log: its writer was removed in 96ffa7d; the panel no longer reads it.
DROP TABLE IF EXISTS market_order_locks;
DROP TABLE IF EXISTS intent_wait_observations;
DROP TABLE IF EXISTS runner_events_log;
