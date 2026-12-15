-- 0051: retire the shared-funding ledger and its dependent tables.
-- The venue cash cache is now the single funding authority; the shared-funding
-- ledger was never enrolled in production (zero registered accounts), so these
-- tables hold no authoritative state.
--   shared_funding_settlements / shared_funding_receipts / shared_funding_holds
--   / shared_funding_epochs / shared_funding_accounts: retired ledger (0027).
--   funding_cash_members: cutover membership (0034), ledger-only.
--   funding_history_segments / funding_history_runs: ledger audit progress (0032).
--   post_only_cancel_holds / post_only_repricing: post_only_gtd_v1 repricing
--   protocol (0031/0045), depended on shared-funding holds and retired with it.
DROP TABLE IF EXISTS shared_funding_settlements;
DROP TABLE IF EXISTS shared_funding_receipts;
DROP TABLE IF EXISTS shared_funding_holds;
DROP TABLE IF EXISTS shared_funding_epochs;
DROP TABLE IF EXISTS funding_cash_members;
DROP TABLE IF EXISTS funding_history_segments;
DROP TABLE IF EXISTS funding_history_runs;
DROP TABLE IF EXISTS post_only_cancel_holds;
DROP TABLE IF EXISTS post_only_repricing;
DROP TABLE IF EXISTS shared_funding_accounts;
