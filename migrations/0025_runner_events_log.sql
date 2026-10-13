-- 0025: add runner_events_log
--
-- Periodic reconciliation and history-lookup failures have to be visible
-- from the operator panel and not just from the runner's stderr. The
-- fifth-round reconciliation swallowed a stuck trade-history query as
-- `Ok(())` and the spend hold never came back; the sixth-round fix
-- surfaces every failure as a `Busy` event on the runner, and this table
-- is what the panel reads. The table is append-only and never trimmed
-- from inside the engine -- the operator's tooling owns retention.

CREATE TABLE runner_events_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    operation TEXT NOT NULL,
    detail TEXT NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE INDEX runner_events_log_account_type_op
    ON runner_events_log(account_id, event_type, operation);
