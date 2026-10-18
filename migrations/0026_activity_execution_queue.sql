-- Live WS and REST observations enqueue the same canonical event for each
-- configured account. Queue consumption and intent insertion are atomic.
-- Historical REST audit rows are not made executable by this migration.
CREATE TABLE leader_event_execution_queue (
    account_id INTEGER NOT NULL REFERENCES accounts(id),
    event_id INTEGER NOT NULL REFERENCES leader_events(id),
    PRIMARY KEY (account_id, event_id)
);

-- REST progress is independent of WS observations and scoped to the alias.
CREATE TABLE activity_rest_cursors (
    leader_id INTEGER NOT NULL REFERENCES leader_config(id),
    address TEXT NOT NULL,
    complete_through TEXT NOT NULL,
    -- An interrupted catch-up resumes within the same fixed pass, instead
    -- of replaying a dense overlap forever. Boundaries are inclusive.
    resume_from TEXT,
    pass_end TEXT,
    -- Conservative deadline bound for every row received during this pass.
    pass_observed_at TEXT,
    PRIMARY KEY (leader_id, address)
);
