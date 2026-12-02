-- CONFIG-02: a leader can be archived (removed from the active roster but
-- kept with its full history). NULL = not archived. An archived leader is
-- always disabled; archiving never deletes events, intents, lots or cases.
ALTER TABLE leader_config ADD COLUMN archived_at TEXT;
