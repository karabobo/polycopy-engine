ALTER TABLE leader_policy ADD COLUMN gtd_duration_seconds INTEGER
    CHECK (gtd_duration_seconds IS NULL OR gtd_duration_seconds >= 140);
