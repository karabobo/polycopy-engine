-- NULL inherits the account strategy; existing intent snapshots remain unchanged.
ALTER TABLE leader_policy ADD COLUMN execution_strategy TEXT
    CHECK (execution_strategy IS NULL OR execution_strategy IN ('fak_first_v1', 'post_only_gtd_v1'));
