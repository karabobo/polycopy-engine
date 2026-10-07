ALTER TABLE leader_policy ADD COLUMN maker_floor_below_leader TEXT;
ALTER TABLE leader_policy ADD COLUMN maker_floor_mode TEXT CHECK (maker_floor_mode IN ('shadow', 'enforce'));
ALTER TABLE intent_book_snapshots ADD COLUMN floor_max TEXT;
ALTER TABLE intent_book_snapshots ADD COLUMN floor_verdict TEXT CHECK (floor_verdict IN ('pass', 'would_skip', 'skipped'));
