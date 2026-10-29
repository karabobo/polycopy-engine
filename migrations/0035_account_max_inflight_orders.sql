-- The opt-in hot-operation capacity of one engine process, per account.
--
-- NULL keeps the legacy lane scheduling: one hot operation per persisted
-- shard at a time. A positive integer is the number of hot operations the
-- runner may have in flight at once, and it only takes effect for an
-- account that also holds shared-funding authority.
--
-- Additive and nullable: every existing account row keeps its behaviour
-- without a migration step, and no historical row is rewritten.
ALTER TABLE accounts ADD COLUMN max_inflight_orders INTEGER
    CHECK (max_inflight_orders IS NULL OR max_inflight_orders BETWEEN 1 AND 4294967295);
