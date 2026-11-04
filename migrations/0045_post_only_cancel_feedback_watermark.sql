-- Preserve the set of inbox evidence visible when the old maker order was
-- settled. A replacement must reconsider any later evidence before it submits.
ALTER TABLE post_only_cancel_holds
    ADD COLUMN feedback_inbox_id INTEGER NOT NULL DEFAULT 0 CHECK (feedback_inbox_id >= 0);
