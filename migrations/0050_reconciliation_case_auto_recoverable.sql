-- 0050: explicit auto-recoverable classification for reconciliation cases.
--
-- Token-isolation cases (delayed FAK / expired GTD with no terminal venue
-- evidence) block only their account/token and are resolved by the engine's
-- own polling once terminal evidence arrives, so they must not block startup
-- or `resume`. Instead of matching exact case_type/detail/order_type shapes
-- in `assert_startup_clear`, every case now carries an explicit flag.
--
-- Existing open isolation cases that the previous exact-shape startup query
-- exempted are backfilled so a deploy does not newly block on them. Every
-- other case keeps auto_recoverable = 0 and still blocks startup.

ALTER TABLE reconciliation_cases
    ADD COLUMN auto_recoverable INTEGER NOT NULL DEFAULT 0
    CHECK (auto_recoverable IN (0, 1));

UPDATE reconciliation_cases SET auto_recoverable = 1
WHERE resolved_at IS NULL
  AND case_type = 'unknown_submission'
  AND order_attempt_id IS NOT NULL
  AND EXISTS (
      SELECT 1 FROM order_attempts oa
      JOIN copy_intents ci ON ci.id = oa.intent_id
      WHERE oa.id = reconciliation_cases.order_attempt_id
        AND oa.intent_id = reconciliation_cases.intent_id
        AND ci.account_id = reconciliation_cases.account_id
        AND ci.token_id = reconciliation_cases.token_id
        AND oa.status = 'accepted'
        AND ci.status = 'in_progress'
        AND oa.attempt_number = (
            SELECT MAX(latest.attempt_number) FROM order_attempts latest
            WHERE latest.intent_id = oa.intent_id)
        AND (
            (reconciliation_cases.detail = 'accepted FAK has no venue terminal evidence after settlement wait; token isolated'
             AND COALESCE(json_extract(oa.envelope_json, '$.order_type'), 'FAK') = 'FAK')
            OR
            (reconciliation_cases.detail = 'accepted GTD has no venue terminal evidence after expiry margin; token isolated'
             AND json_extract(oa.envelope_json, '$.order_type') = 'GTD')
        )
  );
