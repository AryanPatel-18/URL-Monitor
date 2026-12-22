-- =============================================================================
-- Monitor URLs — Incident Notification Outbox Lease & Retry Backoff (V4)
-- =============================================================================

ALTER TABLE incident_notification_outbox
    ADD COLUMN retry_count     INT         NOT NULL DEFAULT 0,
    ADD COLUMN next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD CONSTRAINT chk_incident_notification_outbox_retry_count CHECK (retry_count >= 0);

DROP INDEX IF EXISTS idx_incident_notification_outbox_unpublished;

CREATE INDEX idx_incident_notification_outbox_unpublished
    ON incident_notification_outbox (next_attempt_at, created_at)
    WHERE published_at IS NULL;
