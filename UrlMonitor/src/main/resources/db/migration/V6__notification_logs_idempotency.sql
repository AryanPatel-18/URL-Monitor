-- =============================================================================
-- Monitor URLs — Phase 6 Notification Logs Idempotency & Lifecycle (V6)
-- Approved baseline: N-3, N-5, N-6, N-7
-- =============================================================================

ALTER TABLE notification_logs
    ADD COLUMN event_id   UUID,
    ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

UPDATE notification_logs
SET event_id = gen_random_uuid()
WHERE event_id IS NULL;

ALTER TABLE notification_logs
    ALTER COLUMN event_id SET NOT NULL,
    ADD CONSTRAINT uq_notification_logs_incident_type  UNIQUE (incident_id, notification_type),
    ADD CONSTRAINT uq_notification_logs_event_id       UNIQUE (event_id),
    ADD CONSTRAINT chk_notification_logs_type          CHECK (notification_type IN ('INCIDENT_OPENED', 'INCIDENT_RESOLVED')),
    ADD CONSTRAINT chk_notification_logs_delivery_status CHECK (delivery_status IN ('PENDING', 'SENT', 'FAILED_RETRYABLE', 'DEAD_LETTER', 'SKIPPED'));

CREATE INDEX idx_notification_logs_user_id
    ON notification_logs (user_id);

CREATE INDEX idx_notification_logs_claimable
    ON notification_logs (next_attempt_at, created_at)
    WHERE delivery_status IN ('PENDING', 'FAILED_RETRYABLE');

CREATE INDEX idx_notification_logs_created_at
    ON notification_logs (created_at);

CREATE TRIGGER trg_notification_logs_updated_at
    BEFORE UPDATE ON notification_logs
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();
