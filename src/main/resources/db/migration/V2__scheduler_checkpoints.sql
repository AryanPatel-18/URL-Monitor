-- =============================================================================
-- Monitor URLs — Phase 3 Durable Scheduling Cursor (S-5)
-- Tracks latest Kafka-acknowledged scheduled execution timestamp per request.
-- =============================================================================

CREATE TABLE scheduler_checkpoints (
    monitor_request_id           UUID        PRIMARY KEY REFERENCES monitor_requests (id) ON DELETE CASCADE,
    last_dispatched_scheduled_at TIMESTAMPTZ NOT NULL,
    updated_at                   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TRIGGER trg_scheduler_checkpoints_updated_at
    BEFORE UPDATE ON scheduler_checkpoints
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();
