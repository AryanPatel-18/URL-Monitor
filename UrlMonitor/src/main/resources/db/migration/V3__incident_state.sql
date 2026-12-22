-- =============================================================================
-- Monitor URLs — Phase 5 Result Processor & Incident State Schema (V3)
-- Approved baseline: R-1, R-3, R-4, R-7 + durable incident notification outbox
-- =============================================================================

-- 1. Per-request chronological incident progression state (R-1)
CREATE TABLE monitor_request_incident_state (
    monitor_request_id    UUID        PRIMARY KEY REFERENCES monitor_requests (id) ON DELETE CASCADE,
    consecutive_failures  INT         NOT NULL DEFAULT 0,
    consecutive_successes INT         NOT NULL DEFAULT 0,
    last_checked_at       TIMESTAMPTZ,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT chk_incident_state_consecutive_failures  CHECK (consecutive_failures >= 0),
    CONSTRAINT chk_incident_state_consecutive_successes CHECK (consecutive_successes >= 0)
);

CREATE TRIGGER trg_monitor_request_incident_state_updated_at
    BEFORE UPDATE ON monitor_request_incident_state
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();

-- 2. Durable outbox for incident open/resolved notification events (Phase 5 -> notifications)
CREATE TABLE incident_notification_outbox (
    id                 UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    incident_id        UUID        NOT NULL REFERENCES incidents (id) ON DELETE CASCADE,
    monitor_request_id UUID        NOT NULL REFERENCES monitor_requests (id) ON DELETE CASCADE,
    user_id            UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    notification_type  VARCHAR(50) NOT NULL,
    occurred_at        TIMESTAMPTZ NOT NULL,
    failure_count      INT         NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at       TIMESTAMPTZ,

    CONSTRAINT chk_incident_notification_outbox_type          CHECK (notification_type IN ('INCIDENT_OPENED', 'INCIDENT_RESOLVED')),
    CONSTRAINT chk_incident_notification_outbox_failure_count CHECK (failure_count >= 0)
);

CREATE INDEX idx_incident_notification_outbox_unpublished
    ON incident_notification_outbox (created_at)
    WHERE published_at IS NULL;

CREATE INDEX idx_incident_notification_outbox_published_at
    ON incident_notification_outbox (published_at)
    WHERE published_at IS NOT NULL;

-- 3. Batched retention pruning index on raw check results (R-4)
CREATE INDEX IF NOT EXISTS idx_monitor_request_results_checked_at
    ON monitor_request_results (checked_at);

-- 4. Incident history query index per monitor request
CREATE INDEX IF NOT EXISTS idx_incidents_req_started
    ON incidents (monitor_request_id, started_at DESC);
