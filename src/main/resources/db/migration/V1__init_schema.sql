-- =============================================================================
-- Monitor URLs — Phase 1 Initial PostgreSQL Schema (V1)
-- Approved baseline: Section 10 + S-2, S-3, D-JSONB, D-OUTBOX, R-3
-- =============================================================================

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- 1. Users
CREATE TABLE users (
    id             UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    email          VARCHAR(255) NOT NULL UNIQUE,
    password_hash  VARCHAR(255) NOT NULL,
    email_verified BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TRIGGER trg_users_updated_at
    BEFORE UPDATE ON users
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();

-- 2. Monitors (base URL / service)
CREATE TABLE monitors (
    id         UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id    UUID         NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    name       VARCHAR(255) NOT NULL,
    url        TEXT         NOT NULL,
    is_active  BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX idx_monitors_user_id ON monitors (user_id);

CREATE TRIGGER trg_monitors_updated_at
    BEFORE UPDATE ON monitors
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();

-- 3. Monitor Requests (independently scheduled HTTP checks)
CREATE TABLE monitor_requests (
    id                        UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
    monitor_id                UUID          NOT NULL REFERENCES monitors (id) ON DELETE CASCADE,
    name                      VARCHAR(255)  NOT NULL,
    path                      VARCHAR(2048) NOT NULL DEFAULT '/',
    request_method            VARCHAR(10)   NOT NULL,
    interval_seconds          INT           NOT NULL DEFAULT 60,
    timeout_ms                INT           NOT NULL DEFAULT 5000,
    expected_status_code      INT           NOT NULL DEFAULT 200,
    expected_response_time_ms INT,
    failure_threshold         INT           NOT NULL DEFAULT 3,
    recovery_threshold        INT           NOT NULL DEFAULT 2,
    request_config            JSONB,
    version                   BIGINT        NOT NULL DEFAULT 1,
    schedule_anchor_at        TIMESTAMPTZ   NOT NULL DEFAULT now(),
    is_active                 BOOLEAN       NOT NULL DEFAULT TRUE,
    created_at                TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at                TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT chk_monitor_requests_interval_seconds      CHECK (interval_seconds >= 60),
    CONSTRAINT chk_monitor_requests_timeout_ms            CHECK (timeout_ms > 0),
    CONSTRAINT chk_monitor_requests_expected_status       CHECK (expected_status_code BETWEEN 100 AND 599),
    CONSTRAINT chk_monitor_requests_expected_resp_time    CHECK (expected_response_time_ms IS NULL OR expected_response_time_ms > 0),
    CONSTRAINT chk_monitor_requests_failure_threshold     CHECK (failure_threshold > 0),
    CONSTRAINT chk_monitor_requests_recovery_threshold    CHECK (recovery_threshold > 0),
    CONSTRAINT chk_monitor_requests_version               CHECK (version >= 1)
);

CREATE INDEX idx_monitor_requests_monitor_id ON monitor_requests (monitor_id);

CREATE TRIGGER trg_monitor_requests_updated_at
    BEFORE UPDATE ON monitor_requests
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();

-- 4. Transactional Outbox Events (D-OUTBOX)
CREATE TABLE outbox_events (
    id                UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type    VARCHAR(50)  NOT NULL,
    aggregate_id      UUID         NOT NULL,
    aggregate_version BIGINT       NOT NULL,
    event_type        VARCHAR(50)  NOT NULL,
    topic             VARCHAR(100) NOT NULL,
    payload           JSONB        NOT NULL,
    status            VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    retry_count       INT          NOT NULL DEFAULT 0,
    next_attempt_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at      TIMESTAMPTZ,
    last_error        TEXT,

    CONSTRAINT chk_outbox_events_status      CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT chk_outbox_events_retry_count CHECK (retry_count >= 0)
);

CREATE INDEX idx_outbox_pending
    ON outbox_events (next_attempt_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX idx_outbox_published_at
    ON outbox_events (published_at)
    WHERE status = 'PUBLISHED';

-- 5. Monitor Request Results
CREATE TABLE monitor_request_results (
    id                 UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    execution_id       UUID        NOT NULL UNIQUE,
    monitor_request_id UUID        NOT NULL REFERENCES monitor_requests (id) ON DELETE CASCADE,
    is_success         BOOLEAN     NOT NULL,
    http_status_code   INT,
    response_time_ms   BIGINT,
    error_type         VARCHAR(50),
    error_message      TEXT,
    checked_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at       TIMESTAMPTZ
);

CREATE INDEX idx_monitor_request_results_req_checked
    ON monitor_request_results (monitor_request_id, checked_at);

-- 6. Incidents
CREATE TABLE incidents (
    id                 UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    monitor_request_id UUID        NOT NULL REFERENCES monitor_requests (id) ON DELETE CASCADE,
    started_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at        TIMESTAMPTZ,
    is_resolved        BOOLEAN     NOT NULL DEFAULT FALSE,
    failure_count      INT         NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_incidents_monitor_request_id ON incidents (monitor_request_id);

CREATE UNIQUE INDEX one_open_incident_per_request
    ON incidents (monitor_request_id)
    WHERE is_resolved = FALSE;

-- 7. Notification Logs (delivery_status lifecycle kept open for Phase 6 N-7)
CREATE TABLE notification_logs (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    incident_id       UUID        NOT NULL REFERENCES incidents (id) ON DELETE CASCADE,
    user_id           UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    notification_type VARCHAR(30) NOT NULL,
    delivery_status   VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    attempt_count     INT         NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    error_message     TEXT,
    next_attempt_at   TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at           TIMESTAMPTZ
);
