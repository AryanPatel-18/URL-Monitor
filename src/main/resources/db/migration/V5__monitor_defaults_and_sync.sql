-- =============================================================================
-- Monitor URLs — Monitor Defaults, Schedule Sync & Inheritance Flags (V5)
-- =============================================================================

ALTER TABLE monitors
    ADD COLUMN default_interval_seconds INT,
    ADD COLUMN default_timeout_ms       INT,
    ADD COLUMN default_request_config   JSONB,
    ADD COLUMN sync_schedule_anchor     BOOLEAN     NOT NULL DEFAULT FALSE,
    ADD COLUMN shared_anchor_at         TIMESTAMPTZ,
    ADD CONSTRAINT chk_monitors_default_interval_seconds CHECK (default_interval_seconds IS NULL OR default_interval_seconds >= 60),
    ADD CONSTRAINT chk_monitors_default_timeout_ms       CHECK (default_timeout_ms IS NULL OR default_timeout_ms > 0);

ALTER TABLE monitor_requests
    ADD COLUMN inherits_monitor_defaults BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN inherits_default_interval BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN inherits_default_timeout  BOOLEAN NOT NULL DEFAULT FALSE;
