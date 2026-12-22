-- =============================================================================
-- Monitor URLs — Phase 8 Notification Logs Retention Partial Index (V7)
-- Approved baseline: C-8 Option A
-- =============================================================================

CREATE INDEX IF NOT EXISTS idx_notification_logs_terminal_retention
    ON notification_logs (updated_at)
    WHERE delivery_status IN ('SENT', 'SKIPPED', 'DEAD_LETTER');
