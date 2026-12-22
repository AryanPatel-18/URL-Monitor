-- =============================================================================
-- Monitor URLs — Phase 10 Google OAuth Identity Support (V8)
-- Approved baseline: OAUTH-FLOW / OAUTH-LINK / OAUTH-FE / OAUTH-CFG (2026-12-21)
-- =============================================================================

-- Allow passwordless Google OAuth user accounts
ALTER TABLE users
    ALTER COLUMN password_hash DROP NOT NULL;

-- Track immutable Google subject ID and auth provider ('LOCAL' | 'GOOGLE' | 'BOTH')
ALTER TABLE users
    ADD COLUMN google_sub VARCHAR(255),
    ADD COLUMN auth_provider VARCHAR(20) NOT NULL DEFAULT 'LOCAL';

-- Enforce unique Google subject identity when present (allows multiple NULLs for LOCAL users)
CREATE UNIQUE INDEX uq_users_google_sub
    ON users (google_sub)
    WHERE google_sub IS NOT NULL;

-- Enforce valid provider enum values and guarantee at least one authentication credential
ALTER TABLE users
    ADD CONSTRAINT chk_users_auth_provider
        CHECK (auth_provider IN ('LOCAL', 'GOOGLE', 'BOTH')),
    ADD CONSTRAINT chk_users_password_or_google
        CHECK (password_hash IS NOT NULL OR google_sub IS NOT NULL);
