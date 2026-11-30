-- toolgate initial schema.
--
-- Order matters: api_keys, providers and tools exist before executions,
-- which references all three.

CREATE TABLE IF NOT EXISTS schema_migrations (
    filename    TEXT PRIMARY KEY,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id          BIGSERIAL PRIMARY KEY,
    name        TEXT NOT NULL,
    key_hash    TEXT NOT NULL UNIQUE,
    scopes      TEXT[] NOT NULL DEFAULT '{}',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at  TIMESTAMPTZ
);

CREATE TABLE providers (
    id                  BIGSERIAL PRIMARY KEY,
    name                TEXT NOT NULL UNIQUE,
    base_url            TEXT NOT NULL,
    rate_limit_per_sec  NUMERIC NOT NULL,
    burst               INTEGER NOT NULL,
    auth_type           TEXT NOT NULL DEFAULT 'none',
    auth_header_name    TEXT,
    credential_enc      BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT providers_auth_type_known
        CHECK (auth_type IN ('none', 'bearer', 'header_key'))
);

CREATE TABLE tools (
    id                  BIGSERIAL PRIMARY KEY,
    provider_id         BIGINT NOT NULL REFERENCES providers(id) ON DELETE CASCADE,
    name                TEXT NOT NULL UNIQUE,
    http_method         TEXT NOT NULL,
    path_template       TEXT NOT NULL,
    args_schema         JSONB NOT NULL,
    is_idempotent       BOOLEAN NOT NULL DEFAULT false,
    cache_ttl_seconds   INTEGER,
    timeout_ms          INTEGER NOT NULL DEFAULT 10000,
    max_attempts        INTEGER NOT NULL DEFAULT 5,
    CONSTRAINT tools_cache_requires_idempotent
        CHECK (cache_ttl_seconds IS NULL OR is_idempotent)
);

CREATE TYPE execution_state AS ENUM
    ('queued', 'running', 'succeeded', 'failed', 'dead_letter');

CREATE TABLE executions (
    id                  UUID PRIMARY KEY,
    tool_id             BIGINT NOT NULL REFERENCES tools(id),
    caller_id           BIGINT NOT NULL REFERENCES api_keys(id),
    args                JSONB NOT NULL,
    idempotency_key     TEXT,
    state               execution_state NOT NULL DEFAULT 'queued',
    attempts            INTEGER NOT NULL DEFAULT 0,
    next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_expires_at    TIMESTAMPTZ,
    locked_by           TEXT,
    callback_url        TEXT,
    result              JSONB,
    error               TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Exactly-once submission, enforced by the database rather than by app code.
CREATE UNIQUE INDEX executions_idem_uniq
    ON executions (caller_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- The queue poll. Covers both queued work and running work whose lease died.
CREATE INDEX executions_claimable
    ON executions (next_attempt_at)
    WHERE state IN ('queued', 'running');

CREATE TABLE execution_attempts (
    id              BIGSERIAL PRIMARY KEY,
    execution_id    UUID NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    attempt_no      INTEGER NOT NULL,
    worker_id       TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    finished_at     TIMESTAMPTZ,
    status_code     INTEGER,
    outcome         TEXT NOT NULL,
    error           TEXT,
    duration_ms     INTEGER,
    UNIQUE (execution_id, attempt_no)
);

CREATE INDEX execution_attempts_by_execution
    ON execution_attempts (execution_id, attempt_no);

CREATE TABLE outbox (
    id              BIGSERIAL PRIMARY KEY,
    execution_id    UUID NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    state           TEXT NOT NULL DEFAULT 'pending',
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at    TIMESTAMPTZ,
    last_error      TEXT
);

CREATE INDEX outbox_pending
    ON outbox (next_attempt_at)
    WHERE state = 'pending';
