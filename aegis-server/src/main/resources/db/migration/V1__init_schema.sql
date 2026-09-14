-- ==========================================
-- AEGIS Database Schema Initial Migration
-- ==========================================

-- ==========================================
-- WORKFLOWS
-- ==========================================
CREATE TABLE workflows (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            VARCHAR(255) NOT NULL,
    description     TEXT DEFAULT '',
    status          VARCHAR(32) NOT NULL DEFAULT 'CREATED'
                    CHECK (status IN ('CREATED','RUNNING','COMPLETED','FAILED','CANCELLED')),
    priority        INTEGER NOT NULL DEFAULT 0,
    metadata        JSONB NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    version         INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX idx_workflows_status ON workflows(status);

-- ==========================================
-- TASKS
-- ==========================================
CREATE TABLE tasks (
    id                          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id                 UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    name                        VARCHAR(255) NOT NULL,
    type                        VARCHAR(32) NOT NULL DEFAULT 'STANDARD'
                                CHECK (type IN ('STANDARD','AGENT','APPROVAL')),
    status                      VARCHAR(32) NOT NULL DEFAULT 'PENDING'
                                CHECK (status IN ('PENDING','QUEUED','LEASED','RUNNING',
                                       'SUCCEEDED','FAILED','TIMED_OUT','DEAD_LETTERED','CANCELLED')),
    priority                    INTEGER NOT NULL DEFAULT 0,
    payload                     JSONB NOT NULL DEFAULT '{}',
    result                      JSONB,
    error_message               TEXT DEFAULT '',

    -- Lease management
    worker_id                   UUID,
    lease_id                    UUID,
    lease_expires_at            TIMESTAMPTZ,
    lease_version               INTEGER NOT NULL DEFAULT 0,

    -- Execution configuration
    max_retries                 INTEGER NOT NULL DEFAULT 3,
    retry_count                 INTEGER NOT NULL DEFAULT 0,
    retry_backoff_base_seconds  INTEGER NOT NULL DEFAULT 2,
    timeout_seconds             INTEGER NOT NULL DEFAULT 300,
    heartbeat_timeout_seconds   INTEGER NOT NULL DEFAULT 30,

    -- Idempotency
    idempotency_key             VARCHAR(255),

    -- Rate limiting
    rate_limit_key              VARCHAR(255),
    rate_limit_per_second       INTEGER DEFAULT 0,

    -- Timestamps
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    queued_at                   TIMESTAMPTZ,
    started_at                  TIMESTAMPTZ,
    completed_at                TIMESTAMPTZ,

    version                     INTEGER NOT NULL DEFAULT 1
);

-- Index for SKIP LOCKED task claiming: only queued tasks, ordered by priority
CREATE INDEX idx_tasks_queue ON tasks(priority DESC, queued_at ASC)
    WHERE status = 'QUEUED';

-- Index for lease expiry scanning
CREATE INDEX idx_tasks_lease_expiry ON tasks(lease_expires_at)
    WHERE status IN ('LEASED', 'RUNNING') AND lease_expires_at IS NOT NULL;

-- Index for workflow task lookups
CREATE INDEX idx_tasks_workflow_id ON tasks(workflow_id);

-- Index for worker task lookups
CREATE INDEX idx_tasks_worker_id ON tasks(worker_id)
    WHERE worker_id IS NOT NULL;

-- Index for idempotency lookups
CREATE INDEX idx_tasks_idempotency ON tasks(idempotency_key)
    WHERE idempotency_key IS NOT NULL AND idempotency_key != '';

-- ==========================================
-- TASK DEPENDENCIES (DAG edges)
-- ==========================================
CREATE TABLE task_dependencies (
    task_id             UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    depends_on_task_id  UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, depends_on_task_id),
    CHECK (task_id != depends_on_task_id)
);

CREATE INDEX idx_task_deps_depends_on ON task_dependencies(depends_on_task_id);

-- ==========================================
-- TASK ATTEMPTS
-- ==========================================
CREATE TABLE task_attempts (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id         UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    worker_id       UUID,
    attempt_number  INTEGER NOT NULL,
    status          VARCHAR(32) NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ,
    error_message   TEXT DEFAULT '',
    result          JSONB,
    UNIQUE(task_id, attempt_number)
);

CREATE INDEX idx_attempts_task_id ON task_attempts(task_id);

-- ==========================================
-- DEAD LETTER QUEUE
-- ==========================================
CREATE TABLE dead_letter_queue (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id             UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    workflow_id         UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    task_name           VARCHAR(255) NOT NULL DEFAULT '',
    reason              TEXT NOT NULL,
    last_error          TEXT DEFAULT '',
    total_attempts      INTEGER NOT NULL,
    original_payload    JSONB,
    dead_lettered_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_dlq_workflow_id ON dead_letter_queue(workflow_id);
CREATE INDEX idx_dlq_dead_lettered_at ON dead_letter_queue(dead_lettered_at);
CREATE INDEX idx_dlq_keyset ON dead_letter_queue(dead_lettered_at DESC, id DESC);

-- ==========================================
-- WORKERS
-- ==========================================
CREATE TABLE workers (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                VARCHAR(255) NOT NULL,
    status              VARCHAR(32) NOT NULL DEFAULT 'ACTIVE'
                        CHECK (status IN ('ACTIVE','DRAINING','OFFLINE')),
    capabilities        JSONB NOT NULL DEFAULT '[]',
    current_tasks       INTEGER NOT NULL DEFAULT 0
                        CHECK (current_tasks >= 0),
    max_concurrency     INTEGER NOT NULL DEFAULT 5,
    last_heartbeat_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    registered_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata            JSONB NOT NULL DEFAULT '{}'
);

CREATE INDEX idx_workers_status ON workers(status);
CREATE INDEX idx_workers_heartbeat ON workers(last_heartbeat_at);

-- ==========================================
-- IDEMPOTENCY KEYS
-- ==========================================
CREATE TABLE idempotency_keys (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key     VARCHAR(255) NOT NULL UNIQUE,
    task_id             UUID NOT NULL,
    response_data       JSONB,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at          TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_idempotency_key ON idempotency_keys(idempotency_key);
CREATE INDEX idx_idempotency_expires ON idempotency_keys(expires_at);
