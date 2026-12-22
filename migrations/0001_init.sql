CREATE TABLE jobs (
    id              UUID PRIMARY KEY,
    queue           TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'ready'
                    CHECK (status IN ('ready', 'running', 'done', 'dead')),
    attempts        INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL CHECK (max_attempts > 0),
    run_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_token     UUID,
    lease_expires   TIMESTAMPTZ,
    last_error      TEXT,
    idempotency_key TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (queue, idempotency_key)
);
CREATE INDEX jobs_ready ON jobs (queue, run_at) WHERE status = 'ready';
CREATE INDEX jobs_leased ON jobs (queue, lease_expires) WHERE status = 'running';
