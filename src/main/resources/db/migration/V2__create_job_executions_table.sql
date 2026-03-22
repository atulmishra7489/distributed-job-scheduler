CREATE TABLE job_executions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES jobs(id),
    execution_id    VARCHAR(255) NOT NULL UNIQUE,
    status          VARCHAR(20) NOT NULL,
    started_at      TIMESTAMP WITH TIME ZONE,
    completed_at    TIMESTAMP WITH TIME ZONE,
    error_message   TEXT,
    attempt_number  INT NOT NULL DEFAULT 1
);

CREATE INDEX idx_executions_job_id ON job_executions(job_id);
CREATE UNIQUE INDEX idx_executions_idempotency ON job_executions(execution_id);
