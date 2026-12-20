CREATE TYPE execution.dependency_state AS ENUM ('UNRESOLVED', 'SATISFIED', 'INACTIVE', 'BLOCKED');
CREATE TYPE execution.attempt_state AS ENUM ('DISPATCHED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'LOST', 'CANCELLED', 'SUPERSEDED');

CREATE TABLE execution.task_dependencies (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    workflow_execution_id UUID NOT NULL,
    upstream_task_id UUID NOT NULL,
    downstream_task_id UUID NOT NULL,
    condition JSONB,
    resolution execution.dependency_state NOT NULL DEFAULT 'UNRESOLVED',
    resolved_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, workflow_execution_id, upstream_task_id, downstream_task_id),
    CHECK (upstream_task_id <> downstream_task_id),
    CHECK ((resolved_at IS NULL) = (resolution = 'UNRESOLVED')),
    FOREIGN KEY (organization_id, workflow_execution_id) REFERENCES execution.workflow_executions (organization_id, id),
    FOREIGN KEY (organization_id, workflow_execution_id, upstream_task_id) REFERENCES execution.task_executions (organization_id, workflow_execution_id, id),
    FOREIGN KEY (organization_id, workflow_execution_id, downstream_task_id) REFERENCES execution.task_executions (organization_id, workflow_execution_id, id)
);

CREATE TABLE execution.task_attempts (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    task_execution_id UUID NOT NULL,
    dispatch_generation BIGINT NOT NULL CHECK (dispatch_generation > 0),
    attempt_number INTEGER CHECK (attempt_number > 0),
    worker_session_id UUID,
    status execution.attempt_state NOT NULL DEFAULT 'DISPATCHED',
    fencing_token BIGINT CHECK (fencing_token > 0),
    dispatched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    claim_by TIMESTAMPTZ NOT NULL CHECK (claim_by > dispatched_at),
    claimed_at TIMESTAMPTZ,
    deadline_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error_code VARCHAR(100),
    error_details JSONB,
    result JSONB,
    UNIQUE (organization_id, id),
    UNIQUE (task_execution_id, dispatch_generation),
    UNIQUE (organization_id, task_execution_id, id),
    UNIQUE (organization_id, task_execution_id, id, worker_session_id, fencing_token),
    CHECK (num_nonnulls(attempt_number, worker_session_id, fencing_token, claimed_at, deadline_at) IN (0, 5)),
    CHECK (status IN ('DISPATCHED','CANCELLED','SUPERSEDED') OR claimed_at IS NOT NULL),
    CHECK (status <> 'DISPATCHED' OR claimed_at IS NULL),
    CHECK ((completed_at IS NULL) = (status IN ('DISPATCHED','RUNNING'))),
    CHECK (deadline_at > claimed_at),
    FOREIGN KEY (organization_id, task_execution_id) REFERENCES execution.task_executions (organization_id, id),
    FOREIGN KEY (organization_id, worker_session_id) REFERENCES registry.worker_sessions (organization_id, id)
);

CREATE TABLE execution.task_leases (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    task_execution_id UUID NOT NULL PRIMARY KEY,
    task_attempt_id UUID NOT NULL UNIQUE,
    worker_session_id UUID NOT NULL,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL CHECK (expires_at > acquired_at),
    renewed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, task_execution_id),
    CHECK (renewed_at >= acquired_at AND expires_at > renewed_at),
    FOREIGN KEY (organization_id, task_execution_id) REFERENCES execution.task_executions (organization_id, id),
    FOREIGN KEY (organization_id, task_execution_id, task_attempt_id, worker_session_id, fencing_token) REFERENCES execution.task_attempts (organization_id, task_execution_id, id, worker_session_id, fencing_token),
    FOREIGN KEY (organization_id, worker_session_id) REFERENCES registry.worker_sessions (organization_id, id)
);

CREATE TABLE execution.execution_state_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL PRIMARY KEY,
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    workflow_execution_id UUID NOT NULL,
    task_execution_id UUID,
    task_attempt_id UUID,
    event_type VARCHAR(100) NOT NULL CHECK (btrim(event_type) <> ''),
    source_event_id UUID,
    entity_state_version BIGINT CHECK (entity_state_version >= 0),
    old_state VARCHAR(40),
    new_state VARCHAR(40),
    details JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(details) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (task_attempt_id IS NULL OR task_execution_id IS NOT NULL),
    FOREIGN KEY (organization_id, workflow_execution_id) REFERENCES execution.workflow_executions (organization_id, id),
    FOREIGN KEY (organization_id, workflow_execution_id, task_execution_id) REFERENCES execution.task_executions (organization_id, workflow_execution_id, id),
    FOREIGN KEY (organization_id, task_execution_id, task_attempt_id) REFERENCES execution.task_attempts (organization_id, task_execution_id, id)
);
CREATE UNIQUE INDEX ON execution.task_attempts (task_execution_id, attempt_number) WHERE attempt_number IS NOT NULL;
CREATE UNIQUE INDEX ON execution.task_attempts (task_execution_id, fencing_token) WHERE fencing_token IS NOT NULL;
CREATE UNIQUE INDEX ON execution.task_attempts (task_execution_id) WHERE status IN ('DISPATCHED','RUNNING');
