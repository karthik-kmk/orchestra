CREATE TYPE execution.trigger_type AS ENUM ('MANUAL', 'API', 'SCHEDULE');
CREATE TYPE execution.workflow_state AS ENUM ('PENDING', 'RUNNING', 'CANCELLING', 'SUCCEEDED', 'FAILED', 'CANCELLED');
CREATE TYPE execution.task_state AS ENUM ('PENDING', 'READY', 'DISPATCHED', 'RUNNING', 'RETRY_WAIT', 'SUCCEEDED', 'FAILED', 'SKIPPED', 'CANCELLED');

CREATE TABLE execution.workflow_executions (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    workflow_version_id UUID NOT NULL,
    triggered_by UUID,
    trigger_type execution.trigger_type NOT NULL,
    status execution.workflow_state NOT NULL DEFAULT 'PENDING',
    inputs JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(inputs) = 'object'),
    state_version BIGINT NOT NULL DEFAULT 0 CHECK (state_version >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    failure_reason TEXT,
    UNIQUE (organization_id, id),
    CHECK ((completed_at IS NOT NULL) = (status IN ('SUCCEEDED','FAILED','CANCELLED'))),
    FOREIGN KEY (organization_id, workflow_version_id) REFERENCES workflow.workflow_versions (organization_id, id),
    FOREIGN KEY (organization_id, triggered_by) REFERENCES identity.users (organization_id, id)
);

CREATE TABLE execution.task_executions (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    workflow_execution_id UUID NOT NULL,
    node_id VARCHAR(150) NOT NULL CHECK (btrim(node_id) <> ''),
    task_version_id UUID NOT NULL,
    status execution.task_state NOT NULL DEFAULT 'PENDING',
    priority INTEGER NOT NULL DEFAULT 0,
    resolved_inputs JSONB CHECK (jsonb_typeof(resolved_inputs) = 'object'),
    output JSONB,
    unresolved_dependencies INTEGER NOT NULL CHECK (unresolved_dependencies >= 0),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
    timeout_seconds INTEGER NOT NULL CHECK (timeout_seconds > 0),
    retry_policy JSONB NOT NULL CHECK (jsonb_typeof(retry_policy) = 'object'),
    next_retry_at TIMESTAMPTZ,
    dispatch_generation BIGINT NOT NULL DEFAULT 0 CHECK (dispatch_generation >= 0),
    fencing_counter BIGINT NOT NULL DEFAULT 0 CHECK (fencing_counter >= 0),
    state_version BIGINT NOT NULL DEFAULT 0 CHECK (state_version >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    wait_reason VARCHAR(100),
    error_details JSONB,
    UNIQUE (organization_id, id),
    UNIQUE (workflow_execution_id, node_id),
    UNIQUE (organization_id, workflow_execution_id, id),
    CHECK (attempt_count <= max_attempts),
    CHECK ((next_retry_at IS NOT NULL) = (status = 'RETRY_WAIT')),
    CHECK ((completed_at IS NOT NULL) = (status IN ('SUCCEEDED','FAILED','SKIPPED','CANCELLED'))),
    FOREIGN KEY (organization_id, workflow_execution_id) REFERENCES execution.workflow_executions (organization_id, id),
    FOREIGN KEY (organization_id, task_version_id) REFERENCES registry.task_versions (organization_id, id)
);
