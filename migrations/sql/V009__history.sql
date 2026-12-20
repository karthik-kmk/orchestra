CREATE TABLE execution.artifacts (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    workflow_execution_id UUID NOT NULL,
    task_execution_id UUID NOT NULL,
    task_attempt_id UUID NOT NULL,
    object_key TEXT NOT NULL UNIQUE CHECK (btrim(object_key) <> ''),
    content_type VARCHAR(200) NOT NULL CHECK (btrim(content_type) <> ''),
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    checksum_sha256 BYTEA NOT NULL CHECK (octet_length(checksum_sha256) = 32),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    FOREIGN KEY (organization_id, workflow_execution_id) REFERENCES execution.workflow_executions (organization_id, id),
    FOREIGN KEY (organization_id, workflow_execution_id, task_execution_id) REFERENCES execution.task_executions (organization_id, workflow_execution_id, id),
    FOREIGN KEY (organization_id, task_execution_id, task_attempt_id) REFERENCES execution.task_attempts (organization_id, task_execution_id, id)
);

CREATE TABLE execution.task_logs (
    id BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL PRIMARY KEY,
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    task_attempt_id UUID NOT NULL,
    sequence_number BIGINT NOT NULL CHECK (sequence_number >= 0),
    level VARCHAR(12) NOT NULL,
    message TEXT NOT NULL,
    attributes JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(attributes) = 'object'),
    emitted_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (task_attempt_id, sequence_number),
    CHECK (level IN ('DEBUG','INFO','WARNING','ERROR','CRITICAL')),
    FOREIGN KEY (organization_id, task_attempt_id) REFERENCES execution.task_attempts (organization_id, id)
);

CREATE TABLE audit.audit_logs (
    id BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL PRIMARY KEY,
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    actor_user_id UUID,
    actor_credential_id UUID,
    action VARCHAR(100) NOT NULL CHECK (btrim(action) <> ''),
    resource_type VARCHAR(100) NOT NULL CHECK (btrim(resource_type) <> ''),
    resource_id UUID,
    outcome VARCHAR(20) NOT NULL,
    correlation_id UUID,
    details JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(details) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (num_nonnulls(actor_user_id, actor_credential_id) <= 1),
    CHECK (outcome IN ('SUCCESS','DENIED','FAILURE')),
    FOREIGN KEY (organization_id, actor_user_id) REFERENCES identity.users (organization_id, id),
    FOREIGN KEY (organization_id, actor_credential_id) REFERENCES identity.service_credentials (organization_id, id)
);
