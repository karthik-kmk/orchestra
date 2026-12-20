CREATE TYPE registry.worker_state AS ENUM ('STARTING', 'ONLINE', 'DRAINING', 'OFFLINE');

CREATE TABLE registry.task_definitions (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    category VARCHAR(20) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    UNIQUE (organization_id, name),
    CHECK (category IN ('BUILTIN','CUSTOM'))
);

CREATE TABLE registry.task_versions (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    task_definition_id UUID NOT NULL,
    version VARCHAR(80) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    input_schema JSONB NOT NULL CHECK (jsonb_typeof(input_schema) = 'object'),
    output_schema JSONB NOT NULL CHECK (jsonb_typeof(output_schema) = 'object'),
    contract_fingerprint BYTEA NOT NULL CHECK (octet_length(contract_fingerprint) = 32),
    execution_mode VARCHAR(20) NOT NULL,
    default_settings JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(default_settings) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    UNIQUE (task_definition_id, version),
    CHECK (execution_mode IN ('ASYNC','PROCESS')),
    FOREIGN KEY (organization_id, task_definition_id) REFERENCES registry.task_definitions (organization_id, id)
);

CREATE TABLE registry.workers (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    credential_id UUID NOT NULL,
    name VARCHAR(150) NOT NULL CHECK (btrim(name) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    retired_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    FOREIGN KEY (organization_id, credential_id) REFERENCES identity.service_credentials (organization_id, id)
);

CREATE TABLE registry.worker_sessions (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    worker_id UUID NOT NULL,
    status registry.worker_state NOT NULL,
    concurrency_limit INTEGER NOT NULL CHECK (concurrency_limit > 0),
    reported_active_tasks INTEGER NOT NULL DEFAULT 0 CHECK (reported_active_tasks >= 0),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    heartbeat_expires_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    FOREIGN KEY (organization_id, worker_id) REFERENCES registry.workers (organization_id, id)
);

CREATE TABLE registry.worker_capabilities (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    worker_session_id UUID NOT NULL,
    task_version_id UUID NOT NULL,
    routing_group VARCHAR(150) NOT NULL CHECK (btrim(routing_group) <> ''),
    registered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (organization_id, worker_session_id, task_version_id),
    FOREIGN KEY (organization_id, worker_session_id) REFERENCES registry.worker_sessions (organization_id, id),
    FOREIGN KEY (organization_id, task_version_id) REFERENCES registry.task_versions (organization_id, id)
);
CREATE UNIQUE INDEX ON registry.workers (organization_id, name) WHERE retired_at IS NULL;
CREATE UNIQUE INDEX ON registry.worker_sessions (worker_id) WHERE ended_at IS NULL;
