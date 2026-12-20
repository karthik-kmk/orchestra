CREATE TYPE workflow.trigger_type AS ENUM ('MANUAL', 'API');

CREATE TABLE workflow.workflows (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    name VARCHAR(200) NOT NULL CHECK (btrim(name) <> ''),
    description TEXT NOT NULL DEFAULT '',
    created_by UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    archived_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    FOREIGN KEY (organization_id, created_by) REFERENCES identity.users (organization_id, id)
);

CREATE TABLE workflow.workflow_drafts (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    workflow_id UUID NOT NULL PRIMARY KEY,
    definition JSONB NOT NULL CHECK (jsonb_typeof(definition) = 'object'),
    editor_layout JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(editor_layout) = 'object'),
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    updated_by UUID NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, workflow_id),
    FOREIGN KEY (organization_id, workflow_id) REFERENCES workflow.workflows (organization_id, id),
    FOREIGN KEY (organization_id, updated_by) REFERENCES identity.users (organization_id, id)
);

CREATE TABLE workflow.workflow_versions (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    workflow_id UUID NOT NULL,
    version INTEGER NOT NULL CHECK (version > 0),
    definition JSONB NOT NULL CHECK (jsonb_typeof(definition) = 'object'),
    editor_layout JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(editor_layout) = 'object'),
    definition_hash BYTEA NOT NULL CHECK (octet_length(definition_hash) = 32),
    published_by UUID NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    UNIQUE (workflow_id, version),
    UNIQUE (organization_id, workflow_id, id),
    FOREIGN KEY (organization_id, workflow_id) REFERENCES workflow.workflows (organization_id, id),
    FOREIGN KEY (organization_id, published_by) REFERENCES identity.users (organization_id, id)
);

CREATE TABLE workflow.execution_requests (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    workflow_version_id UUID NOT NULL,
    requested_by UUID NOT NULL,
    trigger_type workflow.trigger_type NOT NULL,
    idempotency_key VARCHAR(200) NOT NULL CHECK (btrim(idempotency_key) <> ''),
    request_hash BYTEA NOT NULL CHECK (octet_length(request_hash) = 32),
    inputs JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(inputs) = 'object'),
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    UNIQUE (organization_id, requested_by, idempotency_key),
    FOREIGN KEY (organization_id, workflow_version_id) REFERENCES workflow.workflow_versions (organization_id, id),
    FOREIGN KEY (organization_id, requested_by) REFERENCES identity.users (organization_id, id)
);
CREATE UNIQUE INDEX ON workflow.workflows (organization_id, name) WHERE archived_at IS NULL;
