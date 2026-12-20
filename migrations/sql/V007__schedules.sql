CREATE TYPE scheduling.schedule_type AS ENUM ('ONCE', 'CRON');
CREATE TYPE scheduling.overlap_policy AS ENUM ('ALLOW', 'SKIP', 'QUEUE');
CREATE TYPE scheduling.misfire_policy AS ENUM ('SKIP', 'LATEST', 'CATCH_UP');
CREATE TYPE scheduling.occurrence_state AS ENUM ('QUEUED', 'ACCEPTED', 'SKIPPED');

CREATE TABLE scheduling.schedules (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    workflow_version_id UUID NOT NULL,
    created_by UUID NOT NULL,
    name VARCHAR(150) NOT NULL CHECK (btrim(name) <> ''),
    schedule_type scheduling.schedule_type NOT NULL,
    cron_expression VARCHAR(150),
    run_at TIMESTAMPTZ,
    timezone VARCHAR(80) NOT NULL DEFAULT 'UTC',
    inputs JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(inputs) = 'object'),
    overlap_policy scheduling.overlap_policy NOT NULL,
    misfire_policy scheduling.misfire_policy NOT NULL,
    max_catch_up INTEGER NOT NULL DEFAULT 10 CHECK (max_catch_up > 0),
    enabled BOOLEAN NOT NULL DEFAULT true,
    next_run_at TIMESTAMPTZ,
    last_scheduled_at TIMESTAMPTZ,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    archived_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    CHECK ((schedule_type = 'ONCE') = (run_at IS NOT NULL)),
    CHECK ((schedule_type = 'CRON') = (cron_expression IS NOT NULL)),
    CHECK (archived_at IS NULL OR NOT enabled),
    FOREIGN KEY (organization_id, workflow_version_id) REFERENCES workflow.workflow_versions (organization_id, id),
    FOREIGN KEY (organization_id, created_by) REFERENCES identity.users (organization_id, id)
);

CREATE TABLE scheduling.schedule_occurrences (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    schedule_id UUID NOT NULL,
    scheduled_at TIMESTAMPTZ NOT NULL,
    workflow_version_id UUID NOT NULL,
    inputs JSONB NOT NULL CHECK (jsonb_typeof(inputs) = 'object'),
    schedule_revision BIGINT NOT NULL CHECK (schedule_revision > 0),
    execution_id UUID NOT NULL UNIQUE,
    status scheduling.occurrence_state NOT NULL,
    reason VARCHAR(120),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    accepted_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    UNIQUE (schedule_id, scheduled_at),
    CHECK ((accepted_at IS NOT NULL) = (status = 'ACCEPTED')),
    FOREIGN KEY (organization_id, schedule_id) REFERENCES scheduling.schedules (organization_id, id),
    FOREIGN KEY (organization_id, workflow_version_id) REFERENCES workflow.workflow_versions (organization_id, id)
);
CREATE UNIQUE INDEX ON scheduling.schedules (organization_id, name) WHERE archived_at IS NULL;
