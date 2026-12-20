CREATE TYPE messaging.outbox_state AS ENUM ('PENDING', 'CLAIMED', 'PUBLISHED');

CREATE TABLE messaging.api_outbox (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    topic VARCHAR(249) NOT NULL CHECK (btrim(topic) <> ''),
    partition_key VARCHAR(250) NOT NULL CHECK (btrim(partition_key) <> ''),
    event_type VARCHAR(100) NOT NULL CHECK (btrim(event_type) <> ''),
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    envelope JSONB NOT NULL CHECK (jsonb_typeof(envelope) = 'object'),
    status messaging.outbox_state NOT NULL DEFAULT 'PENDING',
    publish_attempts INTEGER NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    claim_id UUID,
    claim_expires_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    CHECK ((claim_id IS NOT NULL) = (status = 'CLAIMED')),
    CHECK ((claim_expires_at IS NOT NULL) = (status = 'CLAIMED')),
    CHECK ((published_at IS NOT NULL) = (status = 'PUBLISHED')),
    CHECK (envelope @> jsonb_build_object('event_id', id, 'organization_id', organization_id))
);

CREATE TABLE messaging.orchestrator_outbox (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    topic VARCHAR(249) NOT NULL CHECK (btrim(topic) <> ''),
    partition_key VARCHAR(250) NOT NULL CHECK (btrim(partition_key) <> ''),
    event_type VARCHAR(100) NOT NULL CHECK (btrim(event_type) <> ''),
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    envelope JSONB NOT NULL CHECK (jsonb_typeof(envelope) = 'object'),
    status messaging.outbox_state NOT NULL DEFAULT 'PENDING',
    publish_attempts INTEGER NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    claim_id UUID,
    claim_expires_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    CHECK ((claim_id IS NOT NULL) = (status = 'CLAIMED')),
    CHECK ((claim_expires_at IS NOT NULL) = (status = 'CLAIMED')),
    CHECK ((published_at IS NOT NULL) = (status = 'PUBLISHED')),
    CHECK (envelope @> jsonb_build_object('event_id', id, 'organization_id', organization_id))
);

CREATE TABLE messaging.scheduler_outbox (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    topic VARCHAR(249) NOT NULL CHECK (btrim(topic) <> ''),
    partition_key VARCHAR(250) NOT NULL CHECK (btrim(partition_key) <> ''),
    event_type VARCHAR(100) NOT NULL CHECK (btrim(event_type) <> ''),
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    envelope JSONB NOT NULL CHECK (jsonb_typeof(envelope) = 'object'),
    status messaging.outbox_state NOT NULL DEFAULT 'PENDING',
    publish_attempts INTEGER NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    claim_id UUID,
    claim_expires_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    CHECK ((claim_id IS NOT NULL) = (status = 'CLAIMED')),
    CHECK ((claim_expires_at IS NOT NULL) = (status = 'CLAIMED')),
    CHECK ((published_at IS NOT NULL) = (status = 'PUBLISHED')),
    CHECK (envelope @> jsonb_build_object('event_id', id, 'organization_id', organization_id))
);

CREATE TABLE messaging.api_processed_events (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    consumer_name VARCHAR(150) NOT NULL,
    event_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_topic VARCHAR(249) NOT NULL,
    source_partition INTEGER NOT NULL CHECK (source_partition >= 0),
    source_offset BIGINT NOT NULL CHECK (source_offset >= 0),
    PRIMARY KEY (organization_id, consumer_name, event_id)
);

CREATE TABLE messaging.orchestrator_processed_events (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    consumer_name VARCHAR(150) NOT NULL,
    event_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_topic VARCHAR(249) NOT NULL,
    source_partition INTEGER NOT NULL CHECK (source_partition >= 0),
    source_offset BIGINT NOT NULL CHECK (source_offset >= 0),
    PRIMARY KEY (organization_id, consumer_name, event_id)
);

CREATE TABLE messaging.scheduler_processed_events (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    consumer_name VARCHAR(150) NOT NULL,
    event_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_topic VARCHAR(249) NOT NULL,
    source_partition INTEGER NOT NULL CHECK (source_partition >= 0),
    source_offset BIGINT NOT NULL CHECK (source_offset >= 0),
    PRIMARY KEY (organization_id, consumer_name, event_id)
);
