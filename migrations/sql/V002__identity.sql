CREATE TYPE identity.user_role AS ENUM ('ADMIN', 'DEVELOPER', 'OPERATOR');

CREATE TABLE identity.organizations (
    id UUID NOT NULL PRIMARY KEY DEFAULT gen_random_uuid(),
    slug VARCHAR(80) NOT NULL UNIQUE,
    name VARCHAR(200) NOT NULL CHECK (btrim(name) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE identity.users (
    id UUID NOT NULL PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    email VARCHAR(320) NOT NULL CHECK (btrim(email) <> ''),
    display_name VARCHAR(200) NOT NULL CHECK (btrim(display_name) <> ''),
    password_hash TEXT NOT NULL,
    role identity.user_role NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    UNIQUE (organization_id, email),
    CHECK (email = lower(btrim(email)))
);

CREATE TABLE identity.sessions (
    id UUID NOT NULL PRIMARY KEY,
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    user_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL CHECK (expires_at > created_at),
    revoked_at TIMESTAMPTZ,
    revoke_reason VARCHAR(100),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    FOREIGN KEY (organization_id, user_id) REFERENCES identity.users (organization_id, id)
);

CREATE TABLE identity.refresh_tokens (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    session_id UUID NOT NULL,
    token_hash BYTEA NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
    parent_token_id UUID,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL CHECK (expires_at > issued_at),
    consumed_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    UNIQUE (organization_id, session_id, id),
    FOREIGN KEY (organization_id, session_id) REFERENCES identity.sessions (organization_id, id),
    FOREIGN KEY (organization_id, session_id, parent_token_id) REFERENCES identity.refresh_tokens (organization_id, session_id, id)
);

CREATE TABLE identity.service_credentials (
    organization_id UUID NOT NULL REFERENCES identity.organizations(id),
    id UUID NOT NULL PRIMARY KEY,
    name VARCHAR(150) NOT NULL CHECK (btrim(name) <> ''),
    principal_type VARCHAR(20) NOT NULL,
    secret_hash BYTEA NOT NULL CHECK (octet_length(secret_hash) = 32),
    allowed_namespaces TEXT[] NOT NULL DEFAULT '{}',
    scopes TEXT[] NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ,
    UNIQUE (organization_id, id),
    UNIQUE (organization_id, name),
    CHECK (principal_type IN ('SERVICE','WORKER'))
);
CREATE UNIQUE INDEX ON identity.refresh_tokens (parent_token_id) WHERE parent_token_id IS NOT NULL;
CREATE UNIQUE INDEX ON identity.refresh_tokens (session_id) WHERE consumed_at IS NULL AND revoked_at IS NULL;
