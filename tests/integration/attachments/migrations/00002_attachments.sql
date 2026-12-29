-- +goose Up
CREATE TABLE app.account (
    issuer text NOT NULL,
    subject text NOT NULL,
    tenant_id uuid NOT NULL,
    account_id uuid NOT NULL,
    lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (issuer, subject),
    UNIQUE (tenant_id, account_id)
);

CREATE TABLE app.ticket (
    tenant_id uuid NOT NULL,
    ticket_id uuid NOT NULL,
    PRIMARY KEY (tenant_id, ticket_id)
);

CREATE TABLE app.ticket_member (
    tenant_id uuid NOT NULL,
    ticket_id uuid NOT NULL,
    account_id uuid NOT NULL,
    role text NOT NULL CHECK (role IN ('author', 'staff')),
    active boolean NOT NULL,
    lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (tenant_id, ticket_id, account_id),
    FOREIGN KEY (tenant_id, account_id) REFERENCES app.account (tenant_id, account_id),
    FOREIGN KEY (tenant_id, ticket_id) REFERENCES app.ticket (tenant_id, ticket_id)
);

CREATE UNIQUE INDEX ticket_author ON app.ticket_member (tenant_id, ticket_id) WHERE role = 'author';

CREATE TABLE app.attachment_upload (
    tenant_id uuid NOT NULL,
    upload_id uuid PRIMARY KEY,
    ticket_id uuid NOT NULL,
    created_by uuid NOT NULL,
    object_key text NOT NULL UNIQUE CHECK (object_key <> ''),
    expected_size bigint NOT NULL CHECK (expected_size BETWEEN 1 AND 1048576),
    expected_sha256 bytea NOT NULL CHECK (octet_length(expected_sha256) = 32),
    display_name text NOT NULL CHECK (char_length(display_name) BETWEEN 1 AND 255),
    version_id text,
    size bigint,
    sha256 bytea,
    state text NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'verified', 'confirmed', 'expired')),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (expires_at > created_at),
    confirmed_at timestamptz,
    FOREIGN KEY (tenant_id, ticket_id) REFERENCES app.ticket (tenant_id, ticket_id),
    CHECK ((state = 'confirmed') = (confirmed_at IS NOT NULL)),
    CHECK (
        (state IN ('open', 'expired') AND version_id IS NULL AND size IS NULL AND sha256 IS NULL)
        OR (
            state IN ('verified', 'confirmed', 'expired')
            AND version_id IS NOT NULL AND btrim(version_id) NOT IN ('', 'null')
            AND size IS NOT NULL AND size = expected_size
            AND sha256 IS NOT NULL AND sha256 = expected_sha256
        )
    )
);

CREATE INDEX upload_due ON app.attachment_upload (expires_at, upload_id) WHERE state IN ('open', 'verified');

-- +goose StatementBegin
CREATE FUNCTION app.guard_upload_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.state = 'open' AND NEW.state IN ('verified', 'expired'))
        OR (OLD.state = 'verified' AND NEW.state IN ('confirmed', 'expired') AND NEW.version_id = OLD.version_id)
    THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid upload transition' USING ERRCODE = 'check_violation';
END $$;
-- +goose StatementEnd

CREATE TRIGGER upload_transition BEFORE UPDATE OF state, version_id, size, sha256, confirmed_at
ON app.attachment_upload FOR EACH ROW EXECUTE FUNCTION app.guard_upload_transition();

GRANT SELECT (issuer, subject, tenant_id, account_id), UPDATE (lock_anchor) ON app.account TO attachments_app;
GRANT SELECT (tenant_id, ticket_id, account_id, role, active), UPDATE (lock_anchor) ON app.ticket_member TO attachments_app;
GRANT SELECT,
    INSERT (tenant_id, upload_id, ticket_id, created_by, object_key, expected_size, expected_sha256, display_name, created_at, expires_at),
    UPDATE (state, version_id, size, sha256, confirmed_at)
ON app.attachment_upload TO attachments_app;

GRANT SELECT (upload_id, expires_at, state, object_key), UPDATE (state) ON app.attachment_upload TO attachments_worker;
