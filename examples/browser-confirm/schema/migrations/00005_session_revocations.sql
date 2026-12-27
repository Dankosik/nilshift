-- +goose Up
CREATE TABLE app.identity_session_revocations (
    issuer text NOT NULL,
    client_id text NOT NULL,
    sid text NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (issuer, client_id, sid)
);

REVOKE ALL ON app.identity_session_revocations FROM PUBLIC;
GRANT SELECT, INSERT, UPDATE, DELETE ON app.identity_session_revocations TO confirmations_app;
