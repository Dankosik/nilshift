-- +goose Up
CREATE TABLE app.space_member (
    issuer text COLLATE "C" NOT NULL CHECK (issuer <> ''),
    subject text COLLATE "C" NOT NULL CHECK (subject <> ''),
    space_id bigint NOT NULL CHECK (space_id > 0),
    actor bigint NOT NULL CHECK (actor > 0),
    can_read boolean NOT NULL DEFAULT false,
    can_edit boolean NOT NULL DEFAULT false,
    lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (issuer, subject),
    UNIQUE (space_id, actor)
);

-- +goose StatementBegin
CREATE FUNCTION app.keep_member_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE check_violation USING MESSAGE = 'membership identity is permanent';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER keep_member_identity
BEFORE UPDATE OF issuer, subject, space_id, actor OR DELETE OR TRUNCATE ON app.space_member
FOR EACH STATEMENT EXECUTE FUNCTION app.keep_member_identity();

GRANT SELECT ON app.space_member TO notes_app;
GRANT UPDATE (lock_anchor) ON app.space_member TO notes_app;
