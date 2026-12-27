-- +goose Up
CREATE TABLE app.editors (
    museum uuid NOT NULL,
    issuer text NOT NULL,
    subject text NOT NULL,
    editor uuid NOT NULL,
    PRIMARY KEY (museum, issuer, subject),
    UNIQUE (museum, editor)
);

-- +goose StatementBegin
CREATE FUNCTION app.lock_editor(uuid, uuid, text, text)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    SELECT EXISTS (SELECT FROM app.editors
        WHERE museum=$1 AND editor=$2 AND issuer=$3 AND subject=$4 FOR SHARE);
$$;
-- +goose StatementEnd

CREATE TABLE app.exhibitions (
    id uuid PRIMARY KEY,
    museum uuid NOT NULL,
    published boolean NOT NULL DEFAULT false,
    UNIQUE (museum, id)
);

CREATE TABLE app.titles (
    museum uuid NOT NULL,
    exhibition uuid NOT NULL,
    locale text NOT NULL CHECK (locale ~ '^[a-z]{2}$'),
    revision bigint NOT NULL CHECK (revision > 0),
    title text NOT NULL CHECK (char_length(title) BETWEEN 1 AND 160),
    PRIMARY KEY (museum, exhibition, locale),
    FOREIGN KEY (museum, exhibition) REFERENCES app.exhibitions(museum,id)
);

CREATE VIEW app.cards WITH (security_barrier=true) AS
    SELECT t.museum,t.exhibition,t.locale,t.title
    FROM app.titles t JOIN app.exhibitions e ON (e.museum,e.id)=(t.museum,t.exhibition)
    WHERE e.published;

CREATE TABLE app.contacts (
    exhibition uuid PRIMARY KEY REFERENCES app.exhibitions(id),
    address text NOT NULL
);

GRANT SELECT ON app.editors, app.exhibitions, app.titles TO museum_app;
GRANT EXECUTE ON FUNCTION app.lock_editor(uuid,uuid,text,text) TO museum_app;
GRANT UPDATE (revision,title) ON app.titles TO museum_app;
GRANT SELECT ON app.contacts TO museum_worker;
