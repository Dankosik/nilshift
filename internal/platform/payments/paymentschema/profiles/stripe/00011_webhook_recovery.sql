-- +goose Up
CREATE TABLE app.webhook_operators (
    login name NOT NULL,
    source_id text NOT NULL CHECK (source_id <> ''),
    PRIMARY KEY (login, source_id)
);

CREATE TABLE app.webhook_actions (
    operation_id uuid PRIMARY KEY,
    receipt_id uuid NOT NULL REFERENCES app.webhook_events (id),
    conflict_id uuid UNIQUE REFERENCES app.webhook_conflicts (id),
    evidence_id uuid NOT NULL,
    actor name NOT NULL DEFAULT session_user,
    action text NOT NULL CHECK (action IN ('retry', 'resume', 'close')),
    decision text NOT NULL CHECK (decision IN
        ('retried', 'replaced', 'already_applied', 'operator_closed', 'conflict', 'disputed', 'insufficient', 'unbound')),
    river_job_id bigint,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
