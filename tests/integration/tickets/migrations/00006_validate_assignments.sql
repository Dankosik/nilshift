-- +goose Up
ALTER TABLE app.tickets
    VALIDATE CONSTRAINT tickets_revision_positive,
    VALIDATE CONSTRAINT tickets_assignee_member;
