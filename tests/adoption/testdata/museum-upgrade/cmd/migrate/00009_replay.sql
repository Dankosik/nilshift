-- +goose Up
ALTER TABLE app.editors ADD COLUMN can_replay boolean NOT NULL DEFAULT true;
