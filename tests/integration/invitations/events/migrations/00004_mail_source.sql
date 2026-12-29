-- +goose Up
CREATE VIEW app.invitation_mail_source AS
SELECT id, CASE WHEN access_revoked THEN '' ELSE email END AS email, access_revoked
FROM app.invitations;
