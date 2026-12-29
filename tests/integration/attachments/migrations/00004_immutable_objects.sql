-- +goose Up
LOCK TABLE app.attachment_upload IN ACCESS EXCLUSIVE MODE;
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT FROM app.attachment_upload WHERE state IN ('verified', 'confirmed'))
        AND current_setting('attachments.objects_copied', true) IS DISTINCT FROM 'yes'
    THEN
        RAISE EXCEPTION 'verify the immutable object copy before retiring version references';
    END IF;
END $$;
-- +goose StatementEnd

DROP TRIGGER upload_transition ON app.attachment_upload;

ALTER TABLE app.attachment_upload
    ADD COLUMN next_cleanup_at timestamptz,
    -- squawk-ignore ban-drop-column
    DROP COLUMN version_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN size,
    -- squawk-ignore ban-drop-column
    DROP COLUMN sha256;

UPDATE app.attachment_upload SET next_cleanup_at = expires_at WHERE state = 'expired';

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION app.guard_upload_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_user = 'attachments_worker' AND (NEW.state <> 'expired' OR OLD.expires_at > clock_timestamp()) THEN
        RAISE EXCEPTION 'worker can only expire due uploads' USING ERRCODE = 'check_violation';
    END IF;
    IF (OLD.state = 'open' AND NEW.state IN ('verified', 'expired'))
        OR (OLD.state = 'verified' AND NEW.state IN ('confirmed', 'expired'))
    THEN
        IF NEW.state = 'expired' THEN
            NEW.next_cleanup_at := clock_timestamp();
        END IF;
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid upload transition' USING ERRCODE = 'check_violation';
END $$;
-- +goose StatementEnd

CREATE TRIGGER upload_transition BEFORE UPDATE OF state, confirmed_at
ON app.attachment_upload FOR EACH ROW EXECUTE FUNCTION app.guard_upload_transition();

ALTER TABLE app.attachment_upload ADD CONSTRAINT cleanup_schedule
CHECK ((state = 'expired') = (next_cleanup_at IS NOT NULL) AND isfinite(next_cleanup_at)) NOT VALID;

GRANT SELECT (next_cleanup_at), UPDATE (next_cleanup_at) ON app.attachment_upload TO attachments_worker;

-- squawk-ignore ban-drop-table
DROP TABLE app.attachment_scan;
