package app

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/internal/platform/fileflow"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/web"
)

const errContentMismatch = web.StatusError(http.StatusUnprocessableEntity)

func (s *server) PutUploadContent(w http.ResponseWriter, r *http.Request, id api.Identifier) {
	caller, ok := s.writes.RequireActor(w, r)
	if !ok || !requireRequestTarget(w, r, id) {
		return
	}
	s.upload(w, r, caller, id)
}

func (s *server) uploadTarget(parent context.Context, caller identity.Access, id string) (fileflow.Target, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	return s.db.Read(ctx, "upload", func(conn *pgx.Conn) (fileflow.Target, error) {
		var target fileflow.Target
		var state api.UploadStatusState
		var digest []byte
		var due bool
		err := conn.QueryRow(ctx, `WITH locked AS (
 SELECT u.object_key,u.expected_size,u.expected_sha256,u.state,u.expires_at`+lockedUploadJoin+`)
 SELECT object_key,expected_size,expected_sha256,state,expires_at <= clock_timestamp()
 FROM locked`, caller.Issuer, caller.Subject, id).
			Scan(&target.Key, &target.Size, &digest, &state, &due)
		if err != nil {
			return fileflow.Target{}, conceal(err)
		}
		if contentUploadExpired(state, due) {
			return fileflow.Target{}, errUploadExpired
		}
		target.SHA256 = [32]byte(digest)
		target.AlreadyAccepted = state == api.Verified || state == api.Confirmed
		return target, nil
	})
}

func contentUploadExpired(state api.UploadStatusState, due bool) bool {
	return state == api.Expired || state != api.Confirmed && due
}

func (s *server) finishUpload(parent context.Context, caller identity.Access, id string, seen fileflow.Observation) error {
	ctx, cancel := s.db.OperationContext(parent)
	defer cancel()
	_, err := s.db.Write(ctx, nil, func(ctx context.Context, tx pgx.Tx) (struct{}, bool, error) {
		var state api.UploadStatusState
		var due bool
		err := tx.QueryRow(ctx, `WITH locked AS (
 SELECT u.state,u.expires_at`+lockedUploadJoin+`)
 SELECT state,expires_at <= clock_timestamp() FROM locked`, caller.Issuer, caller.Subject, id).Scan(&state, &due)
		switch {
		case err != nil:
			return struct{}{}, false, conceal(err)
		case contentUploadExpired(state, due):
			return struct{}{}, false, errUploadExpired
		case !seen.ContentMatches():
			return struct{}{}, false, errContentMismatch
		case state == api.Verified || state == api.Confirmed:
			return struct{}{}, false, nil
		}
		object, uploaded := seen.UploadedVersion()
		if !uploaded {
			return struct{}{}, false, fileflow.ErrBindingChanged
		}
		tag, err := tx.Exec(ctx, `UPDATE app.attachment_upload
 SET state='verified',version_id=$2,size=$3,sha256=$4
 WHERE upload_id=$1 AND state='open' AND expires_at > clock_timestamp() AND object_key=$5 AND expected_size=$3 AND expected_sha256=$4`,
			id, object.VersionID, object.Size, object.SHA256[:], object.Key)
		if err != nil {
			return struct{}{}, false, err
		}
		if tag.RowsAffected() == 0 {
			return struct{}{}, false, errUploadExpired
		}
		return struct{}{}, true, nil
	})
	return err
}
