package app

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/fileflow"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/tests/integration/attachments/internal/api"
)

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
		return lockedTarget(ctx, conn, caller, id)
	})
}

func lockedTarget(ctx context.Context, db idempotency.RowQuerier, caller identity.Access, id string) (fileflow.Target, error) {
	var target fileflow.Target
	var state api.UploadStatusState
	var digest []byte
	var due bool
	err := db.QueryRow(ctx, `WITH locked AS (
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
}

func contentUploadExpired(state api.UploadStatusState, due bool) bool {
	return state == api.Expired || state != api.Confirmed && due
}

func (s *server) finishUpload(parent context.Context, caller identity.Access, id string, seen fileflow.Observation) error {
	ctx, cancel := s.db.OperationContext(parent)
	defer cancel()
	_, err := s.db.Write(ctx, nil, func(ctx context.Context, tx pgx.Tx) (struct{}, postgres.Decision, error) {
		current, err := lockedTarget(ctx, tx, caller, id)
		if err != nil {
			return struct{}{}, 0, err
		}
		bind, err := seen.ShouldBind(current)
		if err != nil {
			return struct{}{}, 0, err
		}
		if !bind {
			return struct{}{}, postgres.ReturnExisting, nil
		}
		tag, err := tx.Exec(ctx, `UPDATE app.attachment_upload
 SET state='verified'
 WHERE upload_id=$1 AND state='open' AND expires_at > clock_timestamp()`, id)
		if err != nil {
			return struct{}{}, 0, err
		}
		if tag.RowsAffected() == 0 {
			return struct{}{}, 0, errUploadExpired
		}
		return struct{}{}, postgres.CommitChanges, nil
	})
	return err
}
