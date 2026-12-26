package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/web"
)

const errContentMismatch = web.StatusError(http.StatusUnprocessableEntity)

type uploadTarget struct {
	key    string
	size   int64
	digest []byte
	state  api.UploadStatusState
}

func (s *server) PutUploadContent(w http.ResponseWriter, r *http.Request, id api.Identifier) {
	caller, ok := s.writes.RequireActor(w, r)
	if !ok || !validUploadTarget(w, r, id) {
		return
	}
	ctx := r.Context()
	target, err := s.uploadTarget(ctx, caller, id)
	if err != nil {
		problem(ctx, w, err)
		return
	}
	body, ok := web.ReadBinary(w, r, min(target.size, s.maxBytes))
	if !ok {
		return
	}
	sum := sha256.Sum256(body)
	matches := int64(len(body)) == target.size && bytes.Equal(sum[:], target.digest)
	var object s3store.ObjectVersion
	if matches && target.state == api.Open {
		object, err = s.storeUpload(ctx, target.key, body)
		if err != nil {
			storageProblem(w, err)
			return
		}
	}
	if err := s.finishUpload(ctx, caller, id, matches, object); err != nil {
		problem(ctx, w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) uploadTarget(parent context.Context, caller identity.Access, id string) (uploadTarget, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	return s.db.Read(ctx, "upload", func(conn *pgx.Conn) (uploadTarget, error) {
		var target uploadTarget
		var due bool
		err := conn.QueryRow(ctx, `WITH locked AS (
 SELECT u.object_key,u.expected_size,u.expected_sha256,u.state,u.expires_at`+lockedUploadJoin+`)
 SELECT object_key,expected_size,expected_sha256,state,expires_at <= clock_timestamp()
 FROM locked`, caller.Issuer, caller.Subject, id).
			Scan(&target.key, &target.size, &target.digest, &target.state, &due)
		if err != nil {
			return uploadTarget{}, conceal(err)
		}
		if target.state == api.Expired || target.state != api.Confirmed && due {
			return uploadTarget{}, errUploadExpired
		}
		return target, nil
	})
}

func (s *server) storeUpload(parent context.Context, key string, body []byte) (s3store.ObjectVersion, error) {
	ctx, cancel := postgres.WorkContext(parent, writeTimeout+budget.CallerReserve)
	defer cancel()
	if err := s.files.CheckVersioning(ctx); err != nil {
		return s3store.ObjectVersion{}, err
	}
	return s.files.PutVerified(ctx, key, body)
}

func storageProblem(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.DependencyUnavailable(w)
	}
}

func (s *server) finishUpload(parent context.Context, caller identity.Access, id string, matches bool, object s3store.ObjectVersion) error {
	ctx, cancel := budget.OperationContext(parent, writeTimeout)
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
		case state == api.Expired || state != api.Confirmed && due:
			return struct{}{}, false, errUploadExpired
		case !matches:
			return struct{}{}, false, errContentMismatch
		case state == api.Verified || state == api.Confirmed:
			return struct{}{}, false, nil
		}
		tag, err := tx.Exec(ctx, `UPDATE app.attachment_upload
 SET state='verified',version_id=$2,size=$3,sha256=$4
 WHERE upload_id=$1 AND state='open' AND expires_at > clock_timestamp()`,
			id, object.VersionID, object.Size, object.SHA256[:])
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
