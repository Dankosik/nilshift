package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/fileflow"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func (s *server) DownloadAttachment(w http.ResponseWriter, r *http.Request, ticketID, attachmentID api.Identifier) {
	caller, ok := s.reads.RequireActor(w, r)
	if !ok || !requireBodylessTarget(w, r, attachmentID) {
		return
	}
	if !strict.ValidUUID(ticketID) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	s.files.Download(w, r, func(ctx context.Context) (s3store.Object, error) {
		return s.staffAttachment(ctx, caller, ticketID, attachmentID)
	}, downloadProblem)
}

func downloadProblem(ctx context.Context, w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, fileflow.ErrBindingChanged):
		slog.ErrorContext(ctx, "attachment download", slog.String("reason", "binding_changed"))
	case errors.Is(err, s3store.ErrNotFound):
		slog.ErrorContext(ctx, "attachment download", slog.String("reason", "missing_object"))
	case errors.Is(err, s3store.ErrIntegrity):
		slog.ErrorContext(ctx, "attachment download", slog.String("reason", "integrity_failure"), slog.String("stage", "object_verification"))
	case errors.Is(err, s3store.ErrInvalid):
		slog.ErrorContext(ctx, "attachment download", slog.String("reason", "integrity_failure"), slog.String("stage", "reference_validation"))
	}
	fileProblem(ctx, w, err)
}

func fileProblem(ctx context.Context, w http.ResponseWriter, err error) {
	if errors.Is(err, fileflow.ErrStorage) || errors.Is(err, fileflow.ErrBindingChanged) {
		storageProblem(w, err)
		return
	}
	problem(ctx, w, err)
}

func (s *server) staffAttachment(parent context.Context, caller identity.Access, ticketID, id string) (s3store.Object, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	return s.db.Read(ctx, "download", func(conn *pgx.Conn) (s3store.Object, error) {
		var object s3store.Object
		var digest []byte
		err := conn.QueryRow(ctx, `SELECT u.object_key,u.expected_size,u.expected_sha256
 FROM app.account a JOIN app.ticket_member m USING (tenant_id, account_id)
 JOIN app.attachment_upload u ON u.tenant_id=m.tenant_id AND u.ticket_id=m.ticket_id
 WHERE a.issuer=$1 AND a.subject=$2 AND m.active AND m.role='staff'
 AND m.ticket_id=$3 AND u.upload_id=$4 AND u.state='confirmed'`, caller.Issuer, caller.Subject, ticketID, id).
			Scan(&object.Key, &object.Size, &digest)
		if err != nil {
			return s3store.Object{}, conceal(err)
		}
		object.SHA256 = [32]byte(digest)
		return object, nil
	})
}
