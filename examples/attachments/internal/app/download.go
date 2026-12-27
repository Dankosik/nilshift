package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/internal/platform/fileflow"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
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
	ctx := r.Context()
	body, err := s.files.ReadAuthorized(ctx, func(ctx context.Context) (s3store.ObjectVersion, error) {
		return s.staffAttachment(ctx, caller, ticketID, attachmentID)
	})
	if err != nil {
		switch {
		case errors.Is(err, fileflow.ErrBindingChanged):
			slog.ErrorContext(ctx, "attachment download", slog.String("reason", "binding_changed"))
		case errors.Is(err, s3store.ErrNotFound):
			slog.ErrorContext(ctx, "attachment download", slog.String("reason", "missing_version"))
		case errors.Is(err, s3store.ErrIntegrity):
			slog.ErrorContext(ctx, "attachment download", slog.String("reason", "integrity_failure"), slog.String("stage", "object_verification"))
		case errors.Is(err, s3store.ErrInvalid):
			slog.ErrorContext(ctx, "attachment download", slog.String("reason", "integrity_failure"), slog.String("stage", "reference_validation"))
		}
		fileProblem(ctx, w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("Content-Disposition", `attachment; filename="attachment.bin"`)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func fileProblem(ctx context.Context, w http.ResponseWriter, err error) {
	if errors.Is(err, fileflow.ErrStorage) || errors.Is(err, fileflow.ErrBindingChanged) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		storageProblem(w, err)
		return
	}
	problem(ctx, w, err)
}

func (s *server) staffAttachment(parent context.Context, caller identity.Access, ticketID, id string) (s3store.ObjectVersion, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	return s.db.Read(ctx, "download", func(conn *pgx.Conn) (s3store.ObjectVersion, error) {
		var object s3store.ObjectVersion
		var digest []byte
		err := conn.QueryRow(ctx, `SELECT u.object_key,u.version_id,u.size,u.sha256
 FROM app.account a JOIN app.ticket_member m USING (tenant_id, account_id)
 JOIN app.attachment_upload u ON u.tenant_id=m.tenant_id AND u.ticket_id=m.ticket_id
 WHERE a.issuer=$1 AND a.subject=$2 AND m.active AND m.role='staff'
 AND m.ticket_id=$3 AND u.upload_id=$4 AND u.state='confirmed'`, caller.Issuer, caller.Subject, ticketID, id).
			Scan(&object.Key, &object.VersionID, &object.Size, &digest)
		if err != nil {
			return s3store.ObjectVersion{}, conceal(err)
		}
		object.SHA256 = [32]byte(digest)
		return object, nil
	})
}
