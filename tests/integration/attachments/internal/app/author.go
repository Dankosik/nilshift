package app

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/attachments/internal/api"
)

type author struct{ tenant, account string }

const (
	hidden      = web.StatusError(http.StatusNotFound)
	authorJoin  = ` FROM app.account a JOIN app.ticket_member m USING (tenant_id, account_id) `
	authorWhere = ` WHERE a.issuer=$1 AND a.subject=$2 AND m.active AND m.role='author' `
	ticketSQL   = `SELECT a.tenant_id,a.account_id` + authorJoin + authorWhere + `AND m.ticket_id=$3`
	uploadJoin  = authorJoin + `JOIN app.attachment_upload u ON u.tenant_id=m.tenant_id AND u.ticket_id=m.ticket_id
 AND u.created_by=m.account_id` + authorWhere + `AND u.upload_id=$3`
	lockedUploadJoin = uploadJoin + ` FOR SHARE OF a,m FOR UPDATE OF u`
)

func conceal(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return hidden
	}
	return err
}

func (s *server) ticketAuthor(parent context.Context, caller identity.Access, ticket string) (author, error) {
	return s.db.Read(parent, "ticket", readTimeout, func(ctx context.Context, conn *pgx.Conn) (author, error) {
		var a author
		err := conn.QueryRow(ctx, ticketSQL, caller.Issuer, caller.Subject, ticket).Scan(&a.tenant, &a.account)
		return a, conceal(err)
	})
}

func status(ctx context.Context, db idempotency.RowQuerier, caller identity.Access, id string) (api.UploadStatus, error) {
	upload := api.UploadStatus{UploadID: id}
	err := db.QueryRow(ctx, "SELECT u.state,u.expires_at"+uploadJoin, caller.Issuer, caller.Subject, id).Scan(&upload.State, &upload.ExpiresAt)
	upload.ExpiresAt = upload.ExpiresAt.UTC()
	return upload, conceal(err)
}

func (s *server) GetUpload(w http.ResponseWriter, r *http.Request, id api.Identifier) {
	caller, ok := s.reads.RequireActor(w, r)
	if !ok || !requireBodylessTarget(w, r, id) {
		return
	}
	upload, err := s.db.Read(r.Context(), "status", readTimeout, func(ctx context.Context, conn *pgx.Conn) (api.UploadStatus, error) {
		return status(ctx, conn, caller, id)
	})
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, upload)
}
