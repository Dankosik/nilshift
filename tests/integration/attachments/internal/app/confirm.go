package app

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/attachments/internal/api"
)

const errUploadExpired = web.StatusError(http.StatusGone)

func (s *server) ConfirmUpload(w http.ResponseWriter, r *http.Request, id api.Identifier) {
	caller, ok := s.writes.RequireActor(w, r)
	if !ok || !requireBodylessTarget(w, r, id) {
		return
	}
	ctx, cancel := s.db.OperationContext(r.Context())
	defer cancel()
	attachment, err := s.db.Write(ctx, nil, func(ctx context.Context, tx pgx.Tx) (api.Attachment, postgres.Decision, error) {
		var ticket string
		var state api.UploadStatusState
		err := tx.QueryRow(ctx, "SELECT u.ticket_id,u.state"+lockedUploadJoin,
			caller.Issuer, caller.Subject, id).Scan(&ticket, &state)
		if err != nil {
			return api.Attachment{}, 0, conceal(err)
		}
		result := api.Attachment{AttachmentID: id, AttachmentPath: "/v1/tickets/" + ticket + "/attachments/" + id + "/content"}
		if state == api.Confirmed {
			return result, postgres.ReturnExisting, nil
		}
		tag, err := tx.Exec(ctx, `UPDATE app.attachment_upload SET state='confirmed',confirmed_at=decision.at
 FROM (SELECT clock_timestamp() AS at) decision
 WHERE upload_id=$1 AND state='verified' AND expires_at > decision.at`, id)
		if err != nil {
			return api.Attachment{}, 0, err
		}
		if tag.RowsAffected() == 1 {
			return result, postgres.CommitChanges, nil
		}
		var expired bool
		err = tx.QueryRow(ctx, `SELECT state='expired' OR expires_at <= clock_timestamp()
 FROM app.attachment_upload WHERE upload_id=$1`, id).Scan(&expired)
		if err != nil {
			return api.Attachment{}, 0, err
		}
		if expired {
			return api.Attachment{}, 0, errUploadExpired
		}
		return api.Attachment{}, 0, web.StatusError(http.StatusConflict)
	})
	if err != nil {
		problem(ctx, w, err)
		return
	}
	web.JSON(w, http.StatusOK, attachment)
}
