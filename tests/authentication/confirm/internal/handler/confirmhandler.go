package handler

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/authentication/confirm/internal/api"
	"example.com/backend/tests/authentication/confirm/internal/svc"
)

type server struct {
	service *svc.ServiceContext
}

func Mount(mux *http.ServeMux, service *svc.ServiceContext) error {
	return api.ServerInterfaceWrapper{
		Handler:          &server{service: service},
		ErrorHandlerFunc: web.BindingError,
	}.RegisterSessions(mux)
}

func (s *server) Confirm(w http.ResponseWriter, r *http.Request) {
	id, ok := browser.AccountID(r.Context())
	if !ok {
		web.Problem(w, http.StatusUnauthorized)
		return
	}
	req, ok := web.Decode[api.ConfirmRequest](w, r, s.service.MaxBytes)
	if !ok {
		return
	}
	if req.Value == nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	result, err := s.service.DB.Update(r.Context(), func(ctx context.Context, tx pgx.Tx) (api.ConfirmResponse, error) {
		_, err := tx.Exec(ctx, "INSERT INTO confirmations(account_id, value) VALUES ($1, $2)", id, *req.Value)
		return api.ConfirmResponse{AccountID: id.String(), Value: *req.Value}, err
	})
	if err == nil {
		web.JSON(w, http.StatusOK, result)
		return
	}
	if errors.Is(err, postgres.ErrCommitUnknown) {
		web.WriteProblem(w, http.StatusInternalServerError, "outcome_unknown", "Check the outcome before another confirmation")
		return
	}
	kind, _ := postgres.Classify(r.Context(), err)
	switch kind {
	case postgres.Canceled:
		return
	case postgres.Timeout:
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.ForeignKeyViolation {
			web.Problem(w, http.StatusForbidden)
			return
		}
		web.DependencyUnavailable(w)
	}
}
