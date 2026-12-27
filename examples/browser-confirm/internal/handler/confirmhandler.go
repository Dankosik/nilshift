package handler

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/examples/browser-confirm/internal/api"
	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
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
	var req api.ConfirmRequest
	if !web.Decode(w, r, s.service.MaxBytes, &req) {
		return
	}
	if req.Value == nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	op, cancel := s.service.DB.OperationContext(r.Context())
	defer cancel()
	result, err := s.service.DB.Write(op, nil, func(ctx context.Context, tx pgx.Tx) (api.ConfirmResponse, bool, error) {
		_, err := tx.Exec(ctx, "INSERT INTO confirmations(account_id, value) VALUES ($1, $2)", id, *req.Value)
		return api.ConfirmResponse{AccountID: id.String(), Value: *req.Value}, true, err
	})
	if err == nil {
		web.JSON(w, http.StatusOK, result)
		return
	}
	if errors.Is(err, postgres.ErrCommitUnknown) {
		web.WriteProblem(w, http.StatusInternalServerError, "outcome_unknown", "Check the outcome before another confirmation")
		return
	}
	kind, _ := postgres.Classify(op, err)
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
