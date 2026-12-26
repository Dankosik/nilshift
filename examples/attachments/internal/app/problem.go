package app

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/web"
)

func problem(ctx context.Context, w http.ResponseWriter, err error) {
	if pgproblem.Handle(ctx, w, err) {
		return
	}
	var p api.Problem
	switch {
	case errors.Is(err, errUploadExpired):
		p = api.Problem{Status: http.StatusGone, Code: string(api.KnownProblemCodeUploadExpired), Title: "Upload expired"}
	case errors.Is(err, errContentMismatch):
		p = api.Problem{Status: http.StatusUnprocessableEntity, Code: string(api.KnownProblemCodeContentMismatch), Title: "Content does not match the upload"}
	default:
		web.Error(w, err)
		return
	}
	body, marshalErr := json.Marshal(p)
	if marshalErr != nil {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(int(p.Status))
	_, _ = w.Write(body)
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
