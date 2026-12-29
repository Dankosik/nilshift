package app

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/fileflow"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/attachments/internal/api"
)

var problem = pgproblem.WithFallback(func(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errUploadExpired):
		web.WriteProblem(w, http.StatusGone, string(api.KnownProblemCodeUploadExpired), "Upload expired")
	case errors.Is(err, fileflow.ErrContentMismatch):
		web.WriteProblem(w, http.StatusUnprocessableEntity, string(api.KnownProblemCodeContentMismatch), "Content does not match the upload")
	default:
		web.Error(w, err)
	}
})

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
