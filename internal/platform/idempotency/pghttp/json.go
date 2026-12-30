package pghttp

import (
	"context"
	"net/http"
	"strconv"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/web"
)

func JSON[A, B, T any](w http.ResponseWriter, r *http.Request, p *web.ActorPolicy[A], limit int64,
	run func(context.Context, A, string, B) (command.Result[T], error),
) {
	if p == nil || p.Problem == nil || run == nil || limit <= 0 {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	httpcommand.RunJSON(p, w, r, limit, run, func(w http.ResponseWriter, result command.Result[T]) {
		if result.Status() == 0 {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		w.Header().Set("Idempotency-Replayed", strconv.FormatBool(result.Replayed()))
		web.JSON(w, result.Status(), result.Body())
	})
}
