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
	httpcommand.RunJSON(p, w, r, limit, run, WriteJSON[T])
}

func WriteJSON[T any](w http.ResponseWriter, result command.Result[T]) {
	const replayHeader = "Idempotency-Replayed"
	if result.Status() == 0 {
		w.Header().Del(replayHeader)
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Set(replayHeader, strconv.FormatBool(result.Replayed()))
	web.JSON(w, result.Status(), result.Body())
}
