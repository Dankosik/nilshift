// Package pghttp adapts PostgreSQL idempotent commands to HTTP handlers,
// writing Idempotency-Replayed JSON responses and consistent RFC 9457 problem
// responses for command, receipt, and PostgreSQL errors.
package pghttp

import (
	"context"
	"net/http"
	"strconv"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/web"
)

// JSON runs a keyed JSON command through httpcommand.RunJSON and writes the
// resulting command.Result with WriteJSON.
func JSON[A, B, T any](
	w http.ResponseWriter,
	r *http.Request,
	p *web.ActorPolicy[A],
	limit int64,
	run func(context.Context, A, string, B) (command.Result[T], error),
) {
	httpcommand.RunJSON(w, r, p, limit, run, WriteJSON[T])
}

// WriteJSON sets the Idempotency-Replayed header ("true" or "false") and writes
// result.Body() as JSON with result.Status(). If result.Status() is zero, it
// deletes Idempotency-Replayed and writes 500 Internal Server Error.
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
