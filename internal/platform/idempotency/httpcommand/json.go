package httpcommand

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/web"
)

// Begin enforces the fail-closed request prefix for keyed HTTP commands:
// verifies p and p.Problem (500 on misconfiguration), authenticates the actor
// via p.RequireActor, then parses Idempotency-Key and rejects any URL query
// string (including a trailing '?') with 400 Bad Request.
func Begin[A any](w http.ResponseWriter, r *http.Request, p *web.ActorPolicy[A]) (A, string, bool) {
	var zero A
	if p == nil || p.Problem == nil {
		web.Problem(w, http.StatusInternalServerError)
		return zero, "", false
	}
	actor, ok := p.RequireActor(w, r)
	if !ok {
		return zero, "", false
	}
	key, err := Key(r.Header)
	if err != nil || r.URL.RawQuery != "" || r.URL.ForceQuery {
		web.Problem(w, http.StatusBadRequest)
		return zero, "", false
	}
	return actor, key, true
}

// RunJSON executes a keyed JSON HTTP command in fail-closed order:
// Begin (actor auth -> Idempotency-Key & empty-query check) -> strict JSON
// body decode bounded by maxBytes -> run -> p.Problem on error or success on nil.
func RunJSON[A, Body, Result any](
	w http.ResponseWriter,
	r *http.Request,
	p *web.ActorPolicy[A],
	maxBytes int64,
	run func(context.Context, A, string, Body) (Result, error),
	success func(http.ResponseWriter, Result),
) {
	if p == nil || p.Problem == nil || maxBytes <= 0 || run == nil || success == nil {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	actor, key, ok := Begin(w, r, p)
	if !ok {
		return
	}
	body, ok := web.Decode[Body](w, r, maxBytes)
	if !ok {
		return
	}
	result, err := run(r.Context(), actor, key, body)
	respond(w, r, p, result, err, success)
}

// RunNoBody executes a keyed bodyless HTTP command in fail-closed order:
// Begin (actor auth -> Idempotency-Key & empty-query check) -> web.NoBody ->
// run -> p.Problem on error or success on nil.
func RunNoBody[A, Result any](
	w http.ResponseWriter,
	r *http.Request,
	p *web.ActorPolicy[A],
	run func(context.Context, A, string) (Result, error),
	success func(http.ResponseWriter, Result),
) {
	if p == nil || p.Problem == nil || run == nil || success == nil {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	actor, key, ok := Begin(w, r, p)
	if !ok || !web.NoBody(w, r) {
		return
	}
	result, err := run(r.Context(), actor, key)
	respond(w, r, p, result, err, success)
}

func respond[A, Result any](
	w http.ResponseWriter,
	r *http.Request,
	p *web.ActorPolicy[A],
	result Result,
	err error,
	success func(http.ResponseWriter, Result),
) {
	if err != nil {
		p.Problem(r.Context(), w, err)
		return
	}
	success(w, result)
}
