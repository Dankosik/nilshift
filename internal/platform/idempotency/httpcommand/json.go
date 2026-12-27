package httpcommand

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/web"
)

func Begin[A any](p *web.ActorPolicy[A], w http.ResponseWriter, r *http.Request, rawKey string) (A, string, bool) {
	actor, ok := p.RequireActor(w, r)
	if !ok {
		return actor, "", false
	}
	key, err := ParseKey(rawKey)
	if err != nil || r.URL.RawQuery != "" || r.URL.ForceQuery {
		web.Problem(w, http.StatusBadRequest)
		var zero A
		return zero, "", false
	}
	return actor, key, true
}

func RunJSON[A, Body, Result any](p *web.ActorPolicy[A], w http.ResponseWriter, r *http.Request, rawKey string, maxBytes int64,
	run func(context.Context, A, string, Body) (Result, error),
	success func(http.ResponseWriter, Result),
) {
	actor, key, ok := Begin(p, w, r, rawKey)
	if !ok {
		return
	}
	var body Body
	if !web.Decode(w, r, maxBytes, &body) {
		return
	}
	result, err := run(r.Context(), actor, key, body)
	respond(p, w, r, result, err, success)
}

func RunNoBody[A, Result any](p *web.ActorPolicy[A], w http.ResponseWriter, r *http.Request, rawKey string,
	run func(context.Context, A, string) (Result, error),
	success func(http.ResponseWriter, Result),
) {
	actor, key, ok := Begin(p, w, r, rawKey)
	if !ok || !web.NoBody(w, r) {
		return
	}
	result, err := run(r.Context(), actor, key)
	respond(p, w, r, result, err, success)
}

func respond[A, Result any](p *web.ActorPolicy[A], w http.ResponseWriter, r *http.Request, result Result, err error, success func(http.ResponseWriter, Result)) {
	if err != nil {
		p.Problem(r.Context(), w, err)
		return
	}
	success(w, result)
}
