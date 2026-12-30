package pghttp_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/web"
)

func TestWriteJSONRejectsUnconfirmedResult(t *testing.T) {
	w := httptest.NewRecorder()
	w.Header().Set("Location", "/items/1")
	w.Header().Set("Idempotency-Replayed", "false")
	pghttp.WriteJSON(w, command.Result[int]{})
	h := w.Result().Header
	if w.Code != 500 || h.Get("Content-Type") != "application/problem+json" || h.Get("Location") != "" || h.Get("Idempotency-Replayed") != "" {
		t.Fatalf("unconfirmed result: %d %v %s", w.Code, h, w.Body)
	}
}

func TestJSONRejectsInvalidCallsAndUnconfirmedResults(t *testing.T) {
	type input struct {
		Name string `json:"name"`
	}
	policy := &web.ActorPolicy[int]{
		Scopes:    []string{"create"},
		Authorize: func(context.Context) (int, error) { return 7, nil },
		Problem:   pghttp.Problems(nil),
	}
	calls := 0
	run := func(_ context.Context, actor int, key string, body input) (command.Result[int], error) {
		calls++
		if actor != 7 || key != "30000000-0000-4000-8000-0000000000ab" || body.Name != "item" {
			t.Fatalf("unexpected input %d %q %+v", actor, key, body)
		}
		if calls == 1 {
			return command.Result[int]{}, command.ErrDenied
		}
		return command.Result[int]{}, nil
	}
	next := func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/missing":
			pghttp.JSON(w, r, nil, 64, run)
		case "/unconfigured":
			pghttp.JSON[int, input, int](w, r, policy, 64, nil)
		case "/no-limit":
			pghttp.JSON(w, r, policy, 0, run)
		default:
			pghttp.JSON(w, r, policy, 64, run)
		}
	}
	mux, err := web.Protect(nil, web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /{name}", "create", policy.Scopes, next)
	}, Policies: map[string]web.RoutePolicy{"create": policy.Route()}})
	if err != nil {
		t.Fatal(err)
	}
	const validKey = `"30000000-0000-4000-8000-0000000000ab"`
	for _, tc := range []struct {
		path, key string
		want      int
	}{
		{"/missing", validKey, 500},
		{"/unconfigured", validKey, 500},
		{"/no-limit", validKey, 500},
		{"/no-limit", "invalid", 500},
		{"/create", "invalid", 400},
		{"/create?", validKey, 400},
		{"/create", validKey, 403},
		{"/create", validKey, 500},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, strings.NewReader(`{"name":"item"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", tc.key)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.want || w.Header().Get("Idempotency-Replayed") != "" || w.Header().Get("Content-Type") != "application/problem+json" {
			t.Errorf("%s returned %d %v %s", tc.path, w.Code, w.Header(), w.Body)
		}
	}
	if calls != 2 {
		t.Fatalf("commands invoked %d times", calls)
	}
}
