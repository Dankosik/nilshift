package httpcommand_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/web"
)

func TestRunJSON(t *testing.T) {
	const key = "30000000-0000-4000-8000-0000000000ab"
	type body struct {
		Name string `json:"name"`
	}
	var approvals, calls, successes int
	write := web.ActorPolicy[string]{
		Scopes: []string{"write"},
		Authorize: func(context.Context) (string, error) {
			approvals++
			return "sam", nil
		},
		Problem: func(_ context.Context, w http.ResponseWriter, err error) {
			web.Error(w, err)
		},
	}
	other := write
	op := func(_ context.Context, actor, id string, req body) (string, error) {
		calls++
		if actor != "sam" || id != key || req.Name != "item" {
			t.Fatalf("unexpected input %q %q %+v", actor, id, req)
		}
		if calls == 1 {
			return "ignored", web.StatusError(http.StatusConflict)
		}
		return "saved", nil
	}
	success := func(w http.ResponseWriter, value string) {
		successes++
		if value != "saved" {
			t.Errorf("unexpected result %q", value)
		}
		w.WriteHeader(http.StatusNoContent)
	}
	next := func(w http.ResponseWriter, r *http.Request) {
		httpcommand.RunJSON(w, r, &write, 64, op, success)
	}
	mux, err := web.Protect(nil, web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /write", "write", write.Scopes, next)
		register("POST /other", "other", write.Scopes, next)
	}, Policies: map[string]web.RoutePolicy{"write": write.Route(), "other": other.Route()}})
	if err != nil {
		t.Fatal(err)
	}
	mux.HandleFunc("POST /missing", next)
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/missing", http.StatusInternalServerError},
		{"/other", http.StatusInternalServerError},
		{"/write", http.StatusConflict},
		{"/write", http.StatusNoContent},
	} {
		data := strings.NewReader(`{"name":"item"}`)
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, data)
		r.Header.Set("Idempotency-Key", `"`+strings.ToUpper(key)+`"`)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != tc.want || tc.want == http.StatusInternalServerError && int64(data.Len()) != data.Size() {
			t.Fatalf("%s status=%d unread=%d", tc.path, w.Code, data.Len())
		}
	}
	if approvals != 3 || calls != 2 || successes != 1 {
		t.Fatalf("approvals=%d calls=%d successes=%d", approvals, calls, successes)
	}
}

func TestBodylessCommand(t *testing.T) {
	var calls int
	policy := web.ActorPolicy[int]{
		Scopes:    []string{"write"},
		Authorize: func(context.Context) (int, error) { return 9, nil },
		Problem:   func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) },
	}
	const key = "30000000-0000-4000-8000-0000000000ab"
	mux, err := web.Protect(nil, web.Routes{Register: func(handle web.RegisterRoute, _ web.BindingErrorHandler) {
		handle("POST /action", "action", policy.Scopes, func(w http.ResponseWriter, r *http.Request) {
			httpcommand.RunNoBody(w, r, &policy, func(_ context.Context, actor int, id string) (string, error) {
				calls++
				if actor != 9 || id != key {
					t.Fatalf("actor=%d key=%q", actor, id)
				}
				if calls == 1 {
					return "", web.StatusError(403)
				}
				return "accepted", nil
			}, func(w http.ResponseWriter, result string) {
				if result != "accepted" {
					t.Fatal("unexpected success")
				}
				w.WriteHeader(http.StatusAccepted)
			})
		})
	}, Policies: map[string]web.RoutePolicy{"action": policy.Route()}})
	if err != nil {
		t.Fatal(err)
	}
	quoted := `"` + strings.ToUpper(key) + `"`
	for _, tc := range []struct {
		query, body string
		keys        []string
		status      int
	}{
		{status: 400},
		{query: "?", keys: []string{quoted}, status: 400},
		{query: "?q=x", keys: []string{quoted}, status: 400},
		{body: "{}", keys: []string{quoted}, status: 400},
		{keys: []string{quoted}, status: 403},
		{keys: []string{quoted}, status: 202},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/action"+tc.query, strings.NewReader(tc.body))
		for _, raw := range tc.keys {
			req.Header.Add("Idempotency-Key", raw)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%+v => %d", tc, w.Code)
		}
	}
	if calls != 2 {
		t.Fatalf("commands invoked %d times", calls)
	}
}

func TestRejectsInvalidConfiguration(t *testing.T) {
	type body struct {
		Name string `json:"name"`
	}
	const key = `"30000000-0000-4000-8000-0000000000ab"`
	policy := web.ActorPolicy[int]{
		Scopes:    []string{"write"},
		Authorize: func(context.Context) (int, error) { return 7, nil },
		Problem:   func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) },
	}
	clearProblem := func(fn func()) {
		saved := policy.Problem
		policy.Problem = nil
		defer func() { policy.Problem = saved }()
		fn()
	}
	var ran, succeeded int
	runJSON := func(context.Context, int, string, body) (string, error) {
		ran++
		return "ok", nil
	}
	runNoBody := func(context.Context, int, string) (string, error) {
		ran++
		return "ok", nil
	}
	success := func(w http.ResponseWriter, _ string) {
		succeeded++
		w.WriteHeader(http.StatusNoContent)
	}
	next := func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/begin-nil":
			if actor, id, ok := httpcommand.Begin[int](w, r, nil); ok || actor != 0 || id != "" {
				t.Errorf("Begin(nil) = %d %q %t", actor, id, ok)
			}
		case "/begin-no-problem":
			clearProblem(func() {
				if actor, id, ok := httpcommand.Begin(w, r, &policy); ok || actor != 0 || id != "" {
					t.Errorf("Begin(noProblem) = %d %q %t", actor, id, ok)
				}
			})
		case "/json-nil-policy":
			httpcommand.RunJSON(w, r, nil, 64, runJSON, success)
		case "/json-no-problem":
			clearProblem(func() {
				httpcommand.RunJSON(w, r, &policy, 64, runJSON, success)
			})
		case "/json-no-limit":
			httpcommand.RunJSON(w, r, &policy, 0, runJSON, success)
		case "/json-negative-limit":
			httpcommand.RunJSON(w, r, &policy, -1, runJSON, success)
		case "/json-nil-run":
			httpcommand.RunJSON[int, body, string](w, r, &policy, 64, nil, success)
		case "/json-nil-success":
			httpcommand.RunJSON(w, r, &policy, 64, runJSON, nil)
		case "/nobody-nil-policy":
			httpcommand.RunNoBody(w, r, nil, runNoBody, success)
		case "/nobody-no-problem":
			clearProblem(func() {
				httpcommand.RunNoBody(w, r, &policy, runNoBody, success)
			})
		case "/nobody-nil-run":
			httpcommand.RunNoBody[int, string](w, r, &policy, nil, success)
		case "/nobody-nil-success":
			httpcommand.RunNoBody(w, r, &policy, runNoBody, nil)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}
	mux, err := web.Protect(nil, web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /{case}", "write", policy.Scopes, next)
	}, Policies: map[string]web.RoutePolicy{"write": policy.Route()}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, key string
	}{
		{"/begin-nil", key},
		{"/begin-no-problem", key},
		{"/json-nil-policy", key},
		{"/json-no-problem", key},
		{"/json-no-limit", key},
		{"/json-no-limit", "invalid"},
		{"/json-negative-limit", key},
		{"/json-nil-run", key},
		{"/json-nil-run", "invalid"},
		{"/json-nil-success", key},
		{"/json-nil-success", "invalid"},
		{"/nobody-nil-policy", key},
		{"/nobody-no-problem", key},
		{"/nobody-nil-run", key},
		{"/nobody-nil-run", "invalid"},
		{"/nobody-nil-success", key},
		{"/nobody-nil-success", "invalid"},
	} {
		data := strings.NewReader(`{"name":"item"}`)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, data)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", tc.key)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != http.StatusInternalServerError || w.Header().Get("Content-Type") != "application/problem+json" || int64(data.Len()) != data.Size() {
			t.Errorf("%s (%s) => %d ct=%q unread=%d", tc.path, tc.key, w.Code, w.Header().Get("Content-Type"), data.Len())
		}
	}
	if ran != 0 || succeeded != 0 {
		t.Fatalf("callbacks invoked: ran=%d succeeded=%d", ran, succeeded)
	}
}
