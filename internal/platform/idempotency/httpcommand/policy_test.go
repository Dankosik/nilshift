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
		httpcommand.RunJSON(&write, w, r, 64, op, success)
	}
	for name, incomplete := range map[string]web.ActorPolicy[string]{
		"missing_authorize": {Scopes: write.Scopes, Problem: write.Problem},
		"missing_problem":   {Scopes: write.Scopes, Authorize: write.Authorize},
	} {
		t.Run(name, func(t *testing.T) {
			mux := http.NewServeMux()

			err := web.Protect(mux, nil, web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("POST /write", "write", write.Scopes, next)
			}, Policies: map[string]web.RoutePolicy{"write": incomplete.Route()}})
			if err == nil {
				t.Fatal("registration accepted an incomplete policy")
			}
			if _, pattern := mux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/write", nil)); pattern != "" {
				t.Fatalf("registered refused pattern %s", pattern)
			}
		})
	}
	mux := http.NewServeMux()
	if err := web.Protect(mux, nil, web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /write", "write", write.Scopes, next)
		register("POST /other", "other", write.Scopes, next)
	}, Policies: map[string]web.RoutePolicy{"write": write.Route(), "other": other.Route()}}); err != nil {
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
	mux := http.NewServeMux()
	if err := web.Protect(mux, nil, web.Routes{Register: func(handle web.RegisterRoute, _ web.BindingErrorHandler) {
		handle("POST /action", "action", policy.Scopes, func(w http.ResponseWriter, r *http.Request) {
			httpcommand.RunNoBody(&policy, w, r, func(_ context.Context, actor int, id string) (string, error) {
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
	}, Policies: map[string]web.RoutePolicy{"action": policy.Route()}}); err != nil {
		t.Fatal(err)
	}
	quoted := `"` + strings.ToUpper(key) + `"`
	for _, tc := range []struct {
		query, body string
		keys        []string
		status      int
	}{
		{status: 400},
		{keys: []string{key}, status: 400},
		{keys: []string{quoted, `"40000000-0000-4000-8000-000000000001"`}, status: 400},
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
