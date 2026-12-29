package web_test

import (
	"context"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/web"
)

func TestActorPolicyAndServeWithContext(t *testing.T) {
	var nilPolicy *web.ActorPolicy[string]
	if got := nilPolicy.Route(); got.Protect != nil || len(got.Scopes) != 0 {
		t.Fatalf("nil policy returned %+v", got)
	}
	if got := (&web.ActorPolicy[string]{Authorize: func(context.Context) (string, error) { return "", nil }}).Route(); got.Protect != nil {
		t.Fatalf("policy without Problem returned %+v", got)
	}

	type authKey struct{}
	errDenied := errors.New("denied")
	other := &web.ActorPolicy[string]{
		Authorize: func(context.Context) (string, error) { return "other", nil },
		Problem:   func(_ context.Context, w http.ResponseWriter, _ error) { web.Problem(w, http.StatusForbidden) },
	}
	policy := &web.ActorPolicy[string]{
		Scopes: []string{"items.write"},
		Authenticate: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				web.ServeWithContext(context.WithValue(r.Context(), authKey{}, r.Header.Get("X-Auth")), next, w, r)
			})
		},
		Authorize: func(ctx context.Context) (string, error) {
			if v, _ := ctx.Value(authKey{}).(string); v != "ok" {
				return "", errDenied
			}
			return "alice", nil
		},
		Problem: func(_ context.Context, w http.ResponseWriter, err error) {
			if errors.Is(err, errDenied) {
				web.Problem(w, http.StatusForbidden)
				return
			}
			web.Problem(w, http.StatusInternalServerError)
		},
	}

	route := policy.Route()
	if len(route.Scopes) != 1 || route.Scopes[0] != "items.write" || route.Protect == nil {
		t.Fatalf("unexpected route policy: %+v", route)
	}

	form := &multipart.Form{}
	handler := route.Protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actor, ok := policy.RequireActor(w, r)
		if !ok || actor != "alice" {
			t.Errorf("RequireActor = (%q, %t)", actor, ok)
		}
		if _, ok := other.RequireActor(httptest.NewRecorder(), r); ok {
			t.Error("RequireActor accepted grant from another policy")
		}
		r.MultipartForm = form
		r.Pattern = "POST /items"
		w.WriteHeader(http.StatusNoContent)
	}))

	denied := httptest.NewRecorder()
	handler.ServeHTTP(denied, httptest.NewRequest(http.MethodPost, "/items", http.NoBody))
	checkProblem(t, denied, http.StatusForbidden, "forbidden")

	req := httptest.NewRequest(http.MethodPost, "/items", http.NoBody)
	req.Header.Set("X-Auth", "ok")
	okRec := httptest.NewRecorder()
	handler.ServeHTTP(okRec, req)
	if okRec.Code != http.StatusNoContent || req.MultipartForm != form || req.Pattern != "POST /items" {
		t.Fatalf("ok=%d form=%v pattern=%q", okRec.Code, req.MultipartForm == form, req.Pattern)
	}

	preset := httptest.NewRequest(http.MethodGet, "/items", http.NoBody)
	preset.Pattern = "GET /outer"
	web.ServeWithContext(t.Context(), http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		r.Pattern = "GET /inner"
	}), httptest.NewRecorder(), preset)
	if preset.Pattern != "GET /outer" {
		t.Fatalf("ServeWithContext overwrote existing pattern with %q", preset.Pattern)
	}

	missingRec := httptest.NewRecorder()
	if _, ok := policy.RequireActor(missingRec, httptest.NewRequest(http.MethodGet, "/items", http.NoBody)); ok {
		t.Fatal("RequireActor accepted request without grant")
	}
	checkProblem(t, missingRec, http.StatusInternalServerError, "internal")
}
