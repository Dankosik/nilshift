package handler_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/invitations/internal/api"
	"example.com/backend/tests/integration/invitations/internal/handler"
	"example.com/backend/tests/integration/invitations/internal/svc"
)

func TestInvitations(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "team", Audience: "api"}
	token := issuer.AccessToken(t, profile, "admin", "invitations.get", "invitations.create")
	readOnly := issuer.AccessToken(t, profile, "reader", "invitations.get")
	const payload = `{"email":"alex@example.test"}`
	key, id := uuid.New().String(), uuid.New().String()
	calls := 0
	service := &handler.ServiceContext{
		MaxBytes: int64(len(payload)),
		Authorize: func(ctx context.Context, action svc.Action) (svc.Actor, error) {
			access, ok := identity.Caller(ctx)
			if !ok || action != svc.CreateInvitation || access.Subject != "admin" {
				return svc.Actor{}, svc.ErrForbidden
			}
			return svc.Actor{PrincipalID: access.Subject}, nil
		},
		Create: func(_ context.Context, actor svc.Actor, k string, req svc.Invite) (svc.Created, idempotency.Outcome, error) {
			if actor.PrincipalID != "admin" || k != key || req.Email != "alex@example.test" {
				t.Fatal("wrong actor, key or intent")
			}
			calls++
			return svc.Created{ID: id}, idempotency.OutcomeCreated, nil
		},
	}
	h := issuer.Handler(t, profile, handler.Routes(service))
	service.MaxBytes++
	quoted := `"` + key + `"`
	for _, tc := range []struct {
		token string
		keys  []string
		body  string
		want  int
	}{
		{"", nil, "{", 401},
		{readOnly, nil, "{", 403},
		{token, nil, payload, 400},
		{token, []string{quoted, quoted}, payload, 400},
		{token, []string{quoted}, `{"email":null}`, 400},
		{token, []string{quoted}, payload + " ", 413},
		{token, []string{quoted}, payload, 201},
	} {
		body := strings.NewReader(tc.body)
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/invitations", body)
		r.Header.Set("Content-Type", "application/json")
		if tc.token != "" {
			r.Header.Set("Authorization", "Bearer "+tc.token)
		}
		for _, k := range tc.keys {
			r.Header.Add("Idempotency-Key", k)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want || len(tc.keys) != 1 && body.Len() != len(tc.body) {
			t.Fatalf("got %d after reading %d bytes, want %d", w.Code, len(tc.body)-body.Len(), tc.want)
		}
		if tc.want == 201 {
			if w.Header().Get("Location") != "/v1/invitations/"+id || strings.TrimSpace(w.Body.String()) != `{"id":"`+id+`"}` {
				t.Fatal("created invitation did not match Location")
			}
		} else if w.Header().Get("Content-Type") != "application/problem+json" || w.Header().Get("Location") != "" {
			t.Fatal("invalid problem response")
		}
	}
	if calls != 1 {
		t.Fatalf("created %d invitations", calls)
	}
}

func TestGeneratedRegisterRejectsNilHandler(t *testing.T) {
	p := web.RoutePolicy{Scopes: []string{"invitations.get"}, Protect: func(h http.Handler) http.Handler { return h }}
	mux, err := web.Protect(nil, web.Routes{
		Register: api.Register(nil),
		Policies: map[string]web.RoutePolicy{api.OperationGetInvitation: p},
	})
	if d, ok := configerr.Details(err); mux != nil || !ok || d.Component != "routes" || d.Reason != "missing_routes" {
		t.Fatalf("nil handler registration = %v, want missing_routes", err)
	}
}

func TestMissingCallerFailsClosed(t *testing.T) {
	id := uuid.New().String()
	service, err := handler.NewServiceContext(4096, uuid.New().String(), svc.Invitations{DB: new(pgxpool.Pool)})
	if err != nil {
		t.Fatal(err)
	}
	var authorizeCalls atomic.Int32
	service.Authorize = func(context.Context, svc.Action) (svc.Actor, error) {
		authorizeCalls.Add(1)
		return svc.Actor{}, nil
	}
	mux, err := web.Protect(nil, handler.Routes(service))
	if err != nil {
		t.Fatal(err)
	}
	server, err := web.New(web.LocalServer(serviceConfig()), mux)
	if err != nil {
		t.Fatal(err)
	}
	logs := oteltest.CaptureLogs(t)
	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodGet, "/v1/invitations/" + id, ""},
		{http.MethodPost, "/v1/invitations", `{"email":"alex@example.test"}`},
	} {
		body := strings.NewReader(tc.body)
		r := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, body)
		r.Header.Set("Authorization", "Bearer unsigned-token")
		if tc.body != "" {
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), `"code":"internal"`) ||
			strings.Contains(w.Body.String(), id) || body.Len() != len(tc.body) {
			t.Fatalf("%s %s = %d %q (unread=%d), want 500 internal hiding id and unread body", tc.method, tc.path, w.Code, w.Body.String(), body.Len())
		}
	}
	if authorizeCalls.Load() != 0 {
		t.Fatalf("requireCaller let request reach Authorize (%d)", authorizeCalls.Load())
	}
	if got := logs.String(); strings.Count(got, `"status":500`) != 2 || strings.Count(got, `"code":"internal"`) != 2 {
		t.Fatalf("missing internal access logs: %s", got)
	}
}

func serviceConfig() service.LocalConfig {
	return service.LocalConfig{
		Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 4,
	}
}
