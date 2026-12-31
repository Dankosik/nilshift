package bearertest

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func (i *Issuer) Handler(t testing.TB, profile identity.Profile, routes ...web.Routes) http.Handler {
	t.Helper()
	mux, err := bearer.Protect(routes...)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := bearer.BearerForRoutes(i.Trust(t), profile)
	if err != nil {
		t.Fatal(err)
	}
	return auth(mux)
}

type Write struct {
	Method string
	Target string
	Key    string
	JSON   string
}

func (w Write) Request(ctx context.Context, token string) *http.Request {
	var body io.Reader
	if w.JSON != "" {
		body = strings.NewReader(w.JSON)
	}
	r := httptest.NewRequestWithContext(ctx, w.Method, w.Target, body)
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	if w.Key != "" {
		r.Header.Set("Idempotency-Key", `"`+w.Key+`"`)
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return r
}

func (w Write) Send(ctx context.Context, handler http.Handler, token string) *httptest.ResponseRecorder {
	reply := httptest.NewRecorder()
	handler.ServeHTTP(reply, w.Request(ctx, token))
	return reply
}
