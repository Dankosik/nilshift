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

// Handler builds a bearer.Handler wired to i.Trust(t), failing t on error.
func (i *Issuer) Handler(t testing.TB, profile identity.Profile, routes ...web.Routes) http.Handler {
	t.Helper()
	handler, err := bearer.Handler(i.Trust(t), profile, routes...)
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

// Write describes a keyed JSON HTTP write request for handler tests.
type Write struct {
	Method string
	Target string
	Key    string
	JSON   string
}

// Request constructs an *http.Request with Content-Type, quoted Idempotency-Key,
// and Authorization Bearer headers populated when non-empty.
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

// Send dispatches w.Request(ctx, token) to handler and returns its recorder.
func (w Write) Send(ctx context.Context, handler http.Handler, token string) *httptest.ResponseRecorder {
	reply := httptest.NewRecorder()
	handler.ServeHTTP(reply, w.Request(ctx, token))
	return reply
}
