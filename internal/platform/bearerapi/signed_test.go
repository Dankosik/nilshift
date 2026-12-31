package bearerapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/web"
)

func TestSignedPostMount(t *testing.T) {
	bearer := func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		})
	}
	signed := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	for _, invalid := range []struct {
		pattern string
		handler http.Handler
	}{
		{"GET /notice", signed},
		{"POST /notice", nil},
		{"POST /", signed},
		{"POST /notify/caf%C3%A9", signed},
		{"POST /notify/café", signed},
		{"POST /notify//event", signed},
	} {
		checks := API{SignedPOST: func(context.Context) (string, http.Handler, error) {
			return invalid.pattern, invalid.handler, nil
		}}
		if _, err := checks.withSignedPOST(t.Context(), bearer); !errors.Is(err, ErrConfig) {
			t.Fatalf("accepted invalid mount %q", invalid.pattern)
		}
	}
	checks := API{SignedPOST: func(context.Context) (string, http.Handler, error) {
		return "POST /notice", signed, nil
	}}
	conflict := checks
	conflict.PublicGET = web.PublicGET{Path: "/notice", Handler: signed}
	if mount, err := conflict.withSignedPOST(t.Context(), bearer); mount != nil || !errors.Is(err, ErrConfig) {
		t.Fatalf("signed and public paths overlap: mount present=%t, err=%v", mount != nil, err)
	}
	protect, err := checks.withSignedPOST(t.Context(), bearer)
	if err != nil {
		t.Fatal(err)
	}
	handler := protect(http.NotFoundHandler())
	for _, test := range []struct {
		method, path string
		status       int
	}{
		{"POST", "/notice", 202},
		{"GET", "/notice", 405},
		{"POST", "/%6eotice", 401},
		{"POST", "/notice/other", 401},
		{"POST", "//notice", 401},
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(test.method, test.path, http.NoBody))
		if w.Code != test.status {
			t.Fatalf("%s %s got %d", test.method, test.path, w.Code)
		}
	}
}
