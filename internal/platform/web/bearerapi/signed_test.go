package bearerapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestSignedPostMount(t *testing.T) {
	bearer := func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		})
	}
	signedA := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	signedB := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})
	for _, invalid := range []struct {
		pattern string
		handler http.Handler
		reason  configerr.Reason
	}{
		{"GET /notice", signedA, configerr.Invalid},
		{"POST /notice", nil, configerr.Invalid},
		{"POST /notice", http.HandlerFunc(nil), configerr.Invalid},
		{"POST /", signedA, configerr.Invalid},
		{"POST /notify/caf%C3%A9", signedA, configerr.Invalid},
		{"POST /notify/café", signedA, configerr.Invalid},
		{"POST /notify//event", signedA, configerr.Invalid},
		{"POST /livez", signedA, configerr.Conflict},
		{"POST /readyz", signedA, configerr.Conflict},
	} {
		checks := API{SignedPOSTs: []SignedPOST{func(context.Context) (string, http.Handler, error) {
			return invalid.pattern, invalid.handler, nil
		}}}
		_, _, err := checks.withSignedPOSTs(t.Context(), bearer)
		if d, ok := configerr.Details(err); !errors.Is(err, ErrConfig) || !ok || d.Field != "SignedPOSTs" || d.Reason != string(invalid.reason) {
			t.Fatalf("accepted invalid mount %q: err=%v detail=%+v", invalid.pattern, err, d)
		}
	}

	called := false
	nilEntry := API{SignedPOSTs: []SignedPOST{
		func(context.Context) (string, http.Handler, error) {
			called = true
			return "POST /notice", signedA, nil
		},
		nil,
	}}
	if _, _, err := nilEntry.withSignedPOSTs(t.Context(), bearer); !errors.Is(err, ErrConfig) || called {
		t.Fatalf("nil SignedPOST entry: err=%v called=%t", err, called)
	}

	duplicate := API{SignedPOSTs: []SignedPOST{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", signedA, nil },
		func(context.Context) (string, http.Handler, error) { return "POST /notice", signedB, nil },
	}}
	if mount, paths, err := duplicate.withSignedPOSTs(t.Context(), bearer); mount != nil || paths != nil || !errors.Is(err, ErrConfig) {
		t.Fatalf("duplicate signed paths accepted: mount=%t paths=%v err=%v", mount != nil, paths, err)
	}

	checks := API{SignedPOSTs: []SignedPOST{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", signedA, nil },
		func(context.Context) (string, http.Handler, error) { return "POST /webhook/b", signedB, nil },
	}}
	conflict := checks
	conflict.PublicGETs = []web.PublicGET{
		{Path: "/hours", Handler: signedA},
		{Path: "/webhook/b", Handler: signedB},
	}
	if mount, paths, err := conflict.withSignedPOSTs(t.Context(), bearer); mount != nil || paths != nil || !errors.Is(err, ErrConfig) {
		t.Fatalf("signed and public paths overlap: mount=%t paths=%v err=%v", mount != nil, paths, err)
	}

	protect, paths, err := checks.withSignedPOSTs(t.Context(), bearer)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(paths, []string{"/notice", "/webhook/b"}) {
		t.Fatalf("signed paths = %v", paths)
	}
	handler := protect(http.NotFoundHandler())
	for _, test := range []struct {
		method, path string
		status       int
	}{
		{"POST", "/notice", 202},
		{"POST", "/webhook/b", 201},
		{"GET", "/notice", 405},
		{"GET", "/webhook/b", 405},
		{"POST", "/%6eotice", 401},
		{"POST", "/notice/other", 401},
		{"POST", "//notice", 401},
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(test.method, test.path, http.NoBody))
		if w.Code != test.status {
			t.Fatalf("%s %s got %d, want %d", test.method, test.path, w.Code, test.status)
		}
	}
}
