package bearerapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestSignedPostMount(t *testing.T) {
	auth := bearerassembly.Bearer{
		Middleware: func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			})
		},
	}
	signed := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	newProtected := func(t *testing.T) bearerassembly.Protected {
		t.Helper()
		policy := web.RoutePolicy{Scopes: []string{"orders"}, Protect: func(h http.Handler) http.Handler { return h }}
		protected, err := auth.ProtectRoutes([]web.Routes{{
			Register: func(add web.RegisterRoute, _ web.BindingErrorHandler) {
				add("GET /orders/{id}", "orders", policy.Scopes, func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusNoContent)
				})
			},
			Policies: map[string]web.RoutePolicy{"orders": policy},
		}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return protected
	}

	for _, tc := range []struct {
		pattern string
		reason  configerr.Reason
	}{
		{"GET /notice", configerr.Invalid},
		{"POST /livez", configerr.Conflict},
	} {
		protected := newProtected(t)
		checks := API{SignedPOSTs: []SignedPOST{func(context.Context) (string, http.Handler, error) {
			return tc.pattern, signed, nil
		}}}
		err := checks.mountSignedPOSTs(t.Context(), &protected)
		if d, ok := configerr.Details(err); !errors.Is(err, ErrConfig) || !ok || d.Field != "SignedPOSTs" || d.Reason != string(tc.reason) {
			t.Fatalf("mountSignedPOSTs(%q) = %v (%+v), want ErrConfig SignedPOSTs/%s", tc.pattern, err, d, tc.reason)
		}
	}

	protected := newProtected(t)
	checks := API{SignedPOSTs: []SignedPOST{func(context.Context) (string, http.Handler, error) {
		return "POST /notice", signed, nil
	}}}
	if err := checks.mountSignedPOSTs(t.Context(), &protected); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	protected.Middleware(protected.Mux).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/notice", http.NoBody))
	if w.Code != http.StatusAccepted {
		t.Fatalf("POST /notice = %d, want 202", w.Code)
	}
}
