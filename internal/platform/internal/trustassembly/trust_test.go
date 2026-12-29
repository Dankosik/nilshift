package trustassembly_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/proc"
)

func TestAttachedTrustClosesWithScope(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	cfg := identity.BearerConfig{
		TrustSource: issuer.TrustSource(t),
		Profile:     identity.Profile{ClientID: "web", Audience: "orders"},
	}
	var auth trustassembly.Bearer
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		auth, err = trustassembly.AttachBearer(life, cfg, "orders.access")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(auth.Trust.Close)
	if !auth.Ready(t.Context()) {
		t.Fatal("attached trust is not ready")
	}
	handler := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	for _, tc := range []struct {
		scopes []string
		want   int
	}{
		{[]string{"orders.read"}, http.StatusForbidden},
		{[]string{"orders.read", "orders.access"}, http.StatusNoContent},
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/orders", http.NoBody)
		r.Header.Set("Authorization", "Bearer "+issuer.AccessToken(t, cfg.Profile, "alice", tc.scopes...))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("scopes %v returned %d, want %d", tc.scopes, w.Code, tc.want)
		}
	}
	if err := resources.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := auth.Trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("trust after scope close: %v", err)
	}
	if auth.Ready(t.Context()) {
		t.Fatal("closed trust is still ready")
	}
}
