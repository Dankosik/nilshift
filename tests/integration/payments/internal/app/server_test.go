package app_test

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/pgapi"
	"example.com/backend/tests/integration/payments/internal/app"
	"example.com/backend/tests/integration/payments/internal/svc"
)

func TestMountedPaymentValidationGuards(t *testing.T) {
	srv, err := app.Mount(service.LocalConfig{
		Profile:       "local",
		ListenOn:      "127.0.0.1:18090",
		TimeoutMillis: 2000,
		MaxBytes:      4096,
		MaxConcurrent: 16,
	}, &svc.Service{}, svc.Actor{
		TenantID:    "10000000-0000-4000-8000-0000000000aa",
		PrincipalID: "20000000-0000-4000-8000-0000000000bb",
	})
	if err != nil {
		t.Fatal(err)
	}

	const (
		collection = "/v1/payments"
		item       = collection + "/30000000-0000-4000-8000-0000000000cc"
		key        = `"40000000-0000-4000-8000-0000000000dd"`
		body       = `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","order_id":"30000000-0000-4000-8000-0000000000cd","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok"}`
	)
	for _, tc := range []struct {
		name, method, target, body, key string
		wantStatus                      int
		wantAllow                       string
	}{
		{"post_valid_without_database", "POST", collection, body, key, 503, ""},
		{"post_missing_idempotency_key", "POST", collection, body, "", 400, ""},
		{"post_unquoted_idempotency_key", "POST", collection, body, strings.Trim(key, `"`), 400, ""},
		{"get_valid_without_database", "GET", item, "", "", 503, ""},
		{"get_with_query_rejected", "GET", item + "?extra=1", "", "", 400, ""},
		{"get_with_idempotency_key_rejected", "GET", item, "", key, 400, ""},
		{"get_with_body_rejected", "GET", item, "{}", "", 400, ""},
		{"method_not_allowed_collection_returns_allow", "DELETE", collection, "", "", 405, "POST"},
		{"method_not_allowed_item_returns_allow", "DELETE", item, "", "", 405, "GET"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, strings.NewReader(tc.body))
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			if tc.key != "" {
				req.Header.Set("Idempotency-Key", tc.key)
			}
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status=%d body=%s, want %d", rec.Code, rec.Body.String(), tc.wantStatus)
			}
			if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/problem+json") {
				t.Fatalf("expected problem+json content type, got %q", rec.Header().Get("Content-Type"))
			}
			if rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("expected Cache-Control=no-store, got %q", rec.Header().Get("Cache-Control"))
			}
			if tc.wantAllow != "" && !strings.Contains(rec.Header().Get("Allow"), tc.wantAllow) {
				t.Fatalf("expected Allow header containing %q, got %q", tc.wantAllow, rec.Header().Get("Allow"))
			}
		})
	}
}

func TestConfigRejectsTimeoutBelowWriteReserve(t *testing.T) {
	cfg := app.Config{
		Profile:       "local",
		ListenOn:      "127.0.0.1:18090",
		TimeoutMillis: 600,
		MaxBytes:      4096,
		MaxConcurrent: 16,
		TenantID:      "10000000-0000-4000-8000-0000000000aa",
		PrincipalID:   "20000000-0000-4000-8000-0000000000bb",
	}
	if err := app.Run(t.Context(), cfg); !errors.Is(err, pgapi.ErrConfig) {
		t.Fatalf("expected insufficient write budget before PostgreSQL, got %v", err)
	}
	cfg.TimeoutMillis = 2000
	if err := app.Run(t.Context(), cfg); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("valid write budget did not reach PostgreSQL validation: %v", err)
	}
}

func TestLoadConfigLoadsCheckedInYAML(t *testing.T) {
	c, err := service.Load[app.Config]("../../cmd/api/api.yaml")
	if err != nil {
		t.Fatalf("LoadConfig(api.yaml) failed: %v", err)
	}
	if c.ListenOn != "127.0.0.1:18090" || c.Postgres.Database != "payments" || c.TenantID == "" || c.PrincipalID == "" {
		t.Fatalf("unexpected api.yaml values: %+v", c)
	}
}
