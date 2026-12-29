package app_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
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

	cases := []struct {
		name       string
		method     string
		target     string
		body       string
		headers    map[string]string
		wantStatus int
		wantAllow  string
	}{
		{
			name:       "post_missing_idempotency_key",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok"}`,
			headers:    map[string]string{"Content-Type": "application/json"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_unquoted_idempotency_key",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok"}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": "40000000-0000-4000-8000-0000000000dd"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_noncanonical_currency",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","order_id":"30000000-0000-4000-8000-0000000000cd","amount_minor":1000,"currency":"usd","payment_token":"tok_synth_ok"}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_unknown_json_field",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok","extra":1}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_control_char_payment_token",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","amount_minor":1000,"currency":"USD","payment_token":"tok\nbad"}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_invalid_order_id",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","order_id":"not-a-uuid","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok"}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "get_invalid_uuid",
			method:     http.MethodGet,
			target:     "/v1/payments/not-a-uuid",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "get_with_query_rejected",
			method:     http.MethodGet,
			target:     "/v1/payments/30000000-0000-4000-8000-0000000000cc?extra=1",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "get_with_idempotency_key_rejected",
			method:     http.MethodGet,
			target:     "/v1/payments/30000000-0000-4000-8000-0000000000cc",
			headers:    map[string]string{"Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "get_with_body_rejected",
			method:     http.MethodGet,
			target:     "/v1/payments/30000000-0000-4000-8000-0000000000cc",
			body:       `{}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "method_not_allowed_collection_returns_allow",
			method:     http.MethodDelete,
			target:     "/v1/payments",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  http.MethodPost,
		},
		{
			name:       "method_not_allowed_item_returns_allow",
			method:     http.MethodDelete,
			target:     "/v1/payments/30000000-0000-4000-8000-0000000000cc",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  http.MethodGet,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var bodyReader *bytes.Reader
			if tc.body != "" {
				bodyReader = bytes.NewReader([]byte(tc.body))
			} else {
				bodyReader = bytes.NewReader(nil)
			}
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, bodyReader)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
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
	if _, err := service.LoadConfig[app.Config](t.Context(), "", []string{"-f", "ignored.yaml", "-f", "../../cmd/api/api.yaml"}); !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("duplicate file flag returned %v", err)
	}
	c, err := service.LoadConfig[app.Config](t.Context(), "", []string{"-f", "../../cmd/api/api.yaml"})
	if err != nil {
		t.Fatalf("LoadConfig(api.yaml) failed: %v", err)
	}
	if c.ListenOn != "127.0.0.1:18090" || c.Postgres.Database != "payments" || c.TenantID == "" || c.PrincipalID == "" {
		t.Fatalf("unexpected api.yaml values: %+v", c)
	}
}

func TestLoadConfigClassifiesInvalidTelemetry(t *testing.T) {
	raw, err := os.ReadFile("../../cmd/api/api.yaml")
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "private-config.yaml")
	raw = append(raw, "\nTelemetry:\n  Enabled: true\n  Endpoint: private-canary\n"...)
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = service.Load[app.Config](file)
	_, cause := pgapi.Failure(err)
	if !errors.Is(err, configerr.ErrInvalid) || !errors.Is(err, telemetry.ErrConfig) || cause != "configuration_invalid component=telemetry field=Endpoint reason=invalid" || strings.Contains(err.Error(), "private") {
		t.Fatalf("invalid telemetry returned %v", err)
	}
}

func TestTelemetryFileOwnedByStartup(t *testing.T) {
	c, err := service.Load[app.Config]("../../cmd/api/api.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "127.0.0.1:4318", SampleRatio: 1, CAFile: filepath.Join(t.TempDir(), "private.pem")}
	if err := c.Validate(); err != nil {
		t.Fatalf("validation opened the CA file: %v", err)
	}
	err = app.Run(t.Context(), c)
	if _, cause := pgapi.Failure(err); cause != "configuration_invalid component=telemetry field=CAFile reason=unreadable" {
		t.Fatalf("startup classification: %v", err)
	}
}

func TestFailureRedactsRawErrors(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{err: app.ErrConfig, want: "configuration_invalid component=payments"},
		{err: fmt.Errorf("private: %w", telemetry.ErrConfig), want: "configuration_invalid component=telemetry"},
		{err: postgres.ErrConfig, want: "configuration_invalid component=postgres"},
		{err: postgres.ErrTarget, want: "postgres_target"},
		{err: web.ErrListen, want: "listen_failed"},
		{err: web.ErrServe, want: "serve_failed"},
		{err: errors.Join(web.ErrServe, web.ErrDrainTimeout, proc.ErrCleanupTimeout), want: "http_drain_timeout"},
		{err: errors.Join(web.ErrServe, proc.ErrCleanupTimeout), want: "cleanup_timeout"},
		{err: errors.Join(web.ErrServe, context.DeadlineExceeded), want: "serve_failed"},
		{err: errors.Join(web.ErrServe, app.ErrConfig), want: "serve_failed"},
		{err: errors.Join(web.ErrListen, app.ErrConfig), want: "configuration_invalid component=payments"},
		{err: context.Canceled, want: "startup_canceled"},
		{err: context.DeadlineExceeded, want: "startup_timeout"},
		{err: &pgconn.PgError{Code: pgerrcode.QueryCanceled}, want: "postgres_timeout"},
		{err: &pgconn.PgError{Code: pgerrcode.TooManyConnections}, want: "postgres_unavailable"},
		{err: errors.New("raw pg password=secret"), want: "unexpected_error"},
	}
	for _, tc := range cases {
		if _, got := pgapi.Failure(tc.err); got != tc.want {
			t.Fatalf("Failure(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
