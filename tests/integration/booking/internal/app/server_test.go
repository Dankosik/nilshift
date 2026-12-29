package app_test

import (
	"errors"
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/tests/integration/booking"
	"example.com/backend/tests/integration/booking/internal/app"
)

func loadConfig(t *testing.T) booking.Config {
	t.Helper()
	c, err := service.Load[booking.Config](filepath.Join("..", "..", "cmd", "api", "booking.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestLoadConfig(t *testing.T) {
	c := loadConfig(t)
	opts := app.Options()
	if opts.Owner != "booking" || opts.ServiceName != "booking-api" || opts.Scope != "booking.read" ||
		c.Postgres.Database != "booking" || c.Postgres.User != "booking_app" ||
		c.Identity.ClientID != "booking-web" || c.Identity.Audience != "booking-api" {
		t.Fatal("wrong owner, service or identity")
	}
	c.Postgres = postgres.Config{}
	if err := bearerapi.RunPrepared(t.Context(), opts, c, booking.Prepare(nil)); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("expected PostgreSQL configuration check after validating server settings, got %v", err)
	}
}

func TestConfigValidation(t *testing.T) {
	for name, mutate := range map[string]func(*booking.Config){
		"no_cursor_keys":   func(c *booking.Config) { c.CursorKeyFiles = nil },
		"no_write_time":    func(c *booking.Config) { c.TimeoutMillis = 600 },
		"short_drain":      func(c *booking.Config) { c.ShutdownWaitMillis = 4000 },
		"empty_client_id":  func(c *booking.Config) { c.Identity.ClientID = "" },
		"empty_audience":   func(c *booking.Config) { c.Identity.Audience = "" },
		"empty_issuer":     func(c *booking.Config) { c.Identity.Issuer = "" },
		"http_issuer":      func(c *booking.Config) { c.Identity.Issuer = "http://127.0.0.1:9443/realms/test" },
		"empty_ca":         func(c *booking.Config) { c.Identity.CAFile = "" },
		"padded_system_ca": func(c *booking.Config) { c.Identity.CAFile = " system " },
		"missing_tls":      func(c *booking.Config) { c.TLS.KeyFile = "" },
		"invalid_telemetry": func(c *booking.Config) {
			c.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "https://collector.test:4318"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := loadConfig(t)
			cfg.Postgres = postgres.Config{}
			mutate(&cfg)
			err := bearerapi.RunPrepared(t.Context(), app.Options(), cfg, booking.Prepare(nil))
			if !errors.Is(err, configerr.ErrInvalid) {
				t.Fatalf("invalid configuration reached PostgreSQL: %v", err)
			}
			if name == "http_issuer" && !errors.Is(err, identity.ErrConfig) {
				t.Fatalf("invalid identity classification: %v", err)
			}
			if name == "invalid_telemetry" && !errors.Is(err, telemetry.ErrConfig) {
				t.Fatalf("invalid telemetry classification: %v", err)
			}
		})
	}
}
