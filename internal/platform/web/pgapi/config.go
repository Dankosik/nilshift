package pgapi

import (
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

// Config is the base YAML configuration for a TLS 1.3 HTTPS service backed by
// PostgreSQL and optional telemetry. Embed Config in product configs for
// MainPublicHTTPS, MainPublicHTTPSPrepared, RunPublicHTTPS, and
// RunPublicHTTPSPrepared.
type Config struct {
	// Server configures listener, timeout, payload, concurrency, and shutdown bounds.
	service.Server `yaml:",inline"`
	// TLS supplies PEM server certificate and private key paths.
	TLS web.TLS `yaml:"TLS"`
	// Postgres configures the PostgreSQL connection pool.
	Postgres postgres.Config `yaml:"Postgres"`
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

func (c Config) base() Config { return c }

// Validate checks HTTPS server shutdown bounds and, when present, Telemetry
// settings syntax without reading TLS, PostgreSQL, or CA files from disk.
func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

// LocalConfig is the base YAML configuration for a loopback-only HTTP service
// backed by PostgreSQL. Embed LocalConfig in product configs to satisfy
// LocalSettings.
type LocalConfig struct {
	// LocalConfig supplies loopback listener, timeout, payload, and concurrency bounds.
	service.LocalConfig `yaml:",inline"`
	// Postgres configures the PostgreSQL connection pool.
	Postgres postgres.Config `yaml:"Postgres"`
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

func (c LocalConfig) local() LocalConfig { return c }

// Validate checks local HTTP server bounds and, when present, Telemetry
// settings syntax without reading CA files from disk.
func (c LocalConfig) Validate() error {
	if err := c.LocalConfig.Validate(); err != nil {
		return err
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

// Settings constrains configuration types accepted by MainPublicHTTPS,
// MainPublicHTTPSPrepared, RunPublicHTTPS, and RunPublicHTTPSPrepared. Embed
// Config in a product config struct to satisfy it.
type Settings interface {
	base() Config
}

// LocalSettings constrains configuration types accepted by MainLocal and
// RunLocal. Embed LocalConfig in a product config struct to satisfy it.
type LocalSettings interface {
	local() LocalConfig
}
