package managedhttp

import (
	"context"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

// Config is the base YAML configuration for a managed loopback-only HTTP
// service. Embed Config in product configs to satisfy Settings.
type Config struct {
	// LocalConfig supplies loopback listener, timeout, payload, and concurrency bounds.
	service.LocalConfig `yaml:",inline"`
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

func (c Config) local() Config { return c }

// Validate checks local HTTP server bounds and, when present, Telemetry
// settings syntax without reading CA files from disk.
func (c Config) Validate() error {
	if err := c.LocalConfig.Validate(); err != nil {
		return err
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

// Settings constrains configuration types accepted by MainLocal and RunLocal.
// Embed Config in a product configuration struct to satisfy Settings.
type Settings interface {
	local() Config
}

// MainLocal is the CLI entry point for a loopback-only HTTP service with
// *proc.Scope lifecycle and optional telemetry. It loads YAML config C
// (defaulting to file, overridable via -f) and handles SIGINT/SIGTERM.
func MainLocal[C Settings](name, file string, mount Mount[C]) {
	httpassembly.Command(name, file, func(ctx context.Context, c C) error {
		return runLocal(ctx, name, c, mount)
	})
}

// RunLocal validates mount and c, starts optional telemetry when enabled, runs
// mount to wire routes and resources onto *proc.Scope, and serves loopback HTTP
// until ctx is canceled or an error occurs. Required scope checks are evaluated
// on /readyz rather than blocking local startup.
func RunLocal[C Settings](ctx context.Context, name string, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return runLocal(ctx, name, c, mount)
}

func runLocal[C Settings](ctx context.Context, name string, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	base := c.local()
	if err := base.Validate(); err != nil {
		return err
	}
	return run(
		ctx,
		name,
		base.Telemetry,
		httpassembly.Managed{DeferAccessChecks: true},
		mount.build(c, web.LocalServer(base.LocalConfig)),
	)
}
