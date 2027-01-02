package pgpeer

import (
	"context"

	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/service"
)

// Main loads YAML [Config] using opts.ConfigFile (overridable via -f; required
// when empty) and runs a PostgreSQL peer service via [Run], terminating the
// process on failure with structured phase diagnostics.
func Main(opts Options, readinessCheck Check, mount Mount) {
	MainConfig(opts.ConfigFile, opts.Name, func(ctx context.Context, c Config) error {
		return Run(ctx, c, opts, readinessCheck, mount)
	})
}

// MainConfig loads strict YAML configuration of type C and executes run with
// standard signal handling and [Failure] error formatting.
func MainConfig[C any](file, name string, run func(context.Context, C) error) {
	service.RunConfigured(name, file, run, func(err error) string {
		return proc.FormatFailure(err, Failure)
	})
}

// Failure classifies a runner error into its lifecycle phase and redacted
// cause string for startup and shutdown reporting.
func Failure(err error) (phase, cause string) {
	return pgrun.Failure(err, peer.ErrDrainTimeout)
}
