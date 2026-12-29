package pgpeer

import (
	"context"

	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
)

func Main(file string, opts Options, readinessCheck Check, register Register) {
	MainConfig(file, opts.Name, func(ctx context.Context, c Config) error {
		return Run(ctx, c, opts, readinessCheck, register)
	})
}

func MainConfig[C any](file, name string, run func(context.Context, C) error) {
	service.RunConfigured(name, file, run, func(err error) string {
		return proc.FormatFailure(err, Failure)
	})
}

func Failure(err error) (phase, cause string) {
	return pgrun.Failure(err, peer.ErrDrainTimeout)
}
