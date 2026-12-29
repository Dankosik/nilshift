package pgapi

import (
	"context"

	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func Command[C any](owner string, run func(context.Context, C) error) {
	command(owner, "", run)
}

func command[C any](owner, file string, run func(context.Context, C) error) {
	service.RunConfigured(owner, file, run, func(err error) string {
		return proc.FormatFailure(err, Failure)
	})
}

func Failure(err error) (phase, cause string) {
	return pgrun.Failure(err, web.ErrDrainTimeout)
}
