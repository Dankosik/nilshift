package httpassembly

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type Managed struct {
	CheckStartup       bool
	PreferCancellation bool
	Stopping           func()
	Cleanup            func(ctx context.Context, release error, served bool) error
}

func (m Managed) Run(ctx, startup context.Context, cancel context.CancelFunc, build func(*proc.Scope) (*web.Server, error)) error {
	var server *web.Server
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		server, err = build(life)
		if err == nil && server == nil {
			return configerr.ErrAssembly
		}
		return err
	})
	if err == nil && m.CheckStartup {
		err = resources.CheckAccess(startup)
	}
	if cause := startup.Err(); cause != nil && (err == nil || m.PreferCancellation) {
		err = cause
	}
	cancel()

	var shutdownDeadline time.Time
	if err == nil {
		server.AddReadinessCheck(resources.CheckAccess)
		err = server.ServeManaged(ctx, func(deadline time.Time) {
			shutdownDeadline = deadline
			resources.Stop()
			if m.Stopping != nil {
				m.Stopping()
			}
		})
		if errors.Is(err, web.ErrDrainTimeout) {
			return err
		}
	}
	clean, done := proc.CleanupContext(ctx, shutdownDeadline, web.CleanupTimeout)
	defer done()
	release := resources.Close(clean)
	cleanupErr := m.Cleanup(clean, release, err == nil)
	return proc.ServerResult(err, cleanupErr, web.ErrServe)
}
