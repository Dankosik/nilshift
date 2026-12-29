package httpassembly

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type BuildServer func(startup context.Context, life *proc.Scope) (*web.Server, error)

type Managed struct {
	StartupTimeout time.Duration
	Stopping       func()
	Cleanup        func(ctx context.Context, release error) error
}

func (m Managed) assemble(ctx context.Context, build BuildServer) (*web.Server, *proc.Resources, error) {
	var startup context.Context
	var cancel context.CancelFunc
	if m.StartupTimeout > 0 {
		startup, cancel = context.WithTimeout(ctx, m.StartupTimeout)
	} else {
		startup, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	var server *web.Server
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		server, err = build(startup, life)
		if err == nil && server == nil {
			return configerr.ErrAssembly
		}
		return err
	})
	if err == nil && m.StartupTimeout > 0 {
		err = resources.CheckStartupAccess(startup)
	}
	return server, resources, proc.CheckStartup(startup, err)
}

func (m Managed) Run(ctx context.Context, build BuildServer) error {
	server, resources, err := m.assemble(ctx, build)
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
	if m.Cleanup != nil {
		release = m.Cleanup(clean, release)
	}
	return proc.ServerResult(err, release, web.ErrServe)
}
