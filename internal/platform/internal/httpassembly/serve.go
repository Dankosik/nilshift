package httpassembly

import (
	"context"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

// BuildServer constructs a *web.Server and registers process-owned resources
// on life within the startup context.
type BuildServer func(startup context.Context, life *proc.Scope) (*web.Server, error)

// Managed configures the startup, readiness, drain, and cleanup lifecycle of a
// managed *web.Server. The zero value enforces registered scope access checks
// during startup and on /readyz; set DeferAccessChecks to check them only on
// /readyz (for example, local gateways with optional startup peer availability).
type Managed struct {
	// StartupTimeout bounds startup assembly and access checks when positive.
	StartupTimeout time.Duration
	// DeferAccessChecks skips pre-listen startup access checks while keeping
	// registered checks active on /readyz.
	DeferAccessChecks bool
	// Stopping is called synchronously as soon as server shutdown begins.
	Stopping func()
	// Cleanup runs after *proc.Resources closes within the shared cleanup budget
	// and may release runner-owned resources (such as a PostgreSQL pool).
	Cleanup func(ctx context.Context, release error) error
}

// Run assembles the server via build, verifies startup access checks unless
// DeferAccessChecks is set, serves until ctx is canceled or serving fails, and
// releases resources in reverse order unless an incomplete drain requires
// keeping dependencies open until process exit.
func (m Managed) Run(ctx context.Context, build BuildServer) error {
	if build == nil {
		return configerr.ErrAssembly
	}
	if err := ctx.Err(); err != nil {
		return err
	}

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
	}
	if !proc.CanReleaseDependencies(err, web.ErrDrainTimeout) {
		resources.Stop()
		return err
	}
	return m.release(ctx, shutdownDeadline, resources, err)
}

func (m Managed) startupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if m.StartupTimeout > 0 {
		return context.WithTimeout(ctx, m.StartupTimeout)
	}
	return context.WithCancel(ctx)
}

func (m Managed) assemble(ctx context.Context, build BuildServer) (*web.Server, *proc.Resources, error) {
	startup, cancel := m.startupContext(ctx)
	defer cancel()

	var server *web.Server
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var buildErr error
		server, buildErr = build(startup, life)
		if buildErr == nil && server == nil {
			return configerr.ErrAssembly
		}
		return buildErr
	})
	if err == nil && !m.DeferAccessChecks {
		err = resources.CheckStartupAccess(startup)
	}
	return server, resources, proc.CheckStartup(startup, err)
}

func (m Managed) release(ctx context.Context, shutdownDeadline time.Time, resources *proc.Resources, primary error) error {
	clean, done := proc.CleanupContext(ctx, shutdownDeadline, web.CleanupTimeout)
	defer done()
	release := resources.Close(clean)
	if m.Cleanup != nil {
		release = m.Cleanup(clean, release)
	}
	return proc.ServerResult(primary, release, web.ErrServe)
}
