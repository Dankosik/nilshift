package pgpeer

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

var ErrTrust = errors.New("trust_unavailable")

type Config struct {
	Postgres postgres.Config `yaml:"Postgres"`
	RPC      peerapi.Config  `yaml:"RPC"`
}

type (
	Check         func(context.Context, *pgxpool.Pool) error
	Register      func(*grpc.Server, *pgxpool.Pool)
	Prepare       func(context.Context, *proc.Scope) (PreparedDelegation, error)
	serverBuilder func(context.Context, *proc.Scope, func(*grpc.Server), peer.ServerOption, peer.ServerOption) (*peer.Server, error)
)

type PreparedDelegation struct {
	Interceptor  grpc.UnaryServerInterceptor
	AllowedPeers []string
}

type Options struct {
	Name      string
	Open      func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	Methods   []string
	Preflight Check
}

func Run(ctx context.Context, c Config, opts Options, check Check, register Register) error {
	return run(ctx, c, opts, check, register, func(_ context.Context, _ *proc.Scope, mount func(*grpc.Server), ready, drain peer.ServerOption) (*peer.Server, error) {
		return peerapi.Service(c.RPC, opts.Methods, mount, ready, drain)
	})
}

func RunDelegated(ctx context.Context, c Config, opts Options, check Check, register Register, prepare Prepare) error {
	if prepare == nil || len(opts.Methods) != 0 {
		return configerr.ErrAssembly
	}
	return run(ctx, c, opts, check, register, func(ctx context.Context, life *proc.Scope, mount func(*grpc.Server), ready, drain peer.ServerOption) (*peer.Server, error) {
		policy, err := prepare(ctx, life)
		if err != nil {
			return nil, err
		}
		return peer.NewTLSServer(c.RPC.Server, c.RPC.TLS, policy.AllowedPeers, mount, peer.WithUnaryInterceptors(policy.Interceptor), ready, drain)
	})
}

func run(ctx context.Context, c Config, opts Options, check Check, register Register, build serverBuilder) error {
	if opts.Open == nil || check == nil || register == nil {
		return configerr.ErrAssembly
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var (
		pool      *pgxpool.Pool
		resources *proc.Resources
		server    *peer.Server
		deadline  time.Time
		err       error
	)
	mount := func(g *grpc.Server) { register(g, pool) }
	ready := peer.WithReadiness(func(ctx context.Context) bool {
		return resources.CheckAccess(ctx) == nil && check(ctx, pool) == nil
	})
	drain := peer.WithDrain(func(end time.Time) {
		deadline = end
		resources.Stop()
	})
	resources, err = proc.Assemble(func(life *proc.Scope) error {
		if err := startup.Err(); err != nil {
			return err
		}
		var err error
		server, err = build(startup, life, mount, ready, drain)
		if err != nil {
			return err
		}
		pool, err = opts.Open(startup, opts.Name, c.Postgres)
		if err != nil {
			return err
		}
		if pool == nil {
			return configerr.ErrAssembly
		}
		if opts.Preflight != nil {
			if err := opts.Preflight(startup, pool); err != nil {
				return err
			}
		}
		return check(startup, pool)
	})
	if err == nil {
		err = resources.CheckAccess(startup)
	}
	cancel()
	if err == nil {
		err = server.Serve(ctx)
		if errors.Is(err, peer.ErrDrainTimeout) {
			return err
		}
	}
	release := cleanup(ctx, deadline, resources, pool)
	if release != nil && err != nil && !errors.Is(err, peer.ErrServe) {
		return &proc.StartupError{Primary: err, Cleanup: release}
	}
	return errors.Join(err, release)
}

func cleanup(ctx context.Context, deadline time.Time, resources *proc.Resources, pool *pgxpool.Pool) error {
	cleanup, done := proc.CleanupContext(ctx, deadline, time.Second)
	defer done()
	release := resources.Close(cleanup)
	if pool != nil && proc.CanReleaseDependencies(release) {
		end, _ := cleanup.Deadline()
		if time.Until(end) <= 0 || postgres.ClosePool(cleanup, pool) != nil {
			slog.ErrorContext(ctx, "RPC shutdown", "phase", "postgres_close_timeout", "acquired", pool.Stat().AcquiredConns())
			release = errors.Join(release, proc.ErrCleanupTimeout)
		}
	}
	return release
}
