package pgpeer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

var ErrTrust = errors.New("trust_unavailable")

type Config struct {
	Postgres postgres.Config `yaml:"Postgres"`
	RPC      peerapi.Config  `yaml:"RPC"`
}

type (
	Check    func(context.Context, *pgxpool.Pool) error
	Register func(*grpc.Server, *pgxpool.Pool)
	Prepare  func(context.Context, *proc.Scope) (grpc.UnaryServerInterceptor, error)
)

type Options struct {
	Name      string
	Open      func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	Methods   []string
	Preflight Check
}

func Main(file string, opts Options, check Check, register Register) {
	MainConfig(file, opts.Name, func(ctx context.Context, c Config) error {
		return Run(ctx, c, opts, check, register)
	})
}

func MainConfig[C any](file, name string, run func(context.Context, C) error) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	path, err := service.ParseConfigFlag(name, file, os.Args[1:])
	if err == nil {
		var c C
		c, err = service.Load[C](path)
		if err == nil {
			err = run(ctx, c)
		}
	}
	stop()
	if err != nil {
		phase := "startup"
		secondary := ""
		if failure, ok := errors.AsType[*proc.StartupError](err); ok {
			secondary = " cleanup=" + Reason(failure.Cleanup)
		} else if errors.Is(err, peer.ErrDrainTimeout) || errors.Is(err, proc.ErrCleanup) || errors.Is(err, proc.ErrDrain) || errors.Is(err, proc.ErrCleanupTimeout) {
			phase = "shutdown"
		} else if errors.Is(err, peer.ErrServe) {
			phase = "serve"
		}
		fmt.Fprintf(os.Stderr, "%s phase=%s outcome=failed cause=%s%s\n", name, phase, Reason(err), secondary)
		os.Exit(1)
	}
}

func Run(ctx context.Context, c Config, opts Options, check Check, register Register) error {
	return run(ctx, c, opts, check, register, nil)
}

func RunDelegated(ctx context.Context, c Config, opts Options, check Check, register Register, prepare Prepare) error {
	if prepare == nil || len(opts.Methods) != 0 {
		return configerr.ErrAssembly
	}
	return run(ctx, c, opts, check, register, prepare)
}

func run(ctx context.Context, c Config, opts Options, check Check, register Register, prepare Prepare) error {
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
		server, err = opts.server(startup, c.RPC, life, mount, prepare, ready, drain)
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

func (opts Options) server(ctx context.Context, c peerapi.Config, life *proc.Scope, mount func(*grpc.Server), prepare Prepare, ready, drain peer.ServerOption) (*peer.Server, error) {
	if prepare == nil {
		return peerapi.Service(c, opts.Methods, mount, ready, drain)
	}
	guard, err := prepare(ctx, life)
	if err != nil {
		return nil, err
	}
	return peer.NewTLSServer(c.Server, c.TLS, c.AllowedPeers, mount, peer.WithUnaryInterceptors(guard), ready, drain)
}

func cleanup(ctx context.Context, deadline time.Time, resources *proc.Resources, pool *pgxpool.Pool) error {
	end := time.Now().Add(time.Second)
	if !deadline.IsZero() && deadline.Before(end) {
		end = deadline
	}
	cleanup, done := context.WithDeadline(context.WithoutCancel(ctx), end)
	defer done()
	release := resources.Close(cleanup)
	if pool != nil && !errors.Is(release, proc.ErrDrain) && !errors.Is(release, proc.ErrCleanupTimeout) {
		if time.Until(end) <= 0 || postgres.ClosePool(cleanup, pool) != nil {
			slog.ErrorContext(ctx, "RPC shutdown", "phase", "postgres_close_timeout", "acquired", pool.Stat().AcquiredConns())
			release = errors.Join(release, proc.ErrCleanupTimeout)
		}
	}
	return release
}

func Reason(err error) string {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		err = failure.Primary
	}
	for _, e := range []error{peer.ErrDrainTimeout, proc.ErrDrain, proc.ErrCleanupTimeout, proc.ErrCleanup, peer.ErrServe, peer.ErrListen, proc.ErrAssembly, postgres.ErrTarget, ErrTrust} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	}
	switch kind, _ := postgres.Classify(context.Background(), err); kind {
	case postgres.Timeout:
		return "postgres_timeout"
	case postgres.Unavailable:
		return "postgres_unavailable"
	default:
		return "unexpected_error"
	}
}
