package jobs

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/worker"
)

type Assemble func(context.Context, *pgxpool.Pool, *proc.Scope) (*Registry, error)

type Registration func(registry *Registry, pool *pgxpool.Pool) error

func (register Registration) Assemble(ctx context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*Registry, error) {
	if register == nil || pool == nil {
		return nil, ErrRegistry
	}
	r := NewRegistry()
	if err := register(r, pool); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r, nil
}

func Prepared(prepare func(context.Context, *proc.Scope) (Assemble, error)) Assemble {
	if prepare == nil {
		return nil
	}
	return func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*Registry, error) {
		assemble, err := prepare(startup, life)
		if err != nil {
			return nil, err
		}
		if assemble == nil {
			return nil, ErrRegistry
		}
		return assemble(startup, pool, life)
	}
}

type Runner struct {
	Ready        func(context.Context) bool
	BeforeIntake worker.BeforeIntake
}

func Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	return (Runner{}).Run(ctx, pool, r)
}

func (runner Runner) Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	startup, cancel := worker.StartupContext(ctx)
	defer cancel()
	run, err := runner.prepare(startup, pool, r)
	if err != nil {
		return err
	}
	return run(ctx, cancel)
}

func (runner Runner) RunManaged(ctx context.Context, opts worker.Options, assemble Assemble) error {
	if assemble == nil {
		return ErrRegistry
	}
	return runner.runManaged(ctx, opts, func(context.Context, *proc.Scope) (Assemble, error) {
		return assemble, nil
	})
}

func (runner Runner) runManaged(ctx context.Context, opts worker.Options, prepare func(context.Context, *proc.Scope) (Assemble, error)) error {
	if check := opts.CheckAccess; check != nil {
		opts.CheckAccess = func(checkCtx context.Context, pool *pgxpool.Pool) error {
			return RequiredAccessError(check(checkCtx, pool))
		}
	}
	return worker.RunManaged(ctx, opts, func(startup context.Context, life *proc.Scope) (worker.Assemble, error) {
		assemble, err := prepare(startup, life)
		if err != nil {
			return nil, err
		}
		if assemble == nil {
			return nil, ErrRegistry
		}
		return runner.assembleWorker(assemble, opts.CheckAccess), nil
	})
}

func (runner Runner) RunWithPool(ctx context.Context, pool *pgxpool.Pool, assemble Assemble) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool == nil || assemble == nil {
		return ErrRegistry
	}
	return worker.RunWithPool(ctx, pool, runner.assembleWorker(assemble, nil))
}

func (runner Runner) assembleWorker(assemble Assemble, check func(context.Context, *pgxpool.Pool) error) worker.Assemble {
	return func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
		r, err := assemble(startup, pool, life)
		if err != nil {
			return nil, err
		}
		managed := runner
		managed.Ready = func(ctx context.Context) bool {
			if check != nil && check(ctx, pool) != nil {
				return false
			}
			return life.CheckAccess(ctx) == nil && (runner.Ready == nil || runner.Ready(ctx))
		}
		return managed.prepare(startup, pool, r)
	}
}

func (runner Runner) prepare(startup context.Context, pool *pgxpool.Pool, r *Registry) (worker.Launch, error) {
	if err := startup.Err(); err != nil {
		return nil, err
	}
	process, err := r.newProcess(startup, pool)
	if err != nil {
		return nil, err
	}
	if err := r.access(startup, pool); err != nil {
		return nil, err
	}
	if err := r.checkJobBindings(startup, pool); err != nil {
		return nil, err
	}
	return func(ctx context.Context, started func()) error {
		if err := startup.Err(); err != nil {
			return err
		}
		if r.Connect != nil {
			if err := proc.CheckStartup(startup, r.Connect(startup)); err != nil {
				return err
			}
		}
		signal := worker.NewReadiness(ctx)
		if runner.BeforeIntake != nil {
			if err := proc.CheckStartup(startup, runner.BeforeIntake(startup, signal.Ready)); err != nil {
				signal.Close()
				return err
			}
		}
		ready := func(probe context.Context) bool {
			return r.access(probe, pool) == nil &&
				(r.Ready == nil || r.Ready(probe)) &&
				(runner.Ready == nil || runner.Ready(probe))
		}
		return process.serve(ctx, startup, started, signal, ready)
	}, nil
}

type riverProcess struct {
	client     *river.Client[pgx.Tx]
	pool       *pgxpool.Pool
	totalDrain time.Duration
}

func (p riverProcess) serve(ctx, startup context.Context, started func(), signal *worker.Readiness, ready func(context.Context) bool) error {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	shutdown := func(pending <-chan error, cause error) error {
		readinessDrained := signal.Close()
		cancel()
		return proc.StartupResult(cause, p.drain(pending, readinessDrained))
	}
	startResult := make(chan error, 1)
	go func() {
		start := time.Now()
		err := p.client.Start(run)
		obs := postgres.Observer{Pool: p.pool, Message: "jobs_database"}
		startResult <- obs.Observe(startup, "river_start", start, err)
	}()
	select {
	case err := <-startResult:
		if err != nil {
			signal.Close()
			return startupError(startup, err)
		}
	case <-startup.Done():
		return shutdown(startResult, startup.Err())
	}
	if err := startup.Err(); err != nil {
		return shutdown(nil, err)
	}
	started()
	stopped := p.client.Stopped()
	signal.Start(func(probe context.Context) bool {
		return running(stopped) && ready(probe) && running(stopped)
	})
	select {
	case <-stopped:
	case <-ctx.Done():
	}
	return shutdown(nil, nil)
}

func (p riverProcess) drain(pendingStart <-chan error, readinessDrained <-chan struct{}) error {
	timeout := time.After(p.totalDrain)
	var startErr error
	if pendingStart != nil {
		select {
		case startErr = <-pendingStart:
		case <-timeout:
			return ErrDrainTimeout
		}
	}
	if startErr == nil {
		select {
		case <-p.client.Stopped():
		case <-timeout:
			return ErrDrainTimeout
		}
	}
	select {
	case <-readinessDrained:
		return nil
	case <-timeout:
		return ErrDrainTimeout
	}
}

func running(stopped <-chan struct{}) bool {
	select {
	case <-stopped:
		return false
	default:
		return true
	}
}
