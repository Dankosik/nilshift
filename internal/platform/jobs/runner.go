package jobs

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/worker"
)

const (
	softStopTimeout = time.Second
	drainTimeout    = 3 * time.Second
)

type Assemble func(context.Context, *pgxpool.Pool, *proc.Scope) (*Registry, error)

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
	if opts.CheckAccess != nil {
		check := opts.CheckAccess
		opts.CheckAccess = func(checkCtx context.Context, pool *pgxpool.Pool) error {
			err := check(checkCtx, pool)
			if err == nil {
				return nil
			}
			if checkCtx.Err() != nil {
				return checkCtx.Err()
			}
			return mapAccessError(err)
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
		return func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
			return runner.prepareRegistry(startup, pool, life, opts.CheckAccess, assemble)
		}, nil
	})
}

func (runner Runner) RunWithPool(ctx context.Context, pool *pgxpool.Pool, assemble Assemble) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool == nil || assemble == nil {
		return ErrRegistry
	}
	return worker.RunWithPool(ctx, pool, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
		return runner.prepareRegistry(startup, pool, life, nil, assemble)
	})
}

func (runner Runner) prepareRegistry(startup context.Context, pool *pgxpool.Pool, life *proc.Scope, check func(context.Context, *pgxpool.Pool) error, assemble Assemble) (worker.Launch, error) {
	r, err := assemble(startup, pool, life)
	if err != nil {
		return nil, err
	}
	managed := runner
	managed.Ready = func(ctx context.Context) bool {
		return (check == nil || check(ctx, pool) == nil) && life.CheckAccess(ctx) == nil && (runner.Ready == nil || runner.Ready(ctx))
	}
	return managed.prepare(startup, pool, r)
}

func (runner Runner) prepare(startup context.Context, pool *pgxpool.Pool, r *Registry) (worker.Launch, error) {
	if err := startup.Err(); err != nil {
		return nil, err
	}
	if r == nil || r.invalid || len(r.queues) == 0 || pool == nil {
		return nil, ErrRegistry
	}
	softStop, totalDrain := softStopTimeout, drainTimeout
	if r.softStop != 0 || r.totalDrain != 0 {
		if r.softStop <= 0 || r.totalDrain <= r.softStop {
			return nil, ErrRegistry
		}
		softStop, totalDrain = r.softStop, r.totalDrain
	}
	client, err := r.newClient(pool, softStop)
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
			if err := r.Connect(startup); err != nil || startup.Err() != nil {
				return cmp.Or(startup.Err(), err)
			}
		}
		signal := worker.NewReadiness(ctx)
		if runner.BeforeIntake != nil {
			if err := runner.BeforeIntake(startup, signal.Ready); err != nil || startup.Err() != nil {
				signal.Close()
				return cmp.Or(startup.Err(), err)
			}
		}
		process := riverProcess{
			client: client, pool: pool, totalDrain: totalDrain, signal: signal,
			ready: func(probe context.Context) bool {
				return r.access(probe, pool) == nil && (r.Ready == nil || r.Ready(probe)) &&
					(runner.Ready == nil || runner.Ready(probe))
			},
		}
		return process.serve(ctx, startup, started)
	}, nil
}

type riverProcess struct {
	client     *river.Client[pgx.Tx]
	pool       *pgxpool.Pool
	totalDrain time.Duration
	signal     *worker.Readiness
	ready      func(context.Context) bool
}

func (p riverProcess) serve(ctx, startup context.Context, notify func()) error {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	shutdown := func(pending <-chan error, cause error) error {
		readinessDrained := p.signal.Close()
		cancel()
		return p.drain(pending, readinessDrained, cause)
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
			p.signal.Close()
			return startupError(startup, err)
		}
	case <-startup.Done():
		return shutdown(startResult, startup.Err())
	}
	if err := startup.Err(); err != nil {
		return shutdown(nil, err)
	}
	notify()
	stopped := p.client.Stopped()
	p.signal.Start(func(probe context.Context) bool {
		return running(stopped) && p.ready(probe) && running(stopped)
	})
	select {
	case <-stopped:
	case <-ctx.Done():
	}
	return shutdown(nil, nil)
}

func (p riverProcess) drain(pendingStart <-chan error, readinessDrained <-chan struct{}, startupErr error) error {
	drainFailure := proc.StartupResult(startupErr, ErrDrainTimeout)
	timer := time.NewTimer(p.totalDrain)
	defer timer.Stop()
	if pendingStart != nil {
		select {
		case err := <-pendingStart:
			if err != nil {
				return startupErr
			}
		case <-timer.C:
			return drainFailure
		}
	}
	select {
	case <-p.client.Stopped():
	case <-timer.C:
		return drainFailure
	}
	select {
	case <-readinessDrained:
		return startupErr
	case <-timer.C:
		return drainFailure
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
