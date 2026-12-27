package relay

import (
	"context"
	"errors"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	JetStream jetstream.Config  `yaml:"JetStream"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

type Runner struct {
	Owner        string
	ServiceName  string
	CheckAccess  func(context.Context, *pgxpool.Pool) error
	BeforeIntake worker.BeforeIntake
	Authorize    func(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub outbox.PublishEventV1) error
	Register     func(*Worker) *jobs.Registry
}

func SingleQueue(maxWorkers int) func(*Worker) *jobs.Registry {
	if maxWorkers <= 0 {
		return nil
	}
	return func(w *Worker) *jobs.Registry {
		r := jobs.NewRegistry()
		jobs.Register(r, outbox.Queue, maxWorkers, w)
		return r
	}
}

func (r Runner) Main(defaultConfig string) {
	worker.Main(func(ctx context.Context, args []string, stderr io.Writer) int {
		return r.execute(ctx, args, stderr, defaultConfig)
	})
}

func (r Runner) Run(ctx context.Context, cfg Config) error {
	if err := r.validateProcess(); err != nil {
		return err
	}
	return r.runProcess(ctx, cfg)
}

func (r Runner) runProcess(ctx context.Context, cfg Config) error {
	err := worker.Run(ctx, worker.Options{
		Owner:       r.Owner,
		ServiceName: r.ServiceName,
		Postgres:    cfg.Postgres,
		Telemetry:   cfg.Telemetry,
		CheckAccess: func(startup context.Context, pool *pgxpool.Pool) error {
			return r.checkStartupAccess(ctx, startup, pool)
		},
	}, func(runCtx context.Context, pool *pgxpool.Pool) (runErr error) {
		var client *jetstream.Client
		defer func() {
			if client != nil && !errors.Is(runErr, jobs.ErrDrainTimeout) {
				runErr = client.DrainAfterRun(runCtx, runErr)
			}
		}()
		beforeIntake := func(startup context.Context, ready func(context.Context) bool) error {
			var err error
			client, err = jetstream.Open(startup, cfg.JetStream)
			if err != nil || r.BeforeIntake == nil {
				return err
			}
			return r.BeforeIntake(startup, ready)
		}
		publish := func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
			return client.Publish(ctx, stream, msg)
		}
		return r.runJobs(runCtx, pool, publish, jobs.Runner{
			BeforeIntake: beforeIntake,
			Ready:        func(context.Context) bool { return client.Conn.IsConnected() },
		})
	})
	if errors.Is(err, worker.ErrStartup) {
		return jobs.ErrStartup
	}
	return err
}

func (r Runner) RunWithPublisher(
	ctx context.Context,
	pool *pgxpool.Pool,
	publish func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error),
) error {
	if r.Register == nil || pool == nil || publish == nil {
		return jobs.ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	runCtx := worker.WithStartupBudget(ctx, worker.StartupTimeout)
	startup, cancel := worker.StartupContext(runCtx)
	err := r.checkStartupAccess(runCtx, startup, pool)
	cancel()
	if err != nil {
		return err
	}
	return r.runJobs(runCtx, pool, publish, jobs.Runner{BeforeIntake: r.BeforeIntake})
}

func (r Runner) runJobs(
	ctx context.Context,
	pool *pgxpool.Pool,
	publish func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error),
	runner jobs.Runner,
) error {
	w := &Worker{Publish: publish}
	if r.Authorize != nil {
		w.Authorize = func(workCtx context.Context, jobID int64, pub outbox.PublishEventV1) error {
			return r.Authorize(workCtx, pool, jobID, pub)
		}
	}
	if r.CheckAccess != nil {
		connected := runner.Ready
		runner.Ready = func(probe context.Context) bool {
			return r.CheckAccess(probe, pool) == nil && (connected == nil || connected(probe))
		}
	}
	return runner.Run(ctx, pool, r.Register(w))
}

func (r Runner) execute(ctx context.Context, args []string, stderr io.Writer, defaultConfig string) int {
	if err := r.validateProcess(); err != nil {
		return r.report(stderr, err)
	}
	cfg, err := worker.LoadConfig[Config](ctx, r.ServiceName, defaultConfig, args)
	if err != nil {
		return r.report(stderr, err)
	}
	return r.report(stderr, r.runProcess(ctx, cfg))
}

func (r Runner) report(stderr io.Writer, err error) int {
	return worker.ReportFailure(stderr, worker.CommandLabel(r.ServiceName, "relay"), err, reason)
}

func (r Runner) validateProcess() error {
	if !worker.ValidIdentity(r.Owner, r.ServiceName) || r.Register == nil {
		return jobs.ErrRegistry
	}
	return nil
}

func (r Runner) checkStartupAccess(parent, startup context.Context, pool *pgxpool.Pool) error {
	if r.CheckAccess != nil {
		if err := r.CheckAccess(startup, pool); err != nil {
			return classifyAccessError(parent, startup, err)
		}
	}
	if err := startup.Err(); err != nil {
		return classifyAccessError(parent, startup, err)
	}
	return parent.Err()
}

type accessError struct{ category, cause error }

func (e accessError) Error() string   { return e.category.Error() }
func (e accessError) Unwrap() []error { return []error{e.category, e.cause} }

func classifyAccessError(parent, startup context.Context, err error) error {
	if parentErr := parent.Err(); parentErr != nil {
		return parentErr
	}
	if errors.Is(err, jobs.ErrAccess) || errors.Is(err, jobs.ErrStartup) {
		return err
	}
	if postgres.IsInsufficientPrivilege(err) {
		return accessError{jobs.ErrAccess, err}
	}
	if errors.Is(err, outbox.ErrInvalid) {
		return jobs.ErrRegistry
	}
	if startup.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return jobs.ErrStartup
	}
	return accessError{jobs.ErrStartup, err}
}

func reason(err error) string {
	if reason, ok := jobs.KnownStartupReason(err); ok {
		return reason
	}
	switch {
	case errors.Is(err, jetstream.ErrUnavailable):
		return jetstream.ErrUnavailable.Error()
	case errors.Is(err, jetstream.ErrDrain):
		return jetstream.ErrDrain.Error()
	default:
		return jobs.ErrStartup.Error()
	}
}
