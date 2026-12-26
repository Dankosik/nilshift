package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

const startupTimeout = worker.StartupTimeout

type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	JetStream broker.Config     `yaml:"JetStream"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

type Runner struct {
	Owner       string
	ServiceName string
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Authorize   func(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error
	Register    func(*Worker) *jobs.Registry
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
		client, err := broker.Open(runCtx, cfg.JetStream)
		if err != nil {
			if ctxErr := runCtx.Err(); ctxErr != nil {
				return ctxErr
			}
			return err
		}
		defer func() {
			if !errors.Is(runErr, jobs.ErrDrainTimeout) {
				runErr = client.DrainAfterRun(runCtx, runErr)
			}
		}()
		if err := runCtx.Err(); err != nil {
			return err
		}
		return r.runJobs(runCtx, pool, client.Publish)
	})
	if errors.Is(err, worker.ErrStartup) {
		return jobs.ErrStartup
	}
	return err
}

func (r Runner) RunWithPublisher(
	ctx context.Context,
	pool *pgxpool.Pool,
	publish func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error),
) error {
	if r.Register == nil || pool == nil || publish == nil {
		return jobs.ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	err := r.checkStartupAccess(ctx, startup, pool)
	cancel()
	if err != nil {
		return err
	}
	return r.runJobs(ctx, pool, publish)
}

func (r Runner) runJobs(
	ctx context.Context,
	pool *pgxpool.Pool,
	publish func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error),
) error {
	w := &Worker{Publish: publish}
	if r.Authorize != nil {
		w.Authorize = func(workCtx context.Context, jobID int64, pub outbox.PublishEventV1) error {
			return r.Authorize(workCtx, pool, jobID, pub)
		}
	}
	return jobs.Run(ctx, pool, r.Register(w))
}

func (r Runner) execute(ctx context.Context, args []string, stderr io.Writer, defaultConfig string) int {
	if err := r.validateProcess(); err != nil {
		return r.report(stderr, err)
	}
	file, err := local.ParseConfigFlag(r.ServiceName, defaultConfig, args)
	if err != nil {
		return r.report(stderr, jobs.ErrConfig)
	}
	if err := ctx.Err(); err != nil {
		return r.report(stderr, err)
	}
	var cfg Config
	if local.Load(file, &cfg) != nil {
		return r.report(stderr, jobs.ErrConfig)
	}
	return r.report(stderr, r.runProcess(ctx, cfg))
}

func (r Runner) report(stderr io.Writer, err error) int {
	return worker.ReportFailure(stderr, r.commandLabel(), err, reason)
}

func (r Runner) validateProcess() error {
	if r.Owner == "" || strings.TrimSpace(r.Owner) != r.Owner ||
		!telemetry.ValidServiceName(r.ServiceName) || r.Register == nil {
		return jobs.ErrRegistry
	}
	return nil
}

func (r Runner) commandLabel() string {
	if !telemetry.ValidServiceName(r.ServiceName) {
		return "relay"
	}
	return strings.ReplaceAll(r.ServiceName, "-", " ")
}

func (r Runner) checkStartupAccess(parent, startup context.Context, pool *pgxpool.Pool) error {
	if r.CheckAccess != nil {
		if err := r.CheckAccess(startup, pool); err != nil {
			return classifyAccessError(parent, startup, err)
		}
		if err := parent.Err(); err != nil {
			return err
		}
	}
	if err := jobs.CheckWorkerAccess(startup, pool); err != nil {
		return classifyAccessError(parent, startup, err)
	}
	return parent.Err()
}

func classifyAccessError(parent, startup context.Context, err error) error {
	if parentErr := parent.Err(); parentErr != nil {
		return parentErr
	}
	if errors.Is(err, jobs.ErrAccess) {
		return err
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.InsufficientPrivilege {
		return fmt.Errorf("%w: %w", jobs.ErrAccess, err)
	}
	if errors.Is(err, outbox.ErrInvalid) {
		return jobs.ErrRegistry
	}
	if startup.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return jobs.ErrStartup
	}
	return fmt.Errorf("%w: %w", jobs.ErrStartup, err)
}

func reason(err error) string {
	if reason, ok := jobs.KnownStartupReason(err); ok {
		return reason
	}
	switch {
	case errors.Is(err, broker.ErrConfig):
		return jobs.ErrConfig.Error()
	case errors.Is(err, broker.ErrUnavailable):
		return broker.ErrUnavailable.Error()
	case errors.Is(err, broker.ErrDrain):
		return broker.ErrDrain.Error()
	default:
		return jobs.ErrStartup.Error()
	}
}
