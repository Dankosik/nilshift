package resenddelivery

import (
	"context"
	"encoding/json/v2"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/resendhook"
)

type Config struct {
	resendworker.Config `yaml:",inline"`
	Source              resendhook.Source `yaml:"Source"`
}

func (l Local) Main(owner, configFile string) {
	jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		Postgres:  func(c *Config) postgres.Config { return c.Postgres },
		Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
		Prepare:   l.prepare,
	}.Main()
}

func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, c Config) error {
	return (jobs.Runner{}).RunWithPool(ctx, pool, jobs.Prepared(func(startup context.Context, life *proc.Scope) (jobs.Assemble, error) {
		return l.prepare(startup, c, life)
	}))
}

func (l Local) prepare(_ context.Context, c Config, life *proc.Scope) (jobs.Assemble, error) {
	if l.CheckAccess == nil || l.PrepareTx == nil {
		return nil, jobs.ErrRegistry
	}
	recipients, err := c.Source.Open()
	if err != nil {
		return nil, resendhook.SourceConfigError(err, jobs.ErrConfig)
	}
	prepared, err := c.Prepare(life)
	if err != nil {
		return nil, err
	}
	tracker := Tracker{Recipients: recipients, OnDeliveredTx: l.OnDeliveredTx}
	return func(ctx context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
		w := tracker.outgoing(pool, l, prepared.Sender)
		r, err := mailworker.Assemble(ctx, w, prepared.WorkerCount, l.checkAccess, nil)
		if err != nil {
			return nil, err
		}
		jobs.Register(r, ingest.Queue, prepared.WorkerCount, &subscriber{pool: pool, tracker: tracker})
		r.Require(func(check context.Context) error {
			return jobs.CheckAccessFor(check, pool, "webhook_ingest", "SELECT "+schema.WorkerAccessSQL)
		})
		return r, nil
	}, nil
}

type subscriber struct {
	river.WorkerDefaults[ingest.Args]
	pool    *pgxpool.Pool
	tracker Tracker
}

func eventNotice(receipt ingest.Receipt) resendhook.Notice {
	var n resendhook.Notice
	if receipt.Version != resendhook.ProjectionVersion || json.Unmarshal(receipt.Projection, &n.Delivery) != nil {
		return n
	}
	n.SourceID, n.EventID, n.Type = receipt.SourceID, receipt.EventID, receipt.Type
	return n
}

func (s *subscriber) Work(ctx context.Context, job *river.Job[ingest.Args]) error {
	receipt, err := ingest.LoadForAttempt(ctx, s.pool, job)
	if err != nil {
		return err
	}
	notice := eventNotice(receipt)
	return ingest.RunAttempt(ctx, s.pool, job, func(tx pgx.Tx) (ingest.Decision, error) {
		d, err := s.tracker.ApplyTx(ctx, tx, notice)
		if err != nil {
			return ingest.Decision{}, err
		}
		if d.Outcome == Blocked {
			return ingest.Blocked(d.Reason, d.DeliveryID), nil
		}
		return ingest.Completed(string(d.Outcome), d.DeliveryID), nil
	})
}
