package resenddelivery

import (
	"context"
	"encoding/json/v2"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/resendhook"
)

// Config combines Resend worker settings with the webhook recipient-witness
// source configuration.
type Config struct {
	resendworker.Config `yaml:",inline"`
	Source              resendhook.Source `yaml:"Source"`
}

// Command returns a managed jobs.Command that runs both tracked outbound Resend
// delivery and inbound webhook reconciliation workers.
func (l Local) Command(owner, configFile string) jobs.Command[Config] {
	return jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		Prepare: l.prepare,
	}
}

// Run runs the tracked Resend outbound and webhook workers directly against
// pool using c.
func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, c Config) error {
	return (jobs.Runner{}).RunWithPool(ctx, pool, jobs.Prepared(func(startup context.Context, life *proc.Scope) (jobs.Assemble, error) {
		return l.prepare(startup, c, life)
	}))
}

func (l Local) prepare(_ context.Context, c Config, life *proc.Scope) (jobs.Assemble, error) {
	register, err := l.PrepareRegistration(c, life)
	if err != nil {
		return nil, err
	}
	return register.Assemble, nil
}

// PrepareRegistration opens the recipient-witness source and Resend sender
// owned by life and returns a jobs.Registration that registers both outbound
// mail delivery and webhook ingest workers along with their privilege checks.
func (l Local) PrepareRegistration(c Config, life *proc.Scope) (jobs.Registration, error) {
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
	return func(r *jobs.Registry, pool *pgxpool.Pool) error {
		w := tracker.outgoing(pool, l, prepared.Sender)
		if err := w.Register(r, prepared.WorkerCount, l.checkAccess); err != nil {
			return err
		}
		jobs.RegisterWorker(r, prepared.WorkerCount, &subscriber{pool: pool, tracker: tracker})
		r.Require(func(check context.Context) error {
			return jobs.CheckAccessFor(check, pool, "webhook_ingest", "SELECT "+schema.WorkerAccessSQL)
		})
		return nil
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
	attempt, err := ingest.LoadForAttempt(ctx, s.pool, job)
	if err != nil {
		return err
	}
	notice := eventNotice(attempt.Receipt)
	return attempt.Run(func(tx pgx.Tx) (ingest.Decision, error) {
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
