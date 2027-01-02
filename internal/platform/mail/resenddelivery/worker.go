package resenddelivery

import (
	"context"
	"encoding/json/v2"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailworker"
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
	return mailworker.LocalCommand(owner, configFile, l.source(), l.PrepareRegistration)
}

// Run runs the tracked Resend outbound and webhook workers directly against
// pool using c.
func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, c Config) error {
	return mailworker.RunLocalWithConfig(ctx, pool, l.source(), func(life *proc.Scope) (jobs.Registration, error) {
		return l.PrepareRegistration(c, life)
	})
}

// PrepareRegistration opens the recipient-witness source and Resend sender
// owned by life and returns a jobs.Registration that registers both outbound
// mail delivery and webhook ingest workers along with their privilege checks.
func (l Local) PrepareRegistration(c Config, life *proc.Scope) (jobs.Registration, error) {
	return mailworker.PrepareLocalRegistration(l.source(), func() (mailworker.LocalWorker, error) {
		recipients, err := c.Source.Open()
		if err != nil {
			return mailworker.LocalWorker{}, resendhook.SourceConfigError(err, jobs.ErrConfig)
		}
		prepared, err := c.Prepare(life)
		if err != nil {
			return mailworker.LocalWorker{}, err
		}
		tracker := Tracker{Recipients: recipients, OnDeliveredTx: l.OnDeliveredTx}
		return mailworker.LocalWorker{
			Sender:       prepared.Sender,
			MaxWorkers:   prepared.WorkerCount,
			SendTimeout:  prepared.Sender.Timeout(),
			PrepareTx:    tracker.prepareTx(l.PrepareTx, prepared.Sender),
			RecordSentTx: tracker.recordResponseTx,
			Register: func(r *jobs.Registry, pool *pgxpool.Pool) error {
				r.Require(func(check context.Context) error {
					return checkDeliveryAccess(check, pool)
				})
				jobs.RegisterWorker(r, prepared.WorkerCount, &subscriber{pool: pool, tracker: tracker})
				r.Require(func(check context.Context) error {
					return jobs.CheckAccessFor(check, pool, "webhook_ingest", "SELECT "+schema.WorkerAccessSQL)
				})
				return nil
			},
		}, nil
	})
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
