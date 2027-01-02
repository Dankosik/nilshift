package resenddelivery

import (
	"context"
	"encoding/json/v2"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resenddelivery/internal/privileges"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/worker"
)

// Config combines Resend worker settings with the webhook recipient-witness
// source configuration.
type Config struct {
	resendworker.Config `yaml:",inline"`
	Source              resendhook.Source `yaml:"Source"`
}

// Local binds product privilege checks, local transactional preparation, and
// optional post-delivery hooks to a tracked Resend worker and webhook consumer.
type Local struct {
	CheckAccess   func(context.Context, *pgxpool.Pool) error
	PrepareTx     func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
	OnDeliveredTx func(context.Context, pgx.Tx, Delivered) error
	BeforeIntake  worker.BeforeIntake
}

// Command returns a managed jobs.Command that runs both tracked outbound Resend
// delivery and inbound webhook reconciliation workers.
func (l Local) Command(owner, configFile string) jobs.Command[Config] {
	return mailworker.LocalCommand(owner, configFile, l.source(), l.PrepareRegistration)
}

// Run runs the tracked Resend outbound and webhook workers directly against
// pool using cfg.
func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	return mailworker.RunLocalWithConfig(ctx, pool, l.source(), func(life *proc.Scope) (jobs.Registration, error) {
		return l.PrepareRegistration(cfg, life)
	})
}

// PrepareRegistration opens the recipient-witness source and Resend sender
// owned by life and returns a jobs.Registration that registers both outbound
// mail delivery and webhook ingest workers along with their privilege checks.
// Unlike resendworker, each delivery's resend.IdempotencyWindow begins at first
// send authorization (app.resend_attempts.authorized_at) rather than enqueue.
func (l Local) PrepareRegistration(cfg Config, life *proc.Scope) (jobs.Registration, error) {
	return mailworker.PrepareLocalRegistration(l.source(), func() (mailworker.LocalWorker, error) {
		recipients, err := cfg.Source.Open()
		if err != nil {
			return mailworker.LocalWorker{}, resendhook.SourceConfigError(err, jobs.ErrConfig)
		}
		prepared, err := cfg.Prepare(life)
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
			Register:     registerDeliveryWorkers(tracker, prepared.WorkerCount),
		}, nil
	})
}

func (l Local) source() mailworker.LocalSource {
	return mailworker.LocalSource{
		CheckAccess:  l.CheckAccess,
		PrepareTx:    l.PrepareTx,
		BeforeIntake: l.BeforeIntake,
	}
}

func registerDeliveryWorkers(tracker Tracker, workerCount int) func(*jobs.Registry, *pgxpool.Pool) error {
	return func(r *jobs.Registry, pool *pgxpool.Pool) error {
		r.Require(func(check context.Context) error {
			return checkDeliveryAccess(check, pool)
		})
		jobs.RegisterWorker(r, workerCount, &subscriber{pool: pool, tracker: tracker})
		r.Require(func(check context.Context) error {
			return jobs.CheckAccessFor(check, pool, "webhook_ingest", "SELECT "+schema.WorkerAccessSQL)
		})
		return nil
	}
}

func checkDeliveryAccess(ctx context.Context, pool *pgxpool.Pool) error {
	for _, table := range privileges.WorkerTables() {
		if err := table.CheckAccess(ctx, pool); err != nil {
			return jobs.RequiredAccessError(err)
		}
	}
	return nil
}

type subscriber struct {
	river.WorkerDefaults[ingest.Args]
	pool    *pgxpool.Pool
	tracker Tracker
}

func eventNotice(receipt ingest.Receipt) resendhook.Notice {
	if receipt.Version != resendhook.ProjectionVersion {
		return resendhook.Notice{}
	}
	var delivery resendhook.Delivery
	if json.Unmarshal(receipt.Projection, &delivery) != nil {
		return resendhook.Notice{}
	}
	return resendhook.Notice{
		SourceID: receipt.SourceID,
		EventID:  receipt.EventID,
		Type:     receipt.Type,
		Delivery: delivery,
	}
}

func (s *subscriber) Work(ctx context.Context, job *river.Job[ingest.Args]) error {
	attempt, err := ingest.LoadForAttempt(ctx, s.pool, job)
	if err != nil {
		return err
	}
	notice := eventNotice(attempt.Receipt)
	return attempt.Run(func(tx pgx.Tx) (ingest.Decision, error) {
		decision, err := s.tracker.ApplyTx(ctx, tx, notice)
		if err != nil {
			return ingest.Decision{}, err
		}
		if decision.Outcome == Blocked {
			return ingest.Blocked(decision.Reason, decision.DeliveryID), nil
		}
		return ingest.Completed(string(decision.Outcome), decision.DeliveryID), nil
	})
}
