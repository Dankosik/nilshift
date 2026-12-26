package worker

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/invitations/jobs/delivery"
	"example.com/backend/examples/invitations/jobs/resendhook"
	"example.com/backend/examples/invitations/jobs/webhooks/source"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

type Config struct {
	resendworker.Config `yaml:",inline"`
	Source              source.Config `yaml:"Source"`
}

func Run(ctx context.Context, pool *pgxpool.Pool, c Config) error {
	recipients, err := c.Source.Open()
	if err != nil {
		return jobs.ErrConfig
	}
	client, err := resend.New(c.Mail)
	if err != nil {
		return fmt.Errorf("%w: %w", jobs.ErrConfig, err)
	}
	defer client.CloseIdleConnections()
	tracker := delivery.Tracker{Recipients: recipients, Client: client}
	local := tracker.Outgoing()
	local.Register = func(ctx context.Context, r *jobs.Registry, count int) error {
		if err := jobs.CheckAccess(ctx, pool, "SELECT "+schema.WorkerAccessSQL); err != nil {
			return err
		}
		jobs.Register(r, ingest.Queue, count, &subscriber{pool: pool, tracker: tracker})
		return nil
	}
	return local.Run(ctx, pool, client, c.MaxWorkers, client.Timeout())
}

type subscriber struct {
	river.WorkerDefaults[ingest.Args]
	pool    *pgxpool.Pool
	tracker delivery.Tracker
}

var (
	ErrProjection = errors.New("unsupported_delivery_projection")
	errWaiting    = errors.New("delivery_evidence_pending")
)

func Prepare(ctx context.Context, pool *pgxpool.Pool, tracker delivery.Tracker, receipt ingest.Receipt, mode delivery.BindingMode) (delivery.Observation, error) {
	var notice resendhook.Delivery
	if receipt.Type != resendhook.Delivered || receipt.Version != resendhook.ProjectionVersion ||
		json.Unmarshal(receipt.Projection, &notice) != nil {
		return delivery.Observation{}, ErrProjection
	}
	return tracker.Prepare(ctx, pool, receipt.SourceID, notice, mode)
}

func (s *subscriber) Work(ctx context.Context, job *river.Job[ingest.Args]) error {
	receipt, err := ingest.Load(ctx, s.pool, job)
	if err != nil {
		return err
	}
	mode := delivery.AwaitBinding
	if job.Attempt > 1 {
		mode = delivery.VerifyMissingBinding
	}
	observation, prepErr := Prepare(ctx, s.pool, s.tracker, receipt, mode)
	if prepErr != nil && !errors.Is(prepErr, ErrProjection) {
		return prepErr
	}
	var retry error
	err = postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		err := ingest.CompleteTx(ctx, tx, job, func() (ingest.Decision, error) {
			if errors.Is(prepErr, ErrProjection) {
				return ingest.Decision{BlockedReason: ErrProjection.Error()}, nil
			}
			d, err := observation.Apply(ctx, tx)
			if err != nil {
				return ingest.Decision{}, err
			}
			switch d.Outcome {
			case delivery.Applied, delivery.AlreadyApplied:
				return ingest.Decision{Outcome: string(d.Outcome), Reference: d.DeliveryID}, nil
			case delivery.Waiting:
				if job.Attempt < job.MaxAttempts {
					return ingest.Decision{}, errWaiting
				}
			case delivery.Blocked:
			default:
				return ingest.Decision{}, errors.New("invalid_delivery_decision")
			}
			return ingest.Decision{BlockedReason: d.Reason, Reference: d.DeliveryID}, nil
		})
		if errors.Is(err, errWaiting) {
			retry = errWaiting
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	return retry
}
