package resenddelivery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/webhook/ingest"
)

func Redrive(ctx context.Context, pool *pgxpool.Pool, tracker Tracker, review ingest.Review) (string, error) {
	if tracker.Recipients == nil || tracker.Retrieve == nil {
		return "", ingest.ErrReview
	}
	return ingest.Redrive(ctx, pool, tracker.Recipients.SourceID(), review, func(r ingest.Receipt) (ingest.AssessTx, error) {
		o, err := prepareEvent(ctx, pool, tracker, r, VerifyMissingBinding)
		if err != nil && !errors.Is(err, ErrProjection) {
			return nil, err
		}
		return func(ctx context.Context, tx pgx.Tx) (ingest.Assessment, error) {
			d, err := o.AssessAndRecordHoldsTx(ctx, tx)
			if err != nil {
				return ingest.Assessment{}, err
			}
			return redriveAssessment(d)
		}, nil
	})
}

func redriveAssessment(d Decision) (ingest.Assessment, error) {
	var effect ingest.Effect
	switch d.Outcome {
	case Ready:
		effect = ingest.Absent
	case AlreadyApplied:
		effect = ingest.Matched
	case Waiting:
		effect = ingest.Insufficient
	case Blocked:
		effect = blockedRedriveEffect(d.Reason)
	default:
		return ingest.Assessment{}, ingest.ErrReview
	}
	return ingest.Assessment{Effect: effect, Reference: d.DeliveryID}, nil
}
