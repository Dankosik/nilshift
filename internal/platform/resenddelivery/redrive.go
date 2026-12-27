package resenddelivery

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/webhook/ingest"
)

func Redrive(ctx context.Context, pool *pgxpool.Pool, tracker Tracker, review ingest.Review) (string, error) {
	if tracker.Recipients == nil {
		return "", ingest.ErrReview
	}
	return ingest.Redrive(ctx, pool, tracker.Recipients.SourceID(), review, func(r ingest.Receipt) (ingest.AssessTx, error) {
		notice := eventNotice(r)
		return func(ctx context.Context, tx pgx.Tx) (ingest.Assessment, error) {
			d, err := tracker.assess(ctx, tx, notice)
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
	case Blocked:
		effect = blockedRedriveEffect(d.Reason)
	default:
		return ingest.Assessment{}, ingest.ErrReview
	}
	return ingest.Assessment{Effect: effect, Reference: d.DeliveryID}, nil
}

func blockedRedriveEffect(reason string) ingest.Effect {
	switch reason {
	case ReasonNoAuthorizedAttempt:
		return ingest.Unbound
	case ReasonInvalidSourceOrProjection:
		return ingest.Insufficient
	default:
		return ingest.Disputed
	}
}
