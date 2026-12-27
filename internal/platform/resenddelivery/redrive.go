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
			a := ingest.Assessment{Reference: d.DeliveryID}
			switch d.Outcome {
			case Ready:
				a.Effect = ingest.Absent
			case AlreadyApplied:
				a.Effect = ingest.Matched
			case Waiting:
				a.Effect = ingest.Insufficient
			case Blocked:
				switch d.Reason {
				case ReasonNoAuthorizedAttempt:
					a.Effect = ingest.Unbound
				case ReasonMissingProof, ReasonInvalidSourceOrProjection:
					a.Effect = ingest.Insufficient
				default:
					a.Effect = ingest.Disputed
				}
			default:
				return ingest.Assessment{}, ingest.ErrReview
			}
			return a, nil
		}, nil
	})
}
