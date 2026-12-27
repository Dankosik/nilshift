package obligation

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/internal/drafted"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
)

const bindingSQL = `SELECT event_id::text, publication_job_id, publication_binding
	FROM app.draft_request WHERE event_id=$1 AND draft_id=$2`

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "publication_binding", "SELECT NOT EXISTS ("+bindingSQL+" LIMIT 0)", nil, nil)
}

func Check(ctx context.Context, pool *pgxpool.Pool, pub outbox.Publication) error {
	if pub.Stream != drafted.Destination || pub.Subject != drafted.Subject {
		return outbox.ErrInvalid
	}
	payload, err := drafted.DecodePayload(pub.Identity, pub.Payload)
	if err != nil {
		return outbox.ErrInvalid
	}
	stored, err := outbox.ReadRef(pool.QueryRow(ctx, bindingSQL, pub.ID, payload.GetDraftId()))
	if err != nil {
		return err
	}
	if stored != pub.Ref {
		return outbox.ErrInvalid
	}
	return nil
}
