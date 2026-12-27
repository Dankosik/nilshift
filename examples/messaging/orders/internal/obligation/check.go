package obligation

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/internal/drafted"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
)

const bindingSQL = `SELECT event_id::text, publication_job_id, publication_binding
	FROM app.draft_request WHERE event_id=$1 AND draft_id=$2`

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	start := time.Now()
	_, err := pool.Exec(ctx, bindingSQL+" LIMIT 0", nil, nil)
	obs := postgres.Observer{Pool: pool, Message: "orders_database"}
	return obs.Observe(ctx, "publication_binding", start, err)
}

func Check(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub outbox.PublishEventV1) error {
	if pub.Destination != drafted.Destination {
		return outbox.ErrInvalid
	}
	payload, err := drafted.DecodePublication(pub)
	if err != nil {
		return outbox.ErrInvalid
	}
	stored, err := outbox.ScanRecording(pool.QueryRow(ctx, bindingSQL, pub.EventID, payload.GetDraftId()))
	if err != nil {
		return err
	}
	return stored.Match(jobID, pub)
}
