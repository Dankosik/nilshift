package obligation

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
)

const bindingSQL = `SELECT event_id::text, publication_job_id, publication_binding
	FROM app.draft_request WHERE event_id=$1 AND draft_id=$2`

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "publication_binding", "SELECT NOT EXISTS ("+bindingSQL+" LIMIT 0)", nil, nil)
}

var Drafted = outbox.Route[*v1.OrderDrafted]{Stream: drafted.Destination, Contract: drafted.Contract}

func Lookup(ctx context.Context, pool *pgxpool.Pool, id event.Identity) pgx.Row {
	return pool.QueryRow(ctx, bindingSQL, id.ID, id.Entity)
}
