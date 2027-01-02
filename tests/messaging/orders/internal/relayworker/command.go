package relayworker

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/tests/messaging/orders/internal/jobregistry"
	"example.com/backend/tests/messaging/orders/internal/obligation"
)

const (
	ConfigFile = "tests/messaging/orders/etc/orders-worker.yaml"
	bindingSQL = `SELECT event_id::text, publication_job_id, publication_binding
		FROM app.draft_request WHERE event_id=$1 AND draft_id=$2`
)

func Relay() relay.Setup {
	return relay.Setup{
		Owner:       "orders",
		ServiceName: "orders-worker",
		CheckAccess: checkAccess,
		Verify:      relay.Bound(obligation.Drafted, lookup),
		MaxWorkers:  2,
		Configure:   func(r *jobs.Registry, _ *relay.Worker) { jobregistry.Declare(r) },
	}
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "publication_binding", "SELECT NOT EXISTS ("+bindingSQL+" LIMIT 0)", nil, nil)
}

func lookup(ctx context.Context, pool *pgxpool.Pool, id event.Identity) pgx.Row {
	return pool.QueryRow(ctx, bindingSQL, id.ID, id.Entity)
}
