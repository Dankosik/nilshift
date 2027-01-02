// Package producer attaches an insert-only River job client to a [*proc.Scope]
// with startup and readiness PostgreSQL privilege verification.
package producer

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

// Attach creates a transactional River inserter via [enqueue.NewInserter] and
// registers a required startup and readiness check on life verifying that pool
// is writable and holds [enqueue.InsertAccess].
func Attach(life *proc.Scope, pool *pgxpool.Pool) (*river.Client[pgx.Tx], error) {
	return AttachWithAccess(life, postgres.Observer{Pool: pool, Message: "job producer"}, "enqueue", "")
}

// AttachWithAccess behaves like [Attach] while using custom observer db,
// telemetry phase, and an optional additionalSQL boolean predicate combined
// via SQL AND with [postgres.WritableSQL] and [enqueue.InsertAccess].
func AttachWithAccess(life *proc.Scope, db postgres.Observer, phase, additionalSQL string) (*river.Client[pgx.Tx], error) {
	if life == nil || db.Pool == nil || phase == "" {
		return nil, proc.ErrRegistration
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	query := "SELECT " + postgres.WritableSQL + " AND " + enqueue.InsertAccess
	if extra := strings.TrimSpace(additionalSQL); extra != "" {
		query += " AND (" + extra + ")"
	}
	if err := life.Require(func(ctx context.Context) error {
		return db.CheckAccess(ctx, phase, query)
	}); err != nil {
		return nil, err
	}
	return client, nil
}
