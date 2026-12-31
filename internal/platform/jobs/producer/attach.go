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

func Attach(life *proc.Scope, pool *pgxpool.Pool) (*river.Client[pgx.Tx], error) {
	return AttachWithAccess(life, postgres.Observer{Pool: pool, Message: "job producer"}, "enqueue", "")
}

func AttachWithAccess(life *proc.Scope, db postgres.Observer, phase, additionalSQL string) (*river.Client[pgx.Tx], error) {
	if db.Pool == nil || phase == "" {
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
