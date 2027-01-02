package cleanup

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/files/filecleanup"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
)

type args struct{}

func (args) Kind() string { return "attachment_reconcile_v1" }

func Open(scope *proc.Scope, c filecleanup.Config) (*filecleanup.Worker, error) {
	return filecleanup.Open(scope, c, filecleanup.Policy{
		CheckAccess: CheckAccess,
		ExpireTx:    Expire,
		PreviewSQL: `SELECT count(*) FROM app.attachment_upload WHERE
   (state IN ('open','verified') AND expires_at<=statement_timestamp())
   OR (state='expired' AND next_cleanup_at<=statement_timestamp())`,
	})
}

func Prepare(_ context.Context, c filecleanup.Config, scope *proc.Scope) (jobs.Assemble, error) {
	w, err := Open(scope, c)
	if err != nil {
		return nil, err
	}
	return func(_ context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
		registry := jobs.NewRegistry()
		registry.SetStopBudget(jobs.DefaultJobTimeout, jobs.DefaultJobTimeout+2*time.Second)
		return registry, filecleanup.Register[args](registry, "attachments", pool, w)
	}, nil
}
