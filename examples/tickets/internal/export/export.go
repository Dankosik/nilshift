package export

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

const (
	Queue       = "ticket_exports"
	CSVHeader   = "ticket_id,status,title\n"
	MaxCSVBytes = 1 << 20
	ResultTTL   = 24 * time.Hour
)

type Filter struct {
	Format string `json:"format"`
	Status string `json:"status"`
}

func Profile() exportjob.Profile[Filter] {
	return exportjob.Profile[Filter]{
		Queue: Queue, Version: 1, MaxBytes: MaxCSVBytes, Lifetime: ResultTTL,
		Validate: func(f Filter) bool { return f.Format == "csv" && (f.Status == "closed" || f.Status == "open") },
	}
}

func Attach(life *proc.Scope, pool *pgxpool.Pool) (exportjob.Submit[Filter], error) {
	const access = `(SELECT bool_and(has_column_privilege('app.ticket_exports',col,'INSERT'))
 FROM unnest(ARRAY['export_id','tenant_id','user_id','intent_version','format','filter_status','river_job_id']) col)`
	return exportjob.AttachWithInsert[GenerateArgs](life, pool, Profile(), access, insert)
}

func insert(ctx context.Context, tx pgx.Tx, id string, jobID int64, actor exportjob.Actor, version int64, f Filter) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.ticket_exports
 (export_id,tenant_id,user_id,intent_version,format,filter_status,river_job_id)
 VALUES ($1,$2,$3,$4,$5,$6,$7)`, id, actor.TenantID, actor.UserID, version, f.Format, f.Status, jobID)
	if err == nil && tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	return err
}

type GenerateArgs struct {
	ExportID string `json:"export_id"`
}

func (GenerateArgs) Kind() string { return "tickets_generate_export" }

type ReconcileArgs struct{}

func (ReconcileArgs) Kind() string { return "tickets_reconcile_exports" }

func Resolve(ctx context.Context, db *pgxpool.Pool, issuer, subject string) (string, error) {
	var userID string
	err := db.QueryRow(ctx, `
		SELECT user_id FROM app.ticket_users WHERE issuer=$1 AND subject=$2`,
		issuer, subject).Scan(&userID)
	return userID, err
}

func LockAccess(ctx context.Context, tx pgx.Tx, actor exportjob.Actor) (bool, error) {
	var allowed bool
	err := tx.QueryRow(ctx, `
		SELECT active AND can_export FROM app.ticket_members
		WHERE tenant_id=$1 AND user_id=$2 FOR SHARE`,
		actor.TenantID, actor.UserID).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return allowed, err
}
