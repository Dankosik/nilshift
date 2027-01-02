package export

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exports/exportjob"
)

const (
	Queue       = "ticket_exports"
	MaxCSVBytes = 1 << 20
	ResultTTL   = 24 * time.Hour
)

type Filter struct {
	Format  string `json:"format"`
	Filters struct {
		Status string `json:"status"`
	} `json:"filters"`
}

func Profile() exportjob.Profile[Filter] {
	return exportjob.Profile[Filter]{
		Queue: Queue, IntentVersion: 2, MaxResultBytes: MaxCSVBytes, ResultTTL: ResultTTL,
		Validate: func(f Filter) bool {
			return f.Format == "csv" && (f.Filters.Status == "closed" || f.Filters.Status == "open")
		},
	}
}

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
