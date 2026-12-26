package export

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	Queue       = "ticket_exports"
	CSVHeader   = "ticket_id,status,title\n"
	MaxCSVBytes = 1 << 20
	ResultTTL   = 24 * time.Hour
)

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

func LockAccess(ctx context.Context, tx pgx.Tx, tenantID, userID string) (bool, error) {
	var allowed bool
	err := tx.QueryRow(ctx, `
		SELECT active AND can_export FROM app.ticket_members
		WHERE tenant_id=$1 AND user_id=$2 FOR SHARE`,
		tenantID, userID).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return allowed, err
}
