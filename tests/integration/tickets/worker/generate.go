package worker

import (
	"context"
	"encoding/csv"
	"strconv"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/exports/exportworker"
	"example.com/backend/tests/integration/tickets/internal/export"
)

func writeTickets(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, filter export.Filter, writer *csv.Writer) error {
	var allowed bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.ticket_members
		WHERE tenant_id=$1 AND user_id=$2 AND active AND can_export)`, actor.TenantID, actor.UserID).Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return exportworker.ErrAccessRevoked
	}
	if err := writer.Write([]string{"ticket_id", "status", "title"}); err != nil {
		return err
	}
	//nolint:rowserrcheck // pgx.ForEachRow closes rows and returns rows.Err().
	rows, err := tx.Query(ctx, `SELECT ticket_id,title FROM app.tickets
		WHERE tenant_id=$1 AND status=$2 ORDER BY ticket_id`, actor.TenantID, filter.Filters.Status)
	if err != nil {
		return err
	}
	var id int64
	var title string
	_, err = pgx.ForEachRow(rows, []any{&id, &title}, func() error {
		return writer.Write([]string{strconv.FormatInt(id, 10), filter.Filters.Status, title})
	})
	return err
}
