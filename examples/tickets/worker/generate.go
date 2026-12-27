package worker

import (
	"context"
	"encoding/csv"
	"io"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportworker"
)

func snapshot(pool *pgxpool.Pool) exportworker.Snapshot[export.Filter] {
	return func(ctx context.Context, actor exportjob.Actor, filter export.Filter, dst io.Writer) (time.Time, error) {
		rows, err := pool.Query(ctx, `SELECT statement_timestamp(),t.ticket_id,t.title
		FROM app.ticket_members m LEFT JOIN app.tickets t ON t.tenant_id=m.tenant_id AND t.status=$3
		WHERE m.tenant_id=$1 AND m.user_id=$2 AND m.active AND m.can_export
		ORDER BY t.ticket_id`, actor.TenantID, actor.UserID, filter.Status)
		if err != nil {
			return time.Time{}, err
		}
		defer rows.Close()
		if _, err := io.WriteString(dst, export.CSVHeader); err != nil {
			return time.Time{}, err
		}
		writer := csv.NewWriter(dst)
		var at time.Time
		for rows.Next() {
			var id *int64
			var title *string
			if err := rows.Scan(&at, &id, &title); err != nil {
				return time.Time{}, err
			}
			if id == nil {
				continue
			}
			if err := writer.Write([]string{strconv.FormatInt(*id, 10), filter.Status, *title}); err != nil {
				return time.Time{}, err
			}
		}
		if err := rows.Err(); err != nil {
			return time.Time{}, err
		}
		if at.IsZero() {
			return time.Time{}, exportworker.ErrAccessRevoked
		}
		writer.Flush()
		return at, writer.Error()
	}
}
