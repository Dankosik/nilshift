//go:build integration

package shipping

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportworker"
)

func snapshot(pool *pgxpool.Pool) exportworker.Snapshot[filter] {
	return func(ctx context.Context, actor exportjob.Actor, f filter, w io.Writer) (time.Time, error) {
		var at time.Time
		var units int64
		err := pool.QueryRow(ctx, `SELECT statement_timestamp(),coalesce(sum(s.units),0)
 FROM app.warehouse_access a LEFT JOIN app.shipments s
 ON s.tenant_id=a.tenant_id AND s.warehouse=a.warehouse AND s.shipped_on=$4::text::date
 WHERE a.tenant_id=$1 AND a.user_id=$2 AND a.warehouse=$3 AND a.download
 GROUP BY a.warehouse`, actor.TenantID, actor.UserID, f.Warehouse, f.Day).Scan(&at, &units)
		if errors.Is(err, pgx.ErrNoRows) {
			return time.Time{}, exportworker.ErrAccessRevoked
		}
		if err != nil {
			return time.Time{}, err
		}
		_, err = fmt.Fprintf(w, "units\n%d\n", units)
		return at, err
	}
}
