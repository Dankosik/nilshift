//go:build integration

package shipping

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/exports/exportworker"
)

func writeStatement(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, f filter, w io.Writer) error {
	var units int64
	err := tx.QueryRow(ctx, `SELECT coalesce(sum(s.units),0)
 FROM app.warehouse_access a LEFT JOIN app.shipments s
 ON s.tenant_id=a.tenant_id AND s.warehouse=a.warehouse AND s.shipped_on=$4::text::date
 WHERE a.tenant_id=$1 AND a.user_id=$2 AND a.warehouse=$3 AND a.download
 GROUP BY a.warehouse`, actor.TenantID, actor.UserID, f.Warehouse, f.Day).Scan(&units)
	if errors.Is(err, pgx.ErrNoRows) {
		return exportworker.ErrAccessRevoked
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "units\n%d\n", units)
	return err
}
