package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/tests/integration/tickets/internal/api"
	"example.com/backend/tests/integration/tickets/internal/export"
)

var (
	ErrNotReady = errors.New("ticket export has no successful result")
	ErrExpired  = errors.New("ticket export file expired")
)

const (
	readTimeout   = 450 * time.Millisecond
	visibleExport = `
		FROM app.ticket_members m
		LEFT JOIN app.export_runs e
		  ON e.tenant_id=m.tenant_id AND e.user_id=m.user_id AND e.export_id=$3
		WHERE m.tenant_id=$1 AND m.user_id=$2 AND m.active AND m.can_export`
	metadataSQL = `SELECT coalesce(e.status,''), coalesce(e.failure_code,''),
		e.snapshot_at, e.finalized_at, e.expires_at,
		CASE WHEN e.expires_at <= clock_timestamp() THEN 'expired'
		     WHEN e.cleaned_at IS NOT NULL THEN 'unavailable'
		     ELSE 'available' END` + visibleExport
	fileSQL = `WITH owned AS (
		SELECT coalesce(e.status,'') AS state,
			e.expires_at <= clock_timestamp() AS expired, e.result_bytes` + visibleExport + `
	)
	SELECT state, coalesce(expired,false), CASE WHEN NOT expired THEN result_bytes END
	FROM owned`
)

func (s Service) CheckSchema(ctx context.Context) error {
	if _, err := s.Pool.Exec(ctx, metadataSQL+" LIMIT 0", nil, nil, nil); err != nil {
		return err
	}
	_, err := s.Pool.Exec(ctx, fileSQL+" LIMIT 0", nil, nil, nil)
	return err
}

func (s Service) CheckAccess(ctx context.Context) error {
	return postgres.CheckAccess(ctx, s.Pool, `SELECT has_table_privilege('app.ticket_users','SELECT')
		AND has_column_privilege('app.ticket_members','lock_anchor','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.ticket_members',col,'SELECT'))
		     FROM unnest(ARRAY['tenant_id','user_id','active','can_export']) col)`)
}

func (s Service) Authorize(parent context.Context, tenantID, issuer, subject string) (Actor, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	userID, err := export.Resolve(ctx, s.Pool, issuer, subject)
	if errors.Is(err, pgx.ErrNoRows) {
		return Actor{}, ErrForbidden
	}
	if err != nil {
		return Actor{}, err
	}
	const query = "SELECT can_export FROM app.ticket_members WHERE tenant_id=$1 AND user_id=$2 AND active"
	var allowed bool
	err = s.Pool.QueryRow(ctx, query, tenantID, userID).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) {
		return Actor{}, ErrForbidden
	}
	if err != nil {
		return Actor{}, err
	}
	if allowed {
		return Actor{TenantID: tenantID, UserID: userID}, nil
	}
	return Actor{}, ErrForbidden
}

type ExportStatus struct {
	State                              string
	FailureCode                        api.FailedTicketExportFailureCode
	SnapshotAt, FinalizedAt, ExpiresAt *time.Time
	Availability                       api.TicketExportResultAvailability
}

func (s Service) GetExport(parent context.Context, actor Actor, id string) (ExportStatus, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	return s.db().Read(ctx, "status", func(conn *pgx.Conn) (ExportStatus, error) {
		var status ExportStatus
		err := conn.QueryRow(ctx, metadataSQL, actor.TenantID, actor.UserID, id).Scan(
			&status.State, &status.FailureCode, &status.SnapshotAt, &status.FinalizedAt, &status.ExpiresAt, &status.Availability)
		return status, visibilityError(status.State, err)
	})
}

func visibilityError(state string, err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrForbidden
	}
	if err == nil && state == "" {
		return ErrNotFound
	}
	return err
}

func (s Service) File(parent context.Context, actor Actor, id string) ([]byte, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	type file struct {
		state   string
		expired bool
		data    []byte
	}
	f, err := s.db().Read(ctx, "file", func(conn *pgx.Conn) (file, error) {
		var f file
		err := conn.QueryRow(ctx, fileSQL, actor.TenantID, actor.UserID, id).Scan(&f.state, &f.expired, &f.data)
		return f, visibilityError(f.state, err)
	})
	switch {
	case err != nil:
		return nil, err
	case f.state != "succeeded":
		return nil, ErrNotReady
	case f.expired:
		return nil, ErrExpired
	case f.data == nil:
		return nil, ErrDependencyUnavailable
	default:
		return f.data, nil
	}
}
