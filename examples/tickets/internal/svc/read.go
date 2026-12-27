package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
)

var (
	ErrNotReady = errors.New("ticket export has no successful result")
	ErrExpired  = errors.New("ticket export file expired")
)

const (
	readTimeout   = 450 * time.Millisecond
	visibleExport = `
		FROM app.ticket_members m
		LEFT JOIN app.ticket_exports e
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
	if _, err := s.Pool.Exec(ctx, fileSQL+" LIMIT 0", nil, nil, nil); err != nil {
		return err
	}
	if _, err := s.Pool.Exec(ctx, currentTicketSQL+" LIMIT 0", nil, nil, nil); err != nil {
		return err
	}
	_, err := s.Pool.Exec(ctx, assignmentHistorySQL+" LIMIT 0", nil, nil, nil, nil, nil)
	return err
}

const reassignmentAccess = `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_table_privilege('app.ticket_users', 'SELECT')
		AND has_column_privilege('app.ticket_members', 'lock_anchor','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.ticket_members',col,'SELECT'))
		     FROM unnest(ARRAY['tenant_id','user_id','active','can_reassign']) col)
		AND (SELECT bool_and(has_column_privilege('app.tickets',col,'SELECT'))
		     FROM unnest(ARRAY['tenant_id','ticket_id','assignee_id','revision']) col)
		AND has_column_privilege('app.tickets','assignee_id','UPDATE')
		AND has_column_privilege('app.tickets','revision','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.ticket_assignment_change',col,'SELECT'))
		     FROM unnest(ARRAY['tenant_id','ticket_id','revision','actor_id','new_assignee_id']) col)
		AND (SELECT bool_and(has_column_privilege('app.ticket_assignment_change',col,'INSERT'))
		     FROM unnest(ARRAY['tenant_id','ticket_id','revision','actor_id','previous_assignee_id',
		                       'new_assignee_id','intermediary_peer','intermediary_client_id']) col)
		AND has_table_privilege('app.request_receipt','INSERT')`

func (s Service) CheckAccess(ctx context.Context) error {
	return s.checkAccess(ctx, reassignmentAccess+`
		AND has_table_privilege('app.ticket_exports', 'SELECT')
		AND has_table_privilege('app.ticket_assignment_change','SELECT')
		AND (SELECT bool_and(has_column_privilege('app.ticket_members',col,'SELECT'))
		     FROM unnest(ARRAY['can_export','can_view','can_view_history']) col)`)
}

func (s Service) CheckReassignmentAccess(ctx context.Context) error {
	return s.checkAccess(ctx, reassignmentAccess)
}

func (s Service) checkAccess(ctx context.Context, query string) error {
	if err := postgres.CheckAccess(ctx, s.Pool, query); err != nil {
		return err
	}
	return idempotency.CheckLookupAccess(ctx, s.Pool)
}

type Permission uint8

const (
	CanExport Permission = iota + 1
	CanReassign
	CanView
	CanViewHistory
)

func (s Service) Authorize(parent context.Context, tenantID, issuer, subject string, permission Permission) (Actor, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	userID, err := export.Resolve(ctx, s.Pool, issuer, subject)
	if errors.Is(err, pgx.ErrNoRows) {
		return Actor{}, ErrForbidden
	}
	if err != nil {
		return Actor{}, err
	}
	const membership = " FROM app.ticket_members WHERE tenant_id=$1 AND user_id=$2 AND active"
	var query string
	switch permission {
	case CanReassign:
		query = "SELECT can_reassign" + membership
	case CanExport:
		query = "SELECT can_export" + membership
	case CanView:
		query = "SELECT can_view" + membership
	case CanViewHistory:
		query = "SELECT can_view_history" + membership
	default:
		return Actor{}, ErrForbidden
	}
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
