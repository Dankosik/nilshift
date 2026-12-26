package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
)

const (
	acquireTimeout       = 50 * time.Millisecond
	slowAcquireThreshold = 10 * time.Millisecond
	readTimeout          = 450 * time.Millisecond
	writeTimeout         = 1350 * time.Millisecond
	commitReserve        = 550 * time.Millisecond
	WriteReserve         = commitReserve + budget.CallerReserve
)

type Invitations struct {
	DB                 *pgxpool.Pool
	newResendsDisabled bool
	enqueueDeliveryTx  EnqueueTx
	enqueueMailTx      EnqueueMailTx
}

func (inv Invitations) observer() postgres.Observer {
	return postgres.Observer{Pool: inv.DB, Message: "invitations postgres"}
}

func (inv Invitations) db() postgres.Operation {
	observer := inv.observer()
	observer.MapError = mapError
	return postgres.Operation{
		Observer:             observer,
		AcquireTimeout:       acquireTimeout,
		SlowAcquireThreshold: slowAcquireThreshold,
		CommitReserve:        commitReserve,
	}
}

const requiredColumnSQL = `attnotnull AND EXISTS (
	SELECT FROM pg_catalog.pg_constraint
	WHERE conrelid = attrelid AND conkey = ARRAY[attnum]
		AND contype = 'n' AND conenforced AND convalidated
)`

func (inv Invitations) CheckSchema(ctx context.Context) error {
	start := time.Now()
	err := postgres.CheckAccess(ctx, inv.DB, `SELECT count(*) = 22 FROM pg_catalog.pg_attribute
		WHERE NOT attisdropped AND `+requiredColumnSQL+` AND CASE attrelid
		WHEN 'app.invitations'::regclass THEN
			(attname IN ('id', 'team_id', 'created_by') AND atttypid = 'uuid'::regtype)
			OR (attname = 'email' AND atttypid = 'text'::regtype)
			OR (attname = 'access_revoked' AND atttypid = 'boolean'::regtype)
		WHEN 'app.request_receipt'::regclass THEN
			(attname IN ('tenant_id', 'principal_id', 'idempotency_key') AND atttypid = 'uuid'::regtype)
			OR (attname = 'operation' AND atttypid = 'text'::regtype)
			OR (attname IN ('http_status', 'response_version', 'comparison_version') AND atttypid = 'bigint'::regtype)
			OR (attname IN ('intent', 'response') AND atttypid = 'jsonb'::regtype)
		WHEN 'app.invitation_accounts'::regclass THEN
			(attname IN ('issuer', 'subject') AND atttypid = 'text'::regtype)
			OR (attname = 'account_id' AND atttypid = 'uuid'::regtype)
		WHEN 'app.team_members'::regclass THEN
			(attname IN ('team_id', 'account_id') AND atttypid = 'uuid'::regtype)
			OR (attname IN ('active', 'can_invite', 'can_read_invitations') AND atttypid = 'boolean'::regtype)
		END`)
	if err == nil {
		err = idempotency.CheckSaveSchema(ctx, inv.DB)
	}
	return inv.observeSchema(ctx, start, err)
}

func (inv Invitations) observeSchema(ctx context.Context, start time.Time, err error) error {
	err = inv.observer().Observe(ctx, "schema", start, err)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if _, connecting := errors.AsType[*pgconn.ConnectError](err); connecting {
		return err
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pg.Code {
		case pgerrcode.InsufficientPrivilege, pgerrcode.InvalidColumnReference, pgerrcode.UndefinedTable:
			return postgres.ErrTarget
		}
	}
	return err
}

func (inv Invitations) CheckStoreAccess(ctx context.Context) error {
	start := time.Now()
	err := postgres.CheckAccess(ctx, inv.DB, `SELECT `+postgres.WritableSQL+`
		AND has_column_privilege('app.invitations', 'id', 'INSERT')
		AND has_column_privilege('app.invitations', 'team_id', 'INSERT')
		AND has_column_privilege('app.invitations', 'created_by', 'INSERT')
		AND has_column_privilege('app.invitations', 'email', 'INSERT')
		AND has_table_privilege('app.request_receipt', 'INSERT')`)
	if err == nil {
		err = CheckMembership(ctx, inv.DB)
	}
	if err == nil {
		err = CheckInvitations(ctx, inv.DB)
	}
	if err == nil {
		err = idempotency.CheckLookupAccess(ctx, inv.DB)
	}
	return inv.observer().Observe(ctx, "ready", start, err)
}
