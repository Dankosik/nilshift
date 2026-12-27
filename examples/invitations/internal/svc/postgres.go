package svc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/access"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/schema"
	"example.com/backend/internal/platform/postgres"
)

const readTimeout = 450 * time.Millisecond

type Invitations struct {
	DB                 *pgxpool.Pool
	newResendsDisabled bool
	enqueueDeliveryTx  EnqueueTx
	enqueueMailTx      EnqueueMailTx
}

func (inv Invitations) observer() postgres.Observer {
	return postgres.Observer{Pool: inv.DB, Message: "invitations postgres"}
}

func Writes() postgres.WriteBudget {
	return postgres.WriteBudget{Write: access.Writes()}
}

func (inv Invitations) db() postgres.Operation {
	observer := inv.observer()
	observer.MapError = mapError
	return Writes().Operation(observer)
}

const requiredColumnSQL = `attnotnull AND EXISTS (
	SELECT FROM pg_catalog.pg_constraint
	WHERE conrelid = attrelid AND conkey = ARRAY[attnum]
		AND contype = 'n' AND conenforced AND convalidated
)`

const invitationSchemaSQL = `WITH required(rel, col, kind) AS (VALUES
		` + mailSourceRequiredColumnsSQL + `,
		('app.invitations'::regclass, 'team_id', 'uuid'::regtype),
		('app.invitations'::regclass, 'created_by', 'uuid'::regtype),
		('app.invitation_accounts'::regclass, 'issuer', 'text'::regtype),
		('app.invitation_accounts'::regclass, 'subject', 'text'::regtype),
		('app.invitation_accounts'::regclass, 'account_id', 'uuid'::regtype),
		('app.team_members'::regclass, 'team_id', 'uuid'::regtype),
		('app.team_members'::regclass, 'account_id', 'uuid'::regtype),
		('app.team_members'::regclass, 'active', 'boolean'::regtype),
		('app.team_members'::regclass, 'can_invite', 'boolean'::regtype),
		('app.team_members'::regclass, 'can_read_invitations', 'boolean'::regtype),
		` + schema.SaveRequiredColumnsSQL + `
	)
	SELECT ` + schema.ReceiptShapeSQL + ` AND count(*) = (SELECT count(*) FROM required) FROM pg_catalog.pg_attribute
		WHERE NOT attisdropped AND ` + requiredColumnSQL + ` AND EXISTS (
			SELECT FROM required WHERE rel = attrelid AND col = attname AND kind = atttypid
		)`

func (inv Invitations) CheckSchema(ctx context.Context) error {
	start := time.Now()
	err := postgres.CheckAccess(ctx, inv.DB, invitationSchemaSQL)
	if err == nil {
		err = idempotency.CheckSaveSchema(ctx, inv.DB)
	}
	return inv.observeSchema(ctx, "schema", start, err)
}

func (inv Invitations) observeSchema(ctx context.Context, phase string, start time.Time, err error) error {
	return postgres.RequiredAccessError(ctx, inv.observer().Observe(ctx, phase, start, err))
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
