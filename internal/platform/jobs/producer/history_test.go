package producer_test

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

type SavedApproval struct {
	Review       Review       `json:"review"`
	Confirmation Confirmation `json:"confirmation"`
}

type History struct {
	db postgres.Operation
}

func AttachHistory(pool *pgxpool.Pool) (History, postgres.Checks, error) {
	if pool == nil {
		return History{}, postgres.Checks{}, postgres.ErrTarget
	}
	db := postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: pool, Message: "estimate history"})
	return History{db: db}, postgres.Checks{
		Schema: func(ctx context.Context) error {
			return postgres.RequiredAccessError(ctx, postgres.CheckAccess(ctx, pool, `SELECT EXISTS (
				SELECT FROM pg_catalog.pg_constraint
				WHERE conrelid = 'app.estimate_approvals'::regclass AND contype = 'u'
					AND convalidated AND conenforced AND NOT condeferrable
					AND pg_get_constraintdef(oid) = 'UNIQUE (tenant_id, employee_id, request_key)')`))
		},
		Access: func(ctx context.Context) error {
			return postgres.RequiredAccessError(ctx, postgres.CheckPrimaryAccess(ctx, pool, historyAccess+`
				AND has_table_privilege('app.estimate_approvals','SELECT')
				AND ARRAY(SELECT attname || ' ' || atttypid::regtype FROM pg_catalog.pg_attribute
					WHERE attrelid = 'app.estimate_approvals'::regclass AND attnum > 0 AND NOT attisdropped AND attnotnull)
					@> ARRAY['number bigint', 'tenant_id uuid', 'employee_id uuid', 'request_key uuid',
						'estimate_id uuid', 'revision bigint', 'amount_minor bigint']`))
		},
	}, nil
}

func (s Service) ApprovalByKey(ctx context.Context, employee Employee, key string) (SavedApproval, error) {
	return History{db: s.db}.ApprovalByKey(ctx, employee, key)
}

func (h History) ApprovalByKey(ctx context.Context, employee Employee, key string) (SavedApproval, error) {
	if !employee.Valid() {
		return SavedApproval{}, command.ErrDenied
	}
	if !strict.ValidUUID(key) {
		return SavedApproval{}, command.ErrInvalid
	}
	return h.db.Read(ctx, "approval_history", 450*time.Millisecond, func(ctx context.Context, conn *pgx.Conn) (SavedApproval, error) {
		var saved SavedApproval
		err := conn.QueryRow(ctx, `SELECT a.estimate_id::text, a.revision, a.number, a.amount_minor
			FROM app.estimate_approvals a JOIN app.estimate_history_access g
				USING (tenant_id, employee_id, estimate_id)
			WHERE a.tenant_id=$1 AND a.employee_id=$2 AND a.request_key=$3`,
			employee.TenantID, employee.ID, key).Scan(&saved.Review.EstimateID, &saved.Review.Revision,
			&saved.Confirmation.Number, &saved.Confirmation.AmountMinor)
		if errors.Is(err, pgx.ErrNoRows) {
			return SavedApproval{}, command.ErrDenied
		}
		return saved, err
	})
}

func GrantHistory(ctx context.Context, tx pgx.Tx, employee Employee, estimateID string) error {
	if err := requireHistoryAdmin(ctx, tx, employee, estimateID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.estimate_history_access (tenant_id, employee_id, estimate_id)
		VALUES ($1, $2, $3) ON CONFLICT (tenant_id, employee_id, estimate_id) DO NOTHING`,
		employee.TenantID, employee.ID, estimateID)
	return err
}

func RevokeHistory(ctx context.Context, tx pgx.Tx, employee Employee, estimateID string) error {
	if err := requireHistoryAdmin(ctx, tx, employee, estimateID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM app.estimate_history_access WHERE tenant_id=$1 AND employee_id=$2 AND estimate_id=$3`,
		employee.TenantID, employee.ID, estimateID)
	return err
}

func requireHistoryAdmin(ctx context.Context, tx pgx.Tx, employee Employee, estimateID string) error {
	if err := checkRead(employee, estimateID); err != nil {
		return err
	}
	if tx == nil {
		return command.ErrInvalid
	}
	var allowed bool
	if err := tx.QueryRow(ctx, "SELECT current_user='estimates_history_admin'").Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return command.ErrDenied
	}
	return nil
}

var revokeAll = revokeCommand("estimates.revoke_all")

func (s Service) RevokeAll(ctx context.Context, manager Employee, key string, target Revocation) (command.Result[Revocation], error) {
	const removeBoth = `WITH membership AS (` + deleteMembership + `)
		DELETE FROM app.estimate_history_access WHERE tenant_id=$1 AND estimate_id=$2 AND employee_id=$3`
	return s.revokeAccess(ctx, manager, key, target, revokeAll, removeBoth)
}
