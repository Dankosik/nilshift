package inbox

import (
	"context"
	"strings"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/service/configerr"
)

type ConflictApproval struct {
	Original   Delivery
	ApprovedBy string
	Evidence   string
}

func RepairConflict(ctx context.Context, pool *pgxpool.Pool, caseID uuid.UUID, h Handler, approval ConflictApproval) error {
	if !h.Ordered() {
		return configerr.ErrAssembly
	}
	if caseID == uuid.Nil() || strings.TrimSpace(approval.ApprovedBy) == "" || strings.TrimSpace(approval.Evidence) == "" {
		return ErrInvalid
	}
	if err := CheckRedriveAccess(ctx, pool); err != nil {
		return err
	}
	return Transact(ctx, pool, func(tx pgx.Tx) error {
		target, err := loadOpenQuarantineForUpdate(ctx, tx, caseID)
		if err != nil {
			return err
		}
		d, id := target.delivery, target.identity
		original := approval.Original
		if d.LogicalConsumer != original.LogicalConsumer || d.Stream != original.Stream || d.Generation != original.Generation || d.Sequence != original.Sequence {
			return ErrConflict
		}
		found, err := lockAndMatchQuarantine(ctx, tx, original)
		if err != nil {
			return err
		}
		if !found {
			return ErrConflict
		}
		tag, err := tx.Exec(ctx, `UPDATE app.inbox_revisions SET status='pending'
			WHERE logical_consumer=$1 AND event_id=$2 AND entity=$3 AND revision=$4 AND status='conflict'
			AND delivery - 'Final' = $5::jsonb - 'Final'`, d.LogicalConsumer, id.ID, id.Entity, id.Revision, original)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrConflict
		}
		found, err = d.Match(ctx, tx, id)
		if err != nil {
			return err
		}
		if found {
			return ErrConflict
		}
		tag, err = tx.Exec(ctx, `INSERT INTO app.inbox_conflict_repair(quarantine_id,approved_by,evidence) VALUES ($1,$2,$3)`, caseID.String(), approval.ApprovedBy, approval.Evidence)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrConflict
		}
		return redriveLocked(ctx, tx, h, nil, target)
	})
}
