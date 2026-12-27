package inbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

type Reconciler struct {
	Pool                                *pgxpool.Pool
	Handler                             Handler
	LogicalConsumer, Stream, Generation string
}

func (r Reconciler) subscriptionKey() subscriptionKey {
	return subscriptionKey{logicalConsumer: r.LogicalConsumer, stream: r.Stream, generation: r.Generation}
}

type position struct {
	Received time.Time
	ID       string
}

type sweep struct {
	after, upper *position
	blocked      bool
}

func (r Reconciler) valid() bool {
	return r.Pool != nil && r.Handler.Ordered() && ValidSubscriptionName(r.LogicalConsumer) && ValidSubscriptionName(r.Stream) && ValidSubscriptionName(r.Generation)
}

func (r Reconciler) logger() *slog.Logger {
	return slog.Default().With(
		slog.String("logical_consumer", r.LogicalConsumer),
		slog.String("stream", r.Stream),
		slog.String("stream_generation", r.Generation))
}

func (r Reconciler) candidates(ctx context.Context, cursor *sweep, limit int) ([]position, error) {
	ctx, cancel := context.WithTimeout(ctx, HandlerBudget)
	defer cancel()
	if cursor.upper == nil {
		var end position
		err := r.Pool.QueryRow(ctx, `SELECT received_at,event_id::text FROM app.inbox_revisions
			WHERE logical_consumer=$1 AND status='pending' ORDER BY received_at DESC,event_id DESC LIMIT 1`, r.LogicalConsumer).Scan(&end.Received, &end.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		cursor.upper = &end
	}
	var start *time.Time
	var id *string
	if cursor.after != nil {
		start, id = &cursor.after.Received, &cursor.after.ID
	}
	rows, err := r.Pool.Query(ctx, `SELECT received_at,event_id::text FROM app.inbox_revisions
		WHERE logical_consumer=$1 AND status='pending' AND ready
		AND ($2::timestamptz IS NULL OR (received_at,event_id)>($2,$3::uuid))
		AND (received_at,event_id)<=($4,$5::uuid)
		ORDER BY received_at,event_id LIMIT $6`, r.LogicalConsumer, start, id, cursor.upper.Received, cursor.upper.ID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[position])
}

func (r Reconciler) Repair(ctx context.Context) (bool, error) {
	if !r.valid() {
		return false, configerr.ErrAssembly
	}
	items, err := r.candidates(ctx, &sweep{}, 1)
	if err != nil || len(items) == 0 {
		return false, err
	}
	return r.repair(ctx, items[0].ID)
}

func (r Reconciler) Run(ctx context.Context) error {
	if !r.valid() {
		return configerr.ErrAssembly
	}
	var cursor sweep
	for ctx.Err() == nil {
		progress, eventID, err := r.batch(ctx, &cursor)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return nil
			}
			cause, retry := sweepRetryCause(ctx, err)
			if !retry {
				return err
			}
			if ctx.Err() == nil {
				logger := r.logger()
				if eventID != "" {
					logger = logger.With(slog.String("event_id", eventID))
				}
				logger.ErrorContext(ctx, "inbox_repair_retry", slog.String("reason", cause))
			}
		}
		if !progress || err != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}

func sweepRetryCause(ctx context.Context, err error) (cause string, retry bool) {
	kind, cause := postgres.Classify(context.WithoutCancel(ctx), err)
	switch {
	case errors.Is(err, ErrUncertain):
		return "uncertain", true
	case kind == postgres.Timeout:
		return cause, true
	case kind == postgres.Unavailable:
		switch cause {
		case pgerrcode.InsufficientPrivilege, pgerrcode.UndefinedTable, pgerrcode.UndefinedColumn,
			pgerrcode.InvalidPassword, pgerrcode.InvalidAuthorizationSpecification, pgerrcode.InvalidCatalogName, postgres.CauseTrust:
			return "", false
		default:
			return cause, true
		}
	default:
		return "", false
	}
}

func (r Reconciler) batch(ctx context.Context, cursor *sweep) (bool, string, error) {
	const limit = 32
	items, err := r.candidates(ctx, cursor, limit)
	if err != nil {
		return false, "", err
	}
	progress := false
	for _, item := range items {
		if ctx.Err() != nil {
			return false, "", ctx.Err()
		}
		done, err := r.repair(ctx, item.ID)
		if err != nil {
			cursor.blocked = true
			kind, cause := postgres.Classify(ctx, err)
			temporarilyBlocked := kind == postgres.Timeout || cause == pgerrcode.LockNotAvailable || cause == pgerrcode.DeadlockDetected
			if errors.Is(err, ErrUncertain) || !temporarilyBlocked {
				return false, item.ID, err
			}
			if ctx.Err() == nil {
				r.logger().WarnContext(ctx, "inbox_repair_blocked",
					slog.String("event_id", item.ID), slog.String("reason", cause))
			}
		}
		cursor.after = &item
		progress = progress || done
	}
	if len(items) < limit {
		if !cursor.blocked && ctx.Err() == nil {
			observeSweep(ctx)
		}
		*cursor = sweep{}
	}
	return progress, "", nil
}

func (r Reconciler) repair(ctx context.Context, eventID string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, HandlerBudget)
	defer cancel()
	changed := false
	var blocked Reason
	err := Transact(ctx, r.Pool, func(tx pgx.Tx) error {
		var raw []byte
		var entity string
		var revision int64
		err := tx.QueryRow(ctx, `SELECT entity::text,revision,delivery FROM app.inbox_revisions
			WHERE logical_consumer=$1 AND event_id=$2 AND status='pending' AND ready
			FOR UPDATE SKIP LOCKED`, r.LogicalConsumer, eventID).Scan(&entity, &revision, &raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		changed = true
		original, id, ok := restoreDelivery(raw, r.subscriptionKey())
		if !ok || id.ID != eventID || id.Entity != entity || id.Revision != revision {
			blocked = Conflict
		} else {
			blocked, err = r.applyPending(ctx, tx, original, id)
			if err != nil || blocked == "" {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `UPDATE app.inbox_revisions SET status='conflict'
			WHERE logical_consumer=$1 AND event_id=$2 AND status='pending'`, r.LogicalConsumer, eventID)
		if err == nil && tag.RowsAffected() != 1 {
			return ErrConflict
		}
		return err
	})
	if err == nil && blocked != "" {
		r.logger().ErrorContext(ctx, "inbox_revision_conflict",
			slog.String("event_id", eventID), slog.String("reason", string(blocked)))
		observeDelivery(ctx, "repair", "conflict")
	}
	return changed && err == nil, err
}

func (r Reconciler) applyPending(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) (Reason, error) {
	err := pgx.BeginFunc(ctx, tx, func(sub pgx.Tx) error {
		if err := r.Handler.ApplyTx(ctx, sub, d); err != nil {
			return err
		}
		return checkApplied(ctx, sub, d, id)
	})
	reason := quarantineReason(err)
	if reason == "" {
		return "", err
	}
	found, err := lockAndMatchQuarantine(ctx, tx, d)
	if errors.Is(err, ErrConflict) {
		return Conflict, nil
	}
	if err != nil {
		return "", err
	}
	if !found {
		if err := CaptureTx(ctx, tx, d, reason); err != nil {
			if errors.Is(err, ErrQuarantineMismatch) {
				return Conflict, nil
			}
			return "", err
		}
	}
	return reason, nil
}
