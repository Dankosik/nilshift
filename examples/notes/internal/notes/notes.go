package notes

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
)

const (
	acquireTimeout = 50 * time.Millisecond
	readBudget     = 450 * time.Millisecond
)

var (
	ErrPermission  = errors.New("note permission denied")
	ErrNotFound    = errors.New("note not found")
	ErrUnavailable = errors.New("notes unavailable")
)

type Notes struct {
	DB            *pgxpool.Pool
	SpaceID       int64
	localIdentity Identity
}

func (n Notes) db() postgres.Operation {
	return postgres.Operation{
		Pool:           n.DB,
		Message:        "notes postgres",
		MapError:       mapNoteError,
		MapCommit:      mapNoteCommit,
		AcquireTimeout: acquireTimeout,
		CommitReserve:  renameCommitReserve,
	}
}

func (n Notes) Check(ctx context.Context) error {
	if n.DB == nil {
		return postgres.ErrTarget
	}
	start := time.Now()
	var ready bool
	err := n.DB.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_column_privilege('app.note', 'title', 'UPDATE')
		AND has_column_privilege('app.note', 'revision', 'UPDATE')
		AND has_table_privilege('app.edit', 'INSERT')
		AND has_table_privilege('app.edit', 'SELECT')
		AND has_column_privilege('app.space_member', 'lock_anchor', 'UPDATE')
		AND NOT EXISTS (SELECT issuer, subject, space_id, actor FROM app.space_member WHERE false AND can_read AND can_edit)
		AND NOT EXISTS (SELECT space_id, actor, op, note_id, expected, title FROM app.edit WHERE false)
		AND NOT EXISTS (SELECT space_id, id, `+projection+` FROM app.note WHERE false)
		AND `+projectionTypes).Scan(&ready)
	if err == nil && !ready {
		err = postgres.ErrTarget
	}
	if err == nil {
		err = ctx.Err()
	}
	_ = n.db().Observe(ctx, "ready", start, err)
	return err
}

func (n Notes) localGet(parent context.Context, id int64) (Note, error) {
	if n.DB == nil {
		if err := parent.Err(); err != nil {
			return Note{}, err
		}
		if id != 1 {
			return Note{}, ErrNotFound
		}
		return Note{Title: "local", Revision: 1}, nil
	}
	return n.Get(parent, n.localIdentity, id)
}

func (n Notes) Get(parent context.Context, who Identity, id int64) (Note, error) {
	ctx, cancel := budget.OperationContext(parent, readBudget)
	defer cancel()
	return n.db().Read(ctx, "get", func(conn *pgx.Conn) (Note, error) {
		var note Note
		err := note.scan(conn.QueryRow(ctx, `SELECT `+projection+` FROM app.note n
			RIGHT JOIN (`+readableMember+`) m ON n.space_id = m.space_id AND n.id = $3`,
			who.Issuer, who.Subject, id))
		if ctx.Err() != nil {
			return Note{}, ctx.Err()
		}
		if errors.Is(err, pgx.ErrNoRows) {
			return Note{}, ErrPermission
		}
		return note, err
	})
}

func mapNoteError(ctx context.Context, err error) postgres.Result {
	mapped := commandFailure(ctx, err)
	kind, cause := postgres.Classify(context.WithoutCancel(ctx), mapped)
	return postgres.Result{Outcome: outcome(mapped, kind), Cause: cause, Err: mapped}
}

func mapNoteCommit(err error) postgres.Result {
	mapped := commitFailure(err)
	kind, cause := postgres.Classify(context.Background(), mapped)
	return postgres.Result{Outcome: outcome(mapped, kind), Cause: cause, Err: mapped}
}

func outcome(err error, kind postgres.Kind) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrPermission):
		return "forbidden"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case kind == postgres.Target:
		return "target_rejected"
	case errors.Is(err, ErrVersionConflict), errors.Is(err, ErrPayloadMismatch):
		return "conflict"
	case errors.Is(err, ErrUnavailable):
		return "unavailable"
	case errors.Is(err, ErrOutcomeUnknown):
		return "outcome_unknown"
	case errors.Is(err, ErrAborted):
		return "aborted"
	case errors.Is(err, ErrInvariant):
		return "invariant"
	case kind == postgres.Canceled:
		return "canceled"
	case kind == postgres.Timeout:
		return "timeout"
	case kind == postgres.Unavailable:
		return "unavailable"
	}
	return "failed"
}
