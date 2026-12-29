package notes

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

var (
	ErrVersionConflict = errors.New("note revision conflict")
	ErrPayloadMismatch = idempotency.ErrMismatch
	ErrInvariant       = errors.New("unexpected note revision")
	ErrAborted         = errors.New("note edit aborted")
	ErrTimeout         = errors.New("note edit timed out")
	ErrOutcomeUnknown  = errors.New("note edit outcome unknown")
)

type Edit struct {
	ID, Expected int64
	Op           uuid.UUID
	Title        string
}

type EditResult struct {
	Revision int64
	Changed  bool
}

func (n Notes) Rename(parent context.Context, who Identity, edit Edit) (EditResult, error) {
	db := n.db()
	op, cancel := db.OperationContext(parent)
	defer cancel()
	scope := idempotency.Scope{TenantID: who.Issuer, PrincipalID: who.Subject, Operation: "notes.rename", Key: edit.Op.String()}
	obs := command.Observation{LogMessage: "rename note", Denied: []error{ErrPermission}, Unknown: ErrOutcomeUnknown, TimedOut: ErrTimeout, Unavailable: ErrUnavailable}
	result, _, err := command.Observe(op, scope, obs, func(op context.Context) (EditResult, idempotency.Outcome, error) {
		result, err := db.Write(op, nil, func(ctx context.Context, tx pgx.Tx) (EditResult, postgres.Decision, error) {
			member, err := who.LockEditor(ctx, tx)
			if err != nil {
				return EditResult{}, 0, err
			}
			result, err := save(ctx, tx, member, edit)
			if err != nil {
				return EditResult{}, 0, err
			}
			if result.Changed {
				return result, postgres.CommitChanges, nil
			}
			return result, postgres.ReturnExisting, nil
		})
		outcome := idempotency.OutcomeReplayed
		if result.Changed {
			outcome = idempotency.OutcomeCreated
		}
		return result, outcome, commitFailure(err)
	})
	return result, err
}

func save(ctx context.Context, tx pgx.Tx, member Member, edit Edit) (EditResult, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.edit (space_id, actor, op, note_id, expected, title)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (space_id, actor, op) DO NOTHING`,
		member.SpaceID, member.Actor, edit.Op, edit.ID, edit.Expected, edit.Title)
	if err != nil {
		return EditResult{}, err
	}
	if tag.RowsAffected() == 0 {
		var id, expected int64
		var title string
		var visible bool
		err := tx.QueryRow(ctx, `SELECT note_id, expected, title,
			EXISTS (SELECT FROM app.note WHERE space_id = $1 AND id = e.note_id)
			AND EXISTS (SELECT FROM app.note WHERE space_id = $1 AND id = $4)
			FROM app.edit e WHERE space_id = $1 AND actor = $2 AND op = $3`,
			member.SpaceID, member.Actor, edit.Op, edit.ID).Scan(&id, &expected, &title, &visible)
		if errors.Is(err, pgx.ErrNoRows) {
			return EditResult{}, ErrOutcomeUnknown
		}
		if err != nil {
			return EditResult{}, err
		}
		if !visible {
			return EditResult{}, ErrNotFound
		}
		if id != edit.ID || expected != edit.Expected || title != edit.Title {
			return EditResult{}, ErrPayloadMismatch
		}
		return EditResult{Revision: expected + 1}, nil
	}

	err = tx.QueryRow(ctx, `SELECT 1 FROM app.note WHERE space_id = $1 AND id = $2 FOR KEY SHARE`,
		member.SpaceID, edit.ID).Scan(nil)
	if errors.Is(err, pgx.ErrNoRows) {
		return EditResult{}, ErrNotFound
	}
	if err != nil {
		return EditResult{}, err
	}
	var revision int64
	err = tx.QueryRow(ctx, `UPDATE app.note SET title = $3, revision = revision + 1
		WHERE space_id = $1 AND id = $2 AND revision = $4
		RETURNING revision`, member.SpaceID, edit.ID, edit.Title, edit.Expected).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return EditResult{}, ErrVersionConflict
	}
	if err != nil {
		return EditResult{}, err
	}
	if revision != edit.Expected+1 {
		return EditResult{}, ErrInvariant
	}
	return EditResult{Revision: revision, Changed: true}, nil
}

func commandFailure(ctx context.Context, err error) error {
	if errors.Is(err, ErrPayloadMismatch) || errors.Is(err, ErrVersionConflict) || errors.Is(err, ErrOutcomeUnknown) ||
		errors.Is(err, ErrPermission) || errors.Is(err, ErrNotFound) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch kind, _ := postgres.Classify(ctx, err); kind {
	case postgres.Unavailable:
		return errors.Join(ErrUnavailable, err)
	case postgres.Timeout:
		return errors.Join(ErrTimeout, err)
	default:
		return err
	}
}

func commitFailure(err error) error {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if !errors.Is(err, postgres.ErrCommitAborted) {
		return err
	}
	if _, serverError := errors.AsType[*pgconn.PgError](err); serverError {
		return errors.Join(ErrUnavailable, err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return errors.Join(ErrAborted, err)
}
