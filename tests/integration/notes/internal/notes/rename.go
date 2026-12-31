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
	Title        string
}

type EditResult struct {
	Revision int64
	Changed  bool
}

func (n Notes) Rename(parent context.Context, who Identity, key uuid.UUID, edit Edit) (EditResult, error) {
	revision, outcome, err := command.RunHistory(parent, n.db(), command.History[int64]{
		Scope: idempotency.Scope{TenantID: who.Issuer, PrincipalID: who.Subject, Operation: "notes.rename", Key: key.String()},
		Observation: command.Observation{
			LogMessage: "rename note", Denied: []error{ErrPermission}, Unknown: ErrOutcomeUnknown,
			TimedOut: ErrTimeout, Unavailable: ErrUnavailable,
		},
		DecideTx: func(ctx context.Context, tx pgx.Tx) (int64, postgres.Decision, error) {
			member, err := who.LockEditor(ctx, tx)
			if err != nil {
				return 0, 0, err
			}
			return save(ctx, tx, member, key, edit)
		},
	})
	return EditResult{Revision: revision, Changed: outcome == idempotency.OutcomeCreated}, commitFailure(err)
}

func save(ctx context.Context, tx pgx.Tx, member Member, key uuid.UUID, edit Edit) (int64, postgres.Decision, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.edit (space_id, actor, op, note_id, expected, title)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (space_id, actor, op) DO NOTHING`,
		member.SpaceID, member.Actor, key, edit.ID, edit.Expected, edit.Title)
	if err != nil {
		return 0, 0, err
	}
	if tag.RowsAffected() == 0 {
		var id, expected int64
		var title string
		var visible bool
		err := tx.QueryRow(ctx, `SELECT note_id, expected, title,
			EXISTS (SELECT FROM app.note WHERE space_id = $1 AND id = e.note_id)
			AND EXISTS (SELECT FROM app.note WHERE space_id = $1 AND id = $4)
			FROM app.edit e WHERE space_id = $1 AND actor = $2 AND op = $3`,
			member.SpaceID, member.Actor, key, edit.ID).Scan(&id, &expected, &title, &visible)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, 0, ErrOutcomeUnknown
		}
		if err != nil {
			return 0, 0, err
		}
		if !visible {
			return 0, 0, ErrNotFound
		}
		if id != edit.ID || expected != edit.Expected || title != edit.Title {
			return 0, 0, ErrPayloadMismatch
		}
		return expected + 1, postgres.ReturnExisting, nil
	}

	err = tx.QueryRow(ctx, `SELECT 1 FROM app.note WHERE space_id = $1 AND id = $2 FOR KEY SHARE`,
		member.SpaceID, edit.ID).Scan(nil)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, ErrNotFound
	}
	if err != nil {
		return 0, 0, err
	}
	var revision int64
	err = tx.QueryRow(ctx, `UPDATE app.note SET title = $3, revision = revision + 1
		WHERE space_id = $1 AND id = $2 AND revision = $4
		RETURNING revision`, member.SpaceID, edit.ID, edit.Title, edit.Expected).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, ErrVersionConflict
	}
	if err != nil {
		return 0, 0, err
	}
	if revision != edit.Expected+1 {
		return 0, 0, ErrInvariant
	}
	return revision, postgres.CommitChanges, nil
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
