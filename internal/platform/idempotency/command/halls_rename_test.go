package command_test

import (
	"context"
	"errors"
	"math"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

type Service struct{ DB postgres.Operation }

type Editor struct{ TenantID, AccountID string }

type Rename struct {
	HallID           string `json:"hall_id"`
	ExpectedRevision int64  `json:"expected_revision"`
	Name             string `json:"name"`
}

type Confirmation struct {
	ChangeID string `json:"change_id"`
	Revision int64  `json:"revision"`
}

type savedRename struct {
	HallID string `json:"hall_id"`
	Confirmation
}

var (
	ErrStale = errors.New("hall revision changed")
	renameV1 = idempotency.JSON[Rename, savedRename]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusOK}
)

func (in Rename) valid() bool {
	return strict.ValidUUID(in.HallID) && in.ExpectedRevision > 0 &&
		in.ExpectedRevision < math.MaxInt64 && strict.CleanTrimmed(in.Name)
}

type rename struct {
	editor Editor
	input  Rename
}

func (s Service) Rename(ctx context.Context, editor Editor, key string, input Rename) (Confirmation, idempotency.Outcome, error) {
	if !input.valid() {
		return Confirmation{}, "", command.ErrInvalid
	}
	op := rename{editor: editor, input: input}
	return command.Run(ctx, s.DB, command.Op[Confirmation]{
		Scope:              idempotency.Scope{TenantID: editor.TenantID, PrincipalID: editor.AccountID, Operation: "halls.rename", Key: key},
		CheckBeforeLookup:  renameV1.Validate,
		PrepareCandidateTx: op.prepare,
		ApplyWinnerTx:      op.apply,
		Replay:             op.replay,
	})
}

func (op rename) prepare(context.Context, pgx.Tx) (Confirmation, idempotency.Receipt, error) {
	change := Confirmation{ChangeID: uuid.New().String(), Revision: op.input.ExpectedRevision + 1}
	receipt, err := renameV1.Encode(op.input, savedRename{HallID: op.input.HallID, Confirmation: change})
	return change, receipt, err
}

func (e Editor) lockForEdit(ctx context.Context, tx pgx.Tx, hallID string) error {
	err := tx.QueryRow(ctx, editorGrant+" FOR SHARE", e.TenantID, hallID, e.AccountID).Scan()
	if errors.Is(err, pgx.ErrNoRows) {
		return command.ErrDenied
	}
	return err
}

func (e Editor) allowReplay(ctx context.Context, q idempotency.RowQuerier, savedHallID string) error {
	err := q.QueryRow(ctx, replayGrant, e.TenantID, savedHallID, e.AccountID).Scan()
	if errors.Is(err, pgx.ErrNoRows) {
		return command.ErrDenied
	}
	return err
}

func (op rename) apply(ctx context.Context, tx pgx.Tx, change Confirmation, _ time.Time) error {
	in := op.input
	if err := op.editor.lockForEdit(ctx, tx, in.HallID); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.hall SET name=$4, revision=$5
		WHERE tenant_id=$1 AND id=$2 AND revision=$3`, op.editor.TenantID, in.HallID, in.ExpectedRevision, in.Name, change.Revision)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrStale
	}
	return nil
}

func (op rename) replay(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt) (Confirmation, error) {
	reply, err := renameV1.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(reply.HallID) {
		return Confirmation{}, idempotency.ErrUnresolved
	}
	if err := op.editor.allowReplay(ctx, q, reply.HallID); err != nil {
		return Confirmation{}, err
	}
	original, err := renameV1.DecodeIntent(saved)
	if err != nil || !original.valid() || !strict.ValidUUID(reply.ChangeID) ||
		original.HallID != reply.HallID || original.ExpectedRevision+1 != reply.Revision {
		return Confirmation{}, idempotency.ErrUnresolved
	}
	if original != op.input {
		return Confirmation{}, idempotency.ErrMismatch
	}
	return reply.Confirmation, nil
}
