package main

import (
	"context"
	_ "embed"
	"errors"
	"math"
	"net/http"
	"time"
	"uuid"

	"example.org/museum/internal/catalog"
	"example.org/museum/internal/platform/idempotency"
	"example.org/museum/internal/platform/idempotency/command"
	"example.org/museum/internal/platform/identity/bearer"
	"example.org/museum/internal/platform/service/strict"
	"example.org/museum/internal/platform/web"
	"github.com/jackc/pgx/v5"
)

type intent struct {
	Exhibition string `json:"exhibition"`
	Locale     string `json:"locale"`
	Reviewed   int64  `json:"reviewed"`
	Title      string `json:"title"`
}

func (i intent) valid() bool {
	return catalog.ValidTarget(i.Exhibition, i.Locale) && catalog.ValidTitle(i.Title) && i.Reviewed > 0 && i.Reviewed < math.MaxInt64
}

type saved struct {
	Change   string `json:"change"`
	Revision int64  `json:"revision"`
}
type notice struct{ exhibition, change string }

var (
	denied = errors.New("edit denied")
	stale  = errors.New("title changed")
	rename = command.JSON[intent, saved]{
		Operation: "exhibitions.rename",
		Equal:     command.EqualValues[intent],
		Format:    idempotency.JSON[intent, saved]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusOK},
	}
)

//go:embed replay.sql
var replayAccess string

func (h *editor) rename(ctx context.Context, actor identity.Access, key string, i intent) (saved, error) {
	if !i.valid() {
		return saved{}, web.StatusError(http.StatusBadRequest)
	}
	op := idempotency.Scope{Operation: rename.Operation, Key: key}
	err := h.db.Pool.QueryRow(ctx, `SELECT museum,editor FROM app.titles JOIN app.editors USING(museum)
 WHERE exhibition=$1 AND locale=$2 AND issuer=$3 AND subject=$4`, i.Exhibition, i.Locale, actor.Issuer, actor.Subject).Scan(&op.TenantID, &op.PrincipalID)
	if err != nil {
		return saved{}, err
	}

	candidate := saved{Change: uuid.NewV7().String(), Revision: i.Reviewed + 1}
	apply := func(ctx context.Context, tx pgx.Tx, s saved, _ time.Time) error {
		var allowed bool
		if err := tx.QueryRow(ctx, "SELECT app.lock_editor($1,$2,$3,$4)", op.TenantID, op.PrincipalID, actor.Issuer, actor.Subject).Scan(&allowed); err != nil {
			return err
		}
		if !allowed {
			return denied
		}
		tag, err := tx.Exec(ctx, `UPDATE app.titles SET title=$1,revision=$2
  WHERE museum=$3 AND exhibition=$4 AND locale=$5 AND revision=$6`, i.Title, s.Revision, op.TenantID, i.Exhibition, i.Locale, i.Reviewed)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return stale
		}
		if err := h.notify(ctx, tx, notice{i.Exhibition, s.Change}); err != nil {
			return errors.Join(command.ErrEffectFailed, err)
		}
		return nil
	}
	replay := func(ctx context.Context, q idempotency.RowQuerier, receipt idempotency.Receipt) (saved, error) {
		s, err := rename.Format.DecodeResponse(receipt)
		if err != nil || !strict.ValidUUID(s.Change) {
			return saved{}, idempotency.ErrUnresolved
		}
		old, err := rename.Format.DecodeIntent(receipt)
		if err != nil || !old.valid() || s.Revision != old.Reviewed+1 {
			return saved{}, idempotency.ErrUnresolved
		}
		var allowed bool
		err = q.QueryRow(ctx, replayAccess, op.TenantID, op.PrincipalID, actor.Issuer, actor.Subject,
			i.Exhibition, i.Locale, old.Exhibition, old.Locale).Scan(&allowed)
		if err != nil {
			return saved{}, err
		}
		if !allowed {
			return saved{}, denied
		}
		if !rename.Equal(old, i) {
			return saved{}, idempotency.ErrMismatch
		}
		return s, nil
	}
	result, _, err := command.Run(ctx, h.db, command.Op[saved]{
		Scope:             op,
		Observation:       command.Observation{Denied: []error{denied}},
		CheckBeforeLookup: rename.Validate,
		PrepareCandidateTx: func(context.Context, pgx.Tx) (saved, idempotency.Receipt, error) {
			receipt, err := rename.Format.Encode(i, candidate)
			return candidate, receipt, err
		},
		ApplyWinnerTx: apply,
		Replay:        replay,
	})
	return result, err
}
