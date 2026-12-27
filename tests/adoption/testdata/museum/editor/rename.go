package main

import (
	"context"
	"errors"
	"math"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.org/museum/internal/catalog"
	"example.org/museum/internal/platform/idempotency"
	"example.org/museum/internal/platform/idempotency/command"
	"example.org/museum/internal/platform/identity/bearer"
	"example.org/museum/internal/platform/service/strict"
	"example.org/museum/internal/platform/web"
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
		Operation:   "exhibitions.rename",
		Equal:       command.EqualValues[intent],
		Format:      idempotency.JSON[intent, saved]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusOK},
		Observation: command.Observation{Denied: []error{denied}},
	}
)

func (h *editor) rename(ctx context.Context, actor identity.Access, key string, i intent) (saved, error) {
	if !i.valid() {
		return saved{}, web.StatusError(http.StatusBadRequest)
	}
	op := idempotency.Scope{Key: key}
	err := h.db.Pool.QueryRow(ctx, `SELECT museum,editor FROM app.titles JOIN app.editors USING(museum)
 WHERE exhibition=$1 AND locale=$2 AND issuer=$3 AND subject=$4`, i.Exhibition, i.Locale, actor.Issuer, actor.Subject).Scan(&op.TenantID, &op.PrincipalID)
	if err != nil {
		return saved{}, err
	}

	plan := func(context.Context, pgx.Tx) (saved, error) { return saved{uuid.NewV7().String(), i.Reviewed + 1}, nil }
	apply := func(ctx context.Context, tx pgx.Tx, s saved) error {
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
	replay := func(ctx context.Context, q idempotency.RowQuerier, old intent, s saved) error {
		if !old.valid() || !strict.ValidUUID(s.Change) || s.Revision != old.Reviewed+1 {
			return idempotency.ErrUnresolved
		}
		var allowed bool
		err := q.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.editors e JOIN app.titles requested USING (museum) JOIN app.titles original USING (museum)
  WHERE e.museum=$1 AND editor=$2 AND issuer=$3 AND subject=$4 AND requested.exhibition=$5 AND requested.locale=$6
  AND original.exhibition=$7 AND original.locale=$8)`, op.TenantID, op.PrincipalID, actor.Issuer, actor.Subject, i.Exhibition, i.Locale, old.Exhibition, old.Locale).Scan(&allowed)
		if err != nil {
			return err
		}
		if !allowed {
			return denied
		}
		return nil
	}
	result, _, err := rename.Run(ctx, h.db, op, i, plan, apply, replay)
	return result, err
}
