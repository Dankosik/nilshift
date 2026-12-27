package exportjob

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

type (
	Actor         struct{ TenantID, UserID string }
	Access        struct{ Status, Download bool }
	Policy[T any] func(context.Context, pgx.Tx, Actor, T) (Access, error)
)

type Runs[T any] struct {
	pool    *pgxpool.Pool
	profile Profile[T]
	policy  Policy[T]
}

type Status struct {
	State, FailureCode                 string
	CreatedAt                          time.Time
	SnapshotAt, FinalizedAt, ExpiresAt *time.Time
	SizeBytes                          *int64
	Available                          bool
}

var (
	ErrNotReady    = errors.New("export not ready")
	ErrExpired     = errors.New("export file expired")
	ErrUnavailable = errors.New("export bytes missing before expiration")
)

func Open[T any](pool *pgxpool.Pool, p Profile[T], policy Policy[T]) (*Runs[T], error) {
	if pool == nil || !p.Valid() || policy == nil {
		return nil, postgres.ErrTarget
	}
	return &Runs[T]{pool, p, policy}, nil
}

const owned = ` FROM app.export_runs WHERE export_id=$1 AND tenant_id=$2 AND user_id=$3`

func (r *Runs[T]) read(ctx context.Context, actor Actor, id string, query func(pgx.Tx, Access) error) error {
	if r == nil || r.policy == nil {
		return postgres.ErrTarget
	}
	return postgres.Transact(ctx, r.pool, func(tx pgx.Tx) error {
		var version int64
		var raw []byte
		if err := tx.QueryRow(ctx, `SELECT intent_version,input`+owned, id, actor.TenantID, actor.UserID).Scan(&version, &raw); err != nil {
			return err
		}
		filter, _, err := r.profile.Restore(version, raw)
		if err != nil {
			return err
		}
		access, err := r.policy(ctx, tx, actor, filter)
		if err != nil {
			return err
		}
		if !access.Status {
			return pgx.ErrNoRows
		}
		return query(tx, access)
	})
}

func (r *Runs[T]) Status(ctx context.Context, actor Actor, id string) (Status, error) {
	var s Status
	err := r.read(ctx, actor, id, func(tx pgx.Tx, a Access) error {
		var live, missing bool
		err := tx.QueryRow(ctx, `SELECT status,coalesce(failure_code,''),created_at,snapshot_at,finalized_at,
 expires_at,size_bytes,coalesce(expires_at>clock_timestamp(),false),result_bytes IS NULL`+owned, id, actor.TenantID, actor.UserID).
			Scan(&s.State, &s.FailureCode, &s.CreatedAt, &s.SnapshotAt, &s.FinalizedAt, &s.ExpiresAt, &s.SizeBytes, &live, &missing)
		if err != nil {
			return err
		}
		if live && missing {
			return ErrUnavailable
		}
		s.Available = live && a.Download
		return nil
	})
	if err != nil {
		return Status{}, err
	}
	return s, nil
}

func (r *Runs[T]) File(ctx context.Context, actor Actor, id string) ([]byte, error) {
	var file []byte
	err := r.read(ctx, actor, id, func(tx pgx.Tx, a Access) error {
		if !a.Download {
			return pgx.ErrNoRows
		}
		var state string
		var expired bool
		err := tx.QueryRow(ctx, `WITH run AS (SELECT status,expires_at<=clock_timestamp() AS expired,result_bytes`+owned+`)
 SELECT status,coalesce(expired,false),CASE WHEN NOT expired THEN result_bytes END FROM run`, id, actor.TenantID, actor.UserID).Scan(&state, &expired, &file)
		switch {
		case err != nil:
			return err
		case state != "succeeded":
			return ErrNotReady
		case expired:
			return ErrExpired
		case file == nil:
			return ErrUnavailable
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return file, nil
}
