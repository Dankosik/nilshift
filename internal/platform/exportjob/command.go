package exportjob

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/strict"
)

const AcceptedStatus = http.StatusAccepted

type Command[T any] struct {
	Profile         Profile[T]
	Operation       string
	Equal           func(T, T) bool
	LockAccess      func(context.Context, pgx.Tx, Actor, T) error
	AuthorizeReplay func(context.Context, idempotency.RowQuerier, Actor, T) error
	Admit           func(context.Context, pgx.Tx, Actor, T) error
	EnqueueRelated  func(ctx context.Context, tx pgx.Tx, exportID string) error
	Observation     command.Observation
}

type Start[T any] func(context.Context, Actor, string, T) (string, idempotency.Outcome, error)

type acceptance struct {
	ID string `json:"export_id"`
}

func AttachCommand[T any](life *proc.Scope, db postgres.Operation, c Command[T]) (Start[T], error) {
	obs := c.Observation
	obs.Denied = slices.Clone(obs.Denied)
	op := command.JSON[T, acceptance]{
		Operation: c.Operation, Equal: c.Equal, Observation: obs,
		Format: idempotency.JSON[T, acceptance]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: AcceptedStatus},
	}
	if c.LockAccess == nil || c.AuthorizeReplay == nil || op.Validate() != nil || db.Validate() != nil {
		return nil, proc.ErrRegistration
	}
	insert, err := attach(life, db.Pool, c.Profile)
	if err != nil {
		return nil, err
	}
	checks := command.WithReceipts(postgres.Observer{Pool: db.Pool}, postgres.Checks{})
	var started atomic.Bool
	if err := life.Require(func(ctx context.Context) error {
		if started.Load() {
			return checks.Access(ctx)
		}
		if err := checks.Startup(ctx); err != nil {
			return err
		}
		started.Store(true)
		return nil
	}); err != nil {
		return nil, err
	}
	return func(ctx context.Context, a Actor, key string, f T) (string, idempotency.Outcome, error) {
		if !c.Profile.Validate(f) {
			return "", "", command.ErrInvalid
		}
		scope := idempotency.Scope{TenantID: a.TenantID, PrincipalID: a.UserID, Key: key}
		req := request{Operation: c.Operation, Key: key}
		result, outcome, err := op.Run(ctx, db, scope, f, acceptance{ID: uuid.NewV7().String()}, func(ctx context.Context, tx pgx.Tx, result acceptance) error {
			if err := c.LockAccess(ctx, tx, a, f); err != nil {
				return err
			}
			if c.Admit != nil {
				if err := c.Admit(ctx, tx, a, f); err != nil {
					return err
				}
			}
			if err := insert(ctx, tx, result.ID, a, f, &req); err != nil || c.EnqueueRelated == nil {
				return err
			}
			return c.EnqueueRelated(ctx, tx, result.ID)
		}, func(ctx context.Context, q idempotency.RowQuerier, original T, result acceptance) error {
			if !strict.ValidUUID(result.ID) || !c.Profile.Validate(original) {
				return idempotency.ErrUnresolved
			}
			if err := c.AuthorizeReplay(ctx, q, a, original); err != nil {
				return err
			}
			return c.Profile.verify(ctx, q, a, result.ID, func(in input[T]) bool {
				return in.Request != nil && *in.Request == req && c.Equal(in.Filter, original)
			})
		})
		return result.ID, outcome, err
	}, nil
}
