package exportjob

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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
	op := command.JSON[T, acceptance]{
		Operation:   c.Operation,
		Equal:       c.Equal,
		Observation: c.Observation,
		Format:      idempotency.JSON[T, acceptance]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: AcceptedStatus},
	}
	op.Observation.Denied = slices.Clone(c.Observation.Denied)
	if c.LockAccess == nil || c.AuthorizeReplay == nil || op.Validate() != nil || db.Validate() != nil {
		return nil, proc.ErrRegistration
	}
	insert, err := attach(life, db.Pool, c.Profile)
	if err != nil {
		return nil, err
	}
	if err := requireReceipts(life, db.Pool); err != nil {
		return nil, err
	}

	return func(ctx context.Context, actor Actor, key string, filter T) (string, idempotency.Outcome, error) {
		if !c.Profile.Validate(filter) {
			return "", "", command.ErrInvalid
		}
		s := submission[T]{
			command: &c, insert: insert, actor: actor, filter: filter,
			binding: request{Operation: c.Operation, Key: key},
		}
		scope := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.UserID, Key: key}
		candidate := acceptance{ID: uuid.NewV7().String()}
		result, outcome, err := op.Run(ctx, db, scope, filter, candidate, s.applyWinner, s.verifyReplay)
		return result.ID, outcome, err
	}, nil
}

type submission[T any] struct {
	command *Command[T]
	insert  insertRun[T]
	actor   Actor
	filter  T
	binding request
}

func (s *submission[T]) applyWinner(ctx context.Context, tx pgx.Tx, result acceptance) error {
	c := s.command
	if err := c.LockAccess(ctx, tx, s.actor, s.filter); err != nil {
		return err
	}
	if c.Admit != nil {
		if err := c.Admit(ctx, tx, s.actor, s.filter); err != nil {
			return err
		}
	}
	if err := s.insert(ctx, tx, result.ID, s.actor, s.filter, &s.binding); err != nil {
		return err
	}
	if c.EnqueueRelated != nil {
		return c.EnqueueRelated(ctx, tx, result.ID)
	}
	return nil
}

func (s *submission[T]) verifyReplay(ctx context.Context, q idempotency.RowQuerier, original T, result acceptance) error {
	c := s.command
	if !strict.ValidUUID(result.ID) || !c.Profile.Validate(original) {
		return idempotency.ErrUnresolved
	}
	if err := c.AuthorizeReplay(ctx, q, s.actor, original); err != nil {
		return err
	}
	return c.Profile.verify(ctx, q, s.actor, result.ID, func(in input[T]) bool {
		return in.Request != nil && *in.Request == s.binding && c.Equal(in.Filter, original)
	})
}

func requireReceipts(life *proc.Scope, pool *pgxpool.Pool) error {
	checks := command.WithReceipts(postgres.Observer{Pool: pool}, postgres.Checks{})
	var started atomic.Bool
	return life.Require(func(ctx context.Context) error {
		if started.Load() {
			return checks.Access(ctx)
		}
		if err := checks.Startup(ctx); err != nil {
			return err
		}
		started.Store(true)
		return nil
	})
}
