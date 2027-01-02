// Package exportjob submits, replays, and reads bounded asynchronous export
// runs backed by PostgreSQL and River.
package exportjob

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

// AcceptedStatus is the HTTP status recorded in idempotency receipts for
// accepted asynchronous export submissions.
const AcceptedStatus = http.StatusAccepted

// Command configures an idempotent export-submission workflow backed by
// receipts and app.export_runs.
type Command[T any] struct {
	// Profile defines the River queue, input validation, size cap, and result TTL.
	Profile Profile[T]
	// Operation names the idempotency operation scope.
	Operation string
	// Equal compares two decoded filters for replay intent matching.
	Equal func(T, T) bool
	// LockAccess rechecks and locks caller access inside the winning transaction.
	LockAccess func(context.Context, pgx.Tx, Actor, T) error
	// AuthorizeReplay verifies that actor may still replay the saved export run.
	AuthorizeReplay func(ctx context.Context, q idempotency.RowQuerier, actor Actor, runFilter T) error
	// Admit optionally enforces product quotas or admission rules in the winning transaction.
	Admit func(context.Context, pgx.Tx, Actor, T) error
	// EnqueueRelated optionally enqueues follow-up work in the same winning transaction.
	EnqueueRelated func(ctx context.Context, tx pgx.Tx, exportID string) error
	// Observation configures metrics and denied-error classification for command runs.
	Observation command.Observation
}

// Start submits or replays an idempotent export run for actor under key and
// filter, returning the export ID and idempotency outcome.
type Start[T any] func(context.Context, Actor, string, T) (string, idempotency.Outcome, error)

type acceptance struct {
	ID string `json:"export_id"`
}

// AttachCommand registers startup/readiness checks for export tables and
// idempotency receipts on life and returns an idempotent export starter.
// It fails with proc.ErrRegistration when configuration is invalid.
func AttachCommand[T any](life *proc.Scope, db postgres.Operation, c Command[T]) (Start[T], error) {
	format := idempotency.JSON[T, acceptance]{
		ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: AcceptedStatus,
	}
	if !idempotency.ValidOperation(c.Operation) || c.Equal == nil || c.LockAccess == nil || c.AuthorizeReplay == nil ||
		format.Validate() != nil || db.Validate() != nil {
		return nil, proc.ErrRegistration
	}
	c.Observation.Denied = slices.Clone(c.Observation.Denied)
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
		result, outcome, err := command.Run(ctx, db, command.Op[acceptance]{
			Scope: idempotency.Scope{
				TenantID: actor.TenantID, PrincipalID: actor.UserID, Operation: c.Operation, Key: key,
			},
			Observation:       c.Observation,
			CheckBeforeLookup: format.Validate,
			PrepareCandidateTx: func(context.Context, pgx.Tx) (acceptance, idempotency.Receipt, error) {
				candidate := acceptance{ID: uuid.NewV7().String()}
				receipt, err := format.Encode(filter, candidate)
				return candidate, receipt, err
			},
			ApplyWinnerTx: s.applyWinner,
			Replay: func(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt) (acceptance, error) {
				reply, err := format.DecodeResponse(saved)
				if err != nil {
					return acceptance{}, err
				}
				in, err := c.Profile.replayInput(ctx, q, actor, reply.ID)
				if err != nil {
					return acceptance{}, err
				}
				if in.Request == nil || *in.Request != s.binding {
					return acceptance{}, idempotency.ErrUnresolved
				}
				if err := c.AuthorizeReplay(ctx, q, actor, in.Filter); err != nil {
					return acceptance{}, err
				}
				original, err := format.DecodeIntent(saved)
				if err != nil || !c.Profile.Validate(original) || !c.Equal(in.Filter, original) {
					return acceptance{}, idempotency.ErrUnresolved
				}
				if !c.Equal(original, filter) {
					return acceptance{}, idempotency.ErrMismatch
				}
				return reply, nil
			},
		})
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

func (s *submission[T]) applyWinner(ctx context.Context, tx pgx.Tx, result acceptance, _ time.Time) error {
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

func requireReceipts(life *proc.Scope, pool *pgxpool.Pool) error {
	db := postgres.Observer{Pool: pool}
	checks := postgres.Checks{
		Schema: func(ctx context.Context) error {
			start := time.Now()
			err := command.CheckSchema(ctx, pool)
			return postgres.RequiredAccessError(ctx, db.Observe(ctx, "schema", start, err))
		},
		Access: func(ctx context.Context) error {
			start := time.Now()
			err := command.CheckAccess(ctx, pool)
			return postgres.RequiredAccessError(ctx, db.Observe(ctx, "ready", start, err))
		},
	}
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
