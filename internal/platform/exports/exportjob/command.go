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
	Equal func(a, b T) bool
	// LockAccess rechecks and locks caller access inside the winning transaction.
	LockAccess func(ctx context.Context, tx pgx.Tx, actor Actor, filter T) error
	// AuthorizeReplay verifies that actor may still replay the saved export run.
	AuthorizeReplay func(ctx context.Context, q idempotency.RowQuerier, actor Actor, runFilter T) error
	// Admit optionally enforces product quotas or admission rules in the winning transaction.
	Admit func(ctx context.Context, tx pgx.Tx, actor Actor, filter T) error
	// EnqueueRelated optionally enqueues follow-up work in the same winning transaction.
	EnqueueRelated func(ctx context.Context, tx pgx.Tx, exportID string) error
	// Observation configures metrics and denied-error classification for command runs.
	Observation command.Observation
}

func (c Command[T]) valid() bool {
	return c.Profile.Valid() &&
		idempotency.ValidOperation(c.Operation) &&
		c.Equal != nil &&
		c.LockAccess != nil &&
		c.AuthorizeReplay != nil
}

// Start submits or replays an idempotent export run for actor under key and
// filter, returning the export ID and idempotency outcome.
type Start[T any] func(ctx context.Context, actor Actor, key string, filter T) (string, idempotency.Outcome, error)

type acceptance struct {
	ID string `json:"export_id"`
}

func acceptanceFormat[T any]() idempotency.JSON[T, acceptance] {
	return idempotency.JSON[T, acceptance]{
		ComparisonVersion: 1,
		ResponseVersion:   1,
		HTTPStatus:        AcceptedStatus,
	}
}

// AttachCommand registers startup/readiness checks for export tables and
// idempotency receipts on life and returns an idempotent export starter.
// It fails with proc.ErrRegistration when configuration is invalid.
func AttachCommand[T any](life *proc.Scope, db postgres.Operation, c Command[T]) (Start[T], error) {
	if !c.valid() || db.Validate() != nil {
		return nil, proc.ErrRegistration
	}
	c.Observation.Denied = slices.Clone(c.Observation.Denied)
	writer, err := attachWriter(life, db.Pool, c.Profile)
	if err != nil {
		return nil, err
	}
	if err := requireReceipts(life, db.Pool); err != nil {
		return nil, err
	}
	starter := &commandStarter[T]{
		db:      db,
		command: c,
		format:  acceptanceFormat[T](),
		writer:  writer,
	}
	return starter.start, nil
}

type commandStarter[T any] struct {
	db      postgres.Operation
	command Command[T]
	format  idempotency.JSON[T, acceptance]
	writer  runWriter[T]
}

func (cs *commandStarter[T]) start(ctx context.Context, actor Actor, key string, filter T) (string, idempotency.Outcome, error) {
	sub := submission[T]{
		command: &cs.command,
		format:  cs.format,
		writer:  cs.writer,
		actor:   actor,
		filter:  filter,
		binding: requestBinding{Operation: cs.command.Operation, Key: key},
	}
	result, outcome, err := command.Run(ctx, cs.db, command.Op[acceptance]{
		Scope: idempotency.Scope{
			TenantID:    actor.TenantID,
			PrincipalID: actor.UserID,
			Operation:   cs.command.Operation,
			Key:         key,
		},
		Observation:        cs.command.Observation,
		CheckBeforeLookup:  sub.validateFilter,
		PrepareCandidateTx: sub.prepareCandidate,
		ApplyWinnerTx:      sub.applyWinner,
		Replay:             sub.replay,
	})
	return result.ID, outcome, err
}

type submission[T any] struct {
	command *Command[T]
	format  idempotency.JSON[T, acceptance]
	writer  runWriter[T]
	actor   Actor
	filter  T
	binding requestBinding
}

func (s *submission[T]) validateFilter() error {
	if !s.command.Profile.Validate(s.filter) {
		return command.ErrInvalid
	}
	return nil
}

func (s *submission[T]) prepareCandidate(context.Context, pgx.Tx) (acceptance, idempotency.Receipt, error) {
	candidate := acceptance{ID: uuid.NewV7().String()}
	receipt, err := s.format.Encode(s.filter, candidate)
	return candidate, receipt, err
}

func (s *submission[T]) replay(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt) (acceptance, error) {
	c := s.command
	authorize := func(reply acceptance) (func(T) bool, error) {
		in, err := c.Profile.replayInput(ctx, q, s.actor, reply.ID)
		if err != nil {
			return nil, err
		}
		if in.Request == nil || *in.Request != s.binding {
			return nil, idempotency.ErrUnresolved
		}
		if err := c.AuthorizeReplay(ctx, q, s.actor, in.Filter); err != nil {
			return nil, err
		}
		return func(original T) bool {
			return c.Profile.Validate(original) && c.Equal(in.Filter, original)
		}, nil
	}
	matchIncoming := func(original T) bool {
		return c.Equal(original, s.filter)
	}
	return s.format.Replay(saved, authorize, matchIncoming)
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
	if err := s.writer.insert(ctx, tx, result.ID, s.actor, s.filter, &s.binding); err != nil {
		return err
	}
	if c.EnqueueRelated != nil {
		return c.EnqueueRelated(ctx, tx, result.ID)
	}
	return nil
}

func requireReceipts(life *proc.Scope, pool *pgxpool.Pool) error {
	checks := command.ReceiptChecks(postgres.Observer{Pool: pool})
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
