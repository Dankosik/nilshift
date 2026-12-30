package command

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

type JSON[I, T any] struct {
	Operation   string
	Format      idempotency.JSON[I, T]
	Equal       func(I, I) bool
	Observation Observation
}

type Attempt[I, T any] struct {
	TenantID, PrincipalID, Key string
	Intent                     I
	Candidate                  T
	ApplyTx                    func(ctx context.Context, tx pgx.Tx, intent I, candidate T, acceptedAt time.Time) error
	LoadAuthorizedIntent       func(context.Context, idempotency.RowQuerier, T) (I, error)
}

type Result[T any] struct {
	body     T
	status   int
	replayed bool
}

func (r Result[T]) Body() T        { return r.body }
func (r Result[T]) Status() int    { return r.status }
func (r Result[T]) Replayed() bool { return r.replayed }

func EqualValues[I comparable](a, b I) bool { return a == b }

func (j JSON[I, T]) Validate() error {
	if !idempotency.ValidOperation(j.Operation) || j.Equal == nil {
		return ErrInvalid
	}
	if err := j.Format.Validate(); err != nil {
		return err
	}
	if j.Format.HTTPStatus == http.StatusNoContent || j.Format.HTTPStatus == http.StatusResetContent {
		return ErrInvalid
	}
	return nil
}

func (j JSON[I, T]) Do(ctx context.Context, db postgres.Operation, a Attempt[I, T]) (Result[T], error) {
	body, outcome, err := Run(ctx, db, Op[T]{
		Scope:       idempotency.Scope{TenantID: a.TenantID, PrincipalID: a.PrincipalID, Key: a.Key, Operation: j.Operation},
		Observation: j.Observation,
		CheckBeforeLookup: func() error {
			if a.ApplyTx == nil || a.LoadAuthorizedIntent == nil {
				return ErrInvalid
			}
			return j.Validate()
		},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (T, idempotency.Receipt, error) {
			receipt, err := j.Format.Encode(a.Intent, a.Candidate)
			return a.Candidate, receipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, candidate T, acceptedAt time.Time) error {
			return a.ApplyTx(ctx, tx, a.Intent, candidate, acceptedAt)
		},
		Replay: func(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt) (T, error) {
			var zero T
			savedResponse, err := j.Format.DecodeResponse(saved)
			if err != nil {
				return zero, err
			}
			original, err := a.LoadAuthorizedIntent(ctx, q, savedResponse)
			if err != nil {
				return zero, err
			}
			savedIntent, err := j.Format.DecodeIntent(saved)
			if err != nil || !j.Equal(savedIntent, original) {
				return zero, idempotency.ErrUnresolved
			}
			if !j.Equal(savedIntent, a.Intent) {
				return zero, idempotency.ErrMismatch
			}
			return savedResponse, nil
		},
	})
	if err != nil {
		return Result[T]{}, err
	}
	return Result[T]{body: body, status: j.Format.HTTPStatus, replayed: outcome.IsReplay()}, nil
}
