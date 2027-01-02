package command

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

// JSON configures a typed JSON receipt command backed by app.request_receipt.
// Unlike Run (which leaves receipt encoding and replay verification to the
// caller) and RunHistory (which uses product tables instead of receipts), JSON
// encodes I and T with Format and verifies saved receipts against both
// authoritative product state and the incoming intent on replay.
type JSON[I, T any] struct {
	// Operation is the bounded lowercase operation name stored in the receipt key.
	Operation string
	// Format defines versions and 2xx HTTPStatus (204 and 205 are rejected).
	Format idempotency.JSON[I, T]
	// Equal compares two intents for replay equivalence.
	Equal func(I, I) bool
	// Observation configures outcome logging and domain error classification.
	Observation Observation
}

// Attempt supplies per-request inputs and callbacks for JSON.Do.
type Attempt[I, T any] struct {
	// TenantID is the canonical nonzero UUID identifying the owning tenant.
	TenantID string
	// PrincipalID is the canonical nonzero UUID identifying the acting principal.
	PrincipalID string
	// Key is the canonical nonzero UUID idempotency key for this request.
	Key string
	// Intent captures the normalized request intent stored and compared on replay.
	Intent I
	// Candidate is the response body stored if this attempt wins election.
	Candidate T
	// ApplyTx persists business changes and mandatory effects inside the winning
	// transaction. acceptedAt is PostgreSQL's clock_timestamp() returned by
	// inserting the receipt row. Wrap mandatory effect errors with Required.
	ApplyTx func(ctx context.Context, tx pgx.Tx, intent I, candidate T, acceptedAt time.Time) error
	// LoadAuthorizedIntent rechecks current caller access and loads the original
	// intent from authoritative product state for saved response T. If the saved
	// receipt disagrees with authoritative state, Do returns idempotency.ErrUnresolved.
	LoadAuthorizedIntent func(context.Context, idempotency.RowQuerier, T) (I, error)
}

// Result holds the confirmed body, HTTP status, and replay flag produced by JSON.Do.
type Result[T any] struct {
	body     T
	status   int
	replayed bool
}

// Body returns the confirmed response value.
func (r Result[T]) Body() T { return r.body }

// Status returns the configured 2xx HTTP status code (0 on the zero Result).
func (r Result[T]) Status() int { return r.status }

// Replayed reports whether the result came from an earlier or concurrent winning write.
func (r Result[T]) Replayed() bool { return r.replayed }

// EqualValues compares comparable intents with == for JSON.Equal.
func EqualValues[I comparable](a, b I) bool { return a == b }

// Validate checks Operation, Equal, and Format, additionally rejecting 204 and
// 205 statuses that cannot carry a JSON response body.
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

// Do executes a typed JSON receipt command, returning the winning Result[T].
// On replay, Do decodes the stored response, calls LoadAuthorizedIntent to
// verify access and authoritative consistency, and compares the saved intent
// against a.Intent (returning idempotency.ErrMismatch on difference).
func (j JSON[I, T]) Do(ctx context.Context, db postgres.Operation, a Attempt[I, T]) (Result[T], error) {
	body, outcome, err := Run(ctx, db, Op[T]{
		Scope: idempotency.Scope{
			TenantID:    a.TenantID,
			PrincipalID: a.PrincipalID,
			Operation:   j.Operation,
			Key:         a.Key,
		},
		Observation: j.Observation,
		CheckBeforeLookup: func() error {
			if a.ApplyTx == nil || a.LoadAuthorizedIntent == nil {
				return ErrInvalid
			}
			return j.Validate()
		},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (T, idempotency.Receipt, error) {
			receipt, err := j.Format.Encode(a.Intent, a.Candidate)
			if err != nil {
				var zero T
				return zero, idempotency.Receipt{}, err
			}
			return a.Candidate, receipt, nil
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, candidate T, acceptedAt time.Time) error {
			return a.ApplyTx(ctx, tx, a.Intent, candidate, acceptedAt)
		},
		Replay: func(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt) (T, error) {
			return j.replay(ctx, q, saved, a)
		},
	})
	if err != nil {
		return Result[T]{}, err
	}
	return Result[T]{
		body:     body,
		status:   j.Format.HTTPStatus,
		replayed: outcome.IsReplay(),
	}, nil
}

func (j JSON[I, T]) replay(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt, a Attempt[I, T]) (T, error) {
	authorize := func(savedResponse T) (func(I) bool, error) {
		original, err := a.LoadAuthorizedIntent(ctx, q, savedResponse)
		if err != nil {
			return nil, err
		}
		return func(savedIntent I) bool {
			return j.Equal(savedIntent, original)
		}, nil
	}
	matchIncoming := func(savedIntent I) bool {
		return j.Equal(savedIntent, a.Intent)
	}
	return j.Format.Replay(saved, authorize, matchIncoming)
}
