package exportjob

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

// Access reports whether an actor may read run status and download bytes.
type Access struct {
	// Status permits reading export status metadata.
	Status bool
	// Download permits downloading unexpired result bytes and advertising download availability.
	Download bool
}

// Policy evaluates current read and download rights inside the read transaction.
type Policy[T any] func(ctx context.Context, tx pgx.Tx, actor Actor, filter T) (Access, error)

// Runs reads export run status and result bytes while rechecking Policy on
// every call.
type Runs[T any] struct {
	pool    *pgxpool.Pool
	profile Profile[T]
	policy  Policy[T]
}

// Status describes the lifecycle state, timestamps, size, and download
// availability of an export run.
type Status struct {
	// State is one of StatePending, StateSucceeded, or StateFailed.
	State string
	// FailureCode is one of the Failure* constants when State is StateFailed, or empty otherwise.
	FailureCode string
	// CreatedAt is the database timestamp when the export run was accepted.
	CreatedAt time.Time
	// SnapshotAt is the timestamp when the publishing worker captured the snapshot, if succeeded.
	SnapshotAt *time.Time
	// FinalizedAt is the timestamp when the run reached StateSucceeded or StateFailed.
	FinalizedAt *time.Time
	// ExpiresAt is the timestamp after which result bytes are no longer downloadable, if succeeded.
	ExpiresAt *time.Time
	// SizeBytes is the byte length of the generated file, if succeeded.
	SizeBytes *int64
	// Available reports whether the succeeded run has not yet reached ExpiresAt.
	Available bool
	// CanDownload reports whether the file is Available and Policy granted Download.
	CanDownload bool
}

var (
	// ErrNotReady indicates the export run has not reached StateSucceeded.
	ErrNotReady = errors.New("export not ready")
	// ErrExpired indicates the succeeded export has passed its expiration time.
	ErrExpired = errors.New("export file expired")
	// ErrUnavailable indicates an unexpired succeeded run has missing result bytes.
	ErrUnavailable = errors.New("export bytes missing before expiration")
)

const (
	ownedRunClause = ` FROM app.export_runs WHERE export_id = $1 AND tenant_id = $2 AND user_id = $3`

	loadInputSQL = `SELECT intent_version, input` + ownedRunClause

	selectStatusSQL = `SELECT status, coalesce(failure_code, ''), created_at, snapshot_at, finalized_at,
		expires_at, size_bytes, coalesce(expires_at > clock_timestamp(), false), result_bytes IS NULL` + ownedRunClause

	selectFileSQL = `WITH run AS (
		SELECT status, expires_at <= clock_timestamp() AS expired, result_bytes` + ownedRunClause + `
	)
	SELECT status, coalesce(expired, false), CASE WHEN NOT expired THEN result_bytes END FROM run`
)

// Open constructs a Runs reader bound to pool, profile p, and access policy.
func Open[T any](pool *pgxpool.Pool, p Profile[T], policy Policy[T]) (*Runs[T], error) {
	if pool == nil || !p.Valid() || policy == nil {
		return nil, postgres.ErrTarget
	}
	return &Runs[T]{pool: pool, profile: p, policy: policy}, nil
}

func (p Profile[T]) load(ctx context.Context, q idempotency.RowQuerier, actor Actor, id string) (storedInput[T], error) {
	if !validRunKey(id, actor) {
		return storedInput[T]{}, postgres.ErrTarget
	}
	var version int64
	var raw []byte
	if err := q.QueryRow(ctx, loadInputSQL, id, actor.TenantID, actor.UserID).Scan(&version, &raw); err != nil {
		return storedInput[T]{}, err
	}
	return p.decode(version, raw)
}

// CheckSubmittedFilter verifies that a direct Submit run owned by actor has no
// command request binding and satisfies matches; mismatches return
// idempotency.ErrUnresolved.
func (p Profile[T]) CheckSubmittedFilter(ctx context.Context, q idempotency.RowQuerier, actor Actor, id string, matches func(T) bool) error {
	if !p.Valid() || q == nil || matches == nil {
		return idempotency.ErrUnresolved
	}
	in, err := p.replayInput(ctx, q, actor, id)
	if err != nil {
		return err
	}
	if in.Request != nil || !matches(in.Filter) {
		return idempotency.ErrUnresolved
	}
	return nil
}

func (p Profile[T]) replayInput(ctx context.Context, q idempotency.RowQuerier, actor Actor, id string) (storedInput[T], error) {
	in, err := p.load(ctx, q, actor, id)
	if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, postgres.ErrTarget) {
		return storedInput[T]{}, idempotency.ErrUnresolved
	}
	return in, err
}

func (r *Runs[T]) read(ctx context.Context, actor Actor, id string, query func(pgx.Tx, Access) error) error {
	if r == nil || r.policy == nil || !validRunKey(id, actor) {
		return postgres.ErrTarget
	}
	return postgres.Transact(ctx, r.pool, func(tx pgx.Tx) error {
		in, err := r.profile.load(ctx, tx, actor, id)
		if err != nil {
			return err
		}
		access, err := r.policy(ctx, tx, actor, in.Filter)
		if err != nil {
			return err
		}
		if !access.Status {
			return pgx.ErrNoRows
		}
		return query(tx, access)
	})
}

// Status loads the current export status for actor and id after rechecking
// Policy. Missing runs or revoked status access return pgx.ErrNoRows; missing
// bytes on an unexpired run return ErrUnavailable.
func (r *Runs[T]) Status(ctx context.Context, actor Actor, id string) (Status, error) {
	var status Status
	err := r.read(ctx, actor, id, func(tx pgx.Tx, access Access) error {
		var bytesMissing bool
		err := tx.QueryRow(ctx, selectStatusSQL, id, actor.TenantID, actor.UserID).Scan(
			&status.State, &status.FailureCode, &status.CreatedAt,
			&status.SnapshotAt, &status.FinalizedAt, &status.ExpiresAt,
			&status.SizeBytes, &status.Available, &bytesMissing,
		)
		if err != nil {
			return err
		}
		if status.Available && bytesMissing {
			return ErrUnavailable
		}
		status.CanDownload = status.Available && access.Download
		return nil
	})
	if err != nil {
		return Status{}, err
	}
	return status, nil
}

// File returns the generated export bytes for actor and id after rechecking
// download access. It returns pgx.ErrNoRows when missing or unauthorized,
// ErrNotReady before completion, ErrExpired after ExpiresAt, and
// ErrUnavailable if bytes are absent before expiration.
func (r *Runs[T]) File(ctx context.Context, actor Actor, id string) ([]byte, error) {
	var file []byte
	err := r.read(ctx, actor, id, func(tx pgx.Tx, access Access) error {
		if !access.Download {
			return pgx.ErrNoRows
		}
		var state string
		var expired bool
		err := tx.QueryRow(ctx, selectFileSQL, id, actor.TenantID, actor.UserID).Scan(&state, &expired, &file)
		switch {
		case err != nil:
			return err
		case state != StateSucceeded:
			return ErrNotReady
		case expired:
			return ErrExpired
		case file == nil:
			return ErrUnavailable
		default:
			return nil
		}
	})
	if err != nil {
		return nil, err
	}
	return file, nil
}
