package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const rollbackTimeout = 100 * time.Millisecond

var (
	// ErrCommitAborted reports that a commit definitively did not take effect
	// (canceled before COMMIT, rolled back by PostgreSQL, safe-to-retry transport
	// failure, serialization failure, deadlock, or constraint violation).
	ErrCommitAborted = errors.New("postgres commit aborted")
	// ErrCommitUnknown reports that the COMMIT reply was lost or ambiguous after
	// transmission. Callers must not assume rollback and must recover against
	// authoritative database state.
	ErrCommitUnknown = errors.New("postgres commit outcome unknown")
)

type commitError struct {
	outcome error
	cause   error
}

func (e commitError) Error() string        { return e.outcome.Error() }
func (e commitError) Is(target error) bool { return target == e.outcome }
func (e commitError) Unwrap() error        { return e.cause }

// WorkContext derives a child context whose deadline is commitReserve earlier
// than op's deadline so transaction work stops with time left to commit.
func WorkContext(op context.Context, commitReserve time.Duration) (context.Context, context.CancelFunc) {
	deadline, ok := op.Deadline()
	if !ok || commitReserve <= 0 {
		return context.WithCancel(op)
	}
	return context.WithDeadline(op, deadline.Add(-commitReserve))
}

// Transact runs work in a transaction on pool, rolling back with a detached
// cleanup timeout on failure and committing via Commit.
func Transact(ctx context.Context, pool *pgxpool.Pool, work func(pgx.Tx) error) error {
	if pool == nil {
		return ErrTarget
	}
	return pool.AcquireFunc(ctx, func(conn *pgxpool.Conn) error {
		return transact(ctx, conn, pgx.TxOptions{}, work)
	})
}

// TransactWithWriteTimeouts behaves like Transact and applies the pool's
// READ COMMITTED write lock and statement timeouts via SET LOCAL.
func TransactWithWriteTimeouts(ctx context.Context, pool *pgxpool.Pool, work func(pgx.Tx) error) error {
	if pool == nil {
		return ErrTarget
	}
	return pool.AcquireFunc(ctx, func(conn *pgxpool.Conn) error {
		return transact(ctx, conn, connectionWriteOptions(conn), work)
	})
}

func transact(ctx context.Context, conn *pgxpool.Conn, opts pgx.TxOptions, work func(pgx.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() { _ = Rollback(ctx, tx) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := work(tx); err != nil {
		return err
	}
	return Commit(ctx, tx)
}

// Commit commits tx, records commit outcome metrics, and classifies errors as
// either ErrCommitAborted (definitely rolled back) or ErrCommitUnknown (commit
// reply lost or ambiguous). Both sentinels wrap the underlying cause.
func Commit(ctx context.Context, tx pgx.Tx) error {
	err := commit(ctx, tx)
	recordCommit(context.WithoutCancel(ctx), err)
	return err
}

func commit(ctx context.Context, tx pgx.Tx) error {
	if err := ctx.Err(); err != nil {
		return commitError{outcome: ErrCommitAborted, cause: err}
	}
	err := tx.Commit(ctx)
	if err == nil {
		return nil
	}
	if commitAborted(err) {
		return commitError{outcome: ErrCommitAborted, cause: err}
	}
	return commitError{outcome: ErrCommitUnknown, cause: err}
}

func commitAborted(err error) bool {
	if errors.Is(err, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(err) {
		return true
	}
	pg, ok := asPgError(err)
	return ok && (pg.Code == pgerrcode.SerializationFailure ||
		pg.Code == pgerrcode.DeadlockDetected || pgerrcode.IsIntegrityConstraintViolation(pg.Code))
}

// Rollback aborts tx using a detached 100ms cleanup timeout so rollback still
// executes after parent cancellation.
func Rollback(parent context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), rollbackTimeout)
	defer cancel()
	return tx.Rollback(cleanup)
}
