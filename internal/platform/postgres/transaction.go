package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/service/budget"
)

var (
	// ErrCommitAborted reports that a commit definitively did not take effect
	// (canceled before COMMIT, rolled back by PostgreSQL, safe-to-retry transport
	// failure, serialization failure, deadlock, or constraint violation).
	ErrCommitAborted = errors.New("postgres commit aborted")
	// ErrCommitUnknown reports that the COMMIT reply was lost or ambiguous after
	// transmission. Callers must not assume rollback and must recover against
	// authoritative database state.
	ErrCommitUnknown = errors.New("postgres commit outcome unknown")
	// ErrDecision reports that an Operation.Write callback returned an invalid Decision.
	ErrDecision = errors.New("invalid postgres transaction decision")
)

// Decision tells Operation.Write whether to commit the transaction or roll it
// back and return an existing value.
type Decision uint8

const (
	// CommitChanges commits the transaction and returns the callback's value.
	CommitChanges Decision = iota + 1
	// ReturnExisting rolls back the transaction and returns the callback's value.
	ReturnExisting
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

type writeConn interface {
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Release()
}

// Operation executes bounded, instrumented PostgreSQL reads and transactions
// against a pool with an Observer and WriteBudget.
type Operation struct {
	Observer
	WriteBudget
}

// Read acquires a connection under db.AcquireTimeout and executes query under
// limit, observing duration and outcome under phase.
func (db Operation) Read[T any](parent context.Context, phase string, limit time.Duration,
	query func(context.Context, *pgx.Conn) (T, error),
) (T, error) {
	ctx, cancel := budget.OperationContext(parent, limit)
	defer cancel()
	var zero T
	conn, err := db.Acquire(ctx, db.AcquireTimeout, db.SlowAcquireThreshold)
	if err != nil {
		return zero, err
	}
	start := time.Now()
	value, err := func() (T, error) {
		defer conn.Release()
		if err := ctx.Err(); err != nil {
			phase = "before_" + phase
			return zero, err
		}
		return query(ctx, conn.Conn())
	}()
	if err := db.Observe(ctx, phase, start, err); err != nil {
		return zero, err
	}
	return value, nil
}

// Update derives a bounded operation context from db.Timeout and runs save
// inside a write transaction that commits on nil error.
func (db Operation) Update[T any](parent context.Context, save func(context.Context, pgx.Tx) (T, error)) (T, error) {
	op, cancel := db.OperationContext(parent)
	defer cancel()
	return db.Write(op, nil, func(work context.Context, tx pgx.Tx) (T, Decision, error) {
		value, err := save(work, tx)
		return value, CommitChanges, err
	})
}

// Write runs an optional non-transactional lookup followed by a READ COMMITTED
// transaction configured with the pool's write lock and statement timeouts.
// Work stops db.CommitReserve before op's deadline so Commit runs under op.
// If lookup reports found, Write returns early without starting a transaction.
// If save returns ReturnExisting, the transaction is rolled back and value is
// returned; if CommitChanges, Commit distinguishes ErrCommitAborted from
// ErrCommitUnknown.
func (db Operation) Write[T any](op context.Context,
	lookup func(ctx context.Context, conn *pgx.Conn) (value T, found bool, err error),
	save func(ctx context.Context, tx pgx.Tx) (value T, decision Decision, err error),
) (T, error) {
	var zero T
	work, stop := WorkContext(op, db.CommitReserve)
	defer stop()
	conn, err := db.Acquire(work, db.AcquireTimeout, db.SlowAcquireThreshold)
	if err != nil {
		return zero, err
	}
	if lookup != nil {
		start := time.Now()
		value, found, err := lookupForWrite(work, conn, lookup)
		if found || err != nil {
			phase := "lookup"
			if found {
				phase = "replay"
			}
			if err := db.Observe(work, phase, start, err); err != nil {
				return zero, err
			}
			return value, nil
		}
	}
	return write(op, work, conn, connectionWriteOptions(conn), db.Observer, save)
}

func lookupForWrite[T any](ctx context.Context, conn *pgxpool.Conn,
	lookup func(context.Context, *pgx.Conn) (T, bool, error),
) (T, bool, error) {
	miss := false
	defer func() {
		if !miss {
			conn.Release()
		}
	}()
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, false, err
	}
	value, found, err := lookup(ctx, conn.Conn())
	miss = !found && err == nil
	return value, found, err
}

func write[T any](op, work context.Context, conn writeConn,
	opts pgx.TxOptions,
	obs Observer,
	save func(context.Context, pgx.Tx) (T, Decision, error),
) (result T, err error) {
	var tx pgx.Tx
	var technical bool
	phase, start := "begin", time.Now()
	defer func() {
		elapsed := time.Since(start)
		detached := context.WithoutCancel(op)
		workCtx := detached
		if work.Err() != nil {
			workCtx = work
		}
		rollbackElapsed, rollbackErr := releaseWrite(op, conn, tx)
		if technical {
			obs.emitTechnical(detached, phase, elapsed, err)
		} else if err != nil {
			err = obs.observe(workCtx, phase, elapsed, err)
		}
		if tx != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			obs.emitTechnical(detached, "rollback", rollbackElapsed, rollbackErr)
		}
	}()
	if err := work.Err(); err != nil {
		return result, err
	}
	tx, err = conn.BeginTx(work, opts)
	if err != nil {
		return result, err
	}
	if err := work.Err(); err != nil {
		return result, err
	}
	phase, start = "write", time.Now()
	value, decision, err := save(work, tx)
	if err != nil {
		return result, err
	}
	if decision != CommitChanges && decision != ReturnExisting {
		technical = true
		return result, ErrDecision
	}
	obs.emit(work, phase, time.Since(start), "ok", "none")
	if decision == ReturnExisting {
		return value, nil
	}
	phase, start = "before_commit", time.Now()
	if err := work.Err(); err != nil {
		return result, err
	}
	start = time.Now()
	err = Commit(op, tx)
	phase, technical = "commit", true
	if err != nil {
		return result, err
	}
	tx = nil
	return value, nil
}

func releaseWrite(ctx context.Context, conn writeConn, tx pgx.Tx) (time.Duration, error) {
	defer conn.Release()
	if tx == nil {
		return 0, nil
	}
	start := time.Now()
	err := Rollback(ctx, tx)
	return time.Since(start), err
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
	pg, _ := errors.AsType[*pgconn.PgError](err)
	return pg != nil && (pg.Code == pgerrcode.SerializationFailure ||
		pg.Code == pgerrcode.DeadlockDetected || pgerrcode.IsIntegrityConstraintViolation(pg.Code))
}

// Rollback aborts tx using a detached 100ms cleanup timeout so rollback still
// executes after parent cancellation.
func Rollback(parent context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 100*time.Millisecond)
	defer cancel()
	return tx.Rollback(cleanup)
}
