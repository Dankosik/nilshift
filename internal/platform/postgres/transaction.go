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

var (
	ErrCommitAborted = errors.New("postgres commit aborted")
	ErrCommitUnknown = errors.New("postgres commit outcome unknown")
)

type commitError struct {
	outcome error
	cause   error
}

func (e commitError) Error() string        { return e.outcome.Error() }
func (e commitError) Is(target error) bool { return target == e.outcome }
func (e commitError) Unwrap() error        { return e.cause }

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

type Operation struct {
	Observer
	WriteBudget
}

func (db Operation) Read[T any](ctx context.Context, phase string, query func(*pgx.Conn) (T, error)) (T, error) {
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
		return query(conn.Conn())
	}()
	if err := db.Observe(ctx, phase, start, err); err != nil {
		return zero, err
	}
	return value, nil
}

func (db Operation) Update[T any](parent context.Context, save func(context.Context, pgx.Tx) (T, error)) (T, error) {
	op, cancel := db.OperationContext(parent)
	defer cancel()
	return db.Write(op, nil, func(work context.Context, tx pgx.Tx) (T, bool, error) {
		value, err := save(work, tx)
		return value, err == nil, err
	})
}

func (db Operation) Write[T any](op context.Context,
	lookup func(ctx context.Context, conn *pgx.Conn) (value T, found bool, err error),
	save func(ctx context.Context, tx pgx.Tx) (value T, shouldCommit bool, err error),
) (T, error) {
	var zero T
	work, stop := WorkContext(op, db.CommitReserve)
	defer stop()
	conn, err := db.Acquire(work, db.AcquireTimeout, db.SlowAcquireThreshold)
	if err != nil {
		return zero, err
	}
	if lookup != nil {
		defer conn.Release()
		start := time.Now()
		value, found, err := lookup(work, conn.Conn())
		if err != nil || found {
			conn.Release()
			phase := "replay"
			if !found {
				phase = "lookup"
			}
			if err := db.Observe(work, phase, start, err); err != nil {
				return zero, err
			}
			return value, nil
		}
	}
	return write(op, work, conn, connectionWriteOptions(conn), db.Observer, save)
}

var defaultWriteOptions = writeOptions(defaultWriteLockTimeoutMs, defaultWriteStatementMs)

func connectionWriteOptions(conn *pgxpool.Conn) pgx.TxOptions {
	if opts, ok := conn.Conn().PgConn().CustomData()[writeOptionsKey].(pgx.TxOptions); ok {
		return opts
	}
	return defaultWriteOptions
}

const commitPhase = "commit"

func write[T any](op, work context.Context, conn writeConn,
	opts pgx.TxOptions,
	obs Observer,
	save func(context.Context, pgx.Tx) (T, bool, error),
) (result T, err error) {
	var tx pgx.Tx
	var committed bool
	phase, start := "begin", time.Now()
	defer func() {
		phaseElapsed := time.Since(start)
		ctx := work
		if phase == commitPhase || work.Err() == nil {
			ctx = context.WithoutCancel(op)
		}
		var cleanup error
		var rollbackElapsed time.Duration
		rollback := tx != nil && !committed
		if rollback {
			rollbackStart := time.Now()
			cleanup = Rollback(op, tx)
			rollbackElapsed = time.Since(rollbackStart)
		}
		conn.Release()
		if committed || (err != nil && phase == commitPhase) {
			_, outcome, cause := TechnicalOutcome(ctx, err)
			obs.emit(ctx, commitPhase, phaseElapsed, outcome, cause)
		} else if err != nil {
			err = obs.observe(ctx, phase, phaseElapsed, err)
		}
		if rollback && !errors.Is(cleanup, pgx.ErrTxClosed) {
			ctx := context.WithoutCancel(op)
			_, outcome, cause := TechnicalOutcome(ctx, cleanup)
			obs.emit(ctx, "rollback", rollbackElapsed, outcome, cause)
		}
	}()
	if err := work.Err(); err != nil {
		return result, err
	}
	tx, err = conn.BeginTx(work, opts)
	if err != nil {
		return result, err
	}
	phase, start = "write", time.Now()
	value, shouldCommit, err := save(work, tx)
	if err != nil {
		return result, err
	}
	obs.emit(work, phase, time.Since(start), "ok", "none")
	if !shouldCommit {
		return value, nil
	}
	phase, start = "before_commit", time.Now()
	if err := work.Err(); err != nil {
		return result, err
	}
	phase, start = commitPhase, time.Now()
	if err := Commit(op, tx); err != nil {
		return result, err
	}
	committed = true
	return value, nil
}

func Transact(ctx context.Context, pool *pgxpool.Pool, work func(pgx.Tx) error) error {
	if pool == nil {
		return ErrTarget
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	return transact(ctx, tx, work)
}

func TransactWithWriteTimeouts(ctx context.Context, pool *pgxpool.Pool, work func(pgx.Tx) error) error {
	if pool == nil {
		return ErrTarget
	}
	return pool.AcquireFunc(ctx, func(conn *pgxpool.Conn) error {
		tx, err := conn.BeginTx(ctx, connectionWriteOptions(conn))
		if err != nil {
			return err
		}
		return transact(ctx, tx, work)
	})
}

func transact(ctx context.Context, tx pgx.Tx, work func(pgx.Tx) error) error {
	defer func() { _ = Rollback(ctx, tx) }()
	if err := work(tx); err != nil {
		return err
	}
	return Commit(ctx, tx)
}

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
	if errors.Is(err, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(err) {
		return commitError{outcome: ErrCommitAborted, cause: err}
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil &&
		(pg.Code == pgerrcode.SerializationFailure || pg.Code == pgerrcode.DeadlockDetected || pgerrcode.IsIntegrityConstraintViolation(pg.Code)) {
		return commitError{outcome: ErrCommitAborted, cause: err}
	}
	return commitError{outcome: ErrCommitUnknown, cause: err}
}

func Rollback(parent context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 100*time.Millisecond)
	defer cancel()
	return tx.Rollback(cleanup)
}
