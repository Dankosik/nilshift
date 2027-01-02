package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/service/budget"
)

// ErrDecision reports that an Operation.Write callback returned an invalid Decision.
var ErrDecision = errors.New("invalid postgres transaction decision")

// Decision tells Operation.Write whether to commit the transaction or roll it
// back and return an existing value.
type Decision uint8

const (
	// CommitChanges commits the transaction and returns the callback's value.
	CommitChanges Decision = iota + 1
	// ReturnExisting rolls back the transaction and returns the callback's value.
	ReturnExisting
)

// WriteBudget pairs a write timeout budget with PostgreSQL operation binding.
type WriteBudget struct{ budget.Write }

// DefaultWriteBudget returns the platform default write budget.
func DefaultWriteBudget() WriteBudget {
	return WriteBudget{Write: budget.DefaultWrite()}
}

// Bind validates b against timeoutMillis and requires a non-nil observer.Pool
// before returning a bound Operation.
func (b WriteBudget) Bind(timeoutMillis int64, observer Observer) (Operation, error) {
	if err := b.ValidateTimeout(timeoutMillis); err != nil {
		return Operation{}, err
	}
	if observer.Pool == nil {
		return Operation{}, ErrTarget
	}
	return Operation{Observer: observer, WriteBudget: b}, nil
}

// Operation binds observer to b when b is valid, returning the zero Operation
// if b fails validation.
func (b WriteBudget) Operation(observer Observer) Operation {
	if b.Validate() != nil {
		return Operation{}
	}
	return Operation{Observer: observer, WriteBudget: b}
}

// Operation executes bounded, instrumented PostgreSQL reads and transactions
// against a pool with an Observer and WriteBudget.
type Operation struct {
	Observer
	WriteBudget
}

// OperationContext derives a child context bounded by db.Timeout.
func (db Operation) OperationContext(parent context.Context) (context.Context, context.CancelFunc) {
	return budget.OperationContext(parent, db.Timeout)
}

type leasedConn interface {
	Conn() *pgx.Conn
	Release()
}

type writeConn interface {
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Release()
}

// Read acquires a connection under db.AcquireTimeout and executes query under
// limit (reserving budget.CallerReserve from parent's deadline), observing
// duration and outcome under phase. Returns the zero value on error.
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
	return readOnConn(ctx, phase, conn, db.Observer, query)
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
		value, done, err := lookupOnConn(work, conn, db.Observer, lookup)
		if done {
			return value, err
		}
	}
	return write(op, work, conn, connectionWriteOptions(conn), db.Observer, save)
}

func snapshotContext(ctx context.Context, interrupted bool) context.Context {
	if interrupted {
		return ctx
	}
	return context.WithoutCancel(ctx)
}

func readOnConn[T any](ctx context.Context, phase string, conn leasedConn, obs Observer,
	query func(context.Context, *pgx.Conn) (T, error),
) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		conn.Release()
		return zero, obs.observe(ctx, "before_"+phase, 0, err)
	}
	var elapsed time.Duration
	var interrupted bool
	value, err := func() (T, error) {
		defer conn.Release()
		start := time.Now()
		v, qErr := query(ctx, conn.Conn())
		elapsed = time.Since(start)
		interrupted = ctx.Err() != nil
		return v, qErr
	}()
	if err := obs.observe(snapshotContext(ctx, interrupted), phase, elapsed, err); err != nil {
		return zero, err
	}
	return value, nil
}

func lookupOnConn[T any](work context.Context, conn leasedConn, obs Observer,
	lookup func(context.Context, *pgx.Conn) (T, bool, error),
) (T, bool, error) {
	var zero T
	if err := work.Err(); err != nil {
		conn.Release()
		return zero, true, obs.observe(work, phaseLookup, 0, err)
	}
	var elapsed time.Duration
	var interrupted bool
	value, found, err := func() (T, bool, error) {
		miss := false
		defer func() {
			if !miss {
				conn.Release()
			}
		}()
		start := time.Now()
		v, ok, lErr := lookup(work, conn.Conn())
		elapsed = time.Since(start)
		interrupted = work.Err() != nil
		miss = !ok && lErr == nil
		return v, ok, lErr
	}()
	if !found && err == nil {
		return zero, false, nil
	}
	phase := phaseLookup
	if found {
		phase = phaseReplay
	}
	if err := obs.observe(snapshotContext(work, interrupted), phase, elapsed, err); err != nil {
		return zero, true, err
	}
	return value, true, nil
}

type rollbackResult struct {
	elapsed time.Duration
	err     error
}

type txLease struct {
	conn writeConn
	tx   pgx.Tx
}

func (l *txLease) release(ctx context.Context) (rollbackResult, bool) {
	conn := l.conn
	if conn == nil {
		return rollbackResult{}, false
	}
	tx := l.tx
	l.conn = nil
	l.tx = nil
	defer conn.Release()
	if tx == nil {
		return rollbackResult{}, false
	}
	start := time.Now()
	err := Rollback(ctx, tx)
	if errors.Is(err, pgx.ErrTxClosed) {
		return rollbackResult{}, false
	}
	return rollbackResult{elapsed: time.Since(start), err: err}, true
}

func write[T any](op, work context.Context, conn writeConn,
	opts pgx.TxOptions,
	obs Observer,
	save func(context.Context, pgx.Tx) (T, Decision, error),
) (T, error) {
	var zero T
	detached := context.WithoutCancel(op)
	lease := txLease{conn: conn}
	emitRollback := func(rb rollbackResult, ok bool) {
		if ok {
			obs.emitTechnical(detached, phaseRollback, rb.elapsed, rb.err)
		}
	}
	defer func() {
		emitRollback(lease.release(op))
	}()

	failPhase := func(phase string, start time.Time, err error) error {
		elapsed := time.Since(start)
		workCtx := snapshotContext(work, work.Err() != nil)
		rb, rolledBack := lease.release(op)
		mapped := obs.observe(workCtx, phase, elapsed, err)
		emitRollback(rb, rolledBack)
		return mapped
	}
	finishTechnical := func(phase string, start time.Time, err error) error {
		elapsed := time.Since(start)
		rb, rolledBack := lease.release(op)
		obs.emitTechnical(detached, phase, elapsed, err)
		emitRollback(rb, rolledBack)
		return err
	}

	start := time.Now()
	if err := work.Err(); err != nil {
		return zero, failPhase(phaseBegin, start, err)
	}
	tx, err := conn.BeginTx(work, opts)
	if err != nil {
		return zero, failPhase(phaseBegin, start, err)
	}
	lease.tx = tx
	if err := work.Err(); err != nil {
		return zero, failPhase(phaseBegin, start, err)
	}

	start = time.Now()
	value, decision, err := save(work, tx)
	if err != nil {
		return zero, failPhase(phaseWrite, start, err)
	}
	if decision != CommitChanges && decision != ReturnExisting {
		return zero, finishTechnical(phaseWrite, start, ErrDecision)
	}
	obs.emit(work, phaseWrite, time.Since(start), outcomeOK, causeNone)
	if decision == ReturnExisting {
		return value, nil
	}

	start = time.Now()
	if err := work.Err(); err != nil {
		return zero, failPhase(phaseBeforeCommit, start, err)
	}

	start = time.Now()
	err = Commit(op, tx)
	if err == nil {
		lease.tx = nil
	}
	if err := finishTechnical(phaseCommit, start, err); err != nil {
		return zero, err
	}
	return value, nil
}
