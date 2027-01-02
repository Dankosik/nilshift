package postgrestest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

const (
	barrierTimeout      = 500 * time.Millisecond
	barrierPollInterval = 5 * time.Millisecond
)

// ConcurrentHTTPWrites warms count connections in pool and dispatches requests
// concurrently through handler, holding them at a table SHARE lock barrier on
// control until all writers block before releasing them simultaneously.
func ConcurrentHTTPWrites(ctx context.Context, pool *pgxpool.Pool, control *pgx.Conn, table pgx.Identifier, handler http.Handler, requests ...*http.Request) ([]*httptest.ResponseRecorder, error) {
	if err := PrepareWriters(ctx, pool, len(requests)); err != nil {
		return nil, err
	}
	replies := make([]*httptest.ResponseRecorder, len(requests))
	err := ConcurrentWrites(ctx, control, table, len(requests), func(writer context.Context, i int) error {
		replies[i] = httptest.NewRecorder()
		handler.ServeHTTP(replies[i], requests[i].WithContext(writer))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return replies, nil
}

// PrepareWriters pre-warms count concurrent connections in pool so barrier
// races are not skewed by cold connection handshakes.
func PrepareWriters(ctx context.Context, pool *pgxpool.Pool, count int) error {
	if limit := pool.Stat().MaxConns(); count > int(limit) {
		return fmt.Errorf("need %d writer connections, pool allows %d", count, limit)
	}
	held := make([]*pgxpool.Conn, 0, count)
	defer func() {
		for _, conn := range held {
			conn.Release()
		}
	}()
	for i := range count {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return errors.Join(fmt.Errorf("prepare writer %d (%s)", i, barrierFailure(ctx, err)), ctx.Err())
		}
		held = append(held, conn)
	}
	return nil
}

// ConcurrentWrites runs count concurrent write callbacks synchronized at a
// SHARE table lock on control so all writers collide on RowExclusiveLock before
// the barrier rolls back.
func ConcurrentWrites(parent context.Context, control *pgx.Conn, table pgx.Identifier, count int, write func(context.Context, int) error) error {
	return concurrentWrites(parent, control, table, "SHARE", "RowExclusiveLock", count, write)
}

// ConcurrentLockingReads runs count concurrent locking-read callbacks
// synchronized at an EXCLUSIVE table lock on control so all readers collide on
// RowShareLock before the barrier rolls back.
func ConcurrentLockingReads(parent context.Context, control *pgx.Conn, table pgx.Identifier, count int, read func(context.Context, int) error) error {
	return concurrentWrites(parent, control, table, "EXCLUSIVE", "RowShareLock", count, read)
}

func concurrentWrites(parent context.Context, control *pgx.Conn, table pgx.Identifier, holdMode, waitMode string, count int, write func(context.Context, int) error) error {
	if count < 1 {
		return errors.New("expected at least one writer")
	}
	barrierCtx, stop := context.WithTimeout(parent, barrierTimeout)
	defer stop()
	tx, err := control.Begin(barrierCtx)
	if err != nil {
		return errors.Join(fmt.Errorf("begin write barrier (%s)", barrierFailure(barrierCtx, err)), barrierCtx.Err())
	}
	var workers sync.WaitGroup
	writerCtx, cancelWriters := context.WithCancel(parent)
	defer func() {
		cancelWriters()
		_ = postgres.Rollback(parent, tx)
		workers.Wait()
	}()
	relation := table.Sanitize()
	if _, err := tx.Exec(barrierCtx, "LOCK TABLE "+relation+" IN "+holdMode+" MODE"); err != nil {
		return errors.Join(fmt.Errorf("hold writes to %s (%s)", relation, barrierFailure(barrierCtx, err)), barrierCtx.Err())
	}
	done := make(chan error, count)
	for i := range count {
		workers.Go(func() {
			var failure error
			defer func() {
				if p := recover(); p != nil {
					failure = fmt.Errorf("writer %d panicked (%T)", i, p)
				}
				done <- errors.Join(failure, writerCtx.Err())
			}()
			if err := write(writerCtx, i); err != nil {
				failure = fmt.Errorf("writer %d failed (%T)", i, err)
			}
		})
	}
	if err := waitForBlockedWriters(barrierCtx, tx, relation, waitMode, count, done); err != nil {
		return err
	}
	if err := postgres.Rollback(writerCtx, tx); err != nil {
		return fmt.Errorf("release writes to %s (%s)", relation, barrierFailure(writerCtx, err))
	}
	for range count {
		if err := <-done; err != nil {
			return err
		}
	}
	return writerCtx.Err()
}

func barrierFailure(ctx context.Context, err error) string {
	_, cause := postgres.Classify(context.WithoutCancel(ctx), err)
	return fmt.Sprintf("%T, cause=%s", err, cause)
}

func waitForBlockedWriters(ctx context.Context, tx pgx.Tx, relation, mode string, count int, done <-chan error) error {
	const query = `SELECT count(DISTINCT pid) FROM pg_catalog.pg_locks
		WHERE locktype = 'relation' AND database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
		AND relation = $1::text::regclass AND mode = $2 AND NOT granted
		AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`
	ticker := time.NewTicker(barrierPollInterval)
	defer ticker.Stop()
	var waiting int
	for {
		if err := tx.QueryRow(ctx, query, relation, mode).Scan(&waiting); err != nil {
			return errors.Join(fmt.Errorf("observe writers on %s, last saw %d/%d (%s)", relation, waiting, count, barrierFailure(ctx, err)), ctx.Err())
		}
		if waiting > count {
			return fmt.Errorf("unexpected writers on %s: %d blocked, want %d", relation, waiting, count)
		}
		if waiting == count {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%d/%d writers blocked on %s: %w", waiting, count, relation, ctx.Err())
		case err := <-done:
			return errors.Join(fmt.Errorf("writer returned with %d/%d blocked on %s", waiting, count, relation), err)
		case <-ticker.C:
		}
	}
}
