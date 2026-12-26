package postgrestest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
)

func ConcurrentWrites(parent context.Context, control *pgx.Conn, table pgx.Identifier, count int, write func(context.Context, int) error) error {
	if count < 1 {
		return errors.New("expected at least one writer")
	}
	wait, stop := context.WithTimeout(parent, 500*time.Millisecond)
	defer stop()
	tx, err := control.Begin(wait)
	if err != nil {
		return errors.Join(fmt.Errorf("begin write barrier (%T)", err), wait.Err())
	}
	var workers sync.WaitGroup
	defer workers.Wait()
	defer func() { _ = postgres.Rollback(parent, tx) }()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	relation := table.Sanitize()
	if _, err := tx.Exec(wait, "LOCK TABLE "+relation+" IN SHARE MODE"); err != nil {
		return errors.Join(fmt.Errorf("hold writes to %s (%T)", relation, err), wait.Err())
	}
	done := make(chan error, count)
	for i := range count {
		workers.Go(func() {
			var failure error
			defer func() {
				if p := recover(); p != nil {
					failure = fmt.Errorf("writer %d panicked (%T)", i, p)
				}
				done <- errors.Join(failure, ctx.Err())
			}()
			if err := write(ctx, i); err != nil {
				failure = fmt.Errorf("writer %d failed (%T)", i, err)
			}
		})
	}
	if err := waitForWriters(wait, tx, relation, count, done); err != nil {
		return err
	}
	if err := postgres.Rollback(ctx, tx); err != nil {
		return fmt.Errorf("release writes to %s (%T)", relation, err)
	}
	for range count {
		if err := <-done; err != nil {
			return err
		}
	}
	return ctx.Err()
}

func waitForWriters(ctx context.Context, tx pgx.Tx, relation string, count int, done <-chan error) error {
	const query = `SELECT count(DISTINCT pid) FROM pg_catalog.pg_locks
		WHERE locktype = 'relation' AND database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
		AND relation = $1::text::regclass AND mode = 'RowExclusiveLock' AND NOT granted
		AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	var waiting int
	for {
		if err := tx.QueryRow(ctx, query, relation).Scan(&waiting); err != nil {
			return errors.Join(fmt.Errorf("observe writers on %s, last saw %d/%d (%T)", relation, waiting, count, err), ctx.Err())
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
