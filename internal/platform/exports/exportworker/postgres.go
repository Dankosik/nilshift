package exportworker

import (
	"context"
	"encoding/csv"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/postgres"
)

// WriteSnapshot writes export content for actor and filter from a read-only
// repeatable-read transaction tx into dst.
type WriteSnapshot[T any] func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, filter T, dst io.Writer) error

// PostgresSnapshot adapts write into a Snapshot executed inside a PostgreSQL
// RepeatableRead ReadOnly transaction, returning the transaction's
// statement_timestamp as the snapshot time. It returns nil if pool or write is
// nil.
func PostgresSnapshot[T any](pool *pgxpool.Pool, write WriteSnapshot[T]) Snapshot[T] {
	if pool == nil || write == nil {
		return nil
	}
	return func(ctx context.Context, actor exportjob.Actor, filter T, dst io.Writer) (time.Time, error) {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			return time.Time{}, err
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		var snapshotAt time.Time
		if err := tx.QueryRow(ctx, "SELECT statement_timestamp()").Scan(&snapshotAt); err != nil {
			return time.Time{}, err
		}
		if err := write(ctx, tx, actor, filter, dst); err != nil {
			return time.Time{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return time.Time{}, err
		}
		return snapshotAt, nil
	}
}

// CSV adapts a csv.Writer callback into a WriteSnapshot, flushing and
// returning any writer error before returning. It returns nil if write is nil.
func CSV[T any](write func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, filter T, w *csv.Writer) error) WriteSnapshot[T] {
	if write == nil {
		return nil
	}
	return func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, filter T, dst io.Writer) error {
		writer := csv.NewWriter(dst)
		if err := write(ctx, tx, actor, filter, writer); err != nil {
			return err
		}
		writer.Flush()
		return writer.Error()
	}
}
