package exportworker

import (
	"context"
	"encoding/csv"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/postgres"
)

type WriteSnapshot[T any] func(context.Context, pgx.Tx, exportjob.Actor, T, io.Writer) error

func PostgresSnapshot[T any](pool *pgxpool.Pool, write WriteSnapshot[T]) Snapshot[T] {
	if pool == nil || write == nil {
		return nil
	}
	return func(ctx context.Context, a exportjob.Actor, f T, dst io.Writer) (time.Time, error) {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			return time.Time{}, err
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		var at time.Time
		if err := tx.QueryRow(ctx, "SELECT statement_timestamp()").Scan(&at); err != nil {
			return time.Time{}, err
		}
		if err := write(ctx, tx, a, f, dst); err != nil {
			return time.Time{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return time.Time{}, err
		}
		return at, nil
	}
}

func CSV[T any](write func(context.Context, pgx.Tx, exportjob.Actor, T, *csv.Writer) error) WriteSnapshot[T] {
	if write == nil {
		return nil
	}
	return func(ctx context.Context, tx pgx.Tx, a exportjob.Actor, f T, dst io.Writer) error {
		w := csv.NewWriter(dst)
		if err := write(ctx, tx, a, f, w); err != nil {
			return err
		}
		w.Flush()
		return w.Error()
	}
}
