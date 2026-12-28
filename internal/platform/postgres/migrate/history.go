package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/pressly/goose/v3/database"
)

const journalTable = "migrations.goose_db_version"

func verifyHistory(ctx context.Context, db *sql.DB, store database.Store, sources []source, hasRiver bool) (err error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return cmp.Or(ctx.Err(), errSession)
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, errSession)
		}
	}()
	var hasChecksums, hasGoose, hasRiverTable bool
	if err := tx.QueryRowContext(ctx, `SELECT
		to_regclass('migrations.applied_checksums') IS NOT NULL,
		to_regclass('`+journalTable+`') IS NOT NULL,
		to_regclass('app.river_migration') IS NOT NULL`).Scan(&hasChecksums, &hasGoose, &hasRiverTable); err != nil {
		return cmp.Or(ctx.Err(), withSQLState(fmt.Errorf("inspect migration tables: %w", ErrHistory), err))
	}
	if !hasRiver && hasRiverTable {
		return cmp.Or(ctx.Err(), fmt.Errorf("found River history with River disabled: %w", ErrHistory))
	}
	var applied []*database.ListMigrationsResult
	if hasGoose {
		applied, err = store.ListMigrations(ctx, tx)
		if err != nil {
			return cmp.Or(ctx.Err(), withSQLState(fmt.Errorf("read Goose versions: %w", ErrHistory), err))
		}
		slices.Reverse(applied)
		if len(applied) == 0 || applied[0].Version != 0 || !applied[0].IsApplied {
			return fmt.Errorf("invalid initial Goose version: %w", ErrHistory)
		}
		applied = applied[1:]
	}
	if len(applied) > len(sources) {
		return fmt.Errorf("more applied versions than migration files: %w", ErrHistory)
	}
	for i, row := range applied {
		if !row.IsApplied || row.Version != sources[i].Version {
			return fmt.Errorf("unexpected applied version for %s: %w", sources[i].Name, ErrHistory)
		}
	}
	if hasChecksums {
		if err := verifyChecksums(ctx, tx, sources[:len(applied)]); err != nil {
			return cmp.Or(ctx.Err(), err)
		}
	} else {
		if len(applied) != 0 {
			return fmt.Errorf("missing checksum table: %w", ErrHistory)
		}
		if _, err := tx.ExecContext(ctx, `CREATE TABLE migrations.applied_checksums (
			version bigint PRIMARY KEY CHECK (version > 0),
			filename text NOT NULL UNIQUE,
			sha256 text NOT NULL,
			applied_at timestamptz NOT NULL DEFAULT now()
		);
		REVOKE ALL ON migrations.applied_checksums FROM PUBLIC`); err != nil {
			return cmp.Or(ctx.Err(), withSQLState(fmt.Errorf("create checksum table: %w", ErrHistory), err))
		}
	}
	if err := tx.Commit(); err != nil {
		return cmp.Or(ctx.Err(), withSQLState(fmt.Errorf("commit history check: %w", ErrHistory), err))
	}
	return nil
}

func verifyChecksums(ctx context.Context, tx *sql.Tx, applied []source) error {
	rows, err := tx.QueryContext(ctx, `SELECT version, filename, sha256 FROM migrations.applied_checksums ORDER BY version`)
	if err != nil {
		return withSQLState(fmt.Errorf("read applied checksums: %w", ErrHistory), err)
	}
	defer func() { _ = rows.Close() }()
	for _, src := range applied {
		var version int64
		var filename, sha256 string
		if !rows.Next() || rows.Scan(&version, &filename, &sha256) != nil || version != src.Version {
			return withSQLState(fmt.Errorf("missing or invalid checksum record for %s: %w", src.Name, ErrHistory), rows.Err())
		}
		if src.Name != filename {
			return fmt.Errorf("filename mismatch for %s: %w", src.Name, ErrHistory)
		}
		if src.SHA256 != sha256 {
			return fmt.Errorf("checksum mismatch for %s: %w", src.Name, ErrHistory)
		}
	}
	if rows.Next() || rows.Err() != nil {
		return withSQLState(fmt.Errorf("unexpected checksum history: %w", ErrHistory), rows.Err())
	}
	return nil
}

type checksumStore struct {
	database.StoreExtender
	byVersion map[int64]source
}

func (s checksumStore) Insert(ctx context.Context, db database.DBTxConn, req database.InsertRequest) (err error) {
	if req.Version == 0 {
		return s.StoreExtender.Insert(ctx, db, req)
	}
	src, ok := s.byVersion[req.Version]
	if !ok {
		return fmt.Errorf("unknown version applied by Goose: %w", ErrHistory)
	}
	if tx, ok := db.(*sql.Tx); ok {
		return s.insertVersion(ctx, tx, req, src)
	}
	conn, ok := db.(*sql.Conn)
	if !ok {
		return errSession
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return cmp.Or(ctx.Err(), errSession)
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, errSession)
		}
	}()
	if err := s.insertVersion(ctx, tx, req, src); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return cmp.Or(ctx.Err(), withSQLState(fmt.Errorf("commit migration history: %w", ErrHistory), err))
	}
	return nil
}

func (s checksumStore) insertVersion(ctx context.Context, tx *sql.Tx, req database.InsertRequest, src source) error {
	if err := s.StoreExtender.Insert(ctx, tx, req); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO migrations.applied_checksums (version, filename, sha256) VALUES ($1, $2, $3)`,
		src.Version, src.Name, src.SHA256); err != nil {
		return cmp.Or(ctx.Err(), withSQLState(ErrHistory, err))
	}
	return nil
}
