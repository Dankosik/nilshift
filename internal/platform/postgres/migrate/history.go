package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/pressly/goose/v3/database"
)

const journalTable = "migrations.goose_db_version"

type checksumRow struct {
	filename string
	sha256   string
}

func reconcileChecksums(ctx context.Context, db *sql.DB, store database.Store, sources []source, hasRiver bool) (err error) {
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
		return cmp.Or(ctx.Err(), fmt.Errorf("inspect migration tables: %w", ErrHistory))
	}
	if !hasRiver && hasRiverTable {
		return cmp.Or(ctx.Err(), fmt.Errorf("found River history with River disabled: %w", ErrHistory))
	}
	if !hasChecksums {
		if _, err := tx.ExecContext(ctx, `CREATE TABLE migrations.applied_checksums (
			version bigint PRIMARY KEY CHECK (version > 0),
			filename text NOT NULL UNIQUE,
			sha256 text NOT NULL,
			applied_at timestamptz NOT NULL DEFAULT now()
		);
		REVOKE ALL ON migrations.applied_checksums FROM PUBLIC`); err != nil {
			return cmp.Or(ctx.Err(), fmt.Errorf("create checksum table: %w", ErrHistory))
		}
	}
	recorded, err := readAppliedChecksums(ctx, tx)
	if err != nil {
		return cmp.Or(ctx.Err(), fmt.Errorf("read applied checksums: %w", ErrHistory))
	}
	var applied map[int64]bool
	if hasGoose {
		applied, err = readGooseVersions(ctx, tx, store)
		if err != nil {
			return cmp.Or(ctx.Err(), fmt.Errorf("read Goose versions: %w", ErrHistory))
		}
	}
	toInsert, err := planChecksumBackfill(sources, recorded, applied)
	if err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	for _, src := range toInsert {
		if err := recordChecksum(ctx, tx, src); err != nil {
			return err
		}
	}
	if tx.Commit() != nil {
		return cmp.Or(ctx.Err(), fmt.Errorf("commit checksum reconciliation: %w", ErrHistory))
	}
	return nil
}

func planChecksumBackfill(sources []source, recorded map[int64]checksumRow, applied map[int64]bool) ([]source, error) {
	if len(applied) > len(sources) {
		return nil, fmt.Errorf("more applied versions than migration files: %w", ErrHistory)
	}
	var backfill []source
	matched := 0
	for _, src := range sources[:len(applied)] {
		if !applied[src.Version] {
			return nil, fmt.Errorf("missing applied version for %s: %w", src.Name, ErrHistory)
		}
		row, ok := recorded[src.Version]
		if !ok {
			backfill = append(backfill, src)
			continue
		}
		if src.Name != row.filename {
			return nil, fmt.Errorf("filename mismatch for %s: %w", src.Name, ErrHistory)
		}
		if src.SHA256 != row.sha256 {
			return nil, fmt.Errorf("checksum mismatch for %s: %w", src.Name, ErrHistory)
		}
		matched++
	}
	if matched != len(recorded) {
		return nil, fmt.Errorf("checksum without applied version: %w", ErrHistory)
	}
	return backfill, nil
}

func readAppliedChecksums(ctx context.Context, tx *sql.Tx) (map[int64]checksumRow, error) {
	rows, err := tx.QueryContext(ctx, `SELECT version, filename, sha256 FROM migrations.applied_checksums ORDER BY version`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	recorded := make(map[int64]checksumRow)
	for rows.Next() {
		var version int64
		var row checksumRow
		if err := rows.Scan(&version, &row.filename, &row.sha256); err != nil {
			return nil, err
		}
		recorded[version] = row
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return recorded, rows.Close()
}

func readGooseVersions(ctx context.Context, tx *sql.Tx, store database.Store) (map[int64]bool, error) {
	rows, err := store.ListMigrations(ctx, tx)
	if err != nil {
		return nil, err
	}
	applied := make(map[int64]bool, len(rows))
	for _, row := range rows {
		if !row.IsApplied || row.Version < 0 || applied[row.Version] {
			return nil, ErrHistory
		}
		if row.Version != 0 {
			applied[row.Version] = true
		}
	}
	return applied, nil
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
	if tx.Commit() != nil {
		return cmp.Or(ctx.Err(), fmt.Errorf("commit migration history: %w", ErrHistory))
	}
	return nil
}

func (s checksumStore) insertVersion(ctx context.Context, tx *sql.Tx, req database.InsertRequest, src source) error {
	if err := s.StoreExtender.Insert(ctx, tx, req); err != nil {
		return err
	}
	return recordChecksum(ctx, tx, src)
}

func recordChecksum(ctx context.Context, tx *sql.Tx, src source) error {
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO migrations.applied_checksums (version, filename, sha256) VALUES ($1, $2, $3)`,
		src.Version, src.Name, src.SHA256); err != nil {
		return cmp.Or(ctx.Err(), fmt.Errorf("record checksum for %s: %w", src.Name, ErrHistory))
	}
	return nil
}
