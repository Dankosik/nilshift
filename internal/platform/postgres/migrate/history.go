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

const (
	journalTable              = "migrations.goose_db_version"
	inspectMigrationTablesSQL = `SELECT
		to_regclass('migrations.applied_checksums') IS NOT NULL,
		to_regclass('` + journalTable + `') IS NOT NULL,
		to_regclass('app.river_migration') IS NOT NULL`
	createChecksumsTableSQL = `CREATE TABLE migrations.applied_checksums (
		version bigint PRIMARY KEY CHECK (version > 0),
		filename text NOT NULL UNIQUE,
		sha256 text NOT NULL,
		applied_at timestamptz NOT NULL DEFAULT now()
	);
	REVOKE ALL ON migrations.applied_checksums FROM PUBLIC`
	selectChecksumsSQL = `SELECT version, filename, sha256 FROM migrations.applied_checksums ORDER BY version`
	insertChecksumSQL  = `INSERT INTO migrations.applied_checksums (version, filename, sha256) VALUES ($1, $2, $3)`
)

type checksumStore struct {
	database.StoreExtender
	sources []source
}

func newChecksumStore(sources []source) (checksumStore, error) {
	journal, err := database.NewStore(database.DialectPostgres, journalTable)
	if err != nil {
		return checksumStore{}, ErrSources
	}
	store, ok := journal.(database.StoreExtender)
	if !ok {
		return checksumStore{}, ErrSources
	}
	return checksumStore{StoreExtender: store, sources: sources}, nil
}

func historyError(ctx context.Context, detail string, cause error) error {
	return cmp.Or(ctx.Err(), withSQLState(fmt.Errorf("%s: %w", detail, ErrHistory), cause))
}

func rollback(tx *sql.Tx, result *error) {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		if *result == nil {
			*result = errSession
			return
		}
		*result = errors.Join(*result, errRollback)
	}
}

func (s checksumStore) findSource(version int64) (source, bool) {
	i, ok := slices.BinarySearchFunc(s.sources, version, func(src source, target int64) int {
		return cmp.Compare(src.version, target)
	})
	if !ok {
		return source{}, false
	}
	return s.sources[i], true
}

func (s checksumStore) verifyHistory(ctx context.Context, db *sql.DB, hasRiver bool) (err error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return cmp.Or(ctx.Err(), errSession)
	}
	defer rollback(tx, &err)

	var hasChecksums, hasGoose, hasRiverTable bool
	if err := tx.QueryRowContext(ctx, inspectMigrationTablesSQL).Scan(&hasChecksums, &hasGoose, &hasRiverTable); err != nil {
		return historyError(ctx, "inspect migration tables", err)
	}
	if !hasRiver && hasRiverTable {
		return cmp.Or(ctx.Err(), fmt.Errorf("found River history with River disabled: %w", ErrHistory))
	}

	var applied []source
	if hasGoose {
		applied, err = s.appliedPrefix(ctx, tx)
		if err != nil {
			return err
		}
	}

	switch {
	case hasChecksums:
		if err := verifyChecksums(ctx, tx, applied); err != nil {
			return err
		}
	case len(applied) != 0:
		return fmt.Errorf("missing checksum table: %w", ErrHistory)
	default:
		if _, err := tx.ExecContext(ctx, createChecksumsTableSQL); err != nil {
			return historyError(ctx, "create checksum table", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return historyError(ctx, "commit history check", err)
	}
	return nil
}

func (s checksumStore) appliedPrefix(ctx context.Context, tx *sql.Tx) ([]source, error) {
	versions, err := s.ListMigrations(ctx, tx)
	if err != nil {
		return nil, historyError(ctx, "read Goose versions", err)
	}
	slices.Reverse(versions)
	if len(versions) == 0 || versions[0].Version != 0 || !versions[0].IsApplied {
		return nil, fmt.Errorf("invalid initial Goose version: %w", ErrHistory)
	}
	versions = versions[1:]
	if len(versions) > len(s.sources) {
		return nil, fmt.Errorf("more applied versions than migration files: %w", ErrHistory)
	}
	for i, row := range versions {
		if !row.IsApplied || row.Version != s.sources[i].version {
			return nil, fmt.Errorf("unexpected applied version for %s: %w", s.sources[i].name, ErrHistory)
		}
	}
	return s.sources[:len(versions)], nil
}

func verifyChecksums(ctx context.Context, tx *sql.Tx, applied []source) error {
	rows, err := tx.QueryContext(ctx, selectChecksumsSQL)
	if err != nil {
		return historyError(ctx, "read applied checksums", err)
	}
	defer func() { _ = rows.Close() }()

	for _, src := range applied {
		if !rows.Next() {
			return historyError(ctx, "missing or invalid checksum record for "+src.name, rows.Err())
		}
		var version int64
		var filename, digest string
		if err := rows.Scan(&version, &filename, &digest); err != nil {
			return historyError(ctx, "missing or invalid checksum record for "+src.name, err)
		}
		if version != src.version {
			return fmt.Errorf("missing or invalid checksum record for %s: %w", src.name, ErrHistory)
		}
		if filename != src.name {
			return fmt.Errorf("filename mismatch for %s: %w", src.name, ErrHistory)
		}
		if digest != src.sha256 {
			return fmt.Errorf("checksum mismatch for %s: %w", src.name, ErrHistory)
		}
	}
	if rows.Next() || rows.Err() != nil {
		return historyError(ctx, "unexpected checksum history", rows.Err())
	}
	return nil
}

func (s checksumStore) Insert(ctx context.Context, db database.DBTxConn, req database.InsertRequest) (err error) {
	if req.Version == 0 {
		return s.StoreExtender.Insert(ctx, db, req)
	}
	src, ok := s.findSource(req.Version)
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
	defer rollback(tx, &err)

	if err := s.insertVersion(ctx, tx, req, src); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return historyError(ctx, "commit migration history", err)
	}
	return nil
}

func (s checksumStore) insertVersion(ctx context.Context, tx *sql.Tx, req database.InsertRequest, src source) error {
	if err := s.StoreExtender.Insert(ctx, tx, req); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, insertChecksumSQL, src.version, src.name, src.sha256); err != nil {
		return cmp.Or(ctx.Err(), withSQLState(ErrHistory, err))
	}
	return nil
}
