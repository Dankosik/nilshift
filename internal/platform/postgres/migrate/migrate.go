// Package migrate runs locked Goose SQL migrations, verifies applied checksum
// history, and enforces schema and privilege postconditions for a database owner.
package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"example.com/backend/internal/platform/postgres"
)

var (
	// ErrSources reports invalid migration inputs, filenames, version numbers, roles, or check definitions.
	ErrSources = errors.New("migration_sources")
	// ErrHistory reports drift or tampering between the database migration journal, checksums, and local SQL files.
	ErrHistory = errors.New("migration_history")
	// ErrPostconditions reports a failed index, role, schema, or privilege postcondition check.
	ErrPostconditions = errors.New("migration_postconditions")
	errSession        = errors.New("migration_session")
)

// River configures optional River schema migrations and their postcondition check.
// When Apply is non-nil, Privileges.Requires must be set and a *_river.sql
// migration file must be present in the migration inputs.
type River struct {
	// Apply runs River's migrator against the locked migrator pool before Goose SQL files.
	Apply func(context.Context, *pgxpool.Pool) error
	// Privileges verifies River table privileges after migrations complete.
	Privileges Check
}

// Options configures a migration run or plan for a single database owner.
type Options struct {
	// Owner is the lowercase database owner name; migrations connect as owner_migrator.
	Owner string
	// Roles lists the runtime role suffixes to verify ([app], [worker], [app worker], or with River [app worker webhook]).
	Roles []string
	// Base supplies the primary migration filesystem and optional VerifySQL check.
	Base Input
	// Extra supplies additional migration filesystems merged by version number with Base.
	Extra  []Input
	checks []Check
	// Config supplies connection settings; Run forces MaxConns to 1.
	Config postgres.Config
	// River optionally enables River schema migration and privilege verification.
	River River
}

// Plan describes the validated migration file order and postcondition checks
// produced by Options.Plan.
type Plan struct {
	Owner  string   `json:"owner"`
	Roles  []string `json:"roles"`
	River  bool     `json:"river,omitzero"`
	Files  []string `json:"files,omitzero"`
	Checks []string `json:"checks"`
}

func (o Options) prepare() ([]source, []Check, error) {
	profile := o
	privileges := o.River.Privileges
	if o.River.Apply != nil {
		if privileges.Requires == "" {
			return nil, nil, fmt.Errorf("missing required role for River privileges: %w", ErrSources)
		}
		profile.checks = slices.Concat([]Check{privileges}, o.checks)
	} else if privileges.Name != "" || privileges.SQL != "" || privileges.Requires != "" || len(privileges.args) != 0 {
		return nil, nil, fmt.Errorf("River privileges without Apply: %w", ErrSources)
	}
	if err := profile.validateProfile(); err != nil {
		return nil, nil, err
	}
	sources, err := profile.collectSources()
	if err != nil {
		return nil, nil, err
	}
	return sources, profile.postconditions(), nil
}

// Plan validates o without connecting to PostgreSQL and returns the ordered
// migration filenames and postcondition check names.
func (o Options) Plan() (Plan, error) {
	sources, checks, err := o.prepare()
	if err != nil {
		return Plan{}, err
	}
	plan := Plan{
		Owner:  o.Owner,
		Roles:  slices.Clone(o.Roles),
		River:  o.River.Apply != nil,
		Files:  make([]string, len(sources)),
		Checks: []string{indexCheckName},
	}
	for i, src := range sources {
		plan.Files[i] = src.Name
	}
	for _, check := range checks {
		plan.Checks = append(plan.Checks, check.Name)
	}
	return plan, nil
}

// Main implements a standalone migration CLI entrypoint. Passing --plan writes
// Plan JSON to stdout without connecting to PostgreSQL; otherwise Main reads
// DATA_ADDRESS, DATA_PASSWORD_FILE, and DATA_CA_FILE, runs Run under a 35s
// process watchdog, and prints applied=<n> or exits non-zero with a redacted diagnostic.
func (o Options) Main() {
	if len(os.Args) == 2 && os.Args[1] == "--plan" {
		p, err := o.Plan()
		if err != nil || json.MarshalWrite(os.Stdout, p) != nil {
			fmt.Fprintln(os.Stderr, ErrSources)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "migration_usage")
		os.Exit(2)
	}
	o.Config.Address = os.Getenv("DATA_ADDRESS")
	o.Config.Database = o.Owner
	o.Config.User = o.Owner + "_migrator"
	o.Config.PasswordFile = os.Getenv("DATA_PASSWORD_FILE")
	o.Config.CAFile = os.Getenv("DATA_CA_FILE")
	timeout := sync.OnceFunc(func() {
		fmt.Fprintln(os.Stderr, "migration_timeout")
		os.Exit(1)
	})
	watchdog := time.AfterFunc(35*time.Second, timeout)
	applied, err := Run(context.Background(), o)
	if !watchdog.Stop() {
		timeout()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, failureDiagnostic(err))
		os.Exit(1)
	}
	fmt.Printf("applied=%d\n", applied) //nolint:forbidigo // CLI command result on stdout
}

// Run opens a single-connection migrator pool, acquires a PostgreSQL session
// advisory lock, verifies applied Goose checksum history and valid app indexes,
// runs optional River and pending Goose migrations in order, and verifies all
// postconditions inside a read-only REPEATABLE READ transaction. The entire run
// is bounded by at most 30 seconds.
func Run(ctx context.Context, o Options) (applied int, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	sources, checks, err := o.prepare()
	if err != nil {
		return 0, err
	}

	o.Config.MaxConns = 1
	pool, err := postgres.NewMigrationPool(ctx, o.Owner, o.Config)
	if err != nil {
		return 0, err
	}
	defer pool.Close()
	db := stdlib.OpenDBFromPool(pool)
	defer func() { err = errors.Join(err, db.Close()) }()

	locker, err := lockSession(ctx, db)
	if err != nil {
		return 0, err
	}
	defer func() {
		unlock := unlockSession(ctx, db, locker)
		if err == nil {
			err = unlock
		} else if unlock != nil {
			err = unlockError{err, unlock}
		}
	}()

	store, err := newChecksumStore(sources)
	if err != nil {
		return 0, err
	}
	if err := store.verifyHistory(ctx, db, o.River.Apply != nil); err != nil {
		return 0, err
	}
	if err := checkValidIndexes(ctx, db); err != nil {
		return 0, err
	}
	if o.River.Apply != nil {
		if err := o.River.Apply(ctx, pool); err != nil {
			return 0, stageError{"river", err}
		}
	}
	applied, err = store.applyGoose(ctx, db)
	if err != nil {
		return applied, err
	}
	return applied, verifyPostconditions(ctx, db, checks)
}

func (s checksumStore) applyGoose(ctx context.Context, db *sql.DB) (int, error) {
	files := make(fstest.MapFS, len(s.sources))
	for _, src := range s.sources {
		files[src.Name] = &fstest.MapFile{Data: src.Data, Mode: 0o444}
	}
	provider, err := goose.NewProvider(goose.DialectCustom, db, files,
		goose.WithDisableGlobalRegistry(true),
		goose.WithStore(s))
	if err != nil {
		return 0, ErrSources
	}
	for applied := 0; ; applied++ {
		_, err := provider.UpByOne(ctx)
		if errors.Is(err, goose.ErrNoNextVersion) {
			return applied, nil
		}
		if err != nil {
			return applied, stageError{"goose", err}
		}
	}
}

func lockSession(ctx context.Context, db *sql.DB) (lock.SessionLocker, error) {
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 10), lock.WithUnlockTimeout(1, 2))
	if err != nil {
		return nil, errSession
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, stageError{"connect", err}
	}
	lockErr := locker.SessionLock(ctx, conn)
	closeErr := conn.Close()
	if lockErr != nil || closeErr != nil {
		return nil, stageError{"lock", cmp.Or(ctx.Err(), withSQLState(errSession, lockErr))}
	}
	return locker, nil
}

func unlockSession(ctx context.Context, db *sql.DB, locker lock.SessionLocker) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	conn, err := db.Conn(cleanup)
	if err != nil {
		return errSession
	}
	unlockErr := locker.SessionUnlock(cleanup, conn)
	closeErr := conn.Close()
	if unlockErr != nil || closeErr != nil {
		return stageError{"unlock", cmp.Or(cleanup.Err(), withSQLState(errSession, unlockErr))}
	}
	return nil
}
