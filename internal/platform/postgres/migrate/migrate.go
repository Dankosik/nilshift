package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"sync"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/database"
	"github.com/pressly/goose/v3/lock"

	"example.com/backend/internal/platform/postgres"
)

var (
	ErrSources        = errors.New("migration_sources")
	ErrHistory        = errors.New("migration_history")
	ErrPostconditions = errors.New("migration_postconditions")
	errSession        = errors.New("migration_session")
)

type Options struct {
	Owner  string
	Roles  []string
	Base   Input
	Extra  []Input
	Checks []Check
	Config postgres.Config
	River  func(context.Context, *pgxpool.Pool) error
}

type Plan struct {
	Owner  string   `json:"owner"`
	Roles  []string `json:"roles"`
	River  bool     `json:"river,omitzero"`
	Files  []string `json:"files,omitzero"`
	Checks []string `json:"checks"`
}

func (o Options) Plan() (Plan, error) {
	if err := o.validateProfile(); err != nil {
		return Plan{}, err
	}
	sources, err := o.collectSources()
	if err != nil {
		return Plan{}, err
	}
	names := make([]string, len(sources))
	for i, s := range sources {
		names[i] = s.Name
	}
	plan := Plan{
		Owner:  o.Owner,
		Roles:  slices.Clone(o.Roles),
		River:  o.River != nil,
		Files:  names,
		Checks: []string{indexCheckName},
	}
	for _, check := range o.verifyQueries() {
		plan.Checks = append(plan.Checks, check.Name)
	}
	return plan, nil
}

func (o Options) Main() {
	opts := o
	if len(os.Args) == 2 && os.Args[1] == "--plan" {
		p, err := opts.Plan()
		if err != nil || json.MarshalWrite(os.Stdout, p) != nil {
			fmt.Fprintln(os.Stderr, "migration_sources")
			os.Exit(1)
		}
		return
	}
	if len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "migration_usage")
		os.Exit(2)
	}
	opts.Config.Address = os.Getenv("DATA_ADDRESS")
	opts.Config.Database = opts.Owner
	opts.Config.User = opts.Owner + "_migrator"
	opts.Config.PasswordFile = os.Getenv("DATA_PASSWORD_FILE")
	opts.Config.CAFile = os.Getenv("DATA_CA_FILE")
	timeout := sync.OnceFunc(func() {
		fmt.Fprintln(os.Stderr, "migration_timeout")
		os.Exit(1)
	})
	watchdog := time.AfterFunc(35*time.Second, timeout)
	applied, err := Run(context.Background(), opts)
	if !watchdog.Stop() {
		timeout()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, failureDiagnostic(err))
		os.Exit(1)
	}
	fmt.Printf("applied=%d\n", applied) //nolint:forbidigo // CLI command result on stdout
}

type stageError struct {
	stage string
	err   error
}

func (e stageError) Error() string { return failureDiagnostic(e) }
func (e stageError) Unwrap() error { return e.err }

var validSQLState = regexp.MustCompile(`^[0-9A-Z]{5}$`)

type sqlStateError struct {
	err  error
	code string
}

func (e sqlStateError) Error() string { return e.err.Error() + " sqlstate=" + e.code }
func (e sqlStateError) Unwrap() error { return e.err }

func sqlState(err error) string {
	if saved, ok := errors.AsType[sqlStateError](err); ok {
		return saved.code
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil && validSQLState.MatchString(pg.Code) {
		return pg.Code
	}
	return ""
}

func withSQLState(safe, cause error) error {
	if code := sqlState(cause); code != "" {
		return sqlStateError{safe, code}
	}
	return safe
}

type unlockError struct {
	primary error
	unlock  error
}

func (e unlockError) Error() string   { return failureDiagnostic(e) }
func (e unlockError) Unwrap() []error { return []error{e.primary, e.unlock} }

func failureDiagnostic(err error) string {
	both, unlockFailed := errors.AsType[unlockError](err)
	if unlockFailed {
		err = both.primary
	}
	message := "migration_failed"
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil && pg.SeverityUnlocalized == "FATAL" && unlockFailed {
		message = errSession.Error()
	}
	cleanup := errors.Is(err, errSession)
	switch {
	case errors.Is(err, ErrHistory):
		message = "migration_history"
	case errors.Is(err, ErrPostconditions):
		message = ErrPostconditions.Error()
		if failure, ok := errors.AsType[postconditionError](err); ok {
			message += fmt.Sprintf(" check=%s cause=%q", failure.source, failure.cause)
		}
	case errors.Is(err, context.DeadlineExceeded):
		message = "migration_timeout"
	case cleanup:
		message = errSession.Error()
		cleanup = false
	case errors.Is(err, postgres.ErrConfig):
		return "postgres_config"
	case errors.Is(err, postgres.ErrTarget):
		if !unlockFailed {
			return postgres.ErrTarget.Error()
		}
		message = errSession.Error()
	case errors.Is(err, ErrSources):
		message = "migration_sources"
	}
	if failure, ok := errors.AsType[stageError](err); ok {
		message += " stage=" + failure.stage
		err = failure.err
		if partial, ok := errors.AsType[*goose.PartialError](err); ok && failure.stage == "goose" {
			message += fmt.Sprintf(" version=%d", partial.Failed.Source.Version)
			err = partial.Err
		}
	}
	if code := sqlState(err); code != "" {
		message += " sqlstate=" + code
	}
	if cleanup || unlockFailed {
		message += " cleanup=migration_session"
	}
	return message
}

func Run(ctx context.Context, o Options) (applied int, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := o.validateProfile(); err != nil {
		return 0, err
	}
	sources, err := o.collectSources()
	if err != nil {
		return 0, err
	}
	verifyQueries := o.verifyQueries()
	o.Config.MaxConns = 1
	pool, err := postgres.NewMigrationPool(ctx, o.Owner, o.Config)
	if err != nil {
		return 0, err
	}
	defer pool.Close()
	db := stdlib.OpenDBFromPool(pool)
	defer func() { err = errors.Join(err, db.Close()) }()

	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 10), lock.WithUnlockTimeout(1, 2))
	if err != nil {
		return 0, errSession
	}
	if err := lockSession(ctx, db, locker); err != nil {
		return 0, err
	}
	defer func() {
		unlock := unlockSession(ctx, db, locker)
		if unlock != nil && err != nil {
			err = unlockError{err, unlock}
			return
		}
		err = errors.Join(err, unlock)
	}()

	store, err := database.NewStore(database.DialectPostgres, journalTable)
	if err != nil {
		return 0, ErrSources
	}
	if err := verifyHistory(ctx, db, store, sources, o.River != nil); err != nil {
		return 0, err
	}
	if err := checkValidIndexes(ctx, db); err != nil {
		return 0, err
	}
	if o.River != nil {
		if err := o.River(ctx, pool); err != nil {
			return 0, stageError{"river", err}
		}
	}
	applied, err = applyGoose(ctx, db, store, sources)
	if err != nil {
		return applied, err
	}
	if err := verifyPostconditions(ctx, db, verifyQueries); err != nil {
		return applied, err
	}
	return applied, nil
}

func applyGoose(ctx context.Context, db *sql.DB, store database.Store, sources []source) (int, error) {
	pg, ok := store.(database.StoreExtender)
	if !ok {
		return 0, ErrSources
	}
	files := make(fstest.MapFS, len(sources))
	byVersion := make(map[int64]source, len(sources))
	for _, s := range sources {
		files[s.Name] = &fstest.MapFile{Data: s.Data, Mode: 0o444}
		byVersion[s.Version] = s
	}
	provider, err := goose.NewProvider(goose.DialectCustom, db, files,
		goose.WithDisableGlobalRegistry(true),
		goose.WithStore(checksumStore{pg, byVersion}))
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

func validRoles(roles []string, hasRiver bool) error {
	if slices.Equal(roles, []string{"worker"}) || slices.Equal(roles, []string{"app", "worker"}) {
		return nil
	}
	if !hasRiver && slices.Equal(roles, []string{"app"}) {
		return nil
	}
	if hasRiver {
		if slices.Equal(roles, []string{"app", "worker", "webhook"}) {
			return nil
		}
		return fmt.Errorf("invalid Roles, River requires [worker], [app worker] or [app worker webhook]: %w", ErrSources)
	}
	return fmt.Errorf("invalid Roles, expected [app], [worker], or [app worker]: %w", ErrSources)
}

func lockSession(ctx context.Context, db *sql.DB, locker lock.SessionLocker) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return stageError{"connect", err}
	}
	lockErr := locker.SessionLock(ctx, conn)
	closeErr := conn.Close()
	if lockErr != nil || closeErr != nil {
		return stageError{"lock", cmp.Or(ctx.Err(), withSQLState(errSession, lockErr))}
	}
	return nil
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
