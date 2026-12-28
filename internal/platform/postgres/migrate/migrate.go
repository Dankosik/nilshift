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
		Owner: o.Owner,
		Roles: slices.Clone(o.Roles),
		River: o.River != nil,
		Files: names,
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

var sqlState = regexp.MustCompile(`^[0-9A-Z]{5}$`)

func failureDiagnostic(err error) string {
	switch {
	case errors.Is(err, errSession):
		return "migration_session"
	case errors.Is(err, postgres.ErrConfig):
		return "postgres_config"
	case errors.Is(err, postgres.ErrTarget):
		return "postgres_target"
	case errors.Is(err, ErrSources):
		return "migration_sources"
	case errors.Is(err, ErrHistory):
		return "migration_history"
	case errors.Is(err, ErrPostconditions):
		if failure, ok := errors.AsType[postconditionError](err); ok {
			return fmt.Sprintf("%s check=%s cause=%q", ErrPostconditions, failure.source, failure.cause)
		}
		return ErrPostconditions.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return "migration_timeout"
	}
	message := "migration_failed"
	if failure, ok := errors.AsType[stageError](err); ok {
		message += " stage=" + failure.stage
		err = failure.err
		if partial, ok := errors.AsType[*goose.PartialError](err); ok && failure.stage == "goose" {
			message += fmt.Sprintf(" version=%d", partial.Failed.Source.Version)
			err = partial.Err
		}
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil && sqlState.MatchString(pg.Code) {
		message += " sqlstate=" + pg.Code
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
		return 0, stageError{"connect", err}
	}
	defer func() { err = errors.Join(err, unlockSession(ctx, db, locker)) }()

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
		result, err := provider.UpByOne(ctx)
		if errors.Is(err, goose.ErrNoNextVersion) {
			return applied, nil
		}
		if err != nil {
			return applied, stageError{"goose", err}
		}
		if result.Empty || result.Source == nil {
			return applied, ErrSources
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
		return err
	}
	lockErr := locker.SessionLock(ctx, conn)
	closeErr := conn.Close()
	if lockErr != nil || closeErr != nil {
		return cmp.Or(ctx.Err(), errSession)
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
		return cmp.Or(cleanup.Err(), errSession)
	}
	return nil
}
