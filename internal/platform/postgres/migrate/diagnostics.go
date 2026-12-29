package migrate

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pressly/goose/v3"

	"example.com/backend/internal/platform/postgres"
)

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
	cleanup := errors.Is(err, errSession)
	switch {
	case errors.Is(err, ErrHistory):
		message = ErrHistory.Error()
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
	case errors.Is(err, postgres.ErrTarget) && !unlockFailed:
		return postgres.ErrTarget.Error()
	case errors.Is(err, ErrSources):
		message = ErrSources.Error()
	case unlockFailed:
		pg, ok := errors.AsType[*pgconn.PgError](err)
		if errors.Is(err, postgres.ErrTarget) || (ok && pg != nil && pg.SeverityUnlocalized == "FATAL") {
			message = errSession.Error()
		}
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
		message += " cleanup=" + errSession.Error()
	}
	return message
}
