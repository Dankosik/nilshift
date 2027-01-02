package migrate

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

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
	if pg, _ := errors.AsType[*pgconn.PgError](err); pg != nil && validSQLState.MatchString(pg.Code) {
		return pg.Code
	}
	return ""
}

func withSQLState(safe, cause error) error {
	if code := sqlState(cause); code != "" {
		return sqlStateError{err: safe, code: code}
	}
	return safe
}

type unlockError struct {
	primary error
	unlock  error
}

func (e unlockError) Error() string   { return failureDiagnostic(e) }
func (e unlockError) Unwrap() []error { return []error{e.primary, e.unlock} }

func diagnosticCategory(err error, unlockFailed bool) (label string, complete bool) {
	switch {
	case errors.Is(err, ErrHistory):
		return ErrHistory.Error(), false
	case errors.Is(err, ErrPostconditions):
		if failure, ok := errors.AsType[postconditionError](err); ok {
			return fmt.Sprintf("%s check=%s cause=%q", ErrPostconditions, failure.source, failure.cause), false
		}
		return ErrPostconditions.Error(), false
	case errors.Is(err, context.DeadlineExceeded):
		return "migration_timeout", false
	case errors.Is(err, errSession):
		return errSession.Error(), false
	case errors.Is(err, postgres.ErrConfig):
		return "postgres_config", true
	case errors.Is(err, postgres.ErrTarget) && !unlockFailed:
		return postgres.ErrTarget.Error(), true
	case errors.Is(err, ErrSources):
		return ErrSources.Error(), false
	case unlockFailed && isLostSession(err):
		return errSession.Error(), false
	default:
		return "migration_failed", false
	}
}

func isLostSession(err error) bool {
	if errors.Is(err, postgres.ErrTarget) {
		return true
	}
	pg, _ := errors.AsType[*pgconn.PgError](err)
	return pg != nil && pg.SeverityUnlocalized == "FATAL"
}

func writeStageDetail(out *strings.Builder, err error) error {
	failure, ok := errors.AsType[stageError](err)
	if !ok {
		return err
	}
	out.WriteString(" stage=")
	out.WriteString(failure.stage)
	cause := failure.err
	if failure.stage == "goose" {
		if partial, _ := errors.AsType[*goose.PartialError](cause); partial != nil {
			if partial.Failed != nil && partial.Failed.Source != nil {
				fmt.Fprintf(out, " version=%d", partial.Failed.Source.Version)
			}
			cause = partial.Err
		}
	}
	return cause
}

func failureDiagnostic(err error) string {
	primary := err
	both, unlockFailed := errors.AsType[unlockError](err)
	if unlockFailed {
		primary = both.primary
	}
	label, complete := diagnosticCategory(primary, unlockFailed)
	if complete {
		return label
	}

	var out strings.Builder
	out.WriteString(label)
	cause := writeStageDetail(&out, primary)
	if code := sqlState(cause); code != "" {
		out.WriteString(" sqlstate=")
		out.WriteString(code)
	}
	if unlockFailed || errors.Is(primary, errRollback) {
		out.WriteString(" cleanup=")
		out.WriteString(errSession.Error())
	}
	return out.String()
}
