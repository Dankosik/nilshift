package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
)

// Kind classifies a PostgreSQL failure into a coarse operational category.
type Kind uint8

const (
	// Other covers nil errors and errors outside the recognized categories.
	Other Kind = iota
	// Unavailable covers transient pool, transport, lock, auth, or shutdown failures.
	Unavailable
	// Timeout covers deadline expiration and PostgreSQL query cancellation (57014).
	Timeout
	// Canceled covers caller context cancellation.
	Canceled
	// Target covers ErrTarget verification and access failures.
	Target
	// UniqueViolation covers PostgreSQL unique constraint violations (23505).
	UniqueViolation
)

const (
	// CauseConnection identifies low-level network or closed-connection causes.
	CauseConnection = "connection"
	// CauseTrust identifies TLS certificate verification causes.
	CauseTrust = "trust"

	causeNone     = "none"
	causeCanceled = "canceled"
	causeDeadline = "deadline"
	causeTarget   = "target"
	causeFailed   = "failed"

	outcomeOK          = "ok"
	outcomeUnknown     = "outcome_unknown"
	outcomeAborted     = "aborted"
	outcomeCanceled    = "canceled"
	outcomeTimeout     = "timeout"
	outcomeUnavailable = "unavailable"
	outcomeFailed      = "failed"
)

type sourceFailureError struct {
	sentinel error
	kind     Kind
	cause    string
	deadline bool
}

func (e sourceFailureError) Error() string { return e.sentinel.Error() }
func (e sourceFailureError) Unwrap() error { return e.sentinel }
func (e sourceFailureError) Is(target error) bool {
	return e.deadline && target == context.DeadlineExceeded
}

// SourceFailure maps a PostgreSQL error to context.Canceled, timedOut, or
// unavailable while preserving its Kind and cause for Classify. Timeout errors
// derived from context.DeadlineExceeded still match context.DeadlineExceeded.
// Returns ErrTarget if timedOut or unavailable is nil.
func SourceFailure(ctx context.Context, err, timedOut, unavailable error) error {
	if err == nil {
		return nil
	}
	if timedOut == nil || unavailable == nil {
		return ErrTarget
	}
	kind, cause := Classify(ctx, err)
	switch kind {
	case Canceled:
		return context.Canceled
	case Timeout:
		deadline := errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded)
		return sourceFailureError{sentinel: timedOut, kind: kind, cause: cause, deadline: deadline}
	case Unavailable:
		return sourceFailureError{sentinel: unavailable, kind: kind, cause: cause}
	default:
		return unavailable
	}
}

// Classify returns the operational Kind and machine-readable cause (SQLSTATE or
// category label) for err, preferring ctx.Err() when err is non-nil and ctx has
// expired.
func Classify(ctx context.Context, err error) (kind Kind, cause string) {
	if interrupted := ctx.Err(); err != nil && interrupted != nil {
		err = interrupted
	}
	if failure, ok := errors.AsType[sourceFailureError](err); ok {
		return failure.kind, failure.cause
	}
	kind, cause = classifyError(err)
	if _, ok := errors.AsType[poolAcquireError](err); ok {
		return Unavailable, cause
	}
	return kind, cause
}

// TechnicalOutcome classifies err into a Kind, db.outcome label (ok,
// outcome_unknown, aborted, canceled, timeout, unavailable, failed), and cause.
func TechnicalOutcome(ctx context.Context, err error) (kind Kind, outcome, cause string) {
	if err == nil {
		return Other, outcomeOK, causeNone
	}
	if errors.Is(err, ErrCommitUnknown) {
		kind, cause = Classify(context.WithoutCancel(ctx), err)
		return kind, outcomeUnknown, cause
	}
	if errors.Is(err, ErrCommitAborted) {
		kind, cause = Classify(context.WithoutCancel(ctx), err)
		return kind, outcomeAborted, cause
	}
	kind, cause = Classify(ctx, err)
	switch kind {
	case Canceled:
		return kind, outcomeCanceled, cause
	case Timeout:
		return kind, outcomeTimeout, cause
	case Unavailable, Target:
		return kind, outcomeUnavailable, cause
	default:
		return kind, outcomeFailed, cause
	}
}

// IsConnectionTimeout reports whether err timed out while opening or verifying
// a PostgreSQL session.
func IsConnectionTimeout(err error) bool {
	if errors.Is(err, errSessionTimeout) {
		return true
	}
	connect, _ := errors.AsType[*pgconn.ConnectError](err)
	return connect != nil && pgconn.Timeout(connect)
}

// StartupCause returns a redacted machine-readable startup failure label for err.
func StartupCause(err error) string {
	kind, cause := Classify(context.Background(), err)
	switch kind {
	case Timeout:
		return "postgres_timeout"
	case Unavailable:
		switch cause {
		case pgerrcode.InvalidPassword, pgerrcode.InvalidAuthorizationSpecification:
			return "postgres_authentication_failed"
		case pgerrcode.InsufficientPrivilege:
			return "postgres_access_denied"
		case pgerrcode.LockNotAvailable:
			return "postgres_lock_unavailable"
		case CauseTrust:
			return "postgres_trust_failed"
		default:
			return "postgres_unavailable"
		}
	default:
		return "unexpected_error"
	}
}

func asPgError(err error) (*pgconn.PgError, bool) {
	pg, _ := errors.AsType[*pgconn.PgError](err)
	return pg, pg != nil
}

func classifyError(err error) (Kind, string) {
	switch {
	case err == nil:
		return Other, causeNone
	case errors.Is(err, context.Canceled):
		return Canceled, causeCanceled
	case errors.Is(err, ErrAcquireTimeout):
		return Unavailable, causeDeadline
	case errors.Is(err, context.DeadlineExceeded), pgconn.Timeout(err):
		return Timeout, causeDeadline
	case errors.Is(err, ErrTarget):
		return Target, causeTarget
	case errors.Is(err, pgconn.ErrConnClosed), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return Unavailable, CauseConnection
	}
	if pg, ok := asPgError(err); ok {
		if kind, cause, matched := classifyPgError(pg); matched {
			return kind, cause
		}
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return Unavailable, CauseTrust
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return Unavailable, CauseConnection
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return Unavailable, CauseConnection
	}
	return Other, causeFailed
}

func classifyPgError(pg *pgconn.PgError) (Kind, string, bool) {
	switch pg.Code {
	case pgerrcode.QueryCanceled:
		return Timeout, pg.Code, true
	case pgerrcode.UniqueViolation:
		return UniqueViolation, pg.Code, true
	case pgerrcode.SerializationFailure, pgerrcode.DeadlockDetected, pgerrcode.LockNotAvailable,
		pgerrcode.ReadOnlySQLTransaction, pgerrcode.InsufficientPrivilege, pgerrcode.UndefinedTable, pgerrcode.UndefinedColumn,
		pgerrcode.TooManyConnections, pgerrcode.AdminShutdown, pgerrcode.CrashShutdown, pgerrcode.CannotConnectNow,
		pgerrcode.InvalidPassword, pgerrcode.InvalidAuthorizationSpecification, pgerrcode.InvalidCatalogName:
		return Unavailable, pg.Code, true
	default:
		return Other, "", false
	}
}
