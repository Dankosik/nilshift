package browser

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/postgres"
)

const (
	attemptIssuer  = "urn:nilshift:browser-login"
	sessionColumns = `account_id, subject`
	activeSession  = `idle_until > clock_timestamp() AND absolute_until > clock_timestamp()`
)

type idleDeadlineMode bool

const (
	leaveIdleDeadline  idleDeadlineMode = false
	extendIdleDeadline idleDeadlineMode = true
)

const readyQuery = `SELECT ` + postgres.WritableSQL + `
	AND has_table_privilege('identity_sessions', 'SELECT')
	AND has_table_privilege('identity_sessions', 'INSERT')
	AND has_table_privilege('identity_sessions', 'UPDATE')
	AND has_table_privilege('identity_sessions', 'DELETE')
	AND NOT EXISTS (SELECT cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until FROM identity_sessions WHERE false)
	AND has_table_privilege('identity_session_revocations', 'SELECT')
	AND has_table_privilege('identity_session_revocations', 'INSERT')
	AND has_table_privilege('identity_session_revocations', 'UPDATE')
	AND has_table_privilege('identity_session_revocations', 'DELETE')
	AND NOT EXISTS (SELECT issuer, client_id, sid, expires_at FROM identity_session_revocations WHERE false)`

// CheckAccess verifies that pool targets a writable primary with SELECT,
// INSERT, UPDATE, and DELETE privileges and expected columns on
// identity_sessions and identity_session_revocations.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.CheckAccess(ctx, pool, readyQuery)
}

type sessionRow struct {
	account uuid.UUID
	subject string
}

func cookieHash(cookie string) []byte {
	if cookie == "" {
		return nil
	}
	sum := sha256.Sum256([]byte(cookie))
	return sum[:]
}

func sidLock(issuer, clientID, sid string) int64 {
	sum := sha256.Sum256([]byte(issuer + "\x00" + clientID + "\x00" + sid))
	return int64(binary.BigEndian.Uint64(sum[:8])) //nolint:gosec // G115: bit-preserving advisory lock key
}

const (
	insertSessionSQL = `INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		SELECT $1, $2, $3, $4, $5, $6, statement_timestamp()+$7::interval, statement_timestamp()+$8::interval
		WHERE NOT EXISTS (SELECT FROM identity_session_revocations
			WHERE issuer=$3 AND client_id=$4 AND sid=$6 AND expires_at > statement_timestamp())`

	deleteSessionByHashSQL = `DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`
)

func (s *Server) createSession(ctx context.Context, attempt *authState, account uuid.UUID, principal identity.Principal) error {
	hash := cookieHash(attempt.Session)
	return s.withSID(ctx, principal, func(tx pgx.Tx) error {
		fresh, err := s.consumeAttempt(ctx, tx, attempt, hash)
		if err != nil {
			return err
		}
		if !fresh {
			return ErrForbidden
		}
		tag, err := tx.Exec(ctx, insertSessionSQL,
			hash, account, principal.Issuer, s.settings.ClientID, principal.Subject, principal.SID, s.settings.IdleTTL, s.settings.AbsoluteTTL)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrForbidden
		}
		if len(attempt.PreviousSessionCookieHash) != 0 {
			if _, err := tx.Exec(ctx, deleteSessionByHashSQL,
				attempt.PreviousSessionCookieHash, principal.Issuer, s.settings.ClientID); err != nil {
				return err
			}
		}
		if attempt.expired(s.trust.Now()) {
			return ErrForbidden
		}
		return nil
	})
}

const (
	touchSessionSQL = `UPDATE identity_sessions
		SET idle_until=LEAST(absolute_until, clock_timestamp()+$4::interval)
		WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND ` + activeSession + `
		RETURNING ` + sessionColumns

	selectSessionSQL = `SELECT ` + sessionColumns + ` FROM identity_sessions
		WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND ` + activeSession
)

func (s *Server) loadSession(ctx context.Context, cookie string, mode idleDeadlineMode) (sessionRow, error) {
	var result pgx.Row
	if mode == extendIdleDeadline {
		result = s.pool.QueryRow(ctx, touchSessionSQL,
			cookieHash(cookie), s.trust.Issuer(), s.settings.ClientID, s.settings.IdleTTL)
	} else {
		result = s.pool.QueryRow(ctx, selectSessionSQL,
			cookieHash(cookie), s.trust.Issuer(), s.settings.ClientID)
	}
	var row sessionRow
	err := result.Scan(&row.account, &row.subject)
	if errors.Is(err, pgx.ErrNoRows) {
		return sessionRow{}, identity.ErrInvalid
	}
	if err != nil {
		return sessionRow{}, dbErr(ctx)
	}
	return row, nil
}

const insertAttemptRevocationSQL = `INSERT INTO identity_session_revocations (issuer, client_id, sid, expires_at)
	VALUES ($1, $2, $3, statement_timestamp()+$4::interval+$5::interval)
	ON CONFLICT DO NOTHING`

func (s *Server) consumeAttempt(ctx context.Context, tx pgx.Tx, attempt *authState, hash []byte) (bool, error) {
	tag, err := tx.Exec(ctx, insertAttemptRevocationSQL,
		attemptIssuer, s.settings.ClientID, hex.EncodeToString(hash), attempt.remaining(s.trust.Now()), 2*s.trust.ClockSkew())
	return tag.RowsAffected() == 1, err
}

const clearSessionsSQL = `DELETE FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND cookie_hash IN ($3, $4)`

func (s *Server) clearSessions(ctx context.Context, pending *authState, currentCookie string) error {
	if pending == nil && currentCookie == "" {
		return nil
	}
	err := postgres.TransactWithWriteTimeouts(ctx, s.pool, func(tx pgx.Tx) error {
		var pendingHash []byte
		if pending != nil {
			pendingHash = cookieHash(pending.Session)
			if _, err := s.consumeAttempt(ctx, tx, pending, pendingHash); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, clearSessionsSQL,
			s.trust.Issuer(), s.settings.ClientID, pendingHash, cookieHash(currentCookie))
		return err
	})
	if err != nil {
		return writeErr(ctx, err)
	}
	return nil
}

const revokeSIDSQL = `WITH mismatch AS (
	SELECT FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND $4<>'' AND subject<>$4
), revoked AS (
	DELETE FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND NOT EXISTS (SELECT FROM mismatch)
)
INSERT INTO identity_session_revocations (issuer, client_id, sid, expires_at)
SELECT $1, $2, $3, statement_timestamp()+$5::interval+$6::interval WHERE NOT EXISTS (SELECT FROM mismatch)
ON CONFLICT (issuer, client_id, sid) DO UPDATE
SET expires_at=GREATEST(identity_session_revocations.expires_at, EXCLUDED.expires_at)`

func (s *Server) revokeSID(ctx context.Context, principal identity.Principal) error {
	return s.withSID(ctx, principal, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, revokeSIDSQL,
			principal.Issuer, s.settings.ClientID, principal.SID, principal.Subject, s.settings.AttemptTTL, 2*s.trust.ClockSkew())
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return identity.ErrInvalid
		}
		return nil
	})
}

const advisorySIDLockSQL = `SELECT pg_advisory_xact_lock($1)`

func (s *Server) withSID(ctx context.Context, principal identity.Principal, work func(pgx.Tx) error) error {
	err := postgres.TransactWithWriteTimeouts(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, advisorySIDLockSQL, sidLock(principal.Issuer, s.settings.ClientID, principal.SID)); err != nil {
			return err
		}
		return work(tx)
	})
	if err != nil && !errors.Is(err, identity.ErrInvalid) && !errors.Is(err, ErrForbidden) {
		return writeErr(ctx, err)
	}
	return err
}

func writeErr(ctx context.Context, err error) error {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return postgres.ErrCommitUnknown
	}
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
		return ctxErr
	}
	return identity.ErrUnavailable
}

func dbErr(ctx context.Context) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return identity.ErrUnavailable
}
