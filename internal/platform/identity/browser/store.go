package browser

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
)

const (
	attemptIssuer  = "urn:nilshift:browser-login"
	pruneBatch     = 1000
	sessionExpiry  = `LEAST(idle_until, absolute_until)`
	expiredSession = sessionExpiry + ` <= statement_timestamp()`
	activeSession  = `idle_until > clock_timestamp() AND absolute_until > clock_timestamp()`
	readyQuery     = `SELECT ` + postgres.WritableSQL + `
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
)

type idleDeadlineMode bool

const (
	leaveIdleDeadline  idleDeadlineMode = false
	extendIdleDeadline idleDeadlineMode = true
)

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.CheckAccess(ctx, pool, readyQuery)
}

type sessionRow struct {
	account uuid.UUID
	subject string
}

func cookieHash(cookie string) []byte {
	sum := sha256.Sum256([]byte(cookie))
	return sum[:]
}

func sidLock(issuer, clientID, sid string) int64 {
	sum := sha256.Sum256([]byte(issuer + "\x00" + clientID + "\x00" + sid))
	return int64(binary.BigEndian.Uint64(sum[:8])) //nolint:gosec // G115: bit-preserving advisory lock key
}

func (s *Server) createSession(ctx context.Context, attempt authState, account uuid.UUID, principal identity.Principal) (string, error) {
	hash := cookieHash(attempt.Session)
	err := s.withSID(ctx, principal, func(tx pgx.Tx) error {
		fresh, err := s.consumeAttempt(ctx, tx, attempt, hash)
		if err != nil {
			return err
		}
		if !fresh {
			return ErrForbidden
		}
		tag, err := tx.Exec(ctx, `INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
			SELECT $1, $2, $3, $4, $5, $6, statement_timestamp()+$7::interval, statement_timestamp()+$8::interval
			WHERE NOT EXISTS (SELECT FROM identity_session_revocations
				WHERE issuer=$3 AND client_id=$4 AND sid=$6 AND expires_at > statement_timestamp())`,
			hash, account, principal.Issuer, s.settings.ClientID, principal.Subject, principal.SID, s.settings.IdleTTL, s.settings.AbsoluteTTL)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrForbidden
		}
		if len(attempt.PreviousSessionCookieHash) != 0 {
			_, err = tx.Exec(ctx, `DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`,
				attempt.PreviousSessionCookieHash, principal.Issuer, s.settings.ClientID)
			if err != nil {
				return err
			}
		}
		if attempt.expired(s.trust.Now()) {
			return ErrForbidden
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return attempt.Session, nil
}

func (s *Server) loadSession(ctx context.Context, cookie string, mode idleDeadlineMode) (sessionRow, error) {
	const columns = `account_id, subject`
	var result pgx.Row
	if mode == extendIdleDeadline {
		result = s.pool.QueryRow(ctx, `UPDATE identity_sessions
			SET idle_until=LEAST(absolute_until, clock_timestamp()+$4::interval)
			WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND `+activeSession+`
			RETURNING `+columns,
			cookieHash(cookie), s.trust.Issuer(), s.settings.ClientID, s.settings.IdleTTL)
	} else {
		result = s.pool.QueryRow(ctx, `SELECT `+columns+` FROM identity_sessions
			WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND `+activeSession,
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

func (s *Server) consumeAttempt(ctx context.Context, tx pgx.Tx, attempt authState, hash []byte) (bool, error) {
	remaining := time.Unix(0, attempt.ExpiresAtUnixNano).Sub(s.trust.Now())
	tag, err := tx.Exec(ctx, `INSERT INTO identity_session_revocations (issuer, client_id, sid, expires_at)
		VALUES ($1, $2, $3, statement_timestamp()+$4::interval+$5::interval)
		ON CONFLICT DO NOTHING`, attemptIssuer, s.settings.ClientID, hex.EncodeToString(hash), remaining, 2*s.trust.ClockSkew())
	return tag.RowsAffected() == 1, err
}

func (s *Server) cancelLogin(ctx context.Context, attempt authState, cookie string) error {
	hash := cookieHash(attempt.Session)
	var current []byte
	if cookie != "" {
		current = cookieHash(cookie)
	}
	err := postgres.TransactWithWriteTimeouts(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := s.consumeAttempt(ctx, tx, attempt, hash); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND cookie_hash IN ($3, $4)`,
			s.trust.Issuer(), s.settings.ClientID, hash, current)
		return err
	})
	if err != nil {
		return writeErr(ctx, err)
	}
	return nil
}

func (s *Server) deleteSession(ctx context.Context, cookie string) error {
	if cookie == "" {
		return nil
	}
	err := postgres.TransactWithWriteTimeouts(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`,
			cookieHash(cookie), s.trust.Issuer(), s.settings.ClientID)
		return err
	})
	if err != nil {
		return writeErr(ctx, err)
	}
	return nil
}

func (s *Server) revokeSID(ctx context.Context, principal identity.Principal) error {
	return s.withSID(ctx, principal, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `WITH mismatch AS (
			SELECT FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND $4<>'' AND subject<>$4
		), revoked AS (
			DELETE FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND NOT EXISTS (SELECT FROM mismatch)
		)
		INSERT INTO identity_session_revocations (issuer, client_id, sid, expires_at)
		SELECT $1, $2, $3, statement_timestamp()+$5::interval+$6::interval WHERE NOT EXISTS (SELECT FROM mismatch)
		ON CONFLICT (issuer, client_id, sid) DO UPDATE
		SET expires_at=GREATEST(identity_session_revocations.expires_at, EXCLUDED.expires_at)`,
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

func (s *Server) withSID(ctx context.Context, principal identity.Principal, work func(pgx.Tx) error) error {
	err := postgres.TransactWithWriteTimeouts(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, sidLock(principal.Issuer, s.settings.ClientID, principal.SID)); err != nil {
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

func PreviewExpiredSessions(ctx context.Context, pool *pgxpool.Pool) (eligible int64, oldestSeconds *float64, err error) {
	if pool == nil {
		return 0, nil, identity.ErrUnavailable
	}
	const query = `SELECT count(*),
			extract(epoch FROM statement_timestamp() - min(` + sessionExpiry + `))::float8
		FROM identity_sessions WHERE ` + expiredSession + `
		HAVING ` + postgres.PrimarySQL
	if err := pool.QueryRow(ctx, query).Scan(&eligible, &oldestSeconds); err != nil {
		return 0, nil, dbErr(ctx)
	}
	return eligible, oldestSeconds, nil
}

func PruneExpiredSessions(ctx context.Context, pool *pgxpool.Pool) (confirmed int64, err error) {
	const sessions = `WITH batch AS (
			SELECT cookie_hash FROM identity_sessions
			WHERE ` + expiredSession + `
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM identity_sessions USING batch
		WHERE identity_sessions.cookie_hash=batch.cookie_hash`
	const revocations = `WITH batch AS (
			SELECT issuer, client_id, sid FROM identity_session_revocations
			WHERE expires_at <= statement_timestamp()
			LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		DELETE FROM identity_session_revocations r USING batch b
		WHERE (r.issuer, r.client_id, r.sid) = (b.issuer, b.client_id, b.sid)`
	confirmed, err = pruneExpired(ctx, pool, sessions)
	if err == nil {
		_, err = pruneExpired(ctx, pool, revocations)
	}
	return confirmed, err
}

func pruneExpired(ctx context.Context, pool *pgxpool.Pool, query string) (confirmed int64, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return confirmed, err
		}
		var removed int64
		err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			tag, err := tx.Exec(ctx, query, pruneBatch)
			removed = tag.RowsAffected()
			return err
		})
		if errors.Is(err, postgres.ErrCommitUnknown) {
			return confirmed, postgres.ErrCommitUnknown
		}
		if err != nil {
			return confirmed, dbErr(ctx)
		}
		confirmed += removed
		if removed < pruneBatch {
			return confirmed, nil
		}
	}
}
