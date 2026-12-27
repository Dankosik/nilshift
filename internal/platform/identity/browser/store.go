package browser

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
)

const (
	pruneBatch     = 1000
	sessionExpiry  = `LEAST(idle_until, absolute_until)`
	expiredSession = sessionExpiry + ` <= statement_timestamp()`
	activeSession  = `idle_until > clock_timestamp() AND absolute_until > clock_timestamp()`
	readyQuery     = `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_table_privilege('identity_sessions', 'SELECT')
		AND has_table_privilege('identity_sessions', 'INSERT')
		AND has_table_privilege('identity_sessions', 'UPDATE')
		AND has_table_privilege('identity_sessions', 'DELETE')
		AND NOT EXISTS (SELECT cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until FROM identity_sessions WHERE false)`
)

type idleDeadlineMode bool

const (
	leaveIdleDeadline  idleDeadlineMode = false
	extendIdleDeadline idleDeadlineMode = true
)

func Ready(ctx context.Context, pool *pgxpool.Pool) bool {
	return CheckAccess(ctx, pool) == nil
}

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

func (s *Server) createSession(ctx context.Context, previousHash []byte, account uuid.UUID, principal identity.Principal) (string, error) {
	cookie := rand.Text()
	err := s.withSIDBatch(ctx, principal, func(batch *pgx.Batch) {
		if len(previousHash) > 0 {
			batch.Queue(`DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`, previousHash, principal.Issuer, s.profile.ClientID)
		}
		batch.Queue(`INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
			VALUES ($1, $2, $3, $4, $5, $6, statement_timestamp()+$7::interval, statement_timestamp()+$8::interval)`,
			cookieHash(cookie), account, principal.Issuer, s.profile.ClientID, principal.Subject, principal.SID, s.idleTTL, s.absoluteTTL)
	})
	if err != nil {
		return "", err
	}
	return cookie, nil
}

func (s *Server) loadSession(ctx context.Context, cookie string, mode idleDeadlineMode) (sessionRow, error) {
	const columns = `account_id, subject`
	var result pgx.Row
	if mode == extendIdleDeadline {
		result = s.pool.QueryRow(ctx, `UPDATE identity_sessions
			SET idle_until=LEAST(absolute_until, clock_timestamp()+$4::interval)
			WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND `+activeSession+`
			RETURNING `+columns,
			cookieHash(cookie), s.trust.Issuer(), s.profile.ClientID, s.idleTTL)
	} else {
		result = s.pool.QueryRow(ctx, `SELECT `+columns+` FROM identity_sessions
			WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND `+activeSession,
			cookieHash(cookie), s.trust.Issuer(), s.profile.ClientID)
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

func (s *Server) deleteSession(ctx context.Context, cookie string) error {
	if cookie == "" {
		return nil
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`,
		cookieHash(cookie), s.trust.Issuer(), s.profile.ClientID); err != nil {
		return dbErr(ctx)
	}
	return nil
}

func (s *Server) revokeSID(ctx context.Context, principal identity.Principal) error {
	return s.withSIDBatch(ctx, principal, func(batch *pgx.Batch) {
		batch.Queue(`WITH mismatch AS (
			SELECT FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND $4<>'' AND subject<>$4
		), revoked AS (
			DELETE FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND NOT EXISTS (SELECT FROM mismatch)
		)
		SELECT EXISTS (SELECT FROM mismatch)`, principal.Issuer, s.profile.ClientID, principal.SID, principal.Subject).QueryRow(func(row pgx.Row) error {
			var mismatch bool
			if err := row.Scan(&mismatch); err != nil {
				return err
			}
			if mismatch {
				return identity.ErrInvalid
			}
			return nil
		})
	})
}

func (s *Server) withSIDBatch(ctx context.Context, principal identity.Principal, queue func(*pgx.Batch)) error {
	var batch pgx.Batch
	batch.BeginTx(pgx.TxOptions{})
	batch.Queue(`SELECT pg_advisory_xact_lock($1)`, sidLock(principal.Issuer, s.profile.ClientID, principal.SID))
	queue(&batch)
	results := s.pool.SendBatch(ctx, &batch)
	tx := results.Tx()
	defer func() {
		if tx != nil {
			_ = postgres.Rollback(ctx, tx)
		}
	}()
	if err := results.Close(); err != nil {
		if errors.Is(err, identity.ErrInvalid) {
			return identity.ErrInvalid
		}
		return dbErr(ctx)
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return dbErr(ctx)
	}
	tx = nil
	return nil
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
		HAVING NOT pg_is_in_recovery()`
	if err := pool.QueryRow(ctx, query).Scan(&eligible, &oldestSeconds); err != nil {
		return 0, nil, dbErr(ctx)
	}
	return eligible, oldestSeconds, nil
}

func PruneExpiredSessions(ctx context.Context, pool *pgxpool.Pool) (confirmed int64, err error) {
	const query = `WITH batch AS (
			SELECT cookie_hash FROM identity_sessions
			WHERE ` + expiredSession + `
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM identity_sessions USING batch
		WHERE identity_sessions.cookie_hash=batch.cookie_hash`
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
