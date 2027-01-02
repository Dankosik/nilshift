package browser

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/postgres"
)

const (
	pruneBatch     = 1000
	sessionExpiry  = `LEAST(idle_until, absolute_until)`
	expiredSession = sessionExpiry + ` <= statement_timestamp()`

	cleanupModeOff     = "off"
	cleanupModePreview = "preview"
	cleanupModeExecute = "execute"
	cleanupModeInvalid = "invalid"

	cleanupOutcomeOK       = "ok"
	cleanupOutcomeSkipped  = "skipped"
	cleanupOutcomeUnknown  = "unknown"
	cleanupOutcomeCanceled = "canceled"
	cleanupOutcomeError    = "error"
)

// SessionCleanupResult reports the mode, outcome, timing, and counts produced
// by RunSessionCleanup.
type SessionCleanupResult struct {
	Mode                  string    `json:"mode"`
	Outcome               string    `json:"outcome"`
	DurationSeconds       float64   `json:"duration_seconds"`
	EligibleCount         *int64    `json:"eligible_count,omitzero"`
	OldestEligibleSeconds *float64  `json:"oldest_eligible_seconds,omitzero"`
	ConfirmedDeletedCount *int64    `json:"deleted_count,omitzero"`
	LastSuccessAt         time.Time `json:"last_success_at,omitzero"`
}

// RunSessionCleanup previews or deletes expired identity_sessions and
// identity_session_revocations rows within budget. Supported modes are ""/"off"
// (no-op, outcome "skipped"), "preview" (counts expired sessions on primary),
// and "execute" (deletes expired rows in 1000-row FOR UPDATE SKIP LOCKED
// transactions). ConfirmedDeletedCount counts only rows from transactions whose
// commit confirmed; ErrCommitUnknown sets Outcome to "unknown".
func RunSessionCleanup(ctx context.Context, pool *pgxpool.Pool, mode string, budget time.Duration) (result SessionCleanupResult, err error) {
	started := time.Now()
	defer func() { result.DurationSeconds = time.Since(started).Seconds() }()
	result.Outcome = cleanupOutcomeError
	switch mode {
	case "", cleanupModeOff:
		result.Mode, result.Outcome = cleanupModeOff, cleanupOutcomeSkipped
		return result, nil
	case cleanupModePreview, cleanupModeExecute:
		result.Mode = mode
	default:
		result.Mode = cleanupModeInvalid
		return result, errors.New("invalid session cleanup mode")
	}
	if budget <= 0 {
		return result, errors.New("session cleanup requires a positive budget")
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	var count int64
	if mode == cleanupModePreview {
		count, result.OldestEligibleSeconds, err = previewExpiredSessions(ctx, pool)
		if err == nil {
			result.EligibleCount = &count
		}
	} else {
		count, err = pruneExpiredSessions(ctx, pool)
		result.ConfirmedDeletedCount = &count
		if err == nil {
			result.LastSuccessAt = time.Now().UTC()
		}
	}
	result.Outcome = cleanupOutcome(err)
	return result, err
}

func cleanupOutcome(err error) string {
	switch {
	case err == nil:
		return cleanupOutcomeOK
	case errors.Is(err, postgres.ErrCommitUnknown):
		return cleanupOutcomeUnknown
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return cleanupOutcomeCanceled
	default:
		return cleanupOutcomeError
	}
}

const previewExpiredSessionsSQL = `SELECT count(*),
		extract(epoch FROM statement_timestamp() - min(` + sessionExpiry + `))::float8
	FROM identity_sessions WHERE ` + expiredSession + `
	HAVING ` + postgres.PrimarySQL

func previewExpiredSessions(ctx context.Context, pool *pgxpool.Pool) (eligible int64, oldestSeconds *float64, err error) {
	if pool == nil {
		return 0, nil, identity.ErrUnavailable
	}
	if err := pool.QueryRow(ctx, previewExpiredSessionsSQL).Scan(&eligible, &oldestSeconds); err != nil {
		return 0, nil, dbErr(ctx)
	}
	return eligible, oldestSeconds, nil
}

const (
	pruneExpiredSessionsSQL = `WITH batch AS (
			SELECT cookie_hash FROM identity_sessions
			WHERE ` + expiredSession + `
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM identity_sessions USING batch
		WHERE identity_sessions.cookie_hash=batch.cookie_hash`

	pruneExpiredRevocationsSQL = `WITH batch AS (
			SELECT issuer, client_id, sid FROM identity_session_revocations
			WHERE expires_at <= statement_timestamp()
			LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		DELETE FROM identity_session_revocations r USING batch b
		WHERE (r.issuer, r.client_id, r.sid) = (b.issuer, b.client_id, b.sid)`
)

func pruneExpiredSessions(ctx context.Context, pool *pgxpool.Pool) (confirmed int64, err error) {
	if pool == nil {
		return 0, identity.ErrUnavailable
	}
	confirmed, err = pruneExpired(ctx, pool, pruneExpiredSessionsSQL)
	if err != nil {
		return confirmed, err
	}
	_, err = pruneExpired(ctx, pool, pruneExpiredRevocationsSQL)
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
