package browserconfirm

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
)

type SessionCleanupResult struct {
	Mode                  string    `json:"mode"`
	Outcome               string    `json:"outcome"`
	DurationSeconds       float64   `json:"duration_seconds"`
	EligibleCount         *int64    `json:"eligible_count,omitzero"`
	OldestEligibleSeconds *float64  `json:"oldest_eligible_seconds,omitzero"`
	DeletedCount          *int64    `json:"deleted_count,omitzero"`
	LastSuccessAt         time.Time `json:"last_success_at,omitzero"`
}

func RunSessionCleanup(ctx context.Context, pool *pgxpool.Pool, mode string, budget time.Duration) (result SessionCleanupResult, err error) {
	started := time.Now()
	defer func() { result.DurationSeconds = time.Since(started).Seconds() }()
	result.Outcome = "error"
	switch mode {
	case "", "off":
		result.Mode, result.Outcome = "off", "skipped"
		return result, nil
	case "preview", "execute":
		result.Mode = mode
	default:
		result.Mode = "invalid"
		return result, errors.New("invalid session cleanup mode")
	}
	if budget <= 0 {
		return result, errors.New("session cleanup requires a positive budget")
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	var count int64
	if mode == "preview" {
		count, result.OldestEligibleSeconds, err = browser.PreviewSessions(ctx, pool)
		if err == nil {
			result.EligibleCount = &count
		}
	} else {
		count, err = browser.PruneSessions(ctx, pool)
		result.DeletedCount = &count
		if err == nil {
			result.LastSuccessAt = time.Now().UTC()
		}
	}
	switch {
	case err == nil:
		result.Outcome = "ok"
	case errors.Is(err, postgres.ErrCommitUnknown):
		result.Outcome = "unknown"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		result.Outcome = "canceled"
	}
	return result, err
}
