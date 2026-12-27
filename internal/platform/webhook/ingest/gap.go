package ingest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrRestore  = errors.New("stop webhook recovery and verify local history")
	ErrReceived = errors.New("use existing webhook receipt")
)

type Gap struct {
	SourceID, EventID string
	Start, End        time.Time
	HistoryVerified   bool
}

func (g Gap) Check(ctx context.Context, pool *pgxpool.Pool, sourceID string) error {
	if !g.HistoryVerified || g.Start.IsZero() || !g.End.After(g.Start) {
		interval := fmt.Sprintf("[%s, %s)", g.Start.UTC().Format(time.RFC3339Nano), g.End.UTC().Format(time.RFC3339Nano))
		if !g.HistoryVerified {
			return fmt.Errorf("%w %s", ErrRestore, interval)
		}
		return fmt.Errorf("%w: invalid interval %s", ErrRestore, interval)
	}
	if sourceID == "" || g.SourceID != sourceID {
		return errors.New("webhook source mismatch")
	}
	if g.EventID == "" {
		return ctx.Err()
	}
	var receiptID string
	err := pool.QueryRow(ctx, `SELECT id FROM app.webhook_events WHERE source_id=$1 AND provider_event_id=$2`, sourceID, g.EventID).Scan(&receiptID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w %s", ErrReceived, receiptID)
}
