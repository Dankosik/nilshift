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
	// ErrRestore indicates local history has not been verified or the recovery interval is invalid.
	ErrRestore = errors.New("stop webhook recovery and verify local history")
	// ErrReceived indicates the provider event already has a stored receipt in app.webhook_events.
	ErrReceived = errors.New("use existing webhook receipt")
	// ErrSourceMismatch indicates the gap's SourceID is empty or does not match the expected source.
	ErrSourceMismatch = errors.New("webhook source mismatch")
)

const selectReceiptByProviderEventSQL = `SELECT id
	FROM app.webhook_events
	WHERE source_id = $1 AND provider_event_id = $2`

// Gap describes an out-of-band webhook recovery window and optional provider
// event ID to check before re-fetching or replaying from the provider.
type Gap struct {
	SourceID string
	EventID  string
	Start    time.Time
	End      time.Time
	// HistoryVerified must be true to attest that local webhook history covering [Start, End) was verified.
	HistoryVerified bool
}

func (g Gap) intervalString() string {
	return fmt.Sprintf("[%s, %s)", g.Start.UTC().Format(time.RFC3339Nano), g.End.UTC().Format(time.RFC3339Nano))
}

// Check validates g's history verification flag, non-empty [Start, End)
// interval, and SourceID, and when EventID is set checks app.webhook_events,
// returning ErrReceived if a receipt already exists.
func (g Gap) Check(ctx context.Context, pool *pgxpool.Pool, sourceID string) error {
	if !g.HistoryVerified {
		return fmt.Errorf("%w %s", ErrRestore, g.intervalString())
	}
	if g.Start.IsZero() || !g.End.After(g.Start) {
		return fmt.Errorf("%w: invalid interval %s", ErrRestore, g.intervalString())
	}
	if sourceID == "" || g.SourceID != sourceID {
		return ErrSourceMismatch
	}
	if g.EventID == "" {
		return ctx.Err()
	}
	if pool == nil {
		return ErrConfig
	}

	var receiptID string
	err := pool.QueryRow(ctx, selectReceiptByProviderEventSQL, sourceID, g.EventID).Scan(&receiptID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w %s", ErrReceived, receiptID)
}
