// Package worker implements a standalone River background worker example for
// fulfillment inventory holds, pairing atomic transactional enqueue with
// local transactional execution and restart-safe commit confirmation.
package worker

import (
	"cmp"
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// Owner is the PostgreSQL database owner name for the fulfillment service.
	Owner = "fulfillment"
	// Queue is the River queue polled by the fulfillment hold-release worker.
	Queue = "holds"
	// JobKind is the stable River job kind name for [ReleaseHoldArgs].
	JobKind = "release_hold_v1"
	// DefaultMaxWorkers is the worker concurrency used when Config.MaxWorkers is zero.
	DefaultMaxWorkers = 2

	// StatusHeld marks an active hold eligible for release or capture.
	StatusHeld = "held"
	// StatusCaptured marks a hold claimed by checkout and ineligible for release.
	StatusCaptured = "captured"
	// StatusReleased marks a hold released back to inventory by the worker.
	StatusReleased = "released"

	maxSKULength = 64
)

var (
	// ErrInvalidHold indicates malformed hold input or an invalid hold UUID.
	ErrInvalidHold = errors.New("invalid hold")
	// ErrHoldNotFound indicates no hold row exists for the given ID.
	ErrHoldNotFound = errors.New("hold not found")
	// ErrHoldIneligible indicates the hold is no longer in the held state.
	ErrHoldIneligible = errors.New("hold ineligible for release")
)

// HoldInput describes an inventory hold created by the application role.
type HoldInput struct {
	SKU      string
	Quantity int64
}

// Validate checks that SKU is a bounded non-whitespace token and Quantity is positive.
func (in HoldInput) Validate() error {
	if !strict.CleanToken(in.SKU) || len(in.SKU) > maxSKULength || in.Quantity <= 0 {
		return ErrInvalidHold
	}
	return nil
}

// PlacedHold identifies a committed hold row and its atomically enqueued River job.
type PlacedHold struct {
	HoldID string
	JobID  int64
}

// ReleaseHoldArgs carries the River job payload for releasing one inventory hold.
type ReleaseHoldArgs struct {
	HoldID string `json:"hold_id"`
}

// Kind returns the stable River job kind identifier.
func (ReleaseHoldArgs) Kind() string { return JobKind }

// InsertOpts routes [ReleaseHoldArgs] onto [Queue] with bounded retries.
func (ReleaseHoldArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue, MaxAttempts: 3}
}

// Validate checks that HoldID is a canonical non-nil UUID.
func (a ReleaseHoldArgs) Validate() error {
	if !strict.ValidUUID(a.HoldID) {
		return ErrInvalidHold
	}
	return nil
}

// Producer writes inventory holds and enqueues release jobs atomically using
// the application database role. The zero value fails closed.
type Producer struct {
	pool  *pgxpool.Pool
	queue *river.Client[pgx.Tx]
}

// Attach binds a River job producer and hold table privilege checks onto life.
func Attach(life *proc.Scope, pool *pgxpool.Pool) (*Producer, error) {
	if life == nil || pool == nil {
		return nil, proc.ErrRegistration
	}
	queue, err := producer.Attach(life, pool)
	if err != nil {
		return nil, err
	}
	obs := postgres.Observer{Pool: pool, Message: "holds_producer"}
	const accessSQL = `SELECT has_column_privilege('app.holds', 'id', 'INSERT')
		AND has_column_privilege('app.holds', 'sku', 'INSERT')
		AND has_column_privilege('app.holds', 'quantity', 'INSERT')
		AND has_column_privilege('app.holds', 'id', 'SELECT')
		AND has_column_privilege('app.holds', 'status', 'SELECT')
		AND has_column_privilege('app.holds', 'status', 'UPDATE')`
	if err := life.Require(func(ctx context.Context) error {
		return obs.CheckAccess(ctx, "holds_access", accessSQL)
	}); err != nil {
		return nil, err
	}
	return &Producer{pool: pool, queue: queue}, nil
}

// PlaceHold inserts a hold row and enqueues its [ReleaseHoldArgs] job in one
// PostgreSQL transaction. A failed enqueue rolls back the hold insert.
func (p *Producer) PlaceHold(ctx context.Context, in HoldInput) (PlacedHold, error) {
	if p == nil || p.pool == nil || p.queue == nil {
		return PlacedHold{}, jobs.ErrRegistry
	}
	if err := in.Validate(); err != nil {
		return PlacedHold{}, err
	}
	id := uuid.New().String()
	var jobID int64
	err := postgres.Transact(ctx, p.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO app.holds (id, sku, quantity) VALUES ($1, $2, $3)`, id, in.SKU, in.Quantity)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return postgres.ErrTarget
		}
		ins, err := p.queue.InsertTx(ctx, tx, ReleaseHoldArgs{HoldID: id}, nil)
		if err != nil {
			return err
		}
		jobID = ins.Job.ID
		return nil
	})
	if err != nil {
		return PlacedHold{}, err
	}
	return PlacedHold{HoldID: id, JobID: jobID}, nil
}

// CaptureHold marks a held reservation as captured so the background worker
// cancels any pending release job without releasing inventory.
func (p *Producer) CaptureHold(ctx context.Context, holdID string) error {
	if p == nil || p.pool == nil {
		return jobs.ErrRegistry
	}
	if !strict.ValidUUID(holdID) {
		return ErrInvalidHold
	}
	return postgres.Transact(ctx, p.pool, func(tx pgx.Tx) error {
		var status string
		err := tx.QueryRow(ctx, `SELECT status FROM app.holds WHERE id = $1 FOR UPDATE`, holdID).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrHoldNotFound
		}
		if err != nil {
			return err
		}
		if status != StatusHeld {
			return ErrHoldIneligible
		}
		tag, err := tx.Exec(ctx, `UPDATE app.holds SET status = $2 WHERE id = $1 AND status = $3`, holdID, StatusCaptured, StatusHeld)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return postgres.ErrTarget
		}
		return nil
	})
}

// Config holds River worker database settings and concurrency for the hold worker.
type Config struct {
	jobs.Config `yaml:",inline"`
	// MaxWorkers sets River queue concurrency; zero defaults to [DefaultMaxWorkers].
	MaxWorkers int `yaml:"MaxWorkers"`
}

// Validate checks that MaxWorkers is within River's supported bounds.
func (c Config) Validate() error {
	if c.MaxWorkers < 0 || c.MaxWorkers > river.QueueNumWorkersMax {
		return jobs.ErrConfig.Field("MaxWorkers", configerr.OutOfRange)
	}
	return nil
}

// CheckAccess verifies least-privilege worker SELECT and UPDATE grants on app.holds.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	const accessSQL = `SELECT has_column_privilege('app.holds', 'id', 'SELECT')
		AND has_column_privilege('app.holds', 'status', 'SELECT')
		AND has_column_privilege('app.holds', 'release_count', 'SELECT')
		AND has_column_privilege('app.holds', 'status', 'UPDATE')
		AND has_column_privilege('app.holds', 'release_count', 'UPDATE')
		AND has_column_privilege('app.holds', 'released_at', 'UPDATE')`
	return jobs.CheckAccessFor(ctx, pool, "holds_access", accessSQL)
}

// Registry constructs and validates a [jobs.Registry] running [ApplyRelease]
// and [ConfirmRelease] through [jobs.RegisterLocal].
func Registry(maxWorkers int) (*jobs.Registry, error) {
	if maxWorkers < 0 || maxWorkers > river.QueueNumWorkersMax {
		return nil, jobs.ErrConfig.Field("MaxWorkers", configerr.OutOfRange)
	}
	r := jobs.NewRegistry()
	jobs.RegisterLocal(r, cmp.Or(maxWorkers, DefaultMaxWorkers), ApplyRelease, ConfirmRelease)
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return r, nil
}

// Command returns the managed [jobs.Command] for the fulfillment hold worker.
func Command(configFile string) jobs.Command[Config] {
	return jobs.Command[Config]{
		Owner:       Owner,
		ConfigFile:  configFile,
		CheckAccess: CheckAccess,
		Assemble: func(_ context.Context, _ *pgxpool.Pool, cfg Config, _ *proc.Scope) (*jobs.Registry, error) {
			return Registry(cfg.MaxWorkers)
		},
	}
}

// ApplyRelease transitions an eligible hold to released inside the local job
// completion transaction, canceling captured or missing holds without side effects.
func ApplyRelease(ctx context.Context, tx pgx.Tx, args ReleaseHoldArgs) error {
	if err := args.Validate(); err != nil {
		return river.JobCancel(err)
	}
	if tx == nil {
		return jobs.ErrRegistry
	}
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM app.holds WHERE id = $1 FOR UPDATE`, args.HoldID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return river.JobCancel(ErrHoldNotFound)
	}
	if err != nil {
		return err
	}
	switch status {
	case StatusReleased:
		return nil
	case StatusHeld:
		tag, err := tx.Exec(ctx, `UPDATE app.holds
			SET status = $2, release_count = release_count + 1, released_at = now()
			WHERE id = $1 AND status = $3`, args.HoldID, StatusReleased, StatusHeld)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return postgres.ErrTarget
		}
		return nil
	default:
		return river.JobCancel(ErrHoldIneligible)
	}
}

// ConfirmRelease verifies after an uncertain commit ([postgres.ErrCommitUnknown])
// that the hold transitioned to released exactly once.
func ConfirmRelease(ctx context.Context, tx pgx.Tx, args ReleaseHoldArgs) (bool, error) {
	if !strict.ValidUUID(args.HoldID) {
		return false, nil
	}
	if tx == nil {
		return false, jobs.ErrRegistry
	}
	var confirmed bool
	err := tx.QueryRow(ctx, `SELECT status = $2 AND release_count = 1 FROM app.holds WHERE id = $1`, args.HoldID, StatusReleased).Scan(&confirmed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return confirmed, err
}
