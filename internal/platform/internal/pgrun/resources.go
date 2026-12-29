package pgrun

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
)

const FlushTimeout = 500 * time.Millisecond

type Resources struct {
	Pool        *pgxpool.Pool
	tel         *telemetry.Handle
	stopMetrics func()
}

func (r *Resources) Start(ctx context.Context, pool *pgxpool.Pool, role string, start func(context.Context) (*telemetry.Handle, error)) error {
	r.Pool = pool
	if start != nil {
		var err error
		r.tel, err = start(ctx)
		if err != nil {
			return err
		}
	}
	r.stopMetrics = postgres.ObservePool(pool, role)
	return nil
}

func (r *Resources) FlushReserve() time.Duration {
	if r.tel == nil {
		return 0
	}
	return FlushTimeout
}

func (r *Resources) Acquired() int32 {
	if r.Pool == nil {
		return 0
	}
	return r.Pool.Stat().AcquiredConns()
}

type Cleanup struct {
	Err             error
	Phase           string
	TelemetryFailed bool
}

func (r *Resources) Close(ctx context.Context, release error) Cleanup {
	result := Cleanup{Err: release}
	if !proc.CanReleaseDependencies(release, nil) {
		result.Phase = "release_timeout"
		if errors.Is(release, proc.ErrDrain) {
			result.Phase = "resource_drain_failed"
		}
		return result
	}
	if r.Pool == nil {
		return result
	}
	deadline, _ := ctx.Deadline()
	if r.tel != nil {
		if wait := min(FlushTimeout, time.Until(deadline)/2); wait > 0 && ctx.Err() == nil {
			result.TelemetryFailed = r.tel.Shutdown(ctx, wait) != nil
		} else {
			result.Phase = "telemetry_skipped"
		}
	}
	if r.stopMetrics != nil {
		r.stopMetrics()
	}
	if result.Phase != "" || time.Until(deadline) <= 0 || ctx.Err() != nil || postgres.ClosePool(ctx, r.Pool) != nil {
		if result.Phase == "" {
			result.Phase = "postgres_close_timeout"
		}
		result.Err = errors.Join(release, proc.ErrCleanupTimeout)
	}
	return result
}
