// Package valkeyview implements a fail-open Valkey/Redis sharedread.Copies
// adapter attached to a proc.Scope lifecycle. Cache errors degrade to
// sharedread.Bypass so reads fall through to the authoritative source under
// the view's participant and source concurrency limits while suppressing
// repeated outage warnings and skipping writes during shutdown.
package valkeyview

import (
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	configuration   = configerr.New("valkeyview")
	defaultTimeouts = Timeouts{Get: 120 * time.Millisecond, Write: 90 * time.Millisecond}
)

// Timeouts configures per-command deadlines for Valkey cache reads and fills.
type Timeouts struct {
	// Get bounds cache GET operations; must be positive and strictly less than Projection.LoadTimeout.
	Get time.Duration
	// Write bounds cache SET operations; must be positive.
	Write time.Duration
}

func (t Timeouts) check() error {
	switch {
	case t.Get <= 0:
		return errors.Join(sharedread.ErrConfig, configuration.Field("Get", configerr.OutOfRange))
	case t.Write <= 0:
		return errors.Join(sharedread.ErrConfig, configuration.Field("Write", configerr.OutOfRange))
	default:
		return nil
	}
}

// Client manages a process-owned Valkey/Redis connection for fail-open shared
// read copies and tracks outage warning suppression. Safe for concurrent use.
// A zero-value Client fails closed in Copies.Check and degrades to
// sharedread.Bypass on Get and a no-op on Set. Its formatted and logged
// representations are redacted.
type Client struct {
	raw          *goredis.Client
	timeouts     Timeouts
	stopping     <-chan struct{}
	lookupOutage atomic.Bool
}

// String redacts Client when formatted.
func (*Client) String() string { return "[redacted]" }

// GoString redacts Client in %#v formatting.
func (*Client) GoString() string { return "valkeyview.Client{[redacted]}" }

// LogValue redacts Client in structured logs.
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (c *Client) ready() bool {
	return c != nil && c.raw != nil
}

func (c *Client) isStopping() bool {
	select {
	case <-c.stopping:
		return true
	default:
		return false
	}
}

// Attach connects a Valkey Client with default timeouts (120ms Get, 90ms Write)
// and registers cleanup on life. If cfg is nil, Attach returns (nil, nil) to
// disable remote copies while keeping source and participant limits active.
// Returns proc.ErrRegistration when cfg is non-nil and life is nil, unowned, or
// already sealed.
func Attach(life *proc.Scope, cfg *redis.Config) (*Client, error) {
	return AttachWithTimeouts(life, cfg, defaultTimeouts)
}

// AttachWithTimeouts connects a Valkey Client using explicit command timeouts
// and registers cleanup on life. If cfg is nil, it returns (nil, nil). Returns
// proc.ErrRegistration when cfg is non-nil and life is nil, unowned, or already
// sealed.
func AttachWithTimeouts(life *proc.Scope, cfg *redis.Config, timeouts Timeouts) (*Client, error) {
	if cfg == nil {
		return nil, nil //nolint:nilnil // An omitted cache disables remote copies.
	}
	if life == nil {
		return nil, proc.ErrRegistration
	}
	if err := timeouts.check(); err != nil {
		return nil, err
	}
	raw, err := redis.NewClient(*cfg)
	if err != nil {
		return nil, err
	}
	if err := life.OwnCloser(raw); err != nil {
		return nil, err
	}
	return &Client{raw: raw, timeouts: timeouts, stopping: life.Stopping()}, nil
}
