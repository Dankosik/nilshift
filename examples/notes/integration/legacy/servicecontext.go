//go:build integration

package legacy

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/examples/notes/internal/display"
	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	service.LocalConfig `yaml:",inline"`
	Postgres            postgres.Config   `yaml:"Postgres"`
	Cache               *redis.Config     `yaml:"Cache"`
	Telemetry           *telemetry.Config `yaml:"Telemetry"`
}

type ServiceContext struct {
	Config                Config
	Notes                 store
	allowed               func() bool
	Preview               *display.Preview
	Cache                 *goredis.Client
	telemetry             *telemetry.Handle
	unregisterPoolMetrics func()
}

var alice = notes.Identity{Issuer: "https://notes.test", Subject: "alice"}

type store struct {
	notes.Notes
	display.Source
}

func postgresNotes(pool *pgxpool.Pool) store {
	var s store
	s.DB = pool
	s.Source = display.PostgresSource(pool.Stat().MaxConns(), s.readDisplay)
	return s
}

func (s store) readDisplay(ctx context.Context, id int64) (display.Note, error) {
	n, err := s.Get(ctx, alice, id)
	return display.Note{Title: n.Title, Revision: n.Revision}, err
}

func Open(parent context.Context, c Config, allowed func() bool) (*ServiceContext, error) {
	if allowed == nil {
		return nil, notes.ErrPermission
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "notes", c.Postgres)
	if err != nil {
		return nil, err
	}
	s := &ServiceContext{Config: c, Notes: postgresNotes(pool), allowed: allowed}
	if err := s.Notes.Check(ctx); err != nil {
		return nil, errors.Join(err, s.Close(parent))
	}
	if c.Telemetry != nil && c.Telemetry.Enabled {
		tel, err := telemetry.Start(parent, "notes", *c.Telemetry)
		if err != nil {
			return nil, errors.Join(err, s.Close(parent))
		}
		s.telemetry = tel
		s.unregisterPoolMetrics = postgres.ObservePool(pool, "app")
	}
	if c.Cache != nil {
		cache, err := redis.NewClient(*c.Cache)
		if err != nil {
			return nil, errors.Join(err, s.Close(parent))
		}
		s.Cache = cache
	}
	s.Preview = s.Notes.Preview(s.Cache, func() bool { return parent.Err() != nil })
	s.Notes.Invalidate = s.Preview.Invalidate
	return s, nil
}

func (s *ServiceContext) Ready(parent context.Context) bool {
	if s == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(parent, 150*time.Millisecond)
	defer cancel()
	return s.Notes.Check(ctx) == nil
}

func (s *ServiceContext) Close(parent context.Context) error {
	if s == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), web.CleanupTimeout)
	defer cancel()
	err := s.Preview.Close(ctx, s.telemetry)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if s.unregisterPoolMetrics != nil {
		s.unregisterPoolMetrics()
	}
	if s.Notes.DB != nil {
		if closeErr := postgres.ClosePool(ctx, s.Notes.DB); closeErr != nil {
			slog.Error("notes shutdown", slog.String("phase", "postgres_close_failed"))
			return errors.Join(err, closeErr)
		}
		slog.Info("notes shutdown", slog.String("phase", "postgres_closed"))
	}
	return err
}
