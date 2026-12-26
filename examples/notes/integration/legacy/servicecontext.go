//go:build integration

package legacy

import (
	"context"
	"errors"
	"log/slog"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/examples/notes/internal/display"
	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	service.LocalConfig `yaml:",inline"`
	Postgres            postgres.Config `yaml:"Postgres"`
	Cache               *redis.Config   `yaml:"Cache"`
}

type ServiceContext struct {
	Config  Config
	Notes   notes.Notes
	allowed func() bool
	Preview *display.Preview
	Cache   *goredis.Client
}

var alice = notes.Identity{Issuer: "https://notes.test", Subject: "alice"}

func Preview(store notes.Notes, cache *goredis.Client, draining func() bool) *display.Preview {
	return display.New("v2:1", cache, draining, func(ctx context.Context, id int64) (display.Note, error) {
		n, err := store.Get(ctx, alice, id)
		return display.Note{Title: n.Title, Revision: n.Revision}, err
	})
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
	s := &ServiceContext{Config: c, Notes: notes.Notes{DB: pool}, allowed: allowed}
	if err := s.Notes.Check(ctx); err != nil {
		return nil, errors.Join(err, s.Close(parent))
	}
	if c.Cache != nil {
		cache, err := redis.NewClient(*c.Cache)
		if err != nil {
			return nil, errors.Join(err, s.Close(parent))
		}
		s.Cache = cache
	}
	s.Preview = Preview(s.Notes, s.Cache, func() bool { return parent.Err() != nil })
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
	s.Preview.Wait()
	var err error
	if s.Cache != nil {
		if err = s.Cache.Close(); err != nil {
			slog.Error("notes shutdown", slog.String("phase", "cache_close_failed"))
		} else {
			slog.Info("notes shutdown", slog.String("phase", "cache_closed"))
		}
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
