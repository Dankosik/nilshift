package notes

import (
	"context"
	"errors"
	"log/slog"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	service.LocalConfig `yaml:",inline"`
	Postgres            *postgres.Config  `yaml:"Postgres"`
	Cache               *redis.Config     `yaml:"Cache"`
	Telemetry           *telemetry.Config `yaml:"Telemetry"`
	ImmutableSource     bool              `yaml:"ImmutableSource"`
}

type ServiceContext struct {
	Config                Config
	Notes                 Notes
	Actor                 int64
	allowed               func() bool
	cache                 *goredis.Client
	telemetry             *telemetry.Handle
	unregisterPoolMetrics func()
}

func NewServiceContext(c Config, spaceID, actor int64, allowed func() bool) (*ServiceContext, error) {
	return newServiceContext(context.Background(), c, spaceID, actor, allowed, nil)
}

func newServiceContext(parent context.Context, c Config, spaceID, actor int64, allowed func() bool, draining func() bool) (*ServiceContext, error) {
	if allowed == nil {
		return nil, ErrPermission
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.ImmutableSource {
		if c.Postgres != nil || c.Cache == nil {
			return nil, configerr.New("notes").Field("ImmutableSource", configerr.Conflict)
		}
	} else if c.Postgres == nil {
		return nil, postgres.ErrConfig.Field("Postgres", configerr.Required)
	}
	s := &ServiceContext{Config: c, Actor: actor, Notes: Notes{SpaceID: spaceID}, allowed: allowed}
	if c.Postgres != nil {
		ctx, cancel := context.WithTimeout(parent, 2*time.Second)
		defer cancel()
		pool, err := postgres.NewPool(ctx, "notes", *c.Postgres)
		if err != nil {
			return nil, err
		}
		s.Notes = postgresNotes(pool, spaceID)
		if err := s.Notes.Check(ctx); err != nil {
			return nil, errors.Join(err, s.Close(parent))
		}
	}
	if c.Telemetry != nil && c.Telemetry.Enabled {
		tel, err := telemetry.Start(parent, "notes", *c.Telemetry)
		if err != nil {
			return nil, errors.Join(err, s.Close(parent))
		}
		s.telemetry = tel
		s.unregisterPoolMetrics = postgres.ObservePool(s.Notes.source.pool, "app")
	}
	if c.Cache != nil {
		cache, err := redis.NewClient(*c.Cache)
		if err != nil {
			return nil, errors.Join(err, s.Close(parent))
		}
		s.cache = cache
	}
	s.Notes.preview = newPreview(s.Notes, s.cache, draining)
	return s, nil
}

func (s *ServiceContext) Ready(parent context.Context) bool {
	if s == nil {
		return false
	}
	if s.Config.ImmutableSource {
		return true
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
	done := make(chan error, 1)
	go func() {
		s.Notes.preview.Wait()
		if ctx.Err() != nil {
			return
		}
		slog.Info("notes shutdown", slog.String("phase", "users_done"))
		if s.cache == nil {
			done <- nil
			return
		}
		done <- s.cache.Close()
	}()
	var err error
	select {
	case <-ctx.Done():
		slog.Error("notes shutdown", slog.String("phase", "cleanup_timeout"))
		return ctx.Err()
	case err = <-done:
	}
	if err != nil {
		slog.Error("notes shutdown", slog.String("phase", "cache_close_failed"))
	} else if s.cache != nil {
		slog.Info("notes shutdown", slog.String("phase", "cache_closed"))
	}
	if s.telemetry != nil {
		deadline, _ := ctx.Deadline()
		if telemetryBudget := time.Until(deadline) / 2; telemetryBudget > 0 {
			outcome := "ok"
			if s.telemetry.Shutdown(telemetryBudget) != nil { //nolint:contextcheck // Flush after signal cancellation within the remaining cleanup budget.
				outcome = "failed"
			}
			slog.Info("notes shutdown", slog.String("phase", "telemetry_stopped"), slog.String("outcome", outcome))
		}
		s.unregisterPoolMetrics()
	}
	if pool := s.Notes.source.pool; pool != nil {
		if closeErr := postgres.ClosePool(ctx, pool); closeErr != nil {
			slog.Error("notes shutdown", slog.String("phase", "postgres_close_failed"))
			return errors.Join(err, closeErr)
		}
		slog.Info("notes shutdown", slog.String("phase", "postgres_closed"))
	}
	return err
}
