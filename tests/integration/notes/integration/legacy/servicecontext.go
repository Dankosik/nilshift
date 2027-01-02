//go:build integration

package legacy

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/cache/pgview"
	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/cache/valkeyview"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
	"example.com/backend/tests/integration/notes/internal/display"
	"example.com/backend/tests/integration/notes/internal/notes"
)

type Config struct {
	service.LocalConfig `yaml:",inline"`
	Postgres            postgres.Config   `yaml:"Postgres"`
	Cache               *redis.Config     `yaml:"Cache"`
	Telemetry           *telemetry.Config `yaml:"Telemetry"`
}

type ServiceContext struct {
	Config  Config
	Notes   store
	allowed func() bool
	actor   notes.Identity
	Display *display.View
	Cache   *valkeyview.Client
}

var alice = notes.Identity{Issuer: "https://notes.test", Subject: "alice"}

func (s *ServiceContext) identity() notes.Identity {
	if s.actor != (notes.Identity{}) {
		return s.actor
	}
	return alice
}

type store struct {
	notes.Notes
	source *sharedread.Source
}

func postgresNotes(life *proc.Scope, pool *pgxpool.Pool) (store, error) {
	source, err := pgview.Attach(life, pool, 2)
	return store{DB: pool, source: source}, err
}

func (s store) readDisplay(ctx context.Context, id int64) (display.Note, error) {
	n, err := s.Get(ctx, alice, id)
	return display.Note{Title: n.Title, Revision: n.Revision}, err
}

func (s *ServiceContext) run(ctx context.Context) error {
	if s.allowed == nil {
		return notes.ErrPermission
	}
	if err := s.Config.Validate(); err != nil {
		return err
	}
	return pgapi.RunPrepared(ctx, pgapi.Options{
		Owner: "notes", ServiceName: "notes", StartupTimeout: 2 * time.Second, Role: pgapi.App,
		Postgres: s.Config.Postgres, Telemetry: s.Config.Telemetry,
	}, func(life *proc.Scope) (pgapi.BuildServer, error) {
		cache, err := valkeyview.Attach(life, s.Config.Cache)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
			return s.mount(ctx, pool, life, cache)
		}, nil
	})
}

func (s *ServiceContext) mount(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope, cache *valkeyview.Client) (*web.Server, error) {
	s.Cache = cache
	var err error
	s.Notes, err = postgresNotes(life, pool)
	if err != nil {
		return nil, err
	}
	if err := s.Notes.Check(ctx); err != nil {
		return nil, err
	}
	s.Display, err = display.New(s.Notes.source, s.Cache, display.DatabaseKey, s.Notes.readDisplay, func(context.Context, int64) error {
		if !s.allowed() {
			return display.ErrPermission
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s.server()
}

func (s *ServiceContext) Ready(parent context.Context) bool {
	if s == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(parent, 150*time.Millisecond)
	defer cancel()
	return s.Notes.Check(ctx) == nil
}
