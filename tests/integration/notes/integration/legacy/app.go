//go:build integration

package legacy

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/notes/internal/notes"
)

func Main(allowed func() bool) {
	service.RunConfigured("notes", "", func(ctx context.Context, c Config) error {
		s := ServiceContext{Config: c, allowed: allowed}
		return s.run(ctx)
	}, service.LocalStartupReason)
}

func RenameServer(cfg Config, pool *pgxpool.Pool, issuer string) (*web.Server, error) {
	s := ServiceContext{
		Config:  cfg,
		Notes:   store{Notes: notes.Notes{DB: pool}},
		allowed: func() bool { return true },
		actor:   notes.Identity{Issuer: issuer, Subject: "alice"},
	}
	return s.server()
}

func (s *ServiceContext) server() (*web.Server, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/notes/get", s.get)
	mux.HandleFunc("POST /v1/notes/display", s.display)
	mux.HandleFunc("POST /v1/notes/rename", s.rename)
	return web.New(web.LocalServer(s.Config.LocalConfig), mux, web.WithReady(s.Ready))
}
