//go:build integration

package legacy

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func Main(allowed func() bool) {
	service.RunConfigured("notes", "", func(ctx context.Context, c Config) error {
		s := ServiceContext{Config: c, allowed: allowed}
		return s.run(ctx)
	}, func(err error) string {
		return service.LocalStartupReason(err, web.ErrListen)
	})
}

func (s *ServiceContext) server() (*web.Server, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/notes/get", s.get)
	mux.HandleFunc("POST /v1/notes/display", s.display)
	mux.HandleFunc("POST /v1/notes/rename", s.rename)
	return web.New(web.LocalServer(s.Config.LocalConfig), mux, web.WithReady(s.Ready))
}
