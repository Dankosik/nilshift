package httpapi

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func Main(name, defaultFile string, mount func(*http.ServeMux, service.LocalConfig)) {
	httpassembly.Local(name, defaultFile, httpassembly.Failure, func(ctx context.Context, c service.LocalConfig) error {
		if mount == nil {
			return configerr.ErrAssembly
		}
		mux := http.NewServeMux()
		mount(mux, c)
		server, err := web.New(web.LocalServer(c), mux)
		if err != nil {
			return err
		}
		return server.Serve(ctx)
	})
}
