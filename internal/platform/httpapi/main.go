package httpapi

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func Main(name, defaultFile string, mount func(*http.ServeMux, service.LocalConfig)) {
	httpassembly.Command(name, defaultFile, func(ctx context.Context, c service.LocalConfig) error {
		if mount == nil {
			return configerr.ErrAssembly
		}
		build := func(context.Context, *proc.Scope) (*web.Server, error) {
			mux := http.NewServeMux()
			mount(mux, c)
			return web.New(web.LocalServer(c), mux)
		}
		return httpassembly.Managed{}.Run(ctx, build)
	})
}
