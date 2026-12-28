package bearerapi

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type API struct {
	Routes     []web.Routes
	Schema     func(context.Context) error
	Access     func(context.Context) error
	SignedPOST func(context.Context) (pattern string, handler http.Handler, err error)
}

func (c API) protect(ctx context.Context, bearer func(http.Handler) http.Handler) (func(http.Handler) http.Handler, error) {
	if c.SignedPOST == nil {
		return bearer, nil
	}
	pattern, signed, err := c.SignedPOST(ctx)
	if err != nil {
		return nil, err
	}
	path, ok := strings.CutPrefix(pattern, "POST ")
	if !ok || signed == nil || !strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") || strings.ContainsAny(path, "{}") {
		return nil, ErrConfig
	}
	notices := http.NewServeMux()
	notices.Handle(pattern, signed)
	return func(api http.Handler) http.Handler {
		protected := bearer(api)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == path && r.URL.EscapedPath() == path {
				notices.ServeHTTP(w, r)
				return
			}
			protected.ServeHTTP(w, r)
		})
	}, nil
}

func (c API) startup(ctx context.Context) error {
	if c.Schema == nil || c.Access == nil {
		return fmt.Errorf("schema and access checks required: %w", configerr.ErrAssembly)
	}
	if err := c.Schema(ctx); err != nil {
		return err
	}
	return c.Access(ctx)
}

func (c API) ready(ctx context.Context) bool {
	return c.Schema != nil && c.Access != nil && c.Access(ctx) == nil
}
