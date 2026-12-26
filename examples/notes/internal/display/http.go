package display

import (
	"context"
	"errors"
	"net/http"

	"github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/web"
)

func Mount(mux *http.ServeMux, maxBytes int64, cache *redis.Client, draining func() bool) *Preview {
	view := New("immutable:1", cache, draining, immutable)
	read := func(load func(context.Context, int64) (Note, error)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				ID int64 `json:"id"`
			}
			if !web.Decode(w, r, maxBytes, &req) {
				return
			}
			if req.ID <= 0 {
				web.Problem(w, http.StatusBadRequest)
				return
			}
			n, err := load(r.Context(), req.ID)
			switch {
			case errors.Is(err, ErrNotFound):
				web.Problem(w, http.StatusNotFound)
			case errors.Is(err, context.DeadlineExceeded):
				web.Problem(w, http.StatusGatewayTimeout)
			case err != nil:
				web.Error(w, err)
			default:
				web.JSON(w, http.StatusOK, n)
			}
		}
	}
	mux.HandleFunc("POST /v1/notes/get", read(immutable))
	mux.HandleFunc("POST /v1/notes/display", read(func(ctx context.Context, id int64) (Note, error) {
		return view.Show(ctx, id, func() bool { return true })
	}))
	return view
}
