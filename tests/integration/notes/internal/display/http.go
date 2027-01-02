package display

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/cache/valkeyview"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
)

func Mount(life *proc.Scope, mux *http.ServeMux, maxBytes int64, cache *valkeyview.Client) error {
	source, err := sharedread.Attach(life, readers)
	if err != nil {
		return err
	}
	view, err := New(source, cache, immutableKey, immutable, func(context.Context, int64) error { return nil })
	if err != nil {
		return err
	}
	read := func(load func(context.Context, int64) (Note, error)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			type request struct {
				ID int64 `json:"id"`
			}
			req, ok := web.Decode[request](w, r, maxBytes)
			if !ok {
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
			case errors.Is(err, sharedread.ErrUnavailable):
				web.Problem(w, http.StatusServiceUnavailable)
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
	mux.HandleFunc("POST /v1/notes/display", read(view.Get))
	return nil
}
