package display

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

func Mount(mux *http.ServeMux, maxBytes int64, cache *redis.Client, draining func() bool) *Preview {
	view := Source{}.Preview(cache, draining)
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
			case errors.Is(err, ErrUnavailable):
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
	mux.HandleFunc("POST /v1/notes/display", read(func(ctx context.Context, id int64) (Note, error) {
		return view.Show(ctx, id, func() bool { return true })
	}))
	return view
}

func (p *Preview) Close(ctx context.Context, tel *telemetry.Handle) error {
	done := make(chan error, 1)
	go func() {
		p.Wait()
		if ctx.Err() != nil {
			return
		}
		slog.Info("notes shutdown", slog.String("phase", "users_done"))
		if p == nil || p.cache == nil {
			done <- nil
			return
		}
		done <- p.cache.Close()
	}()
	select {
	case <-ctx.Done():
		slog.Error("notes shutdown", slog.String("phase", "cleanup_timeout"))
		return ctx.Err()
	case err := <-done:
		if err != nil {
			slog.Error("notes shutdown", slog.String("phase", "cache_close_failed"))
		} else if p != nil && p.cache != nil {
			slog.Info("notes shutdown", slog.String("phase", "cache_closed"))
		}
		deadline, _ := ctx.Deadline()
		if remaining := time.Until(deadline) / 2; tel != nil && remaining > 0 {
			outcome := "ok"
			if tel.Shutdown(remaining) != nil { //nolint:contextcheck // Flush after signal cancellation within the remaining cleanup budget.
				outcome = "failed"
			}
			slog.Info("notes shutdown", slog.String("phase", "telemetry_stopped"), slog.String("outcome", outcome))
		}
		return err
	}
}
