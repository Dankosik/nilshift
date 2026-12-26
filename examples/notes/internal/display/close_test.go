package display

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/web"
)

func TestCloseDetachedPreview(t *testing.T) {
	for _, stage := range []string{"before_load", "during_set", "timeout"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, hook := newHookedRedis(t)
				mux := http.NewServeMux()
				view := Mount(mux, 4096, client, nil)
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				if stage == "before_load" {
					view.group.DoChan(view.displayKey(1), func() (any, error) {
						<-release
						return immutable(t.Context(), 1)
					})
				} else {
					hook.onSetCtx = func(context.Context) { <-release }
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/notes/display", strings.NewReader(`{"id":1}`))
				r.Header.Set("Content-Type", "application/json")
				response := httptest.NewRecorder()
				returned := make(chan struct{})
				go func() {
					mux.ServeHTTP(response, r)
					close(returned)
				}()
				synctest.Wait()
				cancel()
				<-returned
				assertProblem(t, response, http.StatusInternalServerError, "internal")

				start := time.Now()
				closed := make(chan error, 1)
				cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), web.CleanupTimeout)
				defer stop()
				go func() { closed <- view.Close(cleanup, nil) }()
				synctest.Wait()
				select {
				case err := <-closed:
					t.Fatalf("Close returned before the last subscriber finished: %v", err)
				default:
				}
				if errors.Is(client.Ping(t.Context()).Err(), goredis.ErrClosed) {
					t.Fatal("cache closed while shared work was pending")
				}
				if stage == "timeout" {
					time.Sleep(web.CleanupTimeout)
					synctest.Wait()
					select {
					case err := <-closed:
						if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != web.CleanupTimeout {
							t.Fatalf("cleanup returned %v after %v", err, time.Since(start))
						}
					default:
						t.Fatal("Close exceeded the cleanup budget")
					}
					unblock()
					synctest.Wait()
					if errors.Is(client.Ping(t.Context()).Err(), goredis.ErrClosed) {
						t.Fatal("cleanup continued after timeout")
					}
					return
				}
				unblock()
				if err := <-closed; err != nil || !errors.Is(client.Ping(t.Context()).Err(), goredis.ErrClosed) {
					t.Fatalf("cache did not close cleanly after release: %v", err)
				}
			})
		})
	}
}
