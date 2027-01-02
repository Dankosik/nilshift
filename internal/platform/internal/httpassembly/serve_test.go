package httpassembly_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestManagedValidationAndCancellation(t *testing.T) {
	t.Parallel()

	t.Run("nil_build", func(t *testing.T) {
		t.Parallel()
		cleaned := false
		app := httpassembly.Managed{
			Cleanup: func(_ context.Context, release error) error {
				cleaned = true
				return release
			},
		}
		if err := app.Run(t.Context(), nil); !errors.Is(err, configerr.ErrAssembly) || cleaned {
			t.Fatalf("nil build: err=%v cleaned=%t", err, cleaned)
		}
	})

	t.Run("canceled_before_assemble", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		built, cleaned := false, false
		app := httpassembly.Managed{
			Cleanup: func(_ context.Context, release error) error {
				cleaned = true
				return release
			},
		}
		err := app.Run(ctx, func(context.Context, *proc.Scope) (*web.Server, error) {
			built = true
			return nil, nil
		})
		if !errors.Is(err, context.Canceled) || built || cleaned {
			t.Fatalf("pre-canceled run: err=%v built=%t cleaned=%t", err, built, cleaned)
		}
	})

	t.Run("nil_server_runs_cleanup", func(t *testing.T) {
		t.Parallel()
		closed, cleaned := false, false
		app := httpassembly.Managed{
			Cleanup: func(_ context.Context, release error) error {
				cleaned = true
				return release
			},
		}
		err := app.Run(t.Context(), func(_ context.Context, life *proc.Scope) (*web.Server, error) {
			if err := life.OwnClose(func() { closed = true }); err != nil {
				return nil, err
			}
			return nil, nil
		})
		if !errors.Is(err, configerr.ErrAssembly) || !closed || !cleaned {
			t.Fatalf("nil server: err=%v closed=%t cleaned=%t", err, closed, cleaned)
		}
	})

	t.Run("default_checks_startup_access_without_timeout", func(t *testing.T) {
		t.Parallel()
		held, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer held.Close()
		refused := errors.New("dependency unavailable")
		err = httpassembly.Managed{}.Run(t.Context(), func(_ context.Context, life *proc.Scope) (*web.Server, error) {
			if err := life.Require(func(context.Context) error { return refused }); err != nil {
				return nil, err
			}
			return web.New(web.LocalServer(service.LocalConfig{
				Profile: "local", ListenOn: held.Addr().String(), TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
			}), http.NewServeMux())
		})
		if !errors.Is(err, refused) {
			t.Fatalf("default startup check: err=%v, want %v", err, refused)
		}
	})
}

func TestManagedDeferAccessChecksAndLifecycleOrder(t *testing.T) {
	t.Parallel()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []string
	record := func(event string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, event)
	}

	serveCtx, stopServe := context.WithCancel(t.Context())
	defer stopServe()

	app := httpassembly.Managed{
		StartupTimeout:    time.Second,
		DeferAccessChecks: true,
		Stopping:          func() { record("stopping") },
		Cleanup: func(ctx context.Context, release error) error {
			if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil {
				t.Error("missing cleanup deadline")
			}
			record("cleanup")
			return release
		},
	}

	done := make(chan error, 1)
	go func() {
		done <- app.Run(serveCtx, func(_ context.Context, life *proc.Scope) (*web.Server, error) {
			if err := life.OwnClose(func() { record("scope_close") }); err != nil {
				return nil, err
			}
			if err := life.Require(func(context.Context) error { return errors.New("peer down") }); err != nil {
				return nil, err
			}
			return web.New(web.LocalServer(service.LocalConfig{
				Profile: "local", ListenOn: addr, TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
			}), http.NewServeMux())
		})
	}()

	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	reqCtx, cancelReq := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelReq()

	var serveErr error
	var exited bool
	for _, tc := range []struct {
		path   string
		status int
	}{
		{"/livez", http.StatusOK},
		{"/readyz", http.StatusServiceUnavailable},
	} {
		status, err := backoff.Retry(reqCtx, func() (int, error) {
			select {
			case serveErr = <-done:
				exited = true
				return 0, backoff.Permanent(serveErr)
			default:
			}
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://"+addr+tc.path, http.NoBody)
			if err != nil {
				return 0, err
			}
			resp, err := client.Do(req)
			if err != nil {
				return 0, err
			}
			defer resp.Body.Close()
			return resp.StatusCode, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)))
		if err != nil || status != tc.status {
			stopServe()
			if !exited {
				serveErr = <-done
			}
			t.Fatalf("%s: status=%d err=%v serveErr=%v, want %d", tc.path, status, err, serveErr, tc.status)
		}
	}

	stopServe()
	if !exited {
		serveErr = <-done
	}
	if serveErr != nil {
		t.Fatalf("serve returned %v", serveErr)
	}
	wantEvents := []string{"stopping", "scope_close", "cleanup"}
	if !slices.Equal(events, wantEvents) {
		t.Fatalf("lifecycle events = %v, want %v", events, wantEvents)
	}
}

func TestManagedStartupFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		access  bool
		pending bool
	}{
		{name: "build"},
		{name: "build pending", pending: true},
		{name: "access", access: true},
		{name: "access pending", access: true, pending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spool, err := os.CreateTemp(t.TempDir(), "spool")
			if err != nil {
				t.Fatal(err)
			}
			defer spool.Close()
			refused := errors.New("printer offline")
			pending := errors.New("write pending")
			resume := make(chan struct{})
			written := make(chan error, 1)
			var stopping <-chan struct{}
			fail := func(startup context.Context) error {
				select {
				case <-stopping:
					t.Error("stop before startup refusal")
				default:
				}
				_, _, err := proc.Open(startup, time.Second, func(_ context.Context, child *proc.Scope) (int, error) {
					if tc.pending {
						if err := child.OnDrain(func(context.Context) error { return pending }); err != nil {
							return 0, err
						}
						go func() {
							<-resume
							_, err := spool.WriteString("pallet-7\n")
							written <- err
						}()
					}
					return 0, refused
				})
				return err
			}
			cleaned := 0
			app := httpassembly.Managed{
				StartupTimeout: time.Second,
				Cleanup: func(ctx context.Context, release error) error {
					cleaned++
					if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil {
						t.Error("missing cleanup budget")
					}
					return release
				},
			}
			err = app.Run(t.Context(), func(startup context.Context, life *proc.Scope) (*web.Server, error) {
				stopping = life.Stopping()
				if err := life.OwnCloser(spool); err != nil {
					return nil, err
				}
				if !tc.access {
					return nil, fail(startup)
				}
				if err := life.Require(fail); err != nil {
					return nil, err
				}
				return web.New(web.LocalServer(service.LocalConfig{
					Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
				}), http.NewServeMux())
			})
			close(resume)
			if !errors.Is(err, refused) || errors.Is(err, proc.ErrDrain) != tc.pending || errors.Is(err, pending) != tc.pending {
				t.Fatalf("HTTP startup = %v", err)
			}
			select {
			case <-stopping:
			default:
				t.Error("missing stop signal after startup refusal")
			}
			if tc.pending {
				if err := <-written; err != nil || cleaned != 0 {
					t.Fatalf("last write = %v, cleanups = %d", err, cleaned)
				}
			} else if _, err := spool.WriteString("unexpected"); !errors.Is(err, os.ErrClosed) || cleaned != 1 {
				t.Fatalf("ordinary refusal: write = %v, cleanups = %d", err, cleaned)
			}
		})
	}
}
