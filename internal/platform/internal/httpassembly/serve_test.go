package httpassembly_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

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
