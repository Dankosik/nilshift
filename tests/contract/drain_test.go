package contract_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/internal/platform/worker/workerhttp"
)

func TestChildCleanupProtectsLiveDependencies(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		child      error
		unfinished bool
	}{
		{"http", web.ErrDrainTimeout, true},
		{"rpc", peer.ErrDrainTimeout, true},
		{"worker", worker.ErrDrainTimeout, true},
		{"broker", jetstream.ErrDrain, false},
		{"deadline", context.DeadlineExceeded, false},
		{"similar text", errors.New("http_drain_timeout"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var released []string
			host, err := proc.Assemble(func(s *proc.Scope) error {
				if err := s.OwnClose(func() { released = append(released, "journal") }); err != nil {
					return err
				}
				return s.OnClose(func(context.Context) error {
					released = append(released, "child")
					return tc.child
				})
			})
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				err := host.Close(t.Context())
				if !errors.Is(err, tc.child) || !errors.Is(err, proc.ErrCleanup) ||
					errors.Is(err, proc.ErrDrain) != tc.unfinished || proc.CanReleaseDependencies(err, nil) == tc.unfinished {
					t.Errorf("child cleanup: %v", err)
				}
			}
			want := []string{"child"}
			if !tc.unfinished {
				want = append(want, "journal")
			}
			if !slices.Equal(released, want) {
				t.Fatalf("released %v, want %v", released, want)
			}
		})
	}
}

func TestFailedWorkerStartupKeepsJournalForUnfinishedHTTPProbe(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool := postgrestest.UnreachablePool(t)
	journal, err := os.CreateTemp(t.TempDir(), "journal")
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	cfg := service.LocalConfig{Profile: "local", ListenOn: address(t), TimeoutMillis: 100, MaxBytes: 512, MaxConcurrent: 1}
	entered, resume := make(chan struct{}), make(chan struct{})
	written := make(chan error, 1)
	ready := func(context.Context) bool {
		close(entered)
		<-resume
		_, err := journal.WriteString("last probe\n")
		written <- err
		return false
	}
	refused := errors.New("intake refused")
	client := make(chan response, 1)
	req := request(t, cfg.ListenOn, http.MethodGet, "/readyz", "")
	launch := func(life context.Context, _ func()) error {
		return workerhttp.RunLocal(life, &cfg, func(startup context.Context, bind worker.BeforeIntake) error {
			if err := bind(startup, ready); err != nil {
				return err
			}
			go func() { client <- send(req) }()
			select {
			case <-entered:
				return refused
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}
	_, resources, err := proc.Open(ctx, time.Second, func(startup context.Context, host *proc.Scope) (int, error) {
		if err := host.OwnCloser(journal); err != nil {
			return 0, err
		}
		return 0, worker.RunWithPool(startup, pool, func(context.Context, *pgxpool.Pool, *proc.Scope) (worker.Launch, error) {
			return launch, nil
		})
	})
	close(resume)
	if resources != nil || !errors.Is(err, refused) || !errors.Is(err, web.ErrDrainTimeout) {
		t.Fatalf("startup and late HTTP failure: %v", err)
	}
	if result := <-client; result.Err == nil {
		t.Errorf("forced shutdown sent HTTP %d", result.Status)
	}
	if writeErr := <-written; writeErr != nil || !errors.Is(err, proc.ErrDrain) || proc.CanReleaseDependencies(err, nil) {
		t.Errorf("last write = %v, drain = %t, startup = %v", writeErr, errors.Is(err, proc.ErrDrain), err)
	}
	if postgrestest.IsClosedPool(t.Context(), pool) {
		t.Error("worker closed the borrowed pool")
	}
}
