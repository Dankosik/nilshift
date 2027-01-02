package pgview_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/cache/pgview"
	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

func testPool(t *testing.T, maxConns int32) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://localhost:1/test?pool_min_conns=0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestReserve(t *testing.T) {
	pool := testPool(t, 1)
	if _, err := pgview.Attach(nil, pool, 0); !errors.Is(err, sharedread.ErrConfig) {
		t.Fatalf("nil scope: %v", err)
	} else if detail, ok := configerr.Details(err); !ok || detail != (configerr.Detail{Component: "sharedread", Field: "Scope", Reason: string(configerr.Required)}) {
		t.Fatalf("nil scope diagnostic: %v", err)
	}
	if _, err := pgview.Attach(new(proc.Scope), pool, 0); !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("unowned scope: %v", err)
	}
	r, err := proc.Assemble(func(life *proc.Scope) error {
		_, err := pgview.Attach(life, nil, -1)
		if _, diagnosed := configerr.Details(err); diagnosed || !errors.Is(err, sharedread.ErrConfig) {
			t.Errorf("missing pool: %v", err)
		}
		_, err = pgview.Attach(life, pool, -1)
		want := configerr.Detail{Component: "pgview", Field: "Reserve", Reason: string(configerr.OutOfRange)}
		if detail, ok := configerr.Details(err); !ok || detail != want || !errors.Is(err, sharedread.ErrConfig) {
			t.Errorf("negative reserve: %v", err)
		}
		_, err = pgview.Attach(life, pool, 2)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestReserveLimitsConcurrentLoads(t *testing.T) {
	pool := testPool(t, 3)
	for _, tc := range []struct {
		reserve int32
		want    int
	}{
		{0, 3},
		{1, 2},
		{3, 1},
		{4, 1},
	} {
		t.Run("reserve_"+strconv.Itoa(int(tc.reserve)), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var source *sharedread.Source
				resources, err := proc.Assemble(func(life *proc.Scope) error {
					var err error
					source, err = pgview.Attach(life, pool, tc.reserve)
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				release := make(chan struct{})
				view, err := sharedread.New(source, sharedread.Projection[int, int]{
					Name: "cards", Participants: 3, LoadTimeout: time.Second,
					KeyParts:          func(id int) []string { return []string{strconv.Itoa(id)} },
					AuthorizeDelivery: func(context.Context, int) error { return nil },
					Load: func(_ context.Context, id int) (int, error) {
						<-release
						return id, nil
					},
					Validate: func(int, int) error { return nil },
				}, nil)
				if err != nil {
					t.Fatal(err)
				}
				results := make(chan error, 3)
				for id := range 3 {
					go func() {
						_, err := view.Get(t.Context(), id)
						results <- err
					}()
				}
				synctest.Wait()
				close(release)
				var loaded int
				for range 3 {
					if err := <-results; err == nil {
						loaded++
					} else if !errors.Is(err, sharedread.ErrUnavailable) {
						t.Fatal(err)
					}
				}
				if loaded != tc.want {
					t.Errorf("reserve %d admitted %d loads, want %d", tc.reserve, loaded, tc.want)
				}
				if err := resources.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
				if _, err := view.Get(t.Context(), 1); !errors.Is(err, sharedread.ErrUnavailable) {
					t.Fatalf("after drain: %v, want ErrUnavailable", err)
				}
			})
		})
	}
}
