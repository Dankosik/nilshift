package postgres_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"example.com/backend/internal/platform/postgres"
)

func TestCheckInsertColumns(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := postgres.CheckInsertColumns(ctx, pool, "app.trips", "id", "id"); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("duplicate columns got %v, want ErrTarget", err)
	}
	probe, cancel := context.WithCancel(ctx)
	cancel()
	if err := postgres.CheckInsertColumns(probe, pool, "app.trips", "id"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled probe got %v, want context.Canceled", err)
	}
}

func TestChecksRequireSchemaAndCurrentAccess(t *testing.T) {
	var calls []string
	revoke := errors.New("access revoked")
	checks := postgres.Checks{
		Schema: func(context.Context) error { calls = append(calls, "schema"); return nil },
		Access: func(context.Context) error { calls = append(calls, "access"); return nil },
	}
	for _, invalid := range []postgres.Checks{{Schema: checks.Schema}, {Access: checks.Access}} {
		if invalid.Startup(t.Context()) == nil || invalid.Ready(t.Context()) {
			t.Fatal("missing check did not stop admission")
		}
	}
	if err := checks.Startup(t.Context()); err != nil || !checks.Ready(t.Context()) || !slices.Equal(calls, []string{"schema", "access", "access"}) {
		t.Fatalf("startup and readiness calls %v, error %v", calls, err)
	}
	checks.Access = func(context.Context) error { return revoke }
	if !errors.Is(checks.Startup(t.Context()), revoke) || checks.Ready(t.Context()) {
		t.Fatal("revocation not observed")
	}
}

func TestChecksStopOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	checks := postgres.Checks{
		Schema: func(context.Context) error { return nil },
		Access: func(context.Context) error {
			cancel()
			return nil
		},
	}
	if checks.Ready(ctx) {
		t.Fatal("reported ready after cancellation during the access check")
	}
	if !checks.Ready(t.Context()) {
		t.Fatal("a canceled probe affected the next probe")
	}
}

func TestStartupStopsBetweenChecks(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	checks := postgres.Checks{
		Schema: func(context.Context) error {
			cancel()
			return nil
		},
		Access: func(context.Context) error {
			t.Fatal("started access check after cancellation")
			return nil
		},
	}
	if err := checks.Startup(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("startup after cancellation returned %v", err)
	}
}
