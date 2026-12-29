package postgres_test

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/postgres"
)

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
