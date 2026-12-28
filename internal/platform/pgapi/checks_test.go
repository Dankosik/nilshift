package pgapi_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"example.com/backend/internal/platform/pgapi"
)

func TestChecksRequireSchemaAndCurrentAccess(t *testing.T) {
	var calls []string
	revoke := errors.New("access revoked")
	checks := pgapi.Checks{
		Schema: func(context.Context) error { calls = append(calls, "schema"); return nil },
		Access: func(context.Context) error { calls = append(calls, "access"); return nil },
	}
	for _, invalid := range []pgapi.Checks{{Schema: checks.Schema}, {Access: checks.Access}} {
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
