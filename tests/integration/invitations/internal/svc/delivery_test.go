package svc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/integration/invitations/internal/svc"
)

func TestProfileOpenRequiresCompleteService(t *testing.T) {
	startup, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	pool := postgrestest.UnreachablePool(t)
	failed := errors.New("delivery attachment failed")
	for _, cause := range []error{failed, nil} {
		released := 0
		profile := svc.Profile(func(life *proc.Scope, _ *pgxpool.Pool) (svc.Invitations, error) {
			if err := life.OwnClose(func() { released++ }); err != nil {
				return svc.Invitations{}, err
			}
			return svc.Invitations{}, cause
		})
		inv, resources, err := profile.Open(startup, pool)
		want := cause
		if want == nil {
			want = proc.ErrRegistration
		}
		if inv.DB != nil || resources != nil || !errors.Is(err, want) || released != 1 {
			t.Fatalf("Open = %v, %v, %v, releases = %d, want %v and one release", inv.DB, resources, err, released, want)
		}
	}
}
