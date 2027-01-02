//go:build integration

package main

import (
	"context"
	"testing"
	"time"

	"example.com/backend/estimates"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/pgapi"
)

func directService(t *testing.T) estimates.Service {
	t.Helper()
	config, err := service.Load[pgapi.LocalConfig]("api.yaml")
	if err != nil {
		t.Fatal(err)
	}
	startup, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "estimates", config.Postgres)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s, resources, err := open(startup, pool, config.TimeoutMillis)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.WithoutCancel(t.Context()), 2*time.Second)
		defer done()
		if err := resources.Close(cleanup); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			var valid bool
			if err := pool.QueryRow(cleanup, `SELECT current_user='estimates_app' AND current_setting('lock_timeout')='350ms'`).Scan(&valid); err != nil || !valid {
				t.Fatal("closing the product broke the host pool or changed its settings")
			}
			pool.Reset()
		}
	})
	return s
}

func TestDirectRecovery(t *testing.T) {
	s := directService(t)
	actor := estimates.Employee{TenantID: "11111111-1111-4111-8111-111111111111", ID: "22222222-2222-4222-8222-222222222222"}
	review := estimates.Review{EstimateID: "33333333-3333-4333-8333-333333333333", Revision: 3}
	result, err := s.Approve(t.Context(), actor, "44444444-4444-4444-8444-444444444444", review)
	if err != nil || !result.Replayed || result.Number != 1 || result.AmountMinor != 72500 {
		t.Error("original approval not recovered")
	}
	card, err := s.Current(t.Context(), actor, review.EstimateID)
	if err != nil || !card.Approved || card.Revision != 3 || card.AmountMinor != 72500 {
		t.Error("original card not approved")
	}
}
