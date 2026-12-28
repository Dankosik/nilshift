package svc_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/svc"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/postgres"
)

func TestStartRequestOmitsPaymentTokenFromLogs(t *testing.T) {
	req := svc.StartRequest{PaymentToken: "tok_private"}
	if got := slog.AnyValue(req).Resolve(); !got.Equal(slog.StringValue("[redacted]")) {
		t.Fatal("payment request exposed its token to slog")
	}
}

func TestCheckAccessPreservesContextErrors(t *testing.T) {
	t.Parallel()

	if err := (*svc.Service)(nil).CheckSchema(t.Context()); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("nil Service.CheckSchema = %v, want ErrDependencyUnavailable", err)
	}
	if err := (&svc.Service{}).CheckSchema(t.Context()); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("zero Service.CheckSchema = %v, want ErrDependencyUnavailable", err)
	}
	if err := (*svc.Service)(nil).CheckAccess(t.Context()); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("nil Service.CheckAccess = %v, want ErrDependencyUnavailable", err)
	}
	if err := (&svc.Service{}).CheckAccess(t.Context()); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("zero Service.CheckAccess = %v, want ErrDependencyUnavailable", err)
	}
	zeroProducer := &svc.Service{Pool: &pgxpool.Pool{}, Payments: &payenqueue.Producer{}}
	if err := zeroProducer.CheckAccess(t.Context()); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("zero Producer CheckAccess = %v, want ErrDependencyUnavailable", err)
	}
	if _, _, err := zeroProducer.StartPayment(t.Context(), svc.Actor{
		TenantID:    "10000000-0000-4000-8000-0000000000aa",
		PrincipalID: "20000000-0000-4000-8000-0000000000bb",
	}, "40000000-0000-4000-8000-0000000000dd", svc.StartRequest{
		ReservationID: "30000000-0000-4000-8000-0000000000cc",
		AmountMinor:   1000,
		Currency:      "USD",
		PaymentToken:  "tok_synth_ok",
	}); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("zero Producer StartPayment = %v, want ErrDependencyUnavailable", err)
	}

	cfg, err := pgxpool.ParseConfig("postgres://payments_app@127.0.0.1:1/payments")
	if err != nil {
		t.Fatal(err)
	}
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		return errors.New("connection refused")
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	service, err := svc.New(pool)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("canceled_context", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := service.CheckAccess(ctx)
		if !errors.Is(err, context.Canceled) || errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckAccess(canceled) = %v, want context.Canceled (not ErrTarget)", err)
		}
	})

	t.Run("deadline_exceeded_context", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		err := service.CheckAccess(ctx)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckAccess(expired) = %v, want context.DeadlineExceeded (not ErrTarget)", err)
		}
	})

	t.Run("live_context_maps_db_failure_to_err_target", func(t *testing.T) {
		t.Parallel()
		err := service.CheckAccess(t.Context())
		if !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckAccess(live failed connect) = %v, want postgres.ErrTarget", err)
		}
	})
	t.Run("stripe_profile_check_preserves_failure_contract", func(t *testing.T) {
		t.Parallel()
		stripe, err := svc.NewStripe(pool, "acct_test")
		if err != nil {
			t.Fatal(err)
		}
		if err := stripe.CheckAccess(t.Context()); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("profile lookup failure = %v, want postgres.ErrTarget", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := stripe.CheckAccess(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled profile check = %v, want context.Canceled", err)
		}
	})
}
