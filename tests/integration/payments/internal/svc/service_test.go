package svc_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/integration/payments/internal/svc"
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
	if err := zeroProducer.CheckSchema(t.Context()); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("zero Producer CheckSchema = %v, want ErrDependencyUnavailable", err)
	}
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
	if _, _, err := (*svc.Service)(nil).StartPayment(t.Context(), svc.Actor{}, "", svc.StartRequest{PayBySeconds: -1}); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("nil Service.StartPayment = %v, want ErrDependencyUnavailable", err)
	}
	for _, badActor := range []svc.Actor{
		{TenantID: "bad", PrincipalID: uuid.NewV7().String()},
		{TenantID: uuid.NewV7().String(), PrincipalID: "bad"},
	} {
		if _, _, err := (&svc.Service{}).StartPayment(t.Context(), badActor, "bad", svc.StartRequest{PayBySeconds: -1}); !errors.Is(err, svc.ErrForbidden) {
			t.Fatalf("StartPayment(%+v, bad pay_by) = %v, want ErrForbidden", badActor, err)
		}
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

func TestStartPaymentObservesPayByAndUnavailableZeroService(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(service.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })

	actor := svc.Actor{TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String()}
	key := uuid.NewV7().String()
	validReq := svc.StartRequest{
		ReservationID: uuid.NewV7().String(),
		OrderID:       uuid.NewV7().String(),
		AmountMinor:   1500,
		Currency:      "USD",
		PaymentToken:  "tok_synth_ok",
	}
	for _, badSeconds := range []int64{-1, 86401} {
		logs.Reset()
		req := validReq
		req.PayBySeconds = badSeconds
		if _, _, err := (&svc.Service{}).StartPayment(t.Context(), actor, key, req); !errors.Is(err, svc.ErrInvalid) {
			t.Fatalf("StartPayment(pay_by=%d) = %v, want ErrInvalid", badSeconds, err)
		}
		if !strings.Contains(logs.String(), `"msg":"payment start"`) || !strings.Contains(logs.String(), `"op_outcome":"failed"`) {
			t.Fatalf("missing observed failure log for pay_by=%d: %s", badSeconds, logs.String())
		}
	}
	logs.Reset()
	if _, _, err := (&svc.Service{}).StartPayment(t.Context(), actor, key, validReq); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("zero Service.StartPayment(valid) = %v, want ErrDependencyUnavailable", err)
	}
	if !strings.Contains(logs.String(), `"msg":"payment start"`) || !strings.Contains(logs.String(), `"op_outcome":"unavailable"`) {
		t.Fatalf("missing observed unavailable log for zero Service: %s", logs.String())
	}
}
