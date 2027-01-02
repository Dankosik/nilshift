package payenqueue_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	payenqueue "example.com/backend/internal/platform/payments/job"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func refusedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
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
	return pool
}

func validOperation(pool *pgxpool.Pool) postgres.Operation {
	return postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: pool, Message: "payments test"})
}

func TestAcceptValidationPrecedenceAndFailClosed(t *testing.T) {
	pool := refusedPool(t)
	db := validOperation(pool)
	standard, err := payenqueue.NewProducer()
	if err != nil {
		t.Fatal(err)
	}
	stripe, err := payenqueue.NewStripeProducer("acct_test")
	if err != nil {
		t.Fatal(err)
	}

	validStart := func() payenqueue.Start {
		return payenqueue.Start{
			Scope: idempotency.Scope{
				TenantID:    uuid.NewV7().String(),
				PrincipalID: uuid.NewV7().String(),
				Operation:   "payment.start",
				Key:         uuid.NewV7().String(),
			},
			Intent: payenqueue.Intent{
				ReservationID: uuid.NewV7().String(),
				OrderID:       uuid.NewV7().String(),
				AmountMinor:   1500,
				Currency:      "USD",
			},
			Observation: command.Observation{
				LogMessage: "payment start",
			},
			AuthorizeTx: func(context.Context, pgx.Tx) (time.Time, error) {
				t.Fatal("AuthorizeTx ran before validation")
				return time.Time{}, nil
			},
			AuthorizeReplay: func(context.Context, idempotency.RowQuerier, payenqueue.Intent) error {
				t.Fatal("AuthorizeReplay ran before validation")
				return nil
			},
		}
	}

	logs := oteltest.CaptureLogs(t)

	for _, tc := range []struct {
		name        string
		p           *payenqueue.Producer
		db          postgres.Operation
		tenantID    string
		principalID string
	}{
		{"bad_tenant", standard, db, "not-a-uuid", uuid.NewV7().String()},
		{"bad_principal", standard, db, uuid.NewV7().String(), "not-a-uuid"},
		{"nil_producer_and_pool", nil, validOperation(nil), "not-a-uuid", uuid.NewV7().String()},
	} {
		t.Run("forbidden_precedes_invalid_"+tc.name, func(t *testing.T) {
			logs.Reset()
			s := payenqueue.Start{
				Scope: idempotency.Scope{
					TenantID: tc.tenantID, PrincipalID: tc.principalID,
					Operation: "payment.start", Key: "bad-key",
				},
				Intent: payenqueue.Intent{
					ReservationID: "bad-reservation", OrderID: "bad-order",
					AmountMinor: -1, Currency: "usd",
				},
				Observation: command.Observation{LogMessage: "payment start"},
				CheckInput: func() error {
					t.Fatal("CheckInput ran before actor check")
					return payenqueue.ErrInvalid
				},
			}
			accepted, outcome, err := tc.p.Accept(t.Context(), tc.db, s, "bad\ntoken")
			if !errors.Is(err, payenqueue.ErrForbidden) || accepted != (payenqueue.Accepted{}) || outcome != "" {
				t.Fatalf("Accept(invalid actor+payload) = (%+v, %q, %v), want ErrForbidden", accepted, outcome, err)
			}
			if !strings.Contains(logs.String(), `"op_outcome":"denied"`) {
				t.Fatalf("expected denied observation log, got %s", logs.String())
			}
		})
	}

	for _, tc := range []struct {
		name   string
		mutate func(*payenqueue.Start, *string)
	}{
		{"bad_key", func(s *payenqueue.Start, _ *string) { s.Scope.Key = "not-a-uuid" }},
		{"bad_reservation", func(s *payenqueue.Start, _ *string) { s.Intent.ReservationID = "not-a-uuid" }},
		{"bad_order", func(s *payenqueue.Start, _ *string) { s.Intent.OrderID = "not-a-uuid" }},
		{"zero_amount", func(s *payenqueue.Start, _ *string) { s.Intent.AmountMinor = 0 }},
		{"bad_currency", func(s *payenqueue.Start, _ *string) { s.Intent.Currency = "usd" }},
		{"bad_token", func(_ *payenqueue.Start, tok *string) { *tok = "tok\nbad" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := validStart()
			s.CheckInput = func() error {
				t.Fatal("CheckInput ran before built-in payload validation")
				return payenqueue.ErrInvalid
			}
			tok := "tok_synth_ok"
			tc.mutate(&s, &tok)
			if _, _, err := standard.Accept(t.Context(), db, s, tok); !errors.Is(err, payenqueue.ErrInvalid) {
				t.Fatalf("Accept(%s) = %v, want ErrInvalid", tc.name, err)
			}
		})
	}
	badKey := validStart()
	badKey.Scope.Key = "not-a-uuid"
	if _, _, err := (*payenqueue.Producer)(nil).Accept(t.Context(), db, badKey, "tok_synth_ok"); !errors.Is(err, payenqueue.ErrInvalid) {
		t.Fatalf("nil producer Accept(bad key) = %v, want ErrInvalid", err)
	}

	t.Run("check_input_observed_after_auth", func(t *testing.T) {
		logs.Reset()
		errBadExtra := errors.New("bad_extra_input")
		s := validStart()
		s.CheckInput = func() error { return errBadExtra }
		if _, _, err := standard.Accept(t.Context(), db, s, "tok_synth_ok"); !errors.Is(err, errBadExtra) {
			t.Fatalf("Accept(failing CheckInput) = %v, want %v", err, errBadExtra)
		}
		if !strings.Contains(logs.String(), `"msg":"payment start"`) || !strings.Contains(logs.String(), `"op_outcome":"failed"`) {
			t.Fatalf("expected observed failed log for CheckInput, got %s", logs.String())
		}
	})

	if _, _, err := stripe.Accept(t.Context(), db, validStart(), "tok_synth_ok"); !errors.Is(err, payenqueue.ErrInvalid) {
		t.Fatalf("stripe Accept(non-test token) = %v, want ErrInvalid", err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*payenqueue.Start)
	}{
		{"missing_authorize_tx", func(s *payenqueue.Start) { s.AuthorizeTx = nil }},
		{"missing_authorize_replay", func(s *payenqueue.Start) { s.AuthorizeReplay = nil }},
		{"missing_operation", func(s *payenqueue.Start) { s.Scope.Operation = "" }},
	} {
		s := validStart()
		tc.mutate(&s)
		if _, _, err := standard.Accept(t.Context(), db, s, "tok_synth_ok"); !errors.Is(err, command.ErrInvalid) {
			t.Fatalf("standard Accept(%s) = %v, want command.ErrInvalid", tc.name, err)
		}
	}
	for _, tc := range []struct {
		name string
		p    *payenqueue.Producer
		db   postgres.Operation
	}{
		{"nil_producer", nil, db},
		{"zero_producer", &payenqueue.Producer{}, db},
		{"nil_pool", standard, validOperation(nil)},
	} {
		logs.Reset()
		if _, _, err := tc.p.Accept(t.Context(), tc.db, validStart(), "tok_synth_ok"); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("%s Accept(valid) = %v, want postgres.ErrTarget", tc.name, err)
		}
		if !strings.Contains(logs.String(), `"op_outcome":"unavailable"`) {
			t.Fatalf("%s expected default unavailable observation log, got %s", tc.name, logs.String())
		}
	}
	logs.Reset()
	errUnavailable := errors.New("custom_unavailable")
	withUnavailable := validStart()
	withUnavailable.Observation.Unavailable = errUnavailable
	if _, _, err := standard.Accept(t.Context(), validOperation(nil), withUnavailable, "tok_synth_ok"); !errors.Is(err, errUnavailable) ||
		!strings.Contains(logs.String(), `"op_outcome":"unavailable"`) {
		t.Fatalf("Accept(custom unavailable) = (%v, %s), want %v", err, logs.String(), errUnavailable)
	}
}

func TestProducerCommandChecksPreserveContextAndFailClosed(t *testing.T) {
	t.Parallel()
	pool := refusedPool(t)
	opaqueErr := errors.New("opaque_domain_error")
	mappedOp := postgres.DefaultWriteBudget().Operation(postgres.Observer{
		Pool:    pool,
		Message: "payments test",
		MapError: func(context.Context, error) postgres.Result {
			return postgres.Result{Outcome: "failed", Cause: "opaque", Err: opaqueErr}
		},
	})
	standard, err := payenqueue.NewProducer()
	if err != nil {
		t.Fatal(err)
	}
	stripe, err := payenqueue.NewStripeProducer("acct_test")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		p    *payenqueue.Producer
		db   postgres.Operation
	}{
		{"nil_producer", nil, mappedOp},
		{"zero_producer", &payenqueue.Producer{}, mappedOp},
		{"nil_pool", standard, validOperation(nil)},
	} {
		if err := tc.p.CheckCommandAccess(t.Context(), tc.db); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("%s CheckCommandAccess = %v, want postgres.ErrTarget", tc.name, err)
		}
		if err := tc.p.CheckSchema(t.Context(), tc.db); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("%s CheckSchema = %v, want postgres.ErrTarget", tc.name, err)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	if err := standard.CheckCommandAccess(canceled, mappedOp); !errors.Is(err, context.Canceled) || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckCommandAccess(canceled) = %v, want context.Canceled", err)
	}
	if err := standard.CheckCommandAccess(expired, mappedOp); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckCommandAccess(expired) = %v, want context.DeadlineExceeded", err)
	}
	if err := standard.CheckCommandAccess(t.Context(), mappedOp); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckCommandAccess(refused) = %v, want postgres.ErrTarget", err)
	}
	if err := stripe.CheckCommandAccess(canceled, mappedOp); !errors.Is(err, context.Canceled) {
		t.Fatalf("stripe CheckCommandAccess(canceled) = %v, want context.Canceled", err)
	}
	if err := standard.CheckSchema(canceled, mappedOp); !errors.Is(err, context.Canceled) || errors.Is(err, opaqueErr) {
		t.Fatalf("CheckSchema(canceled) = %v, want context.Canceled", err)
	}
	if err := standard.CheckSchema(expired, mappedOp); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, opaqueErr) {
		t.Fatalf("CheckSchema(expired) = %v, want context.DeadlineExceeded", err)
	}
	if err := standard.CheckSchema(t.Context(), mappedOp); err == nil || errors.Is(err, opaqueErr) {
		t.Fatalf("CheckSchema(refused) = %v, want unmapped startup error (not %v)", err, opaqueErr)
	}
}

type unusedTx struct{ pgx.Tx }

func TestReconcileHelpersRejectInvalidInputs(t *testing.T) {
	t.Parallel()
	validID := uuid.NewV7().String()
	for _, tc := range []struct {
		name string
		tx   pgx.Tx
		id   string
	}{
		{"empty_id", unusedTx{}, ""},
		{"non_uuid", unusedTx{}, "not-a-uuid"},
		{"nil_uuid", unusedTx{}, uuid.Nil().String()},
		{"uppercase_uuid", unusedTx{}, strings.ToUpper(validID)},
		{"nil_tx_valid_id", nil, validID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if id, err := payenqueue.RequestReconciliationTx(t.Context(), tc.tx, tc.id); id != 0 || !errors.Is(err, payenqueue.ErrInvalid) {
				t.Fatalf("RequestReconciliationTx(%q) = (%d, %v), want ErrInvalid", tc.id, id, err)
			}
			if id, err := payenqueue.ReconcileOverdueTx(t.Context(), tc.tx, tc.id); id != 0 || !errors.Is(err, payenqueue.ErrInvalid) {
				t.Fatalf("ReconcileOverdueTx(%q) = (%d, %v), want ErrInvalid", tc.id, id, err)
			}
		})
	}
}
