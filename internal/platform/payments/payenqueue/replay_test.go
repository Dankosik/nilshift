package payenqueue

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/payments/paymentstate"
)

type stubRow struct {
	scan func(...any) error
}

func (r stubRow) Scan(dest ...any) error { return r.scan(dest...) }

type stubQuerier struct {
	query func(context.Context, string, ...any) pgx.Row
}

func (q stubQuerier) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return q.query(ctx, sql, args...)
}

func TestStartReplaySecurityOrderingAndLegacyOrderID(t *testing.T) {
	const (
		paymentID     = "019a0000-0000-7000-8000-000000000011"
		tenantID      = "019a0000-0000-7000-8000-000000000012"
		principalID   = "019a0000-0000-7000-8000-000000000013"
		reservationID = "019a0000-0000-7000-8000-000000000014"
		orderID       = "019a0000-0000-7000-8000-000000000015"
		otherOrderID  = "019a0000-0000-7000-8000-000000000016"
		key           = "019a0000-0000-7000-8000-000000000017"
	)
	baseIntent := Intent{
		ReservationID: reservationID,
		OrderID:       orderID,
		AmountMinor:   1500,
		Currency:      "USD",
	}
	baseAccepted := Accepted{
		PaymentID:     paymentID,
		ReservationID: reservationID,
		OrderID:       orderID,
		Status:        paymentstate.StatusPending,
	}
	encode := func(t *testing.T, intent Intent, accepted Accepted) idempotency.Receipt {
		t.Helper()
		saved, err := receipt.Encode(intent, accepted)
		if err != nil {
			t.Fatal(err)
		}
		return saved
	}
	paymentRow := func(payment Intent) idempotency.RowQuerier {
		return stubQuerier{query: func(context.Context, string, ...any) pgx.Row {
			return stubRow{scan: func(dest ...any) error {
				reservation, ok1 := dest[0].(*string)
				order, ok2 := dest[1].(*string)
				amount, ok3 := dest[2].(*int64)
				currency, ok4 := dest[3].(*string)
				if !ok1 || !ok2 || !ok3 || !ok4 {
					return errors.New("unexpected payment destination")
				}
				*reservation = payment.ReservationID
				*order = payment.OrderID
				*amount = payment.AmountMinor
				*currency = payment.Currency
				return nil
			}}
		}}
	}
	baseStart := func(incoming Intent, auth func(context.Context, idempotency.RowQuerier, Intent) error) Start {
		return Start{
			Scope: idempotency.Scope{
				TenantID: tenantID, PrincipalID: principalID, Operation: "payment.start", Key: key,
			},
			Intent:          incoming,
			AuthorizeReplay: auth,
		}
	}

	t.Run("positive_control", func(t *testing.T) {
		saved := encode(t, baseIntent, baseAccepted)
		s := baseStart(baseIntent, func(_ context.Context, _ idempotency.RowQuerier, got Intent) error {
			if got != baseIntent {
				t.Fatalf("AuthorizeReplay saw %+v, want %+v", got, baseIntent)
			}
			return nil
		})
		got, err := s.replay(t.Context(), paymentRow(baseIntent), saved)
		if err != nil || got != baseAccepted {
			t.Fatalf("replay = (%+v, %v), want %+v", got, err, baseAccepted)
		}
	})

	t.Run("invalid_accepted_fields_reject_before_query", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			mutate func(*Accepted)
		}{
			{"bad_payment_id", func(a *Accepted) { a.PaymentID = "not-a-uuid" }},
			{"bad_reservation_id", func(a *Accepted) { a.ReservationID = "not-a-uuid" }},
			{"non_pending_status", func(a *Accepted) { a.Status = paymentstate.StatusSucceeded }},
			{"bad_order_id", func(a *Accepted) { a.OrderID = "not-a-uuid" }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				badAccepted := baseAccepted
				tc.mutate(&badAccepted)
				saved := encode(t, baseIntent, badAccepted)
				s := baseStart(baseIntent, func(context.Context, idempotency.RowQuerier, Intent) error {
					t.Fatal("AuthorizeReplay ran on invalid saved Accepted")
					return nil
				})
				q := stubQuerier{query: func(context.Context, string, ...any) pgx.Row {
					t.Fatal("QueryRow ran on invalid saved Accepted")
					return nil
				}}
				got, err := s.replay(t.Context(), q, saved)
				if !errors.Is(err, idempotency.ErrUnresolved) || got != (Accepted{}) {
					t.Fatalf("replay = (%+v, %v), want ErrUnresolved", got, err)
				}
			})
		}
	})

	t.Run("missing_owned_row_returns_forbidden_before_mismatch", func(t *testing.T) {
		saved := encode(t, baseIntent, baseAccepted)
		different := baseIntent
		different.AmountMinor = 9999
		s := baseStart(different, func(context.Context, idempotency.RowQuerier, Intent) error {
			t.Fatal("AuthorizeReplay ran after missing payment row")
			return nil
		})
		q := stubQuerier{query: func(context.Context, string, ...any) pgx.Row {
			return stubRow{scan: func(...any) error { return pgx.ErrNoRows }}
		}}
		got, err := s.replay(t.Context(), q, saved)
		if !errors.Is(err, ErrForbidden) || errors.Is(err, idempotency.ErrMismatch) || got != (Accepted{}) {
			t.Fatalf("replay = (%+v, %v), want ErrForbidden", got, err)
		}
	})

	t.Run("authorize_denial_precedes_incoming_mismatch_and_intent_decode", func(t *testing.T) {
		errDenied := errors.New("replay_forbidden")
		saved := encode(t, baseIntent, baseAccepted)
		saved.ComparisonVersion++
		different := baseIntent
		different.AmountMinor = 9999
		s := baseStart(different, func(context.Context, idempotency.RowQuerier, Intent) error {
			return errDenied
		})
		got, err := s.replay(t.Context(), paymentRow(baseIntent), saved)
		if !errors.Is(err, errDenied) || errors.Is(err, idempotency.ErrMismatch) || errors.Is(err, idempotency.ErrUnresolved) || got != (Accepted{}) {
			t.Fatalf("replay = (%+v, %v), want %v", got, err, errDenied)
		}
	})

	t.Run("legacy_empty_order_id_asymmetric_match", func(t *testing.T) {
		legacyIntent := baseIntent
		legacyIntent.OrderID = ""
		legacyAccepted := baseAccepted
		legacyAccepted.OrderID = ""
		saved := encode(t, legacyIntent, legacyAccepted)
		allow := func(context.Context, idempotency.RowQuerier, Intent) error { return nil }

		got, err := baseStart(legacyIntent, allow).replay(t.Context(), paymentRow(baseIntent), saved)
		if err != nil || got != legacyAccepted {
			t.Fatalf("legacy replay with matching empty incoming OrderID = (%+v, %v), want %+v", got, err, legacyAccepted)
		}

		got, err = baseStart(baseIntent, allow).replay(t.Context(), paymentRow(baseIntent), saved)
		if !errors.Is(err, idempotency.ErrMismatch) || got != (Accepted{}) {
			t.Fatalf("legacy replay with non-empty incoming OrderID = (%+v, %v), want ErrMismatch", got, err)
		}

		savedWithOrder := encode(t, baseIntent, baseAccepted)
		dbOtherOrder := baseIntent
		dbOtherOrder.OrderID = otherOrderID
		got, err = baseStart(baseIntent, allow).replay(t.Context(), paymentRow(dbOtherOrder), savedWithOrder)
		if !errors.Is(err, idempotency.ErrUnresolved) || got != (Accepted{}) {
			t.Fatalf("non-empty saved OrderID diverging from DB = (%+v, %v), want ErrUnresolved", got, err)
		}
	})

	t.Run("saved_intent_inconsistent_with_accepted_returns_unresolved", func(t *testing.T) {
		allow := func(context.Context, idempotency.RowQuerier, Intent) error { return nil }
		for _, tc := range []struct {
			name   string
			mutate func(*Intent)
		}{
			{"reservation_mismatch", func(in *Intent) { in.ReservationID = otherOrderID }},
			{"order_mismatch", func(in *Intent) { in.OrderID = otherOrderID }},
			{"invalid_amount", func(in *Intent) { in.AmountMinor = 0 }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				badIntent := baseIntent
				tc.mutate(&badIntent)
				saved := encode(t, badIntent, baseAccepted)
				got, err := baseStart(baseIntent, allow).replay(t.Context(), paymentRow(badIntent), saved)
				if !errors.Is(err, idempotency.ErrUnresolved) || got != (Accepted{}) {
					t.Fatalf("replay(%s) = (%+v, %v), want ErrUnresolved", tc.name, got, err)
				}
			})
		}
	})

	t.Run("incoming_mismatch", func(t *testing.T) {
		saved := encode(t, baseIntent, baseAccepted)
		different := baseIntent
		different.AmountMinor = 2500
		s := baseStart(different, func(context.Context, idempotency.RowQuerier, Intent) error { return nil })
		got, err := s.replay(t.Context(), paymentRow(baseIntent), saved)
		if !errors.Is(err, idempotency.ErrMismatch) || got != (Accepted{}) {
			t.Fatalf("replay(different amount) = (%+v, %v), want ErrMismatch", got, err)
		}
	})
}
