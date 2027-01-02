package paymentstate_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestStatusLifecyclePredicates(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status       paymentstate.Status
		final        bool
		reconcilable bool
	}{
		{paymentstate.StatusPending, false, false},
		{paymentstate.StatusUncertain, false, true},
		{paymentstate.StatusProcessing, false, true},
		{paymentstate.StatusSucceeded, true, false},
		{paymentstate.StatusDeclined, true, false},
		{"", false, false},
		{"unknown", false, false},
	} {
		if got := tc.status.IsFinal(); got != tc.final {
			t.Errorf("Status(%q).IsFinal() = %t, want %t", tc.status, got, tc.final)
		}
		if got := tc.status.IsReconcilable(); got != tc.reconcilable {
			t.Errorf("Status(%q).IsReconcilable() = %t, want %t", tc.status, got, tc.reconcilable)
		}
	}
}

func TestCurrentRequiresCompleteReferenceAndPool(t *testing.T) {
	t.Parallel()
	payment, tenant, principal := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	validRef := paymentstate.Reference{PaymentID: payment, TenantID: tenant, PrincipalID: principal}
	for _, ref := range []paymentstate.Reference{
		{},
		{TenantID: tenant, PrincipalID: principal},
		{PaymentID: payment, PrincipalID: principal},
		{PaymentID: payment, TenantID: tenant},
		{PaymentID: payment, TenantID: tenant, PrincipalID: uuid.Nil().String()},
	} {
		p, err := paymentstate.Current(t.Context(), nil, ref)
		if !errors.Is(err, pgx.ErrNoRows) || p != (paymentstate.Payment{}) {
			t.Errorf("incomplete reference %+v returned (%+v, %v)", ref, p, err)
		}
	}
	if p, err := paymentstate.Current(t.Context(), nil, validRef); !errors.Is(err, postgres.ErrTarget) || p != (paymentstate.Payment{}) {
		t.Fatalf("Current(nil db, valid ref) = (%+v, %v), want postgres.ErrTarget", p, err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := paymentstate.CheckCurrentAccess(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckCurrentAccess(nil) = %v, want postgres.ErrTarget", err)
	}
	if err := paymentstate.CheckCurrentAccess(canceled, nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckCurrentAccess(canceled, nil) = %v, want postgres.ErrTarget", err)
	}
	closedPool := postgrestest.ClosedPool(t)
	if err := paymentstate.CheckCurrentAccess(canceled, closedPool); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckCurrentAccess(canceled) = %v, want context.Canceled", err)
	}
	if err := paymentstate.CheckCurrentAccess(t.Context(), closedPool); err == nil {
		t.Fatal("CheckCurrentAccess(closed pool) = nil, want error")
	}
}

type paymentRow struct {
	state  paymentstate.Status
	review bool
}

func (r paymentRow) QueryRow(context.Context, string, ...any) pgx.Row { return r }

func (r paymentRow) Scan(dest ...any) error {
	status, ok := dest[4].(*paymentstate.Status)
	review, reviewOK := dest[5].(*bool)
	if !ok || !reviewOK {
		return errors.New("invalid payment projection")
	}
	*status, *review = r.state, r.review
	return nil
}

func TestOwnerStatusHoldsUnconfirmedCharges(t *testing.T) {
	if got := (paymentstate.Payment{}).OwnerStatus(); got != "under_review" {
		t.Errorf("zero payment = %q", got)
	}
	ref := paymentstate.Reference{
		PaymentID: uuid.NewV7().String(), TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
	}
	for _, tc := range []struct {
		state  paymentstate.Status
		review bool
		want   string
	}{
		{paymentstate.StatusPending, false, "pending"},
		{paymentstate.StatusUncertain, false, "processing"},
		{paymentstate.StatusProcessing, false, "processing"},
		{paymentstate.StatusUncertain, true, "under_review"},
		{paymentstate.StatusProcessing, true, "under_review"},
		{paymentstate.StatusSucceeded, true, "succeeded"},
		{paymentstate.StatusDeclined, false, "declined"},
		{"unknown", false, "under_review"},
	} {
		p, err := paymentstate.Current(t.Context(), paymentRow{tc.state, tc.review}, ref)
		if err != nil {
			t.Fatal(err)
		}
		if got := p.OwnerStatus(); got != tc.want {
			t.Errorf("%s reviewed=%t: got %q want %q", tc.state, tc.review, got, tc.want)
		}
		if tc.state == paymentstate.StatusUncertain {
			raw, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]any
			if err := json.Unmarshal(raw, &fields); err != nil {
				t.Fatal(err)
			}
			if fields["Status"] != nil || fields["UnderReview"] != nil {
				t.Fatal("payment exposed raw decision fields")
			}
		}
	}
}
