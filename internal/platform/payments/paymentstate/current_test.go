package paymentstate_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/payments/paymentstate"
)

func TestCurrentRequiresCompleteReferenceBeforeQuery(t *testing.T) {
	payment, tenant, principal := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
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
