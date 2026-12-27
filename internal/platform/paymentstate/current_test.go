package paymentstate_test

import (
	"testing"

	"example.com/backend/internal/platform/paymentstate"
)

func TestOwnerStatusHoldsUnconfirmedCharges(t *testing.T) {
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
		{"", false, "under_review"},
	} {
		p := paymentstate.Payment{Status: tc.state, UnderReview: tc.review}
		if got := p.OwnerStatus(); got != tc.want {
			t.Errorf("%s reviewed=%t: got %q want %q", tc.state, tc.review, got, tc.want)
		}
	}
}
