package stripepay

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"regexp"
	"strings"

	"github.com/stripe/stripe-go/v87"

	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/stripeclient"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type Reader struct {
	client    *stripeclient.Client
	accountID string
}

func NewReader(ctx context.Context, source stripehook.Source, readKeyFile string, transport http.RoundTripper) (*Reader, error) {
	key, err := stripeclient.LoadReadKey(source, readKeyFile)
	if err != nil {
		return nil, err
	}
	client, err := key.Open(ctx, source.AccountID, transport)
	if err != nil {
		return nil, err
	}
	return &Reader{client: client, accountID: source.AccountID}, nil
}

func (r *Reader) AccountID() string { return r.accountID }

func (r *Reader) CloseIdleConnections() { r.client.CloseIdleConnections() }

func (r *Reader) Retrieve(ctx context.Context, b Binding) (payworker.ChargeResult, error) {
	if r == nil || r.client == nil || b.AccountID != r.accountID || b.LiveMode ||
		!stripehook.ValidPaymentIntentID(b.IntentID) || !strict.ValidUUID(b.PaymentID) || b.AmountMinor <= 0 || b.Currency == "" {
		return payworker.ChargeResult{}, ErrBindingConflict
	}
	intent, err := r.client.Retrieve(ctx, b.IntentID)
	if err != nil {
		return payworker.ChargeResult{}, err
	}
	result, _ := observe(b, intent)
	return result, nil
}

var chargeID = regexp.MustCompile(`^ch_[a-zA-Z0-9_]+$`)

func bindingConflict() payworker.ChargeResult {
	return payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stripe"}
}

func observe(b Binding, intent *stripe.PaymentIntent) (result payworker.ChargeResult, requiresAction bool) {
	var proof struct {
		Object   string                     `json:"object"`
		ID       string                     `json:"id"`
		LiveMode *bool                      `json:"livemode"`
		Amount   *int64                     `json:"amount"`
		Currency string                     `json:"currency"`
		Status   stripe.PaymentIntentStatus `json:"status"`
		Received *int64                     `json:"amount_received"`
		Charge   string                     `json:"latest_charge"`
	}
	insufficient := payworker.ChargeResult{Status: payworker.StatusInsufficient}
	if intent == nil || json.Unmarshal(intent.LastResponse.RawJSON, &proof) != nil {
		return insufficient, false
	}
	if proof.Object == "" || proof.ID == "" || proof.LiveMode == nil || proof.Amount == nil || proof.Currency == "" {
		return insufficient, false
	}
	if proof.Object != "payment_intent" || proof.ID != b.IntentID || *proof.LiveMode != b.LiveMode ||
		*proof.Amount != b.AmountMinor || proof.Currency != strings.ToLower(b.Currency) {
		return bindingConflict(), false
	}
	var status payworker.ChargeStatus
	switch proof.Status {
	case stripe.PaymentIntentStatusRequiresAction:
		return insufficient, true
	case stripe.PaymentIntentStatusSucceeded:
		if proof.Received == nil {
			return insufficient, false
		}
		if *proof.Received != b.AmountMinor {
			return bindingConflict(), false
		}
		status = payworker.StatusSucceeded
	case stripe.PaymentIntentStatusProcessing:
		status = payworker.StatusProcessing
	default:
		return insufficient, false
	}
	if !chargeID.MatchString(proof.Charge) || !payworker.ValidProviderProof("stripe", proof.Charge) {
		return insufficient, false
	}
	return payworker.ChargeResult{Status: status, ProviderName: "stripe", ProviderChargeID: proof.Charge}, false
}
