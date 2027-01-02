package stripepay

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"regexp"
	"strings"

	"github.com/stripe/stripe-go/v87"

	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripeclient"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

const (
	providerName        = "stripe"
	paymentIntentObject = "payment_intent"
)

var chargeIDPattern = regexp.MustCompile(`^ch_[a-zA-Z0-9_]+$`)

// Reader queries test-mode Stripe PaymentIntents and validates returned terms,
// livemode, amount_received, and charge IDs against a local Binding.
type Reader struct {
	client    *stripeclient.Client
	accountID string
}

// NewReader opens a read-only test-mode Stripe Reader for source using the
// rk_test_ key in readKeyFile and verifies account ownership.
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

// AccountID returns the Stripe account ID bound to r.
func (r *Reader) AccountID() string {
	if r == nil {
		return ""
	}
	return r.accountID
}

// CloseIdleConnections closes idle HTTP connections on the underlying Stripe client.
func (r *Reader) CloseIdleConnections() {
	if r != nil {
		r.client.CloseIdleConnections()
	}
}

// Retrieve fetches b.IntentID from Stripe and maps it into a payworker.ChargeResult
// after checking account, test-mode (b.LiveMode == false), amount, currency,
// amount_received, and ch_ charge proof. Mismatched terms yield StatusConflict.
func (r *Reader) Retrieve(ctx context.Context, b Binding) (payworker.ChargeResult, error) {
	if r == nil || r.client == nil || !b.validForAccount(r.accountID) {
		return payworker.ChargeResult{}, ErrBindingConflict
	}
	intent, err := r.client.Retrieve(ctx, b.IntentID)
	if err != nil {
		return payworker.ChargeResult{}, err
	}
	return observe(b, intent).result, nil
}

type intentObservation struct {
	result         payworker.ChargeResult
	requiresAction bool
}

type intentProof struct {
	Object   string                     `json:"object"`
	ID       string                     `json:"id"`
	LiveMode *bool                      `json:"livemode"`
	Amount   *int64                     `json:"amount"`
	Currency string                     `json:"currency"`
	Status   stripe.PaymentIntentStatus `json:"status"`
	Received *int64                     `json:"amount_received"`
	Charge   string                     `json:"latest_charge"`
}

func decodeIntentProof(intent *stripe.PaymentIntent) (intentProof, bool) {
	if intent == nil || intent.LastResponse == nil {
		return intentProof{}, false
	}
	var proof intentProof
	if json.Unmarshal(intent.LastResponse.RawJSON, &proof) != nil {
		return intentProof{}, false
	}
	return proof, true
}

func (p intentProof) hasRequiredTerms() bool {
	return p.Object != "" && p.ID != "" && p.LiveMode != nil && p.Amount != nil && p.Currency != ""
}

func (p intentProof) matchesBinding(b Binding) bool {
	return p.Object == paymentIntentObject &&
		p.ID == b.IntentID &&
		*p.LiveMode == b.LiveMode &&
		*p.Amount == b.AmountMinor &&
		p.Currency == strings.ToLower(b.Currency)
}

func (p intentProof) validChargeID() bool {
	return chargeIDPattern.MatchString(p.Charge) && payworker.ValidProviderProof(providerName, p.Charge)
}

func insufficientResult() payworker.ChargeResult {
	return payworker.ChargeResult{Status: payworker.StatusInsufficient}
}

func conflictResult() payworker.ChargeResult {
	return payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: providerName}
}

func observe(b Binding, intent *stripe.PaymentIntent) intentObservation {
	proof, ok := decodeIntentProof(intent)
	if !ok || !proof.hasRequiredTerms() {
		return intentObservation{result: insufficientResult()}
	}
	if !proof.matchesBinding(b) {
		return intentObservation{result: conflictResult()}
	}
	var status payworker.ChargeStatus
	switch proof.Status {
	case stripe.PaymentIntentStatusRequiresAction:
		return intentObservation{result: insufficientResult(), requiresAction: true}
	case stripe.PaymentIntentStatusSucceeded:
		if proof.Received == nil {
			return intentObservation{result: insufficientResult()}
		}
		if *proof.Received != b.AmountMinor {
			return intentObservation{result: conflictResult()}
		}
		status = payworker.StatusSucceeded
	case stripe.PaymentIntentStatusProcessing:
		status = payworker.StatusProcessing
	default:
		return intentObservation{result: insufficientResult()}
	}
	if !proof.validChargeID() {
		return intentObservation{result: insufficientResult()}
	}
	return intentObservation{
		result: payworker.ChargeResult{
			Status:           status,
			ProviderName:     providerName,
			ProviderChargeID: proof.Charge,
		},
	}
}
