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

func (c *ReconcileConfig) loadReadKey() (stripeclient.Key, error) {
	return stripeclient.LoadReadKey(stripehook.Source{AccountID: c.AccountID}, c.ReadKeyFile)
}

func (c *ReconcileConfig) Reader(ctx context.Context, transport http.RoundTripper) (*Reader, error) {
	return NewReader(ctx, stripehook.Source{AccountID: c.AccountID}, c.ReadKeyFile, transport)
}

func NewReader(ctx context.Context, source stripehook.Source, readKeyFile string, transport http.RoundTripper) (*Reader, error) {
	key, err := stripeclient.LoadReadKey(source, readKeyFile)
	if err != nil {
		return nil, err
	}
	return openReader(ctx, key, source.AccountID, transport)
}

func openReader(ctx context.Context, key stripeclient.Key, accountID string, transport http.RoundTripper) (*Reader, error) {
	client, err := key.Open(ctx, accountID, transport)
	if err != nil {
		return nil, err
	}
	return &Reader{client: client, accountID: accountID}, nil
}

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
	return observe(b, intent), nil
}

var chargeID = regexp.MustCompile(`^ch_[a-zA-Z0-9_]+$`)

func observe(b Binding, intent *stripe.PaymentIntent) payworker.ChargeResult {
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
	conflict := payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stripe"}
	if intent == nil || intent.LastResponse == nil || intent.LastResponse.StatusCode != http.StatusOK ||
		json.Unmarshal(intent.LastResponse.RawJSON, &proof) != nil || proof.Object == "" || proof.ID == "" ||
		proof.LiveMode == nil || proof.Amount == nil || proof.Currency == "" {
		return insufficient
	}
	if proof.Object != "payment_intent" || proof.ID != b.IntentID || *proof.LiveMode != b.LiveMode ||
		*proof.Amount != b.AmountMinor || proof.Currency != strings.ToLower(b.Currency) {
		return conflict
	}
	var status payworker.ChargeStatus
	switch proof.Status {
	case stripe.PaymentIntentStatusSucceeded:
		if proof.Received == nil {
			return insufficient
		}
		if *proof.Received != b.AmountMinor {
			return conflict
		}
		status = payworker.StatusSucceeded
	case stripe.PaymentIntentStatusProcessing:
		status = payworker.StatusProcessing
	default:
		return insufficient
	}
	if !chargeID.MatchString(proof.Charge) || !payworker.ValidProviderProof("stripe", proof.Charge) {
		return insufficient
	}
	return payworker.ChargeResult{Status: status, ProviderName: "stripe", ProviderChargeID: proof.Charge}
}
