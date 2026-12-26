package stripepay

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"regexp"
	"strings"
	"unicode"

	"github.com/stripe/stripe-go/v87"

	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type Reader struct {
	client    *stripe.Client
	accountID string
}

func NewReader(ctx context.Context, source stripehook.Source, apiKeyFile string, transport http.RoundTripper) (*Reader, error) {
	client, err := newTestClient(ctx, source, apiKeyFile, transport)
	if err != nil {
		return nil, err
	}
	return &Reader{client: client, accountID: source.AccountID}, nil
}

func newTestClient(ctx context.Context, source stripehook.Source, apiKeyFile string, transport http.RoundTripper) (*stripe.Client, error) {
	if source.LiveMode || !stripehook.ValidAccountID(source.AccountID) {
		return nil, ErrAccount
	}
	key, err := secretfile.Read(apiKeyFile)
	if err != nil {
		return nil, stripehook.ErrConfig.Field("APIKeyFile", configerr.FileReason(err, secretfile.ErrInvalid))
	}
	token, ok := strings.CutPrefix(key, "rk_test_")
	if !ok || token == "" || !strict.CleanText(token) || strings.ContainsFunc(token, unicode.IsSpace) {
		return nil, stripehook.ErrConfig.Field("APIKeyFile", configerr.Invalid)
	}
	return newClient(ctx, source.AccountID, key, transport)
}

func (r *Reader) Retrieve(ctx context.Context, b Binding) (payworker.ChargeResult, error) {
	if r == nil || r.client == nil || b.AccountID != r.accountID || b.LiveMode ||
		!stripehook.ValidPaymentIntentID(b.IntentID) || !strict.ValidUUID(b.PaymentID) || b.AmountMinor <= 0 || b.Currency == "" {
		return payworker.ChargeResult{}, ErrBindingConflict
	}
	intent, err := r.client.V1PaymentIntents.Retrieve(ctx, b.IntentID, nil)
	if err != nil || intent.LastResponse.StatusCode != http.StatusOK {
		if ctx.Err() != nil {
			return payworker.ChargeResult{}, ctx.Err()
		}
		return payworker.ChargeResult{}, ErrUnavailable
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
	switch proof.Status {
	case stripe.PaymentIntentStatusSucceeded:
		if proof.Received == nil {
			return insufficient
		}
		if *proof.Received != b.AmountMinor {
			return conflict
		}
	case stripe.PaymentIntentStatusProcessing:
	default:
		return insufficient
	}
	if !chargeID.MatchString(proof.Charge) || !payworker.ValidProviderProof("stripe", proof.Charge) {
		return insufficient
	}
	return payworker.ChargeResult{Status: payworker.ChargeStatus(proof.Status), ProviderName: "stripe", ProviderChargeID: proof.Charge}
}
