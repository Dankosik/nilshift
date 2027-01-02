// Package stripeclient provides a test-mode-only restricted Stripe API client
// pinned to https://api.stripe.com with zero SDK retries, account verification
// on open, and redacted credentials.
//
// Only rk_test_ restricted keys with LiveMode == false are accepted; live-mode
// sources and keys are rejected.
package stripeclient

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/stripe/stripe-go/v87"

	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web/httpclient"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

const (
	apiHost              = "api.stripe.com"
	requestTimeout       = 5 * time.Second
	maxResponseBytes     = 1 << 20
	testKeyPrefix        = "rk_test_"
	accountObject        = "account"
	paymentIntentObject  = "payment_intent"
	confirmationMethod   = "manual"
	captureMethod        = "automatic"
	allowedPaymentMethod = "card"
	testPaymentMethod    = "pm_card_visa"
	createKeyPrefix      = "create:"
	confirmKeyPrefix     = "confirm:"
)

var (
	// ErrAccount indicates a live-mode source, mismatched Stripe account ID, missing write capability, or invalid payment/intent argument.
	ErrAccount = errors.New("unexpected Stripe account")
	// ErrAccess indicates Stripe rejected the restricted key with HTTP 401 or 403.
	ErrAccess = errors.New("access to Stripe denied")
	// ErrInvalidRequest indicates a non-retryable HTTP 400 invalid_request_error from Stripe.
	ErrInvalidRequest = errors.New("invalid Stripe request")
	// ErrCreateConflict indicates a newly created PaymentIntent had unexpected livemode, status, amount, currency, or charge state.
	ErrCreateConflict = errors.New("conflicting Stripe creation response")
	// ErrUnavailable indicates a transient network, timeout, or unexpected HTTP status from Stripe.
	ErrUnavailable = errors.New("unable to query Stripe")
)

// Key holds a validated test-mode Stripe restricted key (rk_test_) scoped to
// one account ID and read or write role. Its formatted and logged forms are
// redacted.
type Key struct {
	accountID string
	value     string
	write     bool
}

// String redacts Key when formatted.
func (Key) String() string { return "[redacted]" }

// GoString redacts Key in %#v formatting.
func (Key) GoString() string { return "stripeclient.Key{[redacted]}" }

// LogValue redacts Key in structured logs.
func (Key) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// LoadReadKey reads a test-mode rk_test_ restricted key from file for read-only
// Stripe inquiries against source. It rejects LiveMode sources with ErrAccount.
func LoadReadKey(source stripehook.Source, file string) (Key, error) {
	return loadKey(source, file, false)
}

// LoadWriteKey reads a test-mode rk_test_ restricted key from file for Stripe
// PaymentIntent creation and confirmation against source. It rejects LiveMode
// sources with ErrAccount.
func LoadWriteKey(source stripehook.Source, file string) (Key, error) {
	return loadKey(source, file, true)
}

func loadKey(source stripehook.Source, file string, write bool) (Key, error) {
	if source.LiveMode || !stripehook.ValidAccountID(source.AccountID) {
		return Key{}, ErrAccount
	}
	value, err := secretfile.Read(file)
	if err == nil && !validTestKey(value) {
		err = secretfile.ErrInvalid
	}
	if err != nil {
		if write {
			return Key{}, stripehook.ErrConfig.File("WriteKeyFile", err, secretfile.ErrInvalid)
		}
		return Key{}, stripehook.ErrConfig.File("ReadKeyFile", err, secretfile.ErrInvalid)
	}
	return Key{accountID: source.AccountID, value: value, write: write}, nil
}

func validTestKey(value string) bool {
	token, ok := strings.CutPrefix(value, testKeyPrefix)
	return ok && strict.CleanToken(token)
}

// Open prepares a Stripe client for accountID (using transport if non-nil) and
// verifies via V1Accounts.Retrieve that the key belongs to accountID.
func (k Key) Open(ctx context.Context, accountID string, transport http.RoundTripper) (*Client, error) {
	open, err := k.Prepare(accountID, transport)
	if err != nil {
		return nil, err
	}
	return open(ctx)
}

// Prepare validates accountID against k and builds a pinned HTTPS Stripe client
// opener that verifies account identity on invocation.
func (k Key) Prepare(accountID string, transport http.RoundTripper) (func(context.Context) (*Client, error), error) {
	if k.value == "" || k.accountID != accountID {
		return nil, ErrAccount
	}
	httpClient, err := transportClient(transport)
	if err != nil {
		return nil, err
	}
	backends := stripe.NewBackendsWithConfig(&stripe.BackendConfig{
		HTTPClient:        httpClient,
		LeveledLogger:     &stripe.LeveledLogger{Level: stripe.LevelNull},
		MaxNetworkRetries: new(int64),
	})
	sdk := stripe.NewClient(k.value, stripe.WithBackends(backends))
	return func(ctx context.Context) (*Client, error) {
		if err := verifyAccount(ctx, sdk, accountID); err != nil {
			httpClient.CloseIdleConnections()
			return nil, err
		}
		return &Client{sdk: sdk, http: httpClient, write: k.write}, nil
	}, nil
}

func transportClient(transport http.RoundTripper) (*http.Client, error) {
	origin := url.URL{Scheme: "https", Host: apiHost}
	limits := httpclient.Limits{Timeout: requestTimeout, MaxResponseBytes: maxResponseBytes}
	if transport != nil {
		return httpclient.Restrict(origin, transport, limits)
	}
	roots, err := tlsroots.Load(tlsroots.System)
	if err != nil {
		return nil, err
	}
	return httpclient.New(origin, roots, limits)
}

func verifyAccount(ctx context.Context, client *stripe.Client, accountID string) error {
	account, err := client.V1Accounts.Retrieve(ctx, nil)
	if err != nil {
		return requestError(ctx, err)
	}
	if account == nil || account.LastResponse == nil || account.LastResponse.StatusCode != http.StatusOK {
		return ErrUnavailable
	}
	var identity struct {
		Object string `json:"object"`
		ID     string `json:"id"`
	}
	if json.Unmarshal(account.LastResponse.RawJSON, &identity) != nil ||
		identity.Object != accountObject ||
		identity.ID != accountID {
		return ErrAccount
	}
	return nil
}

// Client is an authenticated, test-mode-only Stripe SDK client pinned to
// https://api.stripe.com with 5s timeout, 1 MiB response cap, and zero SDK
// retries. Call CloseIdleConnections on shutdown. Its formatted and logged
// representations are redacted.
type Client struct {
	sdk   *stripe.Client
	http  *http.Client
	write bool
}

// String redacts Client when formatted.
func (Client) String() string { return "[redacted]" }

// GoString redacts Client in %#v formatting.
func (Client) GoString() string { return "stripeclient.Client{[redacted]}" }

// LogValue redacts Client in structured logs.
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (c *Client) canRead() bool  { return c != nil && c.sdk != nil }
func (c *Client) canWrite() bool { return c.canRead() && c.write }

// CloseIdleConnections closes idle HTTP connections held by c.
func (c *Client) CloseIdleConnections() {
	if c != nil && c.http != nil {
		c.http.CloseIdleConnections()
	}
}

// Create creates an unconfirmed, manual-confirmation card PaymentIntent in
// test mode under idempotency key "create:<paymentID>". It requires a write
// key and verifies livemode == false, amount_received == 0, matching terms,
// and requires_payment_method status (otherwise ErrCreateConflict).
func (c *Client) Create(ctx context.Context, paymentID string, amount int64, currency string) (string, error) {
	if !c.canWrite() || !strict.ValidUUID(paymentID) || amount <= 0 || currency == "" {
		return "", ErrAccount
	}
	currency = strings.ToLower(currency)
	params := &stripe.PaymentIntentCreateParams{
		Amount:                    &amount,
		Currency:                  &currency,
		Confirm:                   new(false),
		ConfirmationMethod:        new(confirmationMethod),
		CaptureMethod:             new(captureMethod),
		AllowedPaymentMethodTypes: []*string{new(allowedPaymentMethod)},
	}
	params.SetIdempotencyKey(createKeyPrefix + paymentID)
	intent, err := c.sdk.V1PaymentIntents.Create(ctx, params)
	intent, err = writeResponse(ctx, intent, err)
	if err != nil {
		return "", err
	}
	return verifyCreatedIntent(intent, amount, currency)
}

type createdIntentProof struct {
	LiveMode       *bool  `json:"livemode"`
	AmountReceived *int64 `json:"amount_received"`
}

func verifyCreatedIntent(intent *stripe.PaymentIntent, amount int64, currency string) (string, error) {
	var proof createdIntentProof
	if json.Unmarshal(intent.LastResponse.RawJSON, &proof) != nil ||
		proof.LiveMode == nil ||
		proof.AmountReceived == nil ||
		!stripehook.ValidPaymentIntentID(intent.ID) {
		return "", ErrUnavailable
	}
	if *proof.LiveMode ||
		*proof.AmountReceived != 0 ||
		intent.Object != paymentIntentObject ||
		intent.Amount != amount ||
		string(intent.Currency) != currency ||
		intent.ConfirmationMethod != confirmationMethod ||
		intent.CaptureMethod != captureMethod ||
		intent.Status != stripe.PaymentIntentStatusRequiresPaymentMethod ||
		intent.LatestCharge != nil ||
		intent.PaymentMethod != nil {
		return "", ErrCreateConflict
	}
	return intent.ID, nil
}

// Confirm confirms intentID using Stripe's test payment method "pm_card_visa"
// under idempotency key "confirm:<paymentID>". Requires a write key (test mode
// only).
func (c *Client) Confirm(ctx context.Context, paymentID, intentID string) (*stripe.PaymentIntent, error) {
	if !c.canWrite() || !strict.ValidUUID(paymentID) || !stripehook.ValidPaymentIntentID(intentID) {
		return nil, ErrAccount
	}
	params := &stripe.PaymentIntentConfirmParams{PaymentMethod: new(testPaymentMethod)}
	params.SetIdempotencyKey(confirmKeyPrefix + paymentID)
	intent, err := c.sdk.V1PaymentIntents.Confirm(ctx, intentID, params)
	return writeResponse(ctx, intent, err)
}

// Retrieve fetches the current PaymentIntent for intentID from Stripe.
func (c *Client) Retrieve(ctx context.Context, intentID string) (*stripe.PaymentIntent, error) {
	if !c.canRead() || !stripehook.ValidPaymentIntentID(intentID) {
		return nil, ErrAccount
	}
	intent, err := c.sdk.V1PaymentIntents.Retrieve(ctx, intentID, nil)
	if err != nil {
		return nil, requestError(ctx, err)
	}
	return checkedIntent(intent)
}

func writeResponse(ctx context.Context, intent *stripe.PaymentIntent, err error) (*stripe.PaymentIntent, error) {
	if err == nil {
		return checkedIntent(intent)
	}
	if api, ok := errors.AsType[*stripe.Error](err); ok && api.LastResponse != nil {
		switch api.HTTPStatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			return nil, ErrAccess
		case http.StatusBadRequest:
			if api.Type == stripe.ErrorTypeInvalidRequest && api.LastResponse.Header.Get("Stripe-Should-Retry") != "true" {
				return nil, ErrInvalidRequest
			}
		}
	}
	return nil, requestError(ctx, err)
}

func checkedIntent(intent *stripe.PaymentIntent) (*stripe.PaymentIntent, error) {
	if intent == nil || intent.LastResponse == nil || intent.LastResponse.StatusCode != http.StatusOK {
		return nil, ErrUnavailable
	}
	return intent, nil
}

func requestError(ctx context.Context, err error) error {
	if ctxerr.Only(ctx, err) {
		return ctx.Err()
	}
	return ErrUnavailable
}
