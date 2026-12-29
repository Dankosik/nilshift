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

	"example.com/backend/internal/platform/httpclient"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/tlsroots"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

var (
	ErrAccount        = errors.New("unexpected Stripe account")
	ErrAccess         = errors.New("access to Stripe denied")
	ErrInvalidRequest = errors.New("invalid Stripe request")
	ErrCreateConflict = errors.New("conflicting Stripe creation response")
	ErrUnavailable    = errors.New("unable to query Stripe")
)

type Key struct {
	accountID string
	value     string
	write     bool
}

func (Key) String() string       { return "[redacted]" }
func (Key) GoString() string     { return "stripeclient.Key{[redacted]}" }
func (Key) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func LoadReadKey(source stripehook.Source, file string) (Key, error) {
	return loadKey(source, file, false)
}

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
	token, ok := strings.CutPrefix(value, "rk_test_")
	return ok && strict.CleanToken(token)
}

type Client struct {
	sdk   *stripe.Client
	http  *http.Client
	write bool
}

func transportClient(transport http.RoundTripper) (*http.Client, error) {
	origin := url.URL{Scheme: "https", Host: "api.stripe.com"}
	limits := httpclient.Limits{Timeout: 5 * time.Second, MaxResponseBytes: 1 << 20}
	if transport != nil {
		return httpclient.Restrict(origin, transport, limits)
	}
	roots, err := tlsroots.Load(tlsroots.System)
	if err != nil {
		return nil, err
	}
	return httpclient.New(origin, roots, limits)
}

func (k Key) Open(ctx context.Context, accountID string, transport http.RoundTripper) (*Client, error) {
	open, err := k.Prepare(accountID, transport)
	if err != nil {
		return nil, err
	}
	return open(ctx)
}

func (k Key) Prepare(accountID string, transport http.RoundTripper) (func(context.Context) (*Client, error), error) {
	if k.value == "" || k.accountID != accountID {
		return nil, ErrAccount
	}
	h, err := transportClient(transport)
	if err != nil {
		return nil, err
	}
	backends := stripe.NewBackendsWithConfig(&stripe.BackendConfig{
		HTTPClient:        h,
		LeveledLogger:     &stripe.LeveledLogger{Level: stripe.LevelNull},
		MaxNetworkRetries: new(int64),
	})
	client := stripe.NewClient(k.value, stripe.WithBackends(backends))
	return func(ctx context.Context) (*Client, error) {
		if err := verifyAccount(ctx, client, accountID); err != nil {
			h.CloseIdleConnections()
			return nil, err
		}
		return &Client{sdk: client, http: h, write: k.write}, nil
	}, nil
}

func verifyAccount(ctx context.Context, client *stripe.Client, accountID string) error {
	account, err := client.V1Accounts.Retrieve(ctx, nil)
	if err != nil {
		return requestError(ctx, err)
	}
	if account.LastResponse == nil || account.LastResponse.StatusCode != http.StatusOK {
		return ErrUnavailable
	}
	var identity struct {
		Object string `json:"object"`
		ID     string `json:"id"`
	}
	if json.Unmarshal(account.LastResponse.RawJSON, &identity) != nil || identity.Object != "account" || identity.ID != accountID {
		return ErrAccount
	}
	return nil
}

func (c *Client) CloseIdleConnections() {
	c.http.CloseIdleConnections()
}

func requestError(ctx context.Context, err error) error {
	if ctxerr.Only(ctx, err) {
		return ctx.Err()
	}
	return ErrUnavailable
}

const (
	confirmationMethod = "manual"
	captureMethod      = "automatic"
)

func (c *Client) Create(ctx context.Context, paymentID string, amount int64, currency string) (string, error) {
	if c == nil || !c.write || !strict.ValidUUID(paymentID) || amount <= 0 || currency == "" {
		return "", ErrAccount
	}
	currency = strings.ToLower(currency)
	params := &stripe.PaymentIntentCreateParams{
		Amount:                    &amount,
		Currency:                  &currency,
		Confirm:                   new(false),
		ConfirmationMethod:        new(confirmationMethod),
		CaptureMethod:             new(captureMethod),
		AllowedPaymentMethodTypes: []*string{new("card")},
	}
	params.SetIdempotencyKey("create:" + paymentID)
	intent, err := c.sdk.V1PaymentIntents.Create(ctx, params)
	intent, err = writeResponse(ctx, intent, err)
	if err != nil {
		return "", err
	}
	var proof struct {
		Live     *bool  `json:"livemode"`
		Received *int64 `json:"amount_received"`
	}
	if json.Unmarshal(intent.LastResponse.RawJSON, &proof) != nil || proof.Live == nil || proof.Received == nil ||
		!stripehook.ValidPaymentIntentID(intent.ID) {
		return "", ErrUnavailable
	}
	if *proof.Live || *proof.Received != 0 || intent.Object != "payment_intent" ||
		intent.Amount != amount || string(intent.Currency) != currency ||
		intent.ConfirmationMethod != confirmationMethod || intent.CaptureMethod != captureMethod ||
		intent.Status != stripe.PaymentIntentStatusRequiresPaymentMethod || intent.LatestCharge != nil || intent.PaymentMethod != nil {
		return "", ErrCreateConflict
	}
	return intent.ID, nil
}

func (c *Client) Confirm(ctx context.Context, paymentID, intentID string) (*stripe.PaymentIntent, error) {
	if c == nil || !c.write || !strict.ValidUUID(paymentID) || !stripehook.ValidPaymentIntentID(intentID) {
		return nil, ErrAccount
	}
	params := &stripe.PaymentIntentConfirmParams{PaymentMethod: new("pm_card_visa")}
	params.SetIdempotencyKey("confirm:" + paymentID)
	intent, err := c.sdk.V1PaymentIntents.Confirm(ctx, intentID, params)
	return writeResponse(ctx, intent, err)
}

func (c *Client) Retrieve(ctx context.Context, intentID string) (*stripe.PaymentIntent, error) {
	if c == nil || c.sdk == nil || !stripehook.ValidPaymentIntentID(intentID) {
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
	if intent.LastResponse == nil || intent.LastResponse.StatusCode != http.StatusOK {
		return nil, ErrUnavailable
	}
	return intent, nil
}
