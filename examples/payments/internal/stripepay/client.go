package stripepay

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/stripe/stripe-go/v87"

	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

var (
	ErrAccount     = errors.New("unexpected Stripe account")
	ErrUnavailable = errors.New("unable to query Stripe")
)

type boundedTransport struct {
	base http.RoundTripper
}

func (t boundedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPost {
		req = req.Clone(req.Context())
		req.GetBody = nil
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = http.MaxBytesReader(nil, resp.Body, 1<<20)
	return resp, nil
}

func newTestClient(ctx context.Context, source stripehook.Source, keyFile string, transport http.RoundTripper, keyError func(configerr.Reason) error) (*stripe.Client, error) {
	if source.LiveMode || !stripehook.ValidAccountID(source.AccountID) {
		return nil, ErrAccount
	}
	key, err := secretfile.Read(keyFile)
	if err != nil {
		return nil, keyError(configerr.FileReason(err, secretfile.ErrInvalid))
	}
	token, ok := strings.CutPrefix(key, "rk_test_")
	if !ok || token == "" || !strict.CleanText(token) || strings.ContainsFunc(token, unicode.IsSpace) {
		return nil, keyError(configerr.Invalid)
	}
	return newClient(ctx, source.AccountID, key, transport)
}

func newClient(ctx context.Context, accountID, key string, transport http.RoundTripper) (*stripe.Client, error) {
	if transport == nil {
		transport = &http.Transport{ForceAttemptHTTP2: true, IdleConnTimeout: time.Minute}
	}
	backends := stripe.NewBackendsWithConfig(&stripe.BackendConfig{
		HTTPClient: &http.Client{
			Transport:     boundedTransport{base: transport},
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		LeveledLogger:     &stripe.LeveledLogger{Level: stripe.LevelNull},
		MaxNetworkRetries: new(int64),
	})
	client := stripe.NewClient(key, stripe.WithBackends(backends))
	account, err := client.V1Accounts.Retrieve(ctx, nil)
	if err != nil || account.LastResponse.StatusCode != http.StatusOK {
		return nil, ErrUnavailable
	}
	var identity struct {
		Object string `json:"object"`
		ID     string `json:"id"`
	}
	if json.Unmarshal(account.LastResponse.RawJSON, &identity) != nil || identity.Object != "account" || identity.ID != accountID {
		return nil, ErrAccount
	}
	return client, nil
}
