package stripepay

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"time"

	"github.com/stripe/stripe-go/v87"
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
