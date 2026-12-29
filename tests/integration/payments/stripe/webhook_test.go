package stripe_test

import (
	"errors"
	"fmt"
	"testing"

	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/stripepay/receiver"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/payments/stripe/internal/api"
)

func TestWebhookContract(t *testing.T) {
	if receiver.Path != api.ReceiveStripePath {
		t.Fatal("Stripe endpoint differs from the published API")
	}
}

func TestFailureReason(t *testing.T) {
	config := configerr.New("stripe").Field("SecretFiles", configerr.Unreadable)
	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "config", err: config, want: "configuration_invalid component=stripe field=SecretFiles reason=unreadable"},
		{name: "listen", err: web.ErrListen, want: "listen_failed"},
		{name: "serve", err: web.ErrServe, want: "serve_failed"},
		{name: "wrong_database", err: postgres.ErrTarget, want: "postgres_target"},
		{name: "unknown", err: errors.New("unknown failure"), want: "unexpected_error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := fmt.Errorf("private-startup-canary: %w", tc.err)
			if _, got := pgapi.Failure(err); got != tc.want {
				t.Errorf("failureReason = %q, want %q", got, tc.want)
			}
		})
	}
}
