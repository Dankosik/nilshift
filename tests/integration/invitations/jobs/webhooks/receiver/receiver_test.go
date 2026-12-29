package receiver_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/jobs/webhooks/receiver"
)

func TestSharedIntakeBudget(t *testing.T) {
	c := receiver.Config{
		ListenOn: "127.0.0.1:8080", TimeoutMillis: 600, MaxBytes: 4096,
		MaxConcurrent: 8, ShutdownWaitMillis: 5000, TeamID: "10000000-0000-4000-8000-000000000001",
	}
	c.TLS.CertFile, c.TLS.KeyFile = "server.pem", "server.key"
	c.Identity.Issuer, c.Identity.CAFile = "https://127.0.0.1:9443/realms/test", "issuer.crt"
	c.Identity.ClientID, c.Identity.Audience = "team-web", "team-api"
	if err := c.ResendDisabled.Encode(false); err != nil {
		t.Fatal(err)
	}
	if err := bearerapi.RunPrepared(t.Context(), app.Options(), c, receiver.Prepare); !errors.Is(err, bearerapi.ErrConfig) {
		t.Fatalf("no time for ingestion: %v", err)
	}
	c.TimeoutMillis++
	if err := bearerapi.RunPrepared(t.Context(), app.Options(), c, receiver.Prepare); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("positive ingestion window: %v", err)
	}
}
