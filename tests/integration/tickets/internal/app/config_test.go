package app_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/tickets/internal/app"
)

func TestTenantConfiguration(t *testing.T) {
	c, err := service.Load[app.Config]("../../cmd/api/tickets.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if c.Accepting {
		t.Fatal("example configuration must start with new work paused")
	}
	for _, invalid := range []string{"", "not-an-id", "00000000-0000-0000-0000-000000000000"} {
		c.TenantID = invalid
		if !errors.Is(c.Validate(), bearerapi.ErrConfig) {
			t.Errorf("accepted tenant %q", invalid)
		}
	}
}
