package bearerhttp_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/bearerhttp"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

func TestRefuseInvalidIdentityBeforeMount(t *testing.T) {
	err := bearerhttp.Run(t.Context(), "portal", time.Second, bearerhttp.Config{}, func(context.Context, *http.ServeMux, *proc.Scope, *identity.Trust) error {
		t.Fatal("mount ran with missing trust")
		return nil
	})
	if !errors.Is(err, identity.ErrConfig) || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("startup = %v", err)
	}
}
