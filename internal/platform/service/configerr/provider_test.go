package configerr_test

import (
	"errors"
	"fmt"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
)

func TestProviderFieldRequiresTypedMetadata(t *testing.T) {
	const provider = configerr.ProviderError("relay")
	err := provider.Field("PasswordFile")
	wrapped := fmt.Errorf("private path /secret/password: %w", err)
	if !errors.Is(wrapped, provider) || errors.Is(wrapped, configerr.ProviderError("other")) {
		t.Fatal("wrapping lost the provider identity")
	}
	if name, field, ok := configerr.ProviderField(wrapped); !ok || name != "relay" || field != "PasswordFile" {
		t.Fatalf("unexpected provider metadata %q %q, ok=%t", name, field, ok)
	}
	for _, other := range []error{nil, provider, errors.New(err.Error())} {
		if name, field, ok := configerr.ProviderField(other); ok || name != "" || field != "" {
			t.Fatalf("unexpected metadata for %T", other)
		}
	}
}
