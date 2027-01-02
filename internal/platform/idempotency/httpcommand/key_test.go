package httpcommand_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"example.com/backend/internal/platform/idempotency/httpcommand"
)

func TestKey(t *testing.T) {
	const id = "8e03978e-40d5-43e8-bc93-6894a57f9324"
	const key = `"` + id + `"`
	for _, values := range [][]string{
		nil,
		{""},
		{id},
		{`"` + id},
		{id + `"`},
		{key, key},
		{key + ", " + key},
		{key + ";param"},
		{`"00000000-0000-0000-0000-000000000000"`},
		{`"8e03978e-40d5-43e8-bc93-6894a57f932x"`},
		{strings.ReplaceAll(key, "-", "")},
	} {
		if _, err := httpcommand.Key(http.Header{"Idempotency-Key": values}); !errors.Is(err, httpcommand.ErrKey) {
			t.Errorf("expected malformed key error, got %v", err)
		}
	}
	for _, value := range []string{key, strings.ToUpper(key)} {
		got, err := httpcommand.Key(http.Header{"Idempotency-Key": {value}})
		if err != nil || got != id {
			t.Fatalf("UUID normalization failed: %v", err)
		}
	}
}
