package drain_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/internal/drain"
)

func TestTimeoutPreservesSpecificCause(t *testing.T) {
	first := drain.Timeout("transport_timeout")
	second := drain.Timeout("transport_timeout")
	if first.Error() != "transport_timeout" || drain.ErrDrain.Error() != "resource_drain_failed" {
		t.Fatalf("diagnostics: %v, %v", first, drain.ErrDrain)
	}
	otherFailure := errors.Join(drain.ErrDrain, errors.New("reader still running"))
	if !errors.Is(first, drain.ErrDrain) || errors.Is(otherFailure, first) || errors.Is(first, second) {
		t.Fatal("only the specific timeout should match the shared drain failure")
	}
}
