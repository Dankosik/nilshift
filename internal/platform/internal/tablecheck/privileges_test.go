package tablecheck_test

import (
	"testing"

	"example.com/backend/internal/platform/internal/tablecheck"
)

func TestValidNames(t *testing.T) {
	for _, names := range [][]string{nil, {""}, {"account", " "}, {" account"}, {"id", "amount\t"}} {
		if tablecheck.ValidNames(names...) {
			t.Errorf("accepted names %q", names)
		}
	}
	if !tablecheck.ValidNames("app.orders", "order id") {
		t.Fatal("rejected qualified table or column with an interior space")
	}
}
