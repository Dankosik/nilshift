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

func TestValidInsertColumns(t *testing.T) {
	if !tablecheck.ValidInsertColumns("app.orders", []string{"account", "order id"}) {
		t.Fatal("rejected distinct column names")
	}
	if tablecheck.ValidInsertColumns(" app.orders", []string{"account"}) {
		t.Fatal("accepted a padded table name")
	}
	for _, columns := range [][]string{nil, {""}, {"account", " id"}, {"id", "amount", "id"}} {
		if tablecheck.ValidInsertColumns("app.orders", columns) {
			t.Errorf("accepted insert columns %q", columns)
		}
	}
}
