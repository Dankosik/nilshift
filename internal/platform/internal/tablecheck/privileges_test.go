package tablecheck_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/platform/internal/tablecheck"
)

func TestValidatedNotNullSQL(t *testing.T) {
	sql := strings.Join(strings.Fields(tablecheck.ValidatedNotNullSQL), " ")
	for _, want := range []string{"pg_catalog.pg_constraint", "contype = 'n'", "convalidated", "conenforced", "NOT condeferrable"} {
		if !strings.Contains(sql, want) {
			t.Errorf("ValidatedNotNullSQL missing %q: %s", want, sql)
		}
	}
}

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
