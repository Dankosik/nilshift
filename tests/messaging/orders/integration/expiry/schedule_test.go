package expiry_test

import (
	"bytes"
	"encoding/json/v2"
	"io/fs"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"example.com/backend/tests/messaging/orders/internal/expiry"
)

func TestRetainedExpiryArguments(t *testing.T) {
	dir := os.DirFS("../../../../../tests/compatibility/jobs")
	cases := map[string]func(*testing.T, []byte){
		"order_draft_expiry_v1.json": checkExpiryV1,
	}
	entries, err := fs.ReadDir(dir, ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if _, ok := cases[name]; !ok && strings.HasPrefix(name, "order_draft_expiry_") && strings.HasSuffix(name, ".json") {
			t.Errorf("%s: missing reader expectation", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(cases)) {
		check := cases[name]
		t.Run(name, func(t *testing.T) {
			raw, err := fs.ReadFile(dir, name)
			if err != nil {
				t.Fatal(err)
			}
			check(t, raw)
		})
	}
}

func checkExpiryV1(t *testing.T, raw []byte) {
	var got expiry.DraftExpiryCheck
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	want := expiry.DraftExpiryCheck{
		TenantID: "10000000-0000-4000-8000-000000000001",
		DraftID:  "20000000-0000-4000-8000-000000000002",
		Revision: 4,
	}
	if got != want || got.Kind() != "order_draft_expiry_v1" {
		t.Fatal("retained job changed meaning")
	}
	if current, err := json.Marshal(want); err != nil || !bytes.Equal(current, bytes.TrimSpace(raw)) {
		t.Fatal("expiry writer diverged from the v1 contract")
	}
}
