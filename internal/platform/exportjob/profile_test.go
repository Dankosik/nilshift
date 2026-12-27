package exportjob_test

import (
	"testing"
	"time"

	"example.com/backend/internal/platform/exportjob"
)

type filter struct {
	Warehouse string `json:"warehouse"`
}

func TestRestore(t *testing.T) {
	p := exportjob.Profile[filter]{Queue: "statements", Version: 1, Lifetime: 12 * time.Hour, MaxBytes: 512 << 10, Validate: func(f filter) bool { return f.Warehouse != "" }}
	const saved = `{"filter":{"warehouse":"north"},"lifetime_us":3600000000}`
	f, ttl, err := p.Restore(1, []byte(saved))
	if err != nil || f.Warehouse != "north" || ttl != time.Hour {
		t.Fatalf("restore: %v %v %v", f, ttl, err)
	}
	if _, _, err := p.Restore(2, []byte(saved)); err == nil {
		t.Fatal("accepted another version")
	}
	for _, raw := range []string{
		`{"filter":{"warehouse":"north"}}`,
		`{"filter":{"warehouse":"north"},"lifetime_us":9223372036854775807}`,
		`{"filter":{},"lifetime_us":1}`,
		`{"filter":{"warehouse":"north","extra":true},"lifetime_us":1}`,
	} {
		if _, _, err := p.Restore(1, []byte(raw)); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}
